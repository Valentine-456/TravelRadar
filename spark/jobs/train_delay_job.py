"""Trains and evaluates the offline delay models (Spark MLlib) on the feature table.

    EXECUTOR_MEMORY=1700m CORES=4 ./submit.sh train_delay_job.py

Scenario 1  regression: target_delay_min          Linear Regression, Random Forest, GBT
Scenario 2  classification: P(late >= 3 min)      Logistic Regression, Random Forest, GBT

Split by operating day, never at random, so a model is only judged on days after its training data:
train = everything before the last 20 days, validation = the next 7 days, test = the last 13 days.
Validation picks the GBT depth and the decision threshold of every classifier; test is used once.

The regressors learn the *change* of the delay (target - origin delay) and add the origin delay back,
so "no change" is the persistence baseline and the model only has to learn how delays grow or recover.

Results: /travelradar/models/delay_{regression,classification}, metrics in ml/data/models/metrics.json.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from travelradar import config, features
from travelradar.session import get_spark

OUT = Path("/opt/spark/ml_data/models")
VALIDATION_DAYS, TEST_DAYS = 7, 13
CLIP = (-15.0, 30.0)        # training label only: a few multi-hour delays would dominate squared loss
SEED = 42


def split_days(days: list[str], n_val: int = VALIDATION_DAYS, n_test: int = TEST_DAYS):
    days = sorted(days)
    return days[:-(n_val + n_test)], days[-(n_val + n_test):-n_test], days[-n_test:]


def preparation() -> list:
    idx = [f"{c}_idx" for c in features.CATEGORICAL]
    ohe = [f"{c}_ohe" for c in features.CATEGORICAL]
    return [StringIndexer(inputCols=features.CATEGORICAL, outputCols=idx, handleInvalid="keep"),
            OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep"),
            VectorAssembler(inputCols=features.NUMERIC + idx, outputCol="tree_features"),
            VectorAssembler(inputCols=features.NUMERIC + ohe, outputCol="linear_features")]


def regressors(gbt_depths=(4, 6), gbt_iter: int = 40, trees: int = 40) -> dict:
    tree = dict(featuresCol="tree_features", labelCol="delta", maxBins=64, seed=SEED)
    out = {"linear_regression": LinearRegression(featuresCol="linear_features", labelCol="delta",
                                                 regParam=0.01),
           "random_forest": RandomForestRegressor(numTrees=trees, maxDepth=9, subsamplingRate=0.5, **tree)}
    for d in gbt_depths:
        out[f"gbt_depth{d}"] = GBTRegressor(maxIter=gbt_iter, maxDepth=d, stepSize=0.15,
                                           subsamplingRate=0.7, **tree)
    return out


def classifiers(gbt_iter: int = 40, trees: int = 40) -> dict:
    tree = dict(featuresCol="tree_features", labelCol="is_late", maxBins=64, seed=SEED)
    return {"logistic_regression": LogisticRegression(featuresCol="linear_features", labelCol="is_late",
                                                      regParam=0.001),
            "random_forest": RandomForestClassifier(numTrees=trees, maxDepth=9, subsamplingRate=0.5, **tree),
            "gbt": GBTClassifier(maxIter=gbt_iter, maxDepth=5, stepSize=0.15, subsamplingRate=0.7, **tree)}


def with_delta(df: DataFrame) -> DataFrame:
    delta = F.col("target_delay_min") - F.col("origin_delay_min")
    return df.withColumn("delta", F.greatest(F.lit(CLIP[0]), F.least(F.lit(CLIP[1]), delta.cast("double"))))


def error_columns(model: str):
    e = F.col(f"pred_{model}") - F.col("target_delay_min")
    return [F.avg(F.abs(e)).alias(f"{model}|mae"), F.sqrt(F.avg(e * e)).alias(f"{model}|rmse")]


def regression_metrics(df: DataFrame, models: list[str]) -> list[dict]:
    """MAE / RMSE per model, overall ("all"), by category, and by category and horizon."""
    aggs = [F.count("*").alias("n")] + [c for m in models for c in error_columns(m)]
    rows = []
    for keys in ([], ["train_category"], ["train_category", "horizon_k"]):
        for r in df.groupBy(*keys).agg(*aggs).collect():
            for m in models:
                rows.append({"model": m, "category": r["train_category"] if keys else "all",
                             "k": r["horizon_k"] if "horizon_k" in keys else None, "n": r["n"],
                             "mae": round(r[f"{m}|mae"], 4), "rmse": round(r[f"{m}|rmse"], 4)})
    return rows


def best_threshold(df: DataFrame, score: str) -> float:
    """Threshold (0.02 steps) with the highest F1 of the late class."""
    bins = (df.groupBy(F.floor(F.col(score) * 50).alias("b"))
            .agg(F.sum("is_late").alias("pos"), F.count("*").alias("n")).orderBy(F.desc("b")).collect())
    total = sum(r["pos"] for r in bins)
    tp = flagged = 0
    best = (0.0, 0.5)
    for r in bins:
        tp, flagged = tp + r["pos"], flagged + r["n"]
        best = max(best, (2 * tp / (flagged + total), r["b"] / 50))
    return best[1]


def classification_metrics(df: DataFrame, score: str, threshold: float, model: str) -> list[dict]:
    rows = []
    for cat in ("all", *features.CATEGORIES):
        part = df if cat == "all" else df.where(F.col("train_category") == cat)
        flag = F.col(score) >= threshold
        c = part.agg(F.count("*").alias("n"), F.sum("is_late").alias("pos"),
                     F.sum(flag.cast("int")).alias("flagged"),
                     F.sum((flag & (F.col("is_late") == 1)).cast("int")).alias("tp")).collect()[0]
        ev = BinaryClassificationEvaluator(labelCol="is_late", rawPredictionCol=score)
        p, r = c["tp"] / max(c["flagged"], 1), c["tp"] / max(c["pos"], 1)
        rows.append({"model": model, "category": cat, "n": c["n"], "late_share": round(c["pos"] / c["n"], 4),
                     "threshold": threshold, "precision": round(p, 4), "recall": round(r, 4),
                     "f1": round(2 * p * r / max(p + r, 1e-9), 4),
                     "roc_auc": round(ev.evaluate(part, {ev.metricName: "areaUnderROC"}), 4),
                     "pr_auc": round(ev.evaluate(part, {ev.metricName: "areaUnderPR"}), 4),
                     "tp": c["tp"], "fp": c["flagged"] - c["tp"], "fn": c["pos"] - c["tp"],
                     "tn": c["n"] - c["flagged"] - c["pos"] + c["tp"]})
    return rows


def importances(model, prep_model, df: DataFrame) -> dict:
    attrs = prep_model.transform(df.limit(1)).schema["tree_features"].metadata["ml_attr"]["attrs"]
    names = {a["idx"]: a["name"] for group in attrs.values() for a in group}
    v = model.featureImportances
    return {names[i]: round(float(v[i]), 5) for i in range(v.size)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--train-fraction", type=float, default=0.35,
                    help="share of training trains used (whole trains, by hash of train_id)")
    args = ap.parse_args()
    spark = get_spark("TrainDelayModels")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    OUT.mkdir(parents=True, exist_ok=True)

    data = with_delta(spark.read.parquet(f"{config.FEATURES_ROOT}/delay_pairs"))
    train_days, val_days, test_days = split_days([r["dt"] for r in data.select("dt").distinct().collect()])
    train = data.where(F.col("dt").isin(train_days)
                       & (F.pmod(F.xxhash64("train_id"), F.lit(1000)) < int(args.train_fraction * 1000)))
    prep = Pipeline(stages=preparation()).fit(train)
    keep = ["train_id", "train_category", "horizon_k", "origin_delay_min", "prev_delay_min", "dt",
            "target_delay_min", "delta", "is_late", "tree_features", "linear_features"]
    tr = prep.transform(train).select(*keep).repartition(8).persist()
    val = prep.transform(data.where(F.col("dt").isin(val_days))).select(*keep).persist()
    test = prep.transform(data.where(F.col("dt").isin(test_days))).select(*keep).persist()
    sizes = {"train": tr.count(), "validation": val.count(), "test": test.count()}
    split = {"train": [train_days[0], train_days[-1]], "validation": [val_days[0], val_days[-1]],
             "test": [test_days[0], test_days[-1]]}
    print("rows", sizes, split, flush=True)

    # ---- Scenario 1: regression
    fitted, seconds = {}, {}
    val_p, test_p = val, test
    group_mean = tr.groupBy("train_category", "horizon_k").agg(F.avg("target_delay_min").alias("pred_group_mean"))
    for name, est in regressors().items():
        t0 = time.time()
        m = est.setPredictionCol(f"d_{name}").fit(tr)
        seconds[name], fitted[name] = round(time.time() - t0, 1), m
        print(f"fitted {name} in {seconds[name]} s", flush=True)
        val_p, test_p = [m.transform(d).withColumn(f"pred_{name}", F.col(f"d_{name}") + F.col("origin_delay_min"))
                         for d in (val_p, test_p)]
    val_p, test_p = [d.join(F.broadcast(group_mean), ["train_category", "horizon_k"])
                     .withColumn("pred_zero", F.lit(0.0))
                     .withColumn("pred_persistence", F.col("origin_delay_min").cast("double"))
                     for d in (val_p, test_p)]
    names = ["zero", "persistence", "group_mean", *fitted]
    val_reg = regression_metrics(val_p, names)
    overall = {r["model"]: r["mae"] for r in val_reg if r["category"] == "all"}
    best_reg = min((n for n in fitted), key=overall.get)
    test_reg = regression_metrics(test_p, names)
    print("validation MAE", overall, "-> best", best_reg, flush=True)
    daily = [r.asDict() for r in test_p.groupBy("dt", "train_category").agg(
        F.count("*").alias("n"),
        F.avg(F.abs(F.col("pred_persistence") - F.col("target_delay_min"))).alias("persistence"),
        F.avg(F.abs(F.col(f"pred_{best_reg}") - F.col("target_delay_min"))).alias("model")).collect()]

    # ---- Scenario 2: classification. Baseline: "late now -> late then" (origin delay as score)
    cls_rows, cls_fitted, thresholds = [], {}, {}
    squash = F.lit(1) / (1 + F.exp(-(F.col("origin_delay_min") - 2.5)))    # >= 3 min  <=>  score >= 0.5
    cls_rows += classification_metrics(test.withColumn("s", squash), "s", 0.5, "persistence")
    for name, est in classifiers().items():
        t0 = time.time()
        m = est.fit(tr)
        seconds[f"cls_{name}"], cls_fitted[name] = round(time.time() - t0, 1), m
        print(f"fitted classifier {name} in {seconds['cls_' + name]} s", flush=True)
        v, t = [m.transform(d).withColumn("s", vector_to_array("probability")[1]).select(*keep[:9], "s").persist()
                for d in (val, test)]
        thresholds[name] = best_threshold(v, "s")
        v_f1 = classification_metrics(v, "s", thresholds[name], name)[0]["f1"]
        rows = classification_metrics(t, "s", thresholds[name], name)
        rows[0]["validation_f1"] = v_f1
        cls_rows += rows
        if name == "gbt":
            calib = [r.asDict() for r in t.groupBy(F.floor(F.col("s") * 10).alias("bin")).agg(
                F.avg("s").alias("predicted"), F.avg("is_late").alias("observed"),
                F.count("*").alias("n")).orderBy("bin").collect()]
        v.unpersist(); t.unpersist()
    best_cls = max((r for r in cls_rows if "validation_f1" in r), key=lambda r: r["validation_f1"])["model"]

    # ---- results
    result = {"split": split, "rows": sizes, "train_fraction": args.train_fraction, "fit_seconds": seconds,
              "best_regression": best_reg, "best_classification": best_cls,
              "regression_validation": val_reg, "regression_test": test_reg, "regression_daily": daily,
              "classification_test": cls_rows, "calibration": calib,
              "importance_regression": importances(fitted[best_reg], prep, train) if best_reg != "linear_regression" else {},
              "importance_classification": importances(cls_fitted[best_cls], prep, train) if best_cls != "logistic_regression" else {}}
    (OUT / "metrics.json").write_text(json.dumps(result, indent=1))
    prep.write().overwrite().save(f"{config.MODELS_ROOT}/delay_features")
    fitted[best_reg].write().overwrite().save(f"{config.MODELS_ROOT}/delay_regression")
    cls_fitted[best_cls].write().overwrite().save(f"{config.MODELS_ROOT}/delay_classification")
    spark.createDataFrame([(json.dumps({"regression": best_reg, "classification": best_cls,
                                        "threshold": thresholds[best_cls], "trained_on": split["train"]}),)],
                          "value string").coalesce(1).write.mode("overwrite").text(f"{config.MODELS_ROOT}/delay_meta")
    print("best", best_reg, best_cls, thresholds, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
