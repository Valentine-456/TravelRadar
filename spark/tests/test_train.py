from __future__ import annotations

import random

import pytest

import train_delay_job as job
from travelradar import features


def synthetic(spark, n=1500, seed=1):
    """Delays that recover by half until the target, except for trains with a slow type."""
    rnd, rows = random.Random(seed), []
    for i in range(n):
        origin, slow = rnd.randint(0, 20), i % 2
        target = origin + 5 if slow else round(origin / 2)
        row = {c: 0.0 for c in features.NUMERIC}
        row.update(origin_delay_min=origin, target_delay_min=target, horizon_k=1 + i % 2, train_category="Commuter",
                   train_type="SLOW" if slow else "FAST", commuter_line="none", train_id=f"t{i}",
                   is_late=int(target >= 3))
        rows.append(row)
    names = sorted(rows[0])
    return spark.createDataFrame([tuple(r[c] for c in names) for r in rows], names)


def test_split_is_chronological(actual):
    """QT-ML-01: Training days lie before validation days, validation before test
    Objective: A random split would leak the future into training.
    Steps: Split 60 unordered days with split_days.
    Expected: 40 / 7 / 13 days without overlap, max(train) < min(validation) and max(validation) < min(test)."""
    days = [f"2026-{m}-{d:02d}" for m, last in ((10, 31), (11, 29)) for d in range(1, last + 1)]
    tr, va, te = job.split_days(random.Random(0).sample(days, 60))
    assert (len(tr), len(va), len(te)) == (40, 7, 13) and max(tr) < min(va) and max(va) < min(te)
    actual(f"{len(tr)}/{len(va)}/{len(te)} days, ordered")


@pytest.mark.parametrize("name", ["linear_regression", "random_forest", "gbt_depth4"])
def test_regressor_learns(spark, actual, name):
    """FT-ML-01: Every regression pipeline learns a known pattern
    Objective: Check that features, delta target and model are wired correctly, independent of real data.
    Steps: Train on 1500 synthetic pairs where the delay halves for one train type and grows by 5 min for the other; predict 500 unseen pairs.
    Expected: MAE below half of the persistence MAE."""
    train, test = job.with_delta(synthetic(spark)), job.with_delta(synthetic(spark, 500, seed=2))
    prep = job.Pipeline(stages=job.preparation()).fit(train)
    model = job.regressors(gbt_depths=(4,), gbt_iter=15, trees=10)[name].setPredictionCol("d").fit(prep.transform(train))
    out = (model.transform(prep.transform(test)).withColumn("pred_m", job.F.col("d") + job.F.col("origin_delay_min"))
           .withColumn("pred_persistence", job.F.col("origin_delay_min")))
    mae = {r["model"]: r["mae"] for r in job.regression_metrics(out, ["m", "persistence"]) if r["category"] == "all"}
    assert mae["m"] < mae["persistence"] / 2
    actual(f"MAE {mae['m']} vs persistence {mae['persistence']}")


def test_metrics_match_hand_computation(spark, actual):
    """FT-ML-02: Metric code gives hand-computed values
    Objective: The evaluation itself must be correct.
    Steps: Regression errors 1, -1, 4 min; classifier scores .9, .8, .3, .1 with labels 1, 0, 1, 0 and threshold .5.
    Expected: MAE 2.0, RMSE 2.4495; precision = recall = F1 = 0.5; ROC-AUC 0.75."""
    df = spark.createDataFrame([("Commuter", 1, 1.0, 0), ("Commuter", 1, -1.0, 0), ("Commuter", 1, 4.0, 0)],
                               ["train_category", "horizon_k", "pred_m", "target_delay_min"])
    reg = job.regression_metrics(df, ["m"])[0]
    assert (reg["mae"], reg["rmse"]) == (2.0, 2.4495)
    cls = spark.createDataFrame([(c, s, y) for c in features.CATEGORIES for s, y in ((.9, 1), (.8, 0), (.3, 1), (.1, 0))],
                                ["train_category", "s", "is_late"])
    m = job.classification_metrics(cls, "s", 0.5, "m")[1]
    assert (m["precision"], m["recall"], m["f1"], m["roc_auc"]) == (0.5, 0.5, 0.5, 0.75)
    actual({"mae": reg["mae"], "rmse": reg["rmse"], **{k: m[k] for k in ("precision", "recall", "f1", "roc_auc")}})


def test_threshold(spark, actual):
    """FT-ML-03: The decision threshold maximises F1
    Objective: Late arrivals are rare, so 0.5 is not a sensible default.
    Steps: 10 positives scored 0.31, 90 negatives scored 0.11; call best_threshold.
    Expected: a threshold between 0.12 and 0.31, which separates the classes."""
    df = spark.createDataFrame([(0.31, 1)] * 10 + [(0.11, 0)] * 90, ["s", "is_late"])
    t = job.best_threshold(df, "s")
    assert 0.12 <= t <= 0.31
    actual(f"threshold {t}")


def test_unknown_category(spark, actual):
    """QT-ML-02: A category never seen in training does not break scoring
    Objective: New train types appear in operation; the stream must not fail on them.
    Steps: Fit the preparation on types FAST/SLOW and transform a row with type NEW.
    Expected: one output row with complete feature vectors."""
    prep = job.Pipeline(stages=job.preparation()).fit(synthetic(spark, 50))
    out = prep.transform(synthetic(spark, 1).withColumn("train_type", job.F.lit("NEW"))).collect()
    assert len(out) == 1 and out[0]["tree_features"].size == len(features.NUMERIC) + 3
    actual(f"scored, {out[0]['tree_features'].size} tree features")
