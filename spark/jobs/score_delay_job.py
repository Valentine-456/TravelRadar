"""Scores every running Finnish train with the trained models (ml/train_delay_hgb.py): predictions -> HDFS and Redis.

    ./submit.sh score_delay_job.py                                  # live: cleaned/train_stop_events, now
    ./submit.sh -d score_delay_job.py --every 300                   # live, again every 5 minutes (dashboard)
    ./submit.sh score_delay_job.py --as-of "2026-12-18 15:00:00"    # replay a moment of the history (UTC)

Features come from the same build_pairs as in training, so there is no training/serving difference:
stops that have not happened yet get a placeholder time one day after their schedule. No feature reads
anything later than the prediction time (test QT-FE-03), so the placeholders cannot influence a score.

Redis: delays:snap:<time> (one JSON per train, same layout as the other snapshots), served by
/api/delays. HDFS: views/delay_predictions/dt=*, every run is kept (scored_at tells them apart), so
live_accuracy_job.py can compare them with the real arrivals later. Cassandra: the same rows in
delay_predictions, one partition per day. With --as-of the true delays are known, and the job prints
the error of the scores.
"""
from __future__ import annotations

import argparse
import io
import time
from datetime import datetime, timedelta, timezone

import joblib
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

from travelradar import config, features, hot, serving
from travelradar.session import get_spark

SCORES = StructType([StructField(n, t) for n, t in [
    ("train_id", StringType()), ("train_number", IntegerType()), ("train_category", StringType()),
    ("train_type", StringType()), ("commuter_line", StringType()), ("origin_station", StringType()), ("target_station", StringType()), ("horizon_k", IntegerType()),
    ("target_scheduled_time", TimestampType()), ("origin_delay_min", IntegerType()),
    ("target_latitude", DoubleType()), ("target_longitude", DoubleType()), ("prediction_time", TimestampType()),
    ("predicted_delay_min", DoubleType()), ("late_probability", DoubleType()), ("late_alert", BooleanType())]])
RUNNING_SECONDS = 2 * 3600      # a train counts as running if its last arrival is at most this old


def as_of_events(events: DataFrame, now: datetime) -> DataFrame:
    """The rail events as they were known at `now`, with placeholders for the arrivals still to come."""
    known = F.col("is_actual") & (F.col("actual_time") <= F.lit(now))
    newest = Window.partitionBy("train_id", "stop_seq").orderBy(F.col("ingest_time").desc())
    return (events.withColumn("_n", F.row_number().over(newest)).where("_n = 1").drop("_n")
            .withColumn("known", F.coalesce(known, F.lit(False)))
            # past stops without a measurement stay out, as in training
            .where(F.col("known") | (F.col("scheduled_time") > F.lit(now - timedelta(hours=3))))
            .withColumn("actual_time", F.when(F.col("known"), F.col("actual_time"))
                        .otherwise(F.col("scheduled_time") + F.expr("INTERVAL 1 DAY")))
            .withColumn("delay_min", F.when(F.col("known"), F.col("delay_min")).otherwise(F.lit(0)))
            .withColumn("is_actual", F.lit(True)))


def current_pairs(events: DataFrame, weather: DataFrame, stations: DataFrame, now: datetime) -> DataFrame:
    """Feature rows of all running trains: origin = last measured arrival, targets = the next stops."""
    masked = as_of_events(events, now)
    last = (masked.where(F.col("known") & (F.col("stop_type") == "ARRIVAL"))
            .groupBy("train_id").agg(F.max("stop_seq").alias("origin_seq"), F.max("actual_time").alias("_t"))
            .where(F.col("_t") >= F.lit(now - timedelta(seconds=RUNNING_SECONDS))).drop("_t"))
    return (features.build_pairs(masked, weather, stations).join(F.broadcast(last), ["train_id", "origin_seq"])
            .drop("target_delay_min", "is_late", "label_time"))


def predict(x: pd.DataFrame, bundle: dict) -> pd.DataFrame:
    """Adds predicted_delay_min, late_probability and late_alert with the model of each train category."""
    x = x.reset_index(drop=True)
    features_ = x[bundle["numeric"]].astype(float)
    for c in bundle["coded"]:
        features_[c] = x[c].map(bundle["codes"][c]).astype(float)      # unknown category -> NaN
    x["predicted_delay_min"], x["late_probability"], x["late_alert"] = 0.0, 0.0, False
    for cat, m in bundle["models"].items():
        i = x.index[x["train_category"] == cat]
        if len(i):
            f = features_.loc[i].to_numpy()
            p = m["classification"].predict_proba(f)[:, 1]
            x.loc[i, "predicted_delay_min"] = (x.loc[i, "origin_delay_min"] + m["regression"].predict(f)).round(1)
            x.loc[i, "late_probability"], x.loc[i, "late_alert"] = p.round(3), p >= m["threshold"]
    return x


def score(spark: SparkSession, pairs: DataFrame, bundle: dict) -> DataFrame:
    """A few hundred rows (running trains x horizons), so the driver applies the scikit-learn models."""
    rows = predict(pairs.toPandas(), bundle)[[f.name for f in SCORES]]
    return spark.createDataFrame([tuple(v.to_pydatetime() if isinstance(v, pd.Timestamp) else getattr(v, "item", lambda: v)()
                                        for v in r) for r in rows.itertuples(index=False)], SCORES)


def snapshot_rows(scores: DataFrame, now: datetime) -> DataFrame:
    """One JSON per train with its predictions ordered by horizon."""
    stop = F.struct("horizon_k", "target_station", "target_scheduled_time", "target_latitude", "target_longitude",
                    "predicted_delay_min", "late_probability", "late_alert")
    ts = int(now.replace(tzinfo=timezone.utc).timestamp())
    return (scores.groupBy("train_id").agg(
                F.first("train_number").alias("train_number"), F.first("train_category").alias("train_category"),
                F.first("train_type").alias("train_type"), F.first("commuter_line").alias("commuter_line"),
                F.first("origin_station").alias("last_station"), F.first("origin_delay_min").alias("last_delay_min"),
                F.sort_array(F.collect_list(stop)).alias("predictions"))
            .select(F.lit(ts).alias("bucket"), F.col("train_id").alias("id"), F.to_json(F.struct("*")).alias("data")))


def store(spark: SparkSession, scores: DataFrame, now: datetime) -> bool:
    """Adds one scoring run to the table; a run that is already stored (repeated replay) is not added again."""
    path = f"{config.VIEWS_ROOT}/delay_predictions"
    folder = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(f"{path}/dt={now.date().isoformat()}")
    if folder.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(folder) and \
            spark.read.parquet(str(folder)).where(F.col("scored_at") == F.lit(now)).limit(1).count():
        return False
    scores.coalesce(1).write.mode("append").partitionBy("dt").parquet(path)
    return True


def load_models(spark: SparkSession) -> dict:
    """The bundle written by ml/train_delay_hgb.py and uploaded to HDFS."""
    (_, content), = spark.sparkContext.binaryFiles(f"{config.MODELS_ROOT}/delay_hgb.joblib").collect()
    return joblib.load(io.BytesIO(content))


def run(spark: SparkSession, bundle: dict, now: datetime, replay: bool = False, to_redis: bool = True,
        to_cassandra: bool = True) -> None:
    first_day = (now - timedelta(days=features.HISTORY_DAYS + 1)).date().isoformat()
    window = F.col("dt").between(first_day, now.date().isoformat())
    history = spark.read.parquet(f"{config.BATCH_ROOT}/train_stop_events_history").where(window)
    weather = spark.read.parquet(f"{config.BATCH_ROOT}/weather_history").where(window)
    events = history
    if not replay:
        events = history.unionByName(spark.read.parquet(config.cleaned_path("train_stop_events")).where(window))
        weather = weather.unionByName(spark.read.parquet(config.cleaned_path("weather_observations")).where(window))

    pairs = current_pairs(events, weather, features.stations(spark), now)
    scores = score(spark, pairs, bundle).withColumn("scored_at", F.lit(now)) \
        .withColumn("dt", F.lit(now.date().isoformat())).persist()
    store(spark, scores.drop("train_type", "commuter_line"), now)
    print(f"{now}: {scores.select('train_id').distinct().count()} running trains, {scores.count()} predictions, "
          f"{scores.where('late_alert').count()} alerts", flush=True)
    if to_redis:
        client = hot._redis()
        kind, retention = f"{config.REDIS_PREFIX}delays", (10 * 365 if replay else 1) * 24 * 3600
        n = hot.write_snapshots(client, kind, snapshot_rows(scores, now).collect(), retention=retention)
        if not replay:
            hot.trim_snapshots(client, kind)
        print(f"redis: {n} trains", flush=True)
    if to_cassandra:
        serving.write(serving.prediction_rows(scores), "delay_predictions")
        print("cassandra: delay_predictions written", flush=True)
    if replay:
        # the realised delay of the same stop; a stop is identified by train, station and scheduled time
        truth = features.arrivals(history).select("train_id", F.col("station").alias("target_station"),
                                                  F.col("scheduled_time").alias("target_scheduled_time"),
                                                  F.col("delay_min").alias("true_delay"))
        scores.join(truth, ["train_id", "target_station", "target_scheduled_time"]).groupBy("train_category").agg(
            F.count("*").alias("n"),
            F.round(F.avg(F.abs(F.col("predicted_delay_min") - F.col("true_delay"))), 3).alias("mae_model"),
            F.round(F.avg(F.abs(F.col("origin_delay_min") - F.col("true_delay"))), 3).alias("mae_persistence")).show()
    scores.unpersist()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", nargs="+", help="UTC time to replay, e.g. 2026-12-18 15:00:00")
    ap.add_argument("--no-redis", action="store_true")
    ap.add_argument("--no-cassandra", action="store_true")
    ap.add_argument("--every", type=int, metavar="SECONDS", help="live scoring, repeated until the job is killed")
    args = ap.parse_args()
    if args.as_of and args.every:
        ap.error("--every cannot be combined with --as-of")
    utc_now = lambda: datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)

    spark = get_spark("ScoreDelays")
    bundle = load_models(spark)
    if not args.every:
        now = datetime.fromisoformat(" ".join(args.as_of)) if args.as_of else utc_now()
        run(spark, bundle, now, replay=args.as_of is not None, to_redis=not args.no_redis,
            to_cassandra=not args.no_cassandra)
        spark.stop()
        return
    while True:
        started = time.time()
        try:
            run(spark, bundle, utc_now(), to_redis=not args.no_redis, to_cassandra=not args.no_cassandra)
        except Exception as exc:                       # e.g. HDFS restarting: keep going, try again next time
            if spark.sparkContext._jsc.sc().isStopped():
                raise
            print(f"scoring failed, next try in {args.every} s: {exc!r}"[:500], flush=True)
        time.sleep(max(5.0, args.every - (time.time() - started)))

if __name__ == "__main__":
    main()
