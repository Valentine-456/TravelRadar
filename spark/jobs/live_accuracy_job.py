"""Compares the stored live predictions with the arrivals that were measured afterwards.

    EXECUTOR_MEMORY=512m CORES=1 ./submit.sh live_accuracy_job.py --start 2026-12-21 --end 2026-12-21

Reads views/delay_predictions (score_delay_job.py) and cleaned/train_stop_events. Prints the result and
writes ml/data/models/live_accuracy.json.

A stop counts only if it was scheduled at least 30 minutes before the newest measured arrival. Without
this limit, late trains would be missing (they have not arrived yet) and the error would look too small.
Predictions for a stop that the train had already reached (the arrival was not archived yet) are counted
separately, not evaluated.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from travelradar import config, features
from travelradar.session import get_spark

SETTLE_SECONDS = 30 * 60
LATE_MIN = 3
OUT = Path("/opt/spark/ml_data/models/live_accuracy.json")


def with_truth(predictions: DataFrame, events: DataFrame) -> DataFrame:
    """Every prediction with the true delay (null if not measured yet) and whether it came after the arrival."""
    truth = features.arrivals(events).select(
        "train_id", F.col("station").alias("target_station"), F.col("scheduled_time").alias("target_scheduled_time"),
        F.col("delay_min").alias("true_delay"), F.col("actual_time").alias("arrived_at"))
    return (predictions.join(truth, ["train_id", "target_station", "target_scheduled_time"], "left")
            .withColumn("too_late", F.coalesce(F.col("arrived_at") <= F.col("scored_at"), F.lit(False))))


def matched(predictions: DataFrame, events: DataFrame) -> DataFrame:
    """The predictions whose stop is settled and measured."""
    newest = features.arrivals(events).agg(F.max("actual_time")).first()[0]
    return with_truth(predictions, events).where(
        F.col("arrived_at").isNotNull()
        & (F.col("target_scheduled_time") <= F.lit(newest - timedelta(seconds=SETTLE_SECONDS))))


def freshness(rows: DataFrame) -> list[dict]:
    """Per scoring run: how many predictions were for a stop the train had already reached."""
    return [{"run": str(r["scored_at"]), "predictions": r["n"], "already_arrived": r["late"]} for r in
            rows.groupBy("scored_at").agg(F.count("*").alias("n"), F.sum(F.col("too_late").cast("int")).alias("late"))
            .orderBy("scored_at").collect()]


def summary(rows: DataFrame) -> dict:
    """Error per train category and quality of the alerts, over the predictions made before the arrival."""
    late, error = F.col("true_delay") >= LATE_MIN, lambda c: F.avg(F.abs(F.col(c) - F.col("true_delay")))
    total, too_late, runs, first, last = rows.agg(
        F.count("*"), F.sum(F.col("too_late").cast("int")), F.countDistinct("scored_at"),
        F.min("scored_at"), F.max("scored_at")).first()
    ahead = rows.where(~F.col("too_late"))
    per = ahead.groupBy("train_category").agg(
        F.count("*").alias("n"), F.countDistinct("train_id").alias("trains"),
        error("predicted_delay_min").alias("mae_model"), error("origin_delay_min").alias("mae_persistence")).collect()
    hit, alerts, lates = (int(v or 0) for v in ahead.agg(
        F.sum((late & F.col("late_alert")).cast("int")), F.sum(F.col("late_alert").cast("int")),
        F.sum(late.cast("int"))).first())
    return {"runs": runs, "first_run": str(first), "last_run": str(last), "matched": total,
            "already_arrived": int(too_late or 0),
            "categories": {r["train_category"]: {"n": r["n"], "trains": r["trains"], "mae_model": round(r["mae_model"], 3),
                                                 "mae_persistence": round(r["mae_persistence"], 3)} for r in per},
            "alerts": alerts, "late": lates, "hits": hit,
            "precision": round(hit / alerts, 3) if alerts else None, "recall": round(hit / lates, 3) if lates else None}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    args = ap.parse_args()
    spark = get_spark("LiveAccuracy")
    days = F.col("dt").between(args.start.isoformat(), args.end.isoformat())
    # a train can arrive, or its events can be stored, on the day after the prediction
    event_days = F.col("dt").between((args.start - timedelta(days=1)).isoformat(), (args.end + timedelta(days=1)).isoformat())
    predictions = spark.read.parquet(f"{config.VIEWS_ROOT}/delay_predictions").where(days).persist()
    events = spark.read.parquet(config.cleaned_path("train_stop_events")).where(event_days).persist()
    result = {**summary(matched(predictions, events).persist()), "freshness": freshness(with_truth(predictions, events))}
    print(json.dumps(result, indent=1), flush=True)
    if OUT.parent.is_dir():
        OUT.write_text(json.dumps(result, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
