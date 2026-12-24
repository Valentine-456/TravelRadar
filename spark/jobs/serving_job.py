"""Loads the batch views from HDFS into the Cassandra serving layer (cassandra/schema.cql).

    ./submit.sh serving_job.py                        # yesterday and today (UTC)
    ./submit.sh serving_job.py --dt 2026-12-21        # one day
    ./submit.sh serving_job.py --all                  # every day on HDFS

train_runs        from cleaned/train_stop_events and batch/train_stop_events_history
rail_delay_daily  from views/rail_delay_daily (run batch_views_job.py first)

delay_predictions is written by score_delay_job.py on every run. Rows are upserts, so a day can be
loaded again at any time; HDFS remains the master dataset.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from batch_views_job import only_days, read_parquet
from travelradar import config, serving
from travelradar.session import get_spark


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", action="append", help="day (YYYY-MM-DD); repeatable")
    ap.add_argument("--all", action="store_true", help="every day on HDFS")
    args = ap.parse_args()
    if args.all:
        days = None
    elif args.dt:
        days = args.dt
    else:
        today = datetime.now(timezone.utc).date()
        days = [(today - timedelta(days=1)).isoformat(), today.isoformat()]

    spark = get_spark("ServingLoad")
    parts = [read_parquet(spark, config.cleaned_path("train_stop_events")),
             read_parquet(spark, f"{config.BATCH_ROOT}/train_stop_events_history")]
    parts = [only_days(p, days) for p in parts if p is not None]
    if parts:
        events = parts[0]
        for p in parts[1:]:
            events = events.unionByName(p, allowMissingColumns=True)
        runs = serving.train_runs(events).persist()
        serving.write(runs, "train_runs")
        print(f"train_runs: {runs.count()} rows", flush=True)
    else:
        print("train_runs: no rail data yet, skipped", flush=True)

    view = read_parquet(spark, f"{config.VIEWS_ROOT}/rail_delay_daily")
    if view is not None:
        rows = serving.rail_delay_rows(only_days(view, days)).persist()
        serving.write(rows, "rail_delay_daily")
        print(f"rail_delay_daily: {rows.count()} rows", flush=True)
    else:
        print("rail_delay_daily: no batch view yet, skipped", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
