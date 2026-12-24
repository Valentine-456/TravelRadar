from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, TimestampType, StringType

import backfill_job
import batch_views_job
import score_delay_job
from conftest import fixture_json
from test_features import T0, events, train
from travelradar import serving

SCHEMA = Path("/opt/spark/cassandra/schema.cql")   # ../cassandra, mounted by test.sh
CQL_TYPES = {"int": "int", "bigint": "bigint", "text": "string", "double": "double", "date": "date",
             "timestamp": "timestamp", "boolean": "boolean"}


def cql_tables() -> dict[str, set[tuple[str, str]]]:
    tables = {}
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS travelradar\.(\w+) \((.*?)\n\)", SCHEMA.read_text(), re.S):
        cols = [line.strip().rstrip(",").split() for line in body.splitlines()]
        tables[name] = {(c[0], CQL_TYPES[c[1]]) for c in cols if len(c) == 2}
    return tables


def columns(df) -> set[tuple[str, str]]:
    return {(f.name, f.dataType.simpleString()) for f in df.schema.fields}


def test_train_runs(spark, actual):
    """FT-CS-01: Train runs summarise the measured arrivals per train and day
    Objective: The dashboard's run history must count only measured arrivals of passenger trains, using the newest version of each stop.
    Steps: Train 1 on 2026-12-01 with delays 0, 2, unmeasured, 6, 8 and a newer version of its last stop (9 min); train 1 on the day before (3 min everywhere); a cargo train.
    Expected: 2 rows for train 1 and none for cargo; 2026-12-01: 4 arrivals, 2 late, mean 4.25, max and final delay 9, HKI to TPE; 2026-11-30: 5 of 5 late."""
    newer = {**train(1, delays=(0, 2, None, 6, 9))[-1], "ingest_time": T0 + timedelta(hours=1)}
    ev = events(spark, train(1, delays=(0, 2, None, 6, 8)), [newer],
                train(1, day=T0 - timedelta(days=1), delays=(3,) * 5), train(5, category="Cargo"))
    rows = {r["departure_date"]: r for r in serving.train_runs(ev).collect()}
    assert set(rows) == {date(2026, 12, 1), date(2026, 11, 30)}
    r = rows[date(2026, 12, 1)]
    assert (r["arrivals"], r["late_arrivals"], r["mean_delay_min"], r["max_delay_min"], r["final_delay_min"]) == (4, 2, 4.25, 9, 9)
    assert (r["first_station"], r["last_station"], r["train_number"]) == ("HKI", "TPE", 1)
    assert (rows[date(2026, 11, 30)]["arrivals"], rows[date(2026, 11, 30)]["late_arrivals"]) == (5, 5)
    actual(r.asDict())


def test_rows_match_cassandra_schema(spark, hdfs_root, actual):
    """FT-CS-02: Rows for Cassandra match the table definitions
    Objective: The Spark Cassandra connector writes by column name; a missing or mistyped column fails the write in operation.
    Steps: Build train_runs, rail_delay_daily (from the batch view of train IC 1) and delay_predictions (from the scoring schema) and compare their columns and types with cassandra/schema.cql.
    Expected: identical (name, type) sets for all 3 tables."""
    trains = fixture_json("dt_train_1.json")
    f = backfill_job.rail_day_frame(spark, trains)
    backfill_job.write_day(f, backfill_job.rail_cleaned(f), "digitraffic_trains_archive",
                           "train_stop_events_history", date(2026, 11, 24))
    view = batch_views_job.rail_delay(spark, ["2026-11-24"])
    scores = spark.createDataFrame([], StructType(score_delay_job.SCORES.fields + [
        StructField("scored_at", TimestampType()), StructField("dt", StringType())]))
    built = {"train_runs": serving.train_runs(events(spark, train(1))),
             "rail_delay_daily": serving.rail_delay_rows(view),
             "delay_predictions": serving.prediction_rows(scores)}
    tables = cql_tables()
    assert set(tables) == set(built)
    for name, df in built.items():
        assert columns(df) == tables[name], name
    assert serving.rail_delay_rows(view).where(F.col("dt").isNull()).count() == 0
    actual({name: len(cols) for name, cols in tables.items()})
