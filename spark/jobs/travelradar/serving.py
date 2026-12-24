"""Serving layer: batch views and scoring runs -> Cassandra (tables in cassandra/schema.cql).

Each function turns HDFS data into rows with exactly the columns of one Cassandra table, so
spark/tests/test_serving.py can check them against the schema without a running Cassandra.
Cassandra writes are upserts by primary key: loading the same day again replaces its rows.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from travelradar import config, features

LATE_MIN = 3


def train_runs(events: DataFrame) -> DataFrame:
    """One row per train and operating day from the measured arrivals (passenger trains only).

    For a train still under way, last_station and final_delay_min are those of its latest measured arrival."""
    route = Window.partitionBy("train_number", "departure_date").orderBy("stop_seq")
    whole = route.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    stops = (features.arrivals(events)
             .withColumn("first_station", F.first("station").over(whole))
             .withColumn("last_station", F.last("station").over(whole))
             .withColumn("final_delay_min", F.last("delay_min").over(whole)))
    return (stops.groupBy("train_number", "departure_date").agg(
                F.first("train_category").alias("train_category"),
                F.first(F.coalesce("train_type", F.lit("none"))).alias("train_type"),
                F.first(F.coalesce("commuter_line", F.lit("none"))).alias("commuter_line"),
                F.first("first_station").alias("first_station"),
                F.first("last_station").alias("last_station"),
                F.count(F.lit(1)).cast("int").alias("arrivals"),
                F.sum((F.col("delay_min") >= LATE_MIN).cast("int")).cast("int").alias("late_arrivals"),
                F.round(F.avg("delay_min"), 2).alias("mean_delay_min"),
                F.max("delay_min").cast("int").alias("max_delay_min"),
                F.first("final_delay_min").cast("int").alias("final_delay_min"))
            .withColumn("departure_date", F.col("departure_date").cast("date")))


def rail_delay_rows(view: DataFrame) -> DataFrame:
    """The rail_delay_daily batch view in the Cassandra layout (dt as a date)."""
    return view.select(
        "train_category", F.col("dt").cast("date").alias("dt"), F.col("arrivals").cast("long"),
        "mean_delay_min", "std_delay_min", F.col("p50_delay_min").cast("int"),
        F.col("p90_delay_min").cast("int"), "late_share", F.col("min_delay_min").cast("int"),
        F.col("max_delay_min").cast("int"))


def prediction_rows(scores: DataFrame) -> DataFrame:
    """A scoring run of score_delay_job.py (with scored_at and dt) in the Cassandra layout."""
    return scores.select(
        F.col("dt").cast("date").alias("day"), "scored_at", "train_id", "horizon_k", "train_number",
        "train_category", "origin_station", "target_station", "target_scheduled_time", "origin_delay_min",
        "predicted_delay_min", "late_probability", "late_alert")


def write(df: DataFrame, table: str) -> None:
    (df.write.format("org.apache.spark.sql.cassandra")
     .options(keyspace=config.CASSANDRA_KEYSPACE, table=table)
     .mode("append").save())
