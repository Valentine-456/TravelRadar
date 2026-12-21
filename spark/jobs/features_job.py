"""Builds the delay feature table from the rail and weather history on HDFS.

    ./submit.sh features_job.py        # -> /travelradar/features/delay_pairs/dt=*

Also prints how many pairs lack weather or station coordinates (join coverage).
"""
from __future__ import annotations

from pyspark.sql import functions as F

from travelradar import config, features
from travelradar.session import get_spark


def main() -> None:
    spark = get_spark("DelayFeatures")
    pairs = features.build_pairs(
        spark.read.parquet(f"{config.BATCH_ROOT}/train_stop_events_history"),
        spark.read.parquet(f"{config.BATCH_ROOT}/weather_history"),
        features.stations(spark))
    path = f"{config.FEATURES_ROOT}/delay_pairs"
    pairs.repartition(4, "dt").write.mode("overwrite").partitionBy("dt").parquet(path)
    stored = spark.read.parquet(path)
    stored.groupBy("train_category", "horizon_k").agg(
        F.count("*").alias("pairs"), F.round(F.avg("is_late"), 4).alias("late_share"),
        F.round(F.avg((F.col("target_latitude") == 0).cast("int")), 5).alias("no_station"),
        F.round(F.avg((F.col("hist_runs") == 0).cast("int")), 4).alias("no_history"),
    ).orderBy("train_category", "horizon_k").show(20)
    print(f"delay_pairs: {stored.count()} rows, {stored.select('dt').distinct().count()} days", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
