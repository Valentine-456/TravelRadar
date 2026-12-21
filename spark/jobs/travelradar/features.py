"""Feature engineering for the delay models: rail stop events + weather -> supervised pairs (X -> y).

One row = one prediction: a train has just arrived at a stop (the *origin*, at `prediction_time`) and
we predict its delay at the arrival k stops ahead (`target_delay_min`).

Every feature is known at `prediction_time`; nothing measured later enters X:
  * delays of this train        only the origin stop and the one before it
  * recent delay at a station   arrivals measured strictly before prediction_time
  * history of the same train   only earlier operating days
  * weather                     the hourly value of the hour in which the prediction is made
"""
from __future__ import annotations

import csv
import math
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from travelradar.sources import weather

HORIZONS = (1, 2, 3, 5, 8)
CATEGORIES = ("Long-distance", "Commuter")      # passenger trains; cargo runs off-timetable
LATE_MIN = 3
DELAY_RANGE = (-180, 720)                       # same limits as the quality rule on delay_min
HISTORY_DAYS = 28
RECENT_SECONDS = 3600

NUMERIC = ["origin_delay_min", "prev_delay_min", "delay_trend_min", "horizon_k",
           "scheduled_duration_min", "hour_sin", "hour_cos", "weekday_sin", "weekday_cos", "is_weekend",
           "station_recent_delay", "target_recent_delay", "hist_delay_origin", "hist_delay_target",
           "hist_runs", "target_latitude", "target_longitude",
           "temperature_c", "precipitation_mm", "snowfall_cm", "wind_gust_kmh"]
CATEGORICAL = ["train_category", "train_type", "commuter_line"]
STATIONS_CSV = Path(__file__).parent / "data" / "stations_fi.csv"


def stations(spark: SparkSession) -> DataFrame:
    """Station coordinates (Digitraffic metadata, CC BY 4.0) and the nearest weather city."""
    with open(STATIONS_CSV, encoding="utf-8") as f:
        rows = [(r["station"], float(r["latitude"]), float(r["longitude"])) for r in csv.DictReader(f)]
    df = spark.createDataFrame(rows, "station string, latitude double, longitude double")
    return df.withColumn("city", weather.nearest_city(F.col("latitude"), F.col("longitude"))["id"])


def arrivals(events: DataFrame) -> DataFrame:
    """Measured arrivals of passenger trains, one row per train and stop (the latest version)."""
    newest = Window.partitionBy("train_id", "stop_seq").orderBy(F.col("ingest_time").desc())
    return (events
            .where(F.col("train_category").isin(*CATEGORIES) & (F.col("stop_type") == "ARRIVAL")
                   & F.col("is_actual") & ~F.col("cancelled_stop") & ~F.col("cancelled_train")
                   & F.col("delay_min").between(*DELAY_RANGE))
            .withColumn("_n", F.row_number().over(newest)).where("_n = 1").drop("_n"))


def _cyclic(value, period: int, name: str):
    angle = value * F.lit(2 * math.pi / period)
    return [F.sin(angle).alias(f"{name}_sin"), F.cos(angle).alias(f"{name}_cos")]


def build_pairs(events: DataFrame, weather_hourly: DataFrame, station_df: DataFrame,
                horizons=HORIZONS) -> DataFrame:
    seconds = F.col("actual_time").cast("long")
    route = Window.partitionBy("train_id").orderBy("stop_seq")
    recent = Window.partitionBy("station").orderBy(seconds).rangeBetween(-RECENT_SECONDS, -1)
    day = F.datediff(F.col("departure_date").cast("date"), F.lit("2020-01-01"))
    history = Window.partitionBy("train_number", "station").orderBy(day).rangeBetween(-HISTORY_DAYS, -1)

    base = (arrivals(events)
            .withColumn("prev_delay_min", F.coalesce(F.lag("delay_min").over(route), F.col("delay_min")))
            .withColumn("station_recent_delay", F.avg("delay_min").over(recent))
            .withColumn("hist_delay", F.avg("delay_min").over(history))
            .withColumn("hist_n", F.count("delay_min").over(history)))

    ahead = F.array(*[F.struct(
        F.lit(k).alias("horizon_k"),
        F.lead("station", k).over(route).alias("target_station"),
        F.lead("scheduled_time", k).over(route).alias("target_scheduled_time"),
        F.lead("actual_time", k).over(route).alias("label_time"),
        F.lead("delay_min", k).over(route).alias("target_delay_min"),
        F.lead("hist_delay", k).over(route).alias("hist_delay_target"),
        F.lead("hist_n", k).over(route).alias("hist_runs")) for k in horizons])

    pairs = (base.withColumn("ahead", ahead).withColumn("a", F.explode("ahead")).where("a.target_delay_min IS NOT NULL")
             .select("train_id", "train_number", "departure_date", "train_category",
                     F.coalesce("train_type", F.lit("none")).alias("train_type"),
                     F.coalesce("commuter_line", F.lit("none")).alias("commuter_line"),
                     F.col("station").alias("origin_station"), F.col("stop_seq").alias("origin_seq"),
                     F.col("scheduled_time"), F.col("actual_time").alias("prediction_time"),
                     F.col("delay_min").alias("origin_delay_min"), "prev_delay_min",
                     (F.col("delay_min") - F.col("prev_delay_min")).alias("delay_trend_min"),
                     "station_recent_delay", F.col("hist_delay").alias("hist_delay_origin"), "a.*"))

    # last *completed* hour at the target station: every arrival in it was measured before prediction_time
    hour = F.date_trunc("hour", "actual_time")
    station_hour = (base.groupBy(F.col("station").alias("target_station"),
                                 (hour + F.expr("INTERVAL 1 HOUR")).alias("pred_hour"))
                    .agg(F.avg("delay_min").alias("target_recent_delay")))
    # one weather row per city and hour (live feed and archive can overlap)
    w = (weather_hourly.withColumn("pred_hour", F.date_trunc("hour", "event_time"))
         .groupBy(F.col("location_id").alias("city"), "pred_hour")
         .agg(*[F.avg(c).alias(c) for c in ("temperature_c", "precipitation_mm", "snowfall_cm",
                                            "wind_gust_kmh")]))
    st = station_df.select(F.col("station").alias("target_station"),
                           F.col("latitude").alias("target_latitude"),
                           F.col("longitude").alias("target_longitude"), "city")

    local = F.from_utc_timestamp("scheduled_time", "Europe/Helsinki")
    weekday = F.weekday(local)                                   # 0 = Monday
    out = (pairs.withColumn("pred_hour", F.date_trunc("hour", "prediction_time"))
           .join(station_hour, ["target_station", "pred_hour"], "left")
           .join(F.broadcast(st), "target_station", "left")
           .join(F.broadcast(w), ["city", "pred_hour"], "left")
           .withColumn("scheduled_duration_min", (F.col("target_scheduled_time").cast("long")
                                                  - F.col("scheduled_time").cast("long")) / 60)
           .where("scheduled_duration_min >= 0")
           .select("*", F.hour(local).alias("hour"), weekday.alias("weekday"),
                   *_cyclic(F.hour(local) + F.minute(local) / 60, 24, "hour"),
                   *_cyclic(weekday, 7, "weekday"),
                   (weekday >= 5).cast("int").alias("is_weekend"),
                   (F.col("target_delay_min") >= LATE_MIN).cast("int").alias("is_late"),
                   F.col("departure_date").alias("dt")))
    # no arrival in the window / first day of a train number -> "no known delay"; missing weather -> 0
    # flags are not needed: tree splits on hist_runs separate "unknown" from "on time"
    return out.drop("city", "pred_hour").na.fill(0.0, [
        "station_recent_delay", "target_recent_delay", "hist_delay_origin", "hist_delay_target",
        "temperature_c", "precipitation_mm", "snowfall_cm", "wind_gust_kmh",
        "target_latitude", "target_longitude"])
