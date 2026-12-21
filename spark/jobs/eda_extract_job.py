"""Export HDFS Parquet tables and an inventory CSV to ml/data/ for notebook EDA."""
from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from travelradar import config
from travelradar.session import get_spark

OUT_DIR = Path("/opt/spark/ml_data")
SAMPLE_ROWS = 4_000_000    # full 60-day history; larger tables keep their most recent whole days


def _tables() -> dict[str, tuple[str, str]]:
    return {
        "train_stop_events_history": ("batch", f"{config.BATCH_ROOT}/train_stop_events_history"),
        "delay_pairs": ("features", f"{config.FEATURES_ROOT}/delay_pairs"),
        "weather_history": ("batch", f"{config.BATCH_ROOT}/weather_history"),
        "train_stop_events": ("cleaned", config.cleaned_path("train_stop_events")),
        "train_positions": ("cleaned", config.cleaned_path("train_positions")),
        "vehicle_positions": ("cleaned", config.cleaned_path("vehicle_positions")),
        "flight_positions": ("cleaned", config.cleaned_path("flight_positions")),
        "ship_positions": ("cleaned", config.cleaned_path("ship_positions")),
        "weather_observations": ("cleaned", config.cleaned_path("weather_observations")),
    }


def _read(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        return spark.read.parquet(path)
    except AnalysisException:
        return None


def export_all(spark: SparkSession, out_dir: Path = OUT_DIR, sample_rows: int = SAMPLE_ROWS) -> list[dict]:
    out_dir.mkdir(parents=True, exist_ok=True)
    inventory = []
    for name, (layer, path) in _tables().items():
        df = _read(spark, path)
        if df is None:
            continue
        agg = df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("dt").alias("days"),
            F.min("dt").alias("min_dt"),
            F.max("dt").alias("max_dt"),
        ).collect()[0]
        inventory.append({"table": name, "layer": layer, **agg.asDict()})

        out = df
        if sample_rows and agg["rows"] > sample_rows:
            # Keep the most recent complete days so trains/trips stay intact (no chopped routes).
            days_sorted = [r["dt"] for r in df.select("dt").distinct().orderBy(F.col("dt").desc()).collect()]
            avg_per_day = max(1, agg["rows"] / max(1, len(days_sorted)))
            keep_days = days_sorted[:max(1, int(sample_rows / avg_per_day))]
            out = df.where(F.col("dt").isin(keep_days))
        out.coalesce(1).write.mode("overwrite").parquet(f"file://{(out_dir / f'{name}.parquet').resolve()}")
        print(f"{name}: exported ({agg['rows']} total rows)", flush=True)

    with open(out_dir / "dataset_inventory.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["table", "layer", "rows", "days", "min_dt", "max_dt"])
        w.writeheader()
        w.writerows(inventory)
    return inventory


if __name__ == "__main__":
    spark = get_spark("EDAExtract")
    export_all(spark)
    spark.stop()
