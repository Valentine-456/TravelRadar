from __future__ import annotations

import csv
from pathlib import Path

from travelradar import config
import eda_extract_job as eda


def test_export_all_writes_inventory_and_parquet(spark, hdfs_root, tmp_path, actual):
    """FT-EDA-01: EDA extractor exports available HDFS tables and inventory CSV
    Objective: Verify export_all reads available HDFS Parquet tables, skips missing ones, and writes dataset_inventory.csv plus local Parquet files.
    Steps: Write a small weather_history table under BATCH_ROOT, run export_all to a temp directory, and check output files.
    Expected: weather_history.parquet has 2 rows; dataset_inventory.csv lists weather_history with rows=2 and days=1; missing tables are skipped without error."""
    df = spark.createDataFrame(
        [("helsinki", -2.5, "2026-11-25"), ("oslo", 1.0, "2026-11-25")],
        "location_id string, temperature_c double, dt string",
    )
    df.write.partitionBy("dt").parquet(f"{config.BATCH_ROOT}/weather_history")

    out_dir = tmp_path / "ml_data"
    inv = eda.export_all(spark, out_dir=out_dir, sample_rows=100)

    assert len(inv) == 1 and inv[0]["table"] == "weather_history" and inv[0]["rows"] == 2
    assert spark.read.parquet(f"file://{(out_dir / 'weather_history.parquet').resolve()}").count() == 2
    with open(out_dir / "dataset_inventory.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 1 and rows[0]["rows"] == "2" and rows[0]["days"] == "1"
    actual(f"exported {rows[0]}")
