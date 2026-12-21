from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from travelradar import features

T0 = datetime(2026, 12, 1, 8, 0)
EVENT_SCHEMA = ("train_id string, train_number int, departure_date string, train_category string, "
                "train_type string, commuter_line string, cancelled_train boolean, stop_seq int, station string, "
                "stop_type string, scheduled_time timestamp, actual_time timestamp, delay_min int, "
                "is_actual boolean, cancelled_stop boolean, ingest_time timestamp")
WEATHER_SCHEMA = ("location_id string, event_time timestamp, temperature_c double, precipitation_mm double, "
                  "snowfall_cm double, wind_gust_kmh double")
STATIONS = ["HKI", "TKL", "RI", "HL", "TPE"]


def train(number=1, day=T0, delays=(0, 2, 4, 6, 8), category="Long-distance", stations=STATIONS, **over):
    """One train arriving every 20 minutes with the given delays (None = not measured)."""
    rows = []
    for i, d in enumerate(delays):
        sched = day + timedelta(minutes=20 * i)
        row = dict(train_id=f"{day:%Y-%m-%d}_{number}", train_number=number, departure_date=f"{day:%Y-%m-%d}",
                   train_category=category, train_type="IC", commuter_line=None, cancelled_train=False,
                   stop_seq=2 * i, station=stations[i], stop_type="ARRIVAL", scheduled_time=sched,
                   actual_time=sched + timedelta(minutes=d) if d is not None else None, delay_min=d,
                   is_actual=d is not None, cancelled_stop=False, ingest_time=T0)
        rows.append({**row, **over})
    return rows


def events(spark, *trains):
    names = [c.strip().split()[0] for c in EVENT_SCHEMA.split(",")]
    return spark.createDataFrame([tuple(r[n] for n in names) for t in trains for r in t], EVENT_SCHEMA)


def weather(spark, rows=()):
    return spark.createDataFrame(list(rows), WEATHER_SCHEMA)


def pairs(spark, *trains, weather_rows=(), **kw):
    df = features.build_pairs(events(spark, *trains), weather(spark, weather_rows), features.stations(spark), **kw)
    return [r.asDict() for r in df.collect()]


def test_pairs_and_target(spark, actual):
    """FT-FE-01: Stop events become (stop i -> stop i+k) training pairs
    Objective: The label of a training example must be the delay k stops ahead of the stop where the prediction is made.
    Steps: Build pairs for one train with 5 arrivals and delays 0, 2, 4, 6, 8 min and horizons 1, 2, 3, 5, 8.
    Expected: 4 + 3 + 2 = 9 pairs (k = 5 and 8 do not fit); target delay = origin delay + 2k; scheduled duration = 20k min; is_late = target >= 3."""
    rows = pairs(spark, train())
    assert len(rows) == 9 and {r["horizon_k"] for r in rows} == {1, 2, 3}
    for r in rows:
        assert r["target_delay_min"] == r["origin_delay_min"] + 2 * r["horizon_k"]
        assert r["scheduled_duration_min"] == 20 * r["horizon_k"]
        assert r["is_late"] == int(r["target_delay_min"] >= 3)
    actual(f"{len(rows)} pairs, horizons {sorted({r['horizon_k'] for r in rows})}, all targets correct")


def test_invalid_rows_removed(spark, actual):
    """QT-FE-01: Unmeasured, cancelled, cargo and implausible stops are left out
    Objective: Incomplete data must not become labels.
    Steps: Build pairs from a train with one unmeasured stop, a cancelled train, a cargo train and a train with a delay of 2000 min.
    Expected: only pairs of the first train remain, and the unmeasured stop is neither origin nor target."""
    rows = pairs(spark, train(1, delays=(0, None, 4)), train(2, cancelled_train=True),
                 train(3, category="Cargo"), train(4, delays=(2000, 2000)))
    assert [(r["train_number"], r["origin_station"], r["target_station"]) for r in rows] == [(1, "HKI", "RI")]
    actual("1 pair left: train 1 HKI -> RI")


def test_duplicate_versions(spark, actual):
    """QT-FE-02: Only the newest version of a stop is used
    Objective: The live stream repeats a train on every change; duplicates would create false pairs.
    Steps: Give the same train twice, the second version received later with other delays.
    Expected: 1 pair with the later version's delays (5 -> 7)."""
    old, new = train(delays=(0, 1)), train(delays=(5, 7), ingest_time=T0 + timedelta(hours=1))
    rows = pairs(spark, old, new)
    assert [(r["origin_delay_min"], r["target_delay_min"]) for r in rows] == [(5, 7)]
    actual("1 pair, delays 5 -> 7")


def test_no_future_information(spark, actual):
    """QT-FE-03: Features never contain information from after the prediction time
    Objective: Leakage would make the evaluation look better than the model is in operation.
    Steps: Build pairs for train 1 alone, then again with a second train that arrives at the same stations later with a 60 min delay, and with the same train on the next day.
    Expected: every feature of train 1 on day 1 is identical in both runs."""
    def day1(rows):
        return sorted(tuple(r[c] for c in ["horizon_k", "origin_station", *features.NUMERIC]) for r in rows
                      if r["train_id"] == "2026-12-01_1")
    alone = day1(pairs(spark, train(1)))
    later = day1(pairs(spark, train(1), train(9, day=T0 + timedelta(hours=3), delays=(60,) * 5),
                       train(1, day=T0 + timedelta(days=1), delays=(50,) * 5)))
    assert alone == later
    actual(f"{len(alone)} rows x {len(features.NUMERIC)} features unchanged")


def test_recent_station_delay(spark, actual):
    """FT-FE-02: Recent station delay and train history use earlier arrivals
    Objective: Check the two aggregated features against hand-computed values.
    Steps: Train 7 passes HKI, TKL, RI 30 min before train 1 with 10 min delay; train 1 also ran the day before with 6 min delay everywhere.
    Expected: station_recent_delay = 10 and hist_delay_target = 6, hist_runs = 1 for train 1 at HKI."""
    rows = pairs(spark, train(1), train(1, day=T0 - timedelta(days=1), delays=(6,) * 5),
                 train(7, day=T0 - timedelta(minutes=30), delays=(10, 10, 10)))
    r = next(x for x in rows if x["train_id"] == "2026-12-01_1" and x["origin_station"] == "HKI" and x["horizon_k"] == 1)
    assert (r["station_recent_delay"], r["hist_delay_target"], r["hist_runs"]) == (10.0, 6.0, 1)
    actual({k: r[k] for k in ("station_recent_delay", "hist_delay_target", "hist_runs")})


def test_weather_join(spark, actual):
    """FT-FE-03: Weather of the city nearest to the target station, at the prediction hour
    Objective: Check the join in space and time.
    Steps: Weather at 08:00 for Helsinki (-5 C) and Tampere (-12 C) and at 09:00 for Tampere (-20 C); train 1 predicts at HKI at 08:00 for its later stops.
    Expected: target TPE gets -12 (Tampere, hour of the prediction), target TKL gets -5 (Helsinki)."""
    h9 = T0 + timedelta(hours=1)
    rows = pairs(spark, train(), horizons=(1, 4), weather_rows=[
        ("helsinki", T0, -5.0, 0.0, 0.0, 10.0), ("tampere", T0, -12.0, 0.0, 0.5, 20.0),
        ("tampere", h9, -20.0, 0.0, 0.0, 5.0)])
    got = {r["target_station"]: r["temperature_c"] for r in rows if r["origin_station"] == "HKI"}
    assert got == {"TKL": -5.0, "TPE": -12.0}
    actual(got)


def test_time_encoding(spark, actual):
    """FT-FE-04: Cyclic time features in Finnish local time
    Objective: 23:00 and 00:00 must be close; schedules follow local time, not UTC.
    Steps: A train scheduled at 08:00 UTC on Tuesday 2026-12-01 (10:00 in Helsinki).
    Expected: hour = 10, weekday = 1, is_weekend = 0, hour_sin^2 + hour_cos^2 = 1."""
    r = pairs(spark, train(delays=(0, 0)))[0]
    assert (r["hour"], r["weekday"], r["is_weekend"]) == (10, 1, 0)
    assert r["hour_sin"] ** 2 + r["hour_cos"] ** 2 == pytest.approx(1)
    actual({k: r[k] for k in ("hour", "weekday", "is_weekend", "hour_sin", "hour_cos")})


def test_station_reference(spark, actual):
    """QT-FE-04: Station reference data is complete and plausible
    Objective: Every station needs coordinates for the weather join.
    Steps: Load stations_fi.csv and map each station to its nearest weather city.
    Expected: more than 500 unique stations; HKI maps to helsinki, TPE to tampere, ROI to rovaniemi."""
    st = {r["station"]: r["city"] for r in features.stations(spark).collect()}
    assert len(st) > 500 and (st["HKI"], st["TPE"], st["ROI"]) == ("helsinki", "tampere", "rovaniemi")
    actual(f"{len(st)} stations; HKI helsinki, TPE tampere, ROI rovaniemi")
