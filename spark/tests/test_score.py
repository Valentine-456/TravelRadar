from __future__ import annotations

import json
from datetime import timedelta

import fakeredis
import numpy as np

import live_accuracy_job
import score_delay_job as job
from test_features import T0, events, train, weather
from travelradar import config, features, hot, sinks
from travelradar.sources import ALL


def current(spark, *trains, now):
    return job.current_pairs(events(spark, *trains), weather(spark), features.stations(spark), now)


def test_live_features_equal_training_features(spark, actual):
    """QT-SC-01: Live scoring uses exactly the training features
    Objective: A difference between training and serving features would silently degrade predictions.
    Steps: Build training pairs from complete trains; build live pairs at 08:23, when train 1 has arrived at TKL (08:22) and its later stops are unknown.
    Expected: for origin TKL all features are identical in both, for every horizon."""
    trains = [train(1), train(1, day=T0 - timedelta(days=1), delays=(3,) * 5),
              train(7, day=T0 - timedelta(minutes=30), delays=(10, 10, 10))]
    key = lambda r: tuple(r[c] for c in ("horizon_k", "target_station", *features.NUMERIC))
    offline = features.build_pairs(events(spark, *trains), weather(spark), features.stations(spark))
    want = sorted(key(r) for r in offline.where("train_id = '2026-12-01_1' AND origin_station = 'TKL'").collect())
    live = current(spark, *trains, now=T0 + timedelta(minutes=23)).where("train_id = '2026-12-01_1'").collect()
    assert {r["origin_station"] for r in live} == {"TKL"} and sorted(key(r) for r in live) == want and len(want) == 3
    actual(f"{len(want)} horizons x {len(features.NUMERIC)} features identical")


def test_only_running_trains(spark, actual):
    """FT-SC-01: Only running trains are scored
    Objective: Finished trains and trains that have not started must not get predictions.
    Steps: At 08:23: train 1 is under way, train 2 finished three hours ago, train 3 starts at 09:00.
    Expected: predictions only for train 1; the result has no label column."""
    df = current(spark, train(1), train(2, day=T0 - timedelta(hours=5)), train(3, day=T0 + timedelta(hours=1)),
                 now=T0 + timedelta(minutes=23))
    assert {r["train_number"] for r in df.collect()} == {1} and "target_delay_min" not in df.columns
    actual("scored trains: [1]")


def test_snapshot_written_to_redis(spark, actual):
    """FT-SC-02: Predictions reach Redis in the snapshot layout of the API
    Objective: The API reads one JSON per train.
    Steps: Turn two predictions of one train (horizons 2 and 1) into a snapshot and write it to an in-memory Redis.
    Expected: hash delays:snap:<time> with one entry; its predictions are ordered by horizon."""
    cols = ["train_id", "train_number", "train_category", "train_type", "commuter_line", "origin_station", "origin_delay_min", "horizon_k",
            "target_station", "target_scheduled_time", "target_latitude", "target_longitude",
            "predicted_delay_min", "late_probability", "late_alert"]
    row = lambda k, st: ("d_1", 1, "Commuter", "HL", "R", "HKI", 2, k, st, T0, 60.0, 25.0, 2.5, 0.4, False)
    rows = job.snapshot_rows(spark.createDataFrame([row(2, "RI"), row(1, "TKL")], cols), T0).collect()
    r = fakeredis.FakeRedis(decode_responses=True)
    hot.write_snapshots(r, "delays", rows, retention=10 ** 9)
    data = json.loads(r.hget(f"delays:snap:{rows[0]['bucket']}", "d_1"))
    assert [p["target_station"] for p in data["predictions"]] == ["TKL", "RI"] and data["last_delay_min"] == 2
    actual(data["predictions"][0])


class _Fixed:
    """Stands in for a trained model: predicts a constant."""
    def __init__(self, value):
        self.value = value

    def predict(self, x):
        return np.full(len(x), self.value)

    def predict_proba(self, x):
        return np.column_stack([1 - self.predict(x), self.predict(x)])


def test_model_per_category(spark, actual):
    """FT-SC-03: Every train is scored by the model of its category
    Objective: Long-distance and commuter trains have separate models and alert thresholds.
    Steps: Score one long-distance and one commuter train with stand-in models (delay change +2 / -1 min, late probability 0.4 / 0.4, thresholds 0.33 / 0.5); the commuter line is unknown to the model.
    Expected: predictions = current delay + change of the own category; alert only for the long-distance train; no error for the unknown line."""
    model = lambda delta, t: {"regression": _Fixed(delta), "classification": _Fixed(0.4), "threshold": t}
    bundle = {"numeric": [c for c in features.NUMERIC], "coded": ["train_type", "commuter_line"],
              "codes": {"train_type": {"IC": 0}, "commuter_line": {"none": 0}},
              "models": {"Long-distance": model(2.0, 0.33), "Commuter": model(-1.0, 0.5)}}
    pairs = current(spark, train(1, delays=(4, 4, 4)), train(2, delays=(4, 4, 4), category="Commuter", commuter_line="X"),
                    now=T0 + timedelta(minutes=25))
    got = {r["train_category"]: (r["predicted_delay_min"], r["late_alert"]) for r in job.score(spark, pairs, bundle).collect()}
    assert got == {"Long-distance": (6.0, True), "Commuter": (3.0, False)}
    actual({k: list(v) for k, v in got.items()})


PRED = ["train_id", "train_category", "target_station", "target_scheduled_time", "origin_delay_min",
        "predicted_delay_min", "late_alert", "scored_at", "dt"]


def test_every_scoring_run_is_kept(spark, hdfs_root, actual):
    """FT-SC-04: Every scoring run stays in the predictions table
    Objective: Live accuracy can only be measured if earlier runs of the day are not overwritten.
    Steps: Store a run of 08:00 and one of 08:05 of the same day; store the 08:00 run again (repeated replay).
    Expected: both runs are in the table, each exactly once."""
    def store(now):
        row = ("d_1", "Commuter", "TKL", T0, 1, 1.5, False, now, now.date().isoformat())
        return job.store(spark, spark.createDataFrame([row], PRED), now)
    done = [store(T0), store(T0 + timedelta(minutes=5)), store(T0)]
    rows = spark.read.parquet(f"{config.VIEWS_ROOT}/delay_predictions").collect()
    assert done == [True, True, False] and sorted(r["scored_at"] for r in rows) == [T0, T0 + timedelta(minutes=5)]
    actual(f"{len(rows)} rows, 2 runs; the repeated run was skipped")


def test_live_accuracy(spark, actual):
    """FT-SC-05: Live accuracy counts only fair comparisons
    Objective: Predictions made after the arrival, or for stops where late trains are still missing, must not improve the result.
    Steps: Train 1 arrives at TKL 4 min late (08:24). Compare predictions for TKL made at 08:10 and at 08:30, and one for train 2, whose stop was due less than 30 min before the newest arrival.
    Expected: 2 matched, 1 of them made after the arrival; the model error is that of the 08:10 prediction (1.0 min; persistence 4.0)."""
    ev = events(spark, train(1, delays=(0, 4, 4, 4, 4)), train(2, day=T0 + timedelta(hours=1), delays=(0,) * 5))
    stops = {(r["train_id"], r["station"]): r for r in features.arrivals(ev).collect()}
    s1 = stops[("2026-12-01_1", "TKL")]
    last = max(stops.values(), key=lambda r: r["actual_time"])
    row = lambda s, pred, at: (s["train_id"], "Long-distance", s["station"], s["scheduled_time"], 0, pred, True, at, "2026-12-01")
    p = spark.createDataFrame([row(s1, 5.0, s1["actual_time"] - timedelta(minutes=14)),
                               row(s1, 4.0, s1["actual_time"] + timedelta(minutes=6)),
                               row(last, 0.0, T0)], PRED)
    got = live_accuracy_job.summary(live_accuracy_job.matched(p, ev))
    assert (got["matched"], got["already_arrived"]) == (2, 1)
    assert got["categories"] == {"Long-distance": {"n": 1, "trains": 1, "mae_model": 1.0, "mae_persistence": 4.0}}
    assert (got["precision"], got["recall"]) == (1.0, 1.0)
    assert sum(r["already_arrived"] for r in live_accuracy_job.freshness(live_accuracy_job.with_truth(p, ev))) == 1
    actual(got["categories"])


def test_train_arrivals_archived_more_often(actual):
    """FT-SC-06: Train arrivals reach the archive every 2 minutes
    Objective: Scoring reads the archive; with 10 minutes, many predictions were for stops the train had already reached.
    Steps: Read the trigger of the cleaned archive for every source.
    Expected: 2 minutes for train_stop_events, 10 minutes for all other tables."""
    got = {s.table: sinks.cleaned_trigger(s) for s in ALL.values()}
    assert got.pop("train_stop_events") == "2 minutes" and set(got.values()) == {"10 minutes"}
    actual(f"train_stop_events 2 minutes, {len(got)} other tables 10 minutes")
