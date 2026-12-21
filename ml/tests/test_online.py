from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import online_delay as od


def stream(n=3000, label_delay_s=600, seed=0):
    """One example per minute; delays halve until the target."""
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({c: np.zeros(n) for c in od.FEATURES})
    df["origin_delay_min"] = rng.integers(0, 20, n).astype(float)
    df["target_delay_min"] = (df["origin_delay_min"] / 2).round()
    df["horizon_k"], df["train_category"] = 1, "Commuter"
    df["prediction_time"] = pd.Timestamp("2026-12-01") + pd.to_timedelta(np.arange(n), unit="min")
    df["label_time"] = df["prediction_time"] + pd.Timedelta(seconds=label_delay_s)
    return df


class Recorder:
    def __init__(self):
        self.events = []

    def predict_one(self, x):
        self.events.append("p")
        return 0.0

    def learn_one(self, x, y):
        self.events.append("l")


def test_labels_arrive_late(actual):
    """QT-ON-01: The online model learns a label only after the train has arrived
    Objective: Learning before the arrival would use the future and make the prequential error too good.
    Steps: Replay 20 examples, one per minute, whose labels arrive 10 min later, through a recording model.
    Expected: 11 predictions before the first learning step; 9 labels learned in total."""
    m = Recorder()
    pred, learned = od.prequential(stream(20), m)
    assert m.events.index("l") == 11 and learned == 9 and len(pred) == 20
    actual(f"first learning step after {m.events.index('l')} predictions, {learned} labels learned")


@pytest.mark.parametrize("name", list(od.models()))
def test_online_models_learn(actual, name):
    """FT-ON-01: Every online model improves on persistence on a learnable stream
    Objective: Check the wiring of features, delayed labels and models.
    Steps: Replay 3000 examples in which the delay halves until the target; compare the MAE of the last 1000 with persistence.
    Expected: MAE below 60 % of the persistence MAE."""
    df = stream()
    pred, _ = od.prequential(df, od.models()[name]())
    y = df["target_delay_min"].to_numpy()
    mae, base = np.abs(pred - y)[-1000:].mean(), np.abs(df["origin_delay_min"] - y)[-1000:].mean()
    assert mae < 0.6 * base
    actual(f"MAE {mae:.2f} vs persistence {base:.2f}")
