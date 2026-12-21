from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import anomaly as an


def flights(n_aircraft=40, n_fixes=60, seed=0):
    """Aircraft flying north at 200 m/s with consistent positions, one fix every 2 minutes."""
    rng, rows = np.random.default_rng(seed), []
    for i in range(n_aircraft):
        for j in range(n_fixes):
            rows.append(dict(icao24=f"a{i}", event_time=pd.Timestamp("2026-12-01") + pd.Timedelta(minutes=2 * j),
                             latitude=50 + 200 * 120 * j / 111195, longitude=10.0 + i / 10, altitude=10000 + rng.normal(0, 20),
                             velocity=200 + rng.normal(0, 2), vertical_rate=rng.normal(0, 0.5), true_track=0.0, on_ground=False))
    return pd.DataFrame(rows)


def test_position_jump_feature(actual):
    """FT-AN-01: A position jump shows up as a speed mismatch
    Objective: The feature compares the speed implied by two positions with the reported speed.
    Steps: Move one fix of a regular flight by 1 degree of latitude (111 km) and compute the features.
    Expected: |speed_mismatch| above 500 m/s at that fix, below 5 m/s elsewhere on other aircraft."""
    df = an.clean(flights(3, 10), "flights")
    df.loc[5, "latitude"] += 1
    f = an.add_features(df, "flights")
    assert abs(f.loc[5, "speed_mismatch"]) > 500 and f.loc[f["icao24"] != "a0", "speed_mismatch"].abs().max() < 5
    actual(f"{f.loc[5, 'speed_mismatch']:.0f} m/s at the jump")


@pytest.mark.parametrize("kind", ["flights", "ships"])
def test_injection(actual, kind):
    """QT-AN-01: Injected anomalies are labelled and nothing else is changed
    Objective: The evaluation depends on correct labels.
    Steps: Inject into 2400 rows with a fixed seed.
    Expected: 48 labelled rows (2 %) of 4 types; unlabelled rows unchanged; the same seed gives the same rows."""
    df = flights()
    if kind == "ships":
        df = df.rename(columns={"icao24": "mmsi", "velocity": "speed_knots"}).assign(nav_status=0, rate_of_turn=0.0)
    out = an.inject(df, kind)
    normal = out["injected"] == ""
    assert (~normal).sum() == 48 and out["injected"].nunique() == 5
    assert out.loc[normal, "latitude"].equals(df.loc[normal, "latitude"]) and out.equals(an.inject(df, kind))
    actual(out["injected"].value_counts().drop("").to_dict())


def test_detectors_beat_chance(actual):
    """FT-AN-02: The full evaluation runs and the detectors separate injected anomalies
    Objective: End-to-end check of cleaning, injection, training and metrics.
    Steps: evaluate() on 2400 synthetic fixes with one injection run.
    Expected: ROC-AUC above 0.8 for all three detectors; robust z-score recall above 0.8."""
    r = an.evaluate(flights(), "flights", seeds=(1,))["models"]
    assert min(m["roc_auc"] for m in r.values()) > 0.8 and r["robust_z"]["recall"] > 0.8
    actual({k: {x: m[x] for x in ("precision", "recall", "roc_auc")} for k, m in r.items()})
