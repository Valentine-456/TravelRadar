"""Online delay regression on the replayed stream (River), evaluated prequentially.

    cd ml && uv run python online_delay.py

Replays the feature table in event order: at `prediction_time` every model predicts the delay k stops
ahead; it learns from that example only when the train really arrives (`label_time`). Labels are
therefore delayed exactly as in operation. All models start untrained.

Models: SGD linear regression, Hoeffding Adaptive Tree and Adaptive Random Forest (both use ADWIN to
replace branches / trees after drift). Like the Spark models they learn the change of the delay.
Output: data/models/online.json
"""
from __future__ import annotations

import argparse
import heapq
import json
import time
import zlib
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
from river import compose, drift, forest, linear_model, optim, preprocessing, tree

DATA = Path(__file__).parent / "data"
FEATURES = ["origin_delay_min", "prev_delay_min", "delay_trend_min", "horizon_k", "scheduled_duration_min",
            "hour_sin", "hour_cos", "is_weekend", "station_recent_delay", "target_recent_delay",
            "hist_delay_origin", "hist_delay_target", "temperature_c", "snowfall_cm", "wind_gust_kmh"]
CLIP = (-15, 30)
TEST_DAYS = 13          # same test period as spark/jobs/train_delay_job.py
# share of trains replayed: long-distance is the scarce and harder class, so it is kept in full
KEEP = {"Long-distance": 1.0, "Commuter": 0.10}


def models() -> dict:
    return {
        "sgd_linear": lambda: preprocessing.StandardScaler() | linear_model.LinearRegression(
            optimizer=optim.SGD(0.002), loss=optim.losses.Huber(epsilon=3), intercept_lr=0.01),
        "hoeffding_adaptive_tree": lambda: tree.HoeffdingAdaptiveTreeRegressor(
            grace_period=300, seed=42, drift_detector=drift.ADWIN()),
        "adaptive_random_forest": lambda: forest.ARFRegressor(n_models=8, seed=42, grace_period=200,
                                                              max_features="sqrt"),
    }


def load(path: Path = DATA / "delay_pairs.parquet") -> pd.DataFrame:
    df = pd.read_parquet(path)
    share = df["train_id"].map({t: zlib.crc32(t.encode()) % 1000 / 1000 for t in df["train_id"].unique()})
    df = df[share < df["train_category"].map(KEEP)]
    return df.sort_values(["prediction_time", "train_id", "horizon_k"]).reset_index(drop=True)


def prequential(df: pd.DataFrame, model) -> tuple[np.ndarray, int]:
    """Predictions in row order. The label of a row is learned only once its label_time has passed."""
    X = df[FEATURES].astype(float).to_dict("records")
    long = (df["train_category"] == "Long-distance").to_numpy()
    for x, is_long in zip(X, long):
        x["is_long_distance"] = float(is_long)
    origin = df["origin_delay_min"].to_numpy(float)
    y = (df["target_delay_min"].to_numpy(float) - origin).clip(*CLIP)
    t_pred = df["prediction_time"].astype("datetime64[s]").astype("int64").to_numpy()
    t_label = df["label_time"].astype("datetime64[s]").astype("int64").to_numpy()
    waiting: list[tuple[int, int]] = []
    out, learned = np.empty(len(df)), 0
    for i in range(len(df)):
        while waiting and waiting[0][0] < t_pred[i]:
            _, j = heapq.heappop(waiting)
            model.learn_one(X[j], y[j])
            learned += 1
        out[i] = origin[i] + model.predict_one(X[i])
        heapq.heappush(waiting, (int(t_label[i]), i))
    return out, learned


def _run(name: str) -> tuple[str, np.ndarray, dict]:
    df = load()
    model = models()[name]()
    t0 = time.time()
    pred, learned = prequential(df, model)
    sec = time.time() - t0
    info = {"seconds": round(sec, 1), "examples_per_s": round(len(df) / sec), "learned": learned}
    for attr in ("n_drifts_detected", "n_warnings_detected"):
        if hasattr(model, attr):
            value = getattr(model, attr)
            info[attr] = int(value() if callable(value) else value)
    if hasattr(model, "n_switch_alternate_trees"):
        info["n_switch_alternate_trees"] = int(model.n_switch_alternate_trees)
    return name, pred, info


def summarise(df: pd.DataFrame, preds: dict[str, np.ndarray], test_from: str) -> dict:
    y = df["target_delay_min"].to_numpy(float)
    err = pd.DataFrame({m: np.abs(p - y) for m, p in preds.items()})
    meta = df[["train_category", "horizon_k", "dt"]].reset_index(drop=True)
    full = pd.concat([meta, err], axis=1)
    test = full[full["dt"] >= test_from]
    names = list(preds)

    def tab(frame, keys):
        g = frame.groupby(keys)[names].mean().round(4)
        g["n"] = frame.groupby(keys).size()
        return g.reset_index().to_dict("records")
    return {"whole_stream": tab(full, ["train_category", "horizon_k"]),
            "test_period": tab(test, ["train_category", "horizon_k"]),
            "test_period_category": tab(test, ["train_category"]),
            "daily": tab(full, ["dt", "train_category"])}


def merge(old: dict, new: dict) -> dict:
    """Replace or add the models of `new` in an earlier result over the same rows."""
    if (old["rows"], old["test_from"], old["keep"]) != (new["rows"], new["test_from"], new["keep"]):
        raise ValueError("the earlier result covers other data: run all models")
    for key, rows in new.items():
        if isinstance(rows, list):
            new[key] = [{**o, **n} for o, n in zip(old[key], rows, strict=True)]
    return {**new, "models": {**old["models"], **new["models"]}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=list(models()), help="re-run one model and merge it into online.json")
    args = ap.parse_args()
    df = load()
    test_from = sorted(df["dt"].unique())[-TEST_DAYS]
    preds = {"zero": np.zeros(len(df)), "persistence": df["origin_delay_min"].to_numpy(float)}
    info = {}
    with ProcessPoolExecutor(3) as pool:
        for name, pred, i in pool.map(_run, [args.only] if args.only else list(models())):
            preds[name], info[name] = pred, i
            print(name, i, flush=True)
    (DATA / "models").mkdir(exist_ok=True)
    out = {"rows": len(df), "keep": KEEP, "models": info,
           "test_from": test_from, **summarise(df, preds, test_from)}
    if args.only:
        out = merge(json.loads((DATA / "models" / "online.json").read_text()), out)
    (DATA / "models" / "online.json").write_text(json.dumps(out, indent=1))
    print(pd.DataFrame(out["test_period"]).to_string())


if __name__ == "__main__":
    main()
