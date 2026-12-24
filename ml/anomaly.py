"""Unsupervised anomaly detection on aircraft and ship movement, evaluated on injected anomalies.

    cd ml && uv run python anomaly.py

OpenSky and AIS have no labels. We train on the earlier 70 % of each stream, inject known anomalies
into 2 % of the later 30 % and measure how many are found. The anomalies go into the raw columns,
before the features are computed; the injection is repeated five times with different seeds. The alert threshold is the 99th percentile of the training scores: an alert budget of
about 1 % of normal traffic, chosen without looking at the injected labels.

Real anomalies in the test part are unlabelled and count as false positives, so precision is a lower
bound. Output: data/models/anomaly.json
"""
from __future__ import annotations

import copy
import json
from pathlib import Path

import numpy as np
import pandas as pd
from river import anomaly
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, roc_auc_score

DATA = Path(__file__).parent / "data"
SEED, INJECT_SHARE, TRAIN_SHARE, ALERT_QUANTILE = 42, 0.02, 0.7, 0.99
INJECTION_SEEDS = (1, 2, 3, 4, 5)      # results are averaged over five independent injections

SPECS = {
    "flights": dict(table="flight_positions", id="icao24", speed="velocity", to_mps=1.0, max_gap_s=900, heading="true_track",
                    features=["altitude", "velocity", "vertical_rate", "climb_mismatch", "speed_mismatch",
                              "speed_change", "turn_rate", "speed_vs_altitude"]),
    "ships": dict(table="ship_positions", id="mmsi", speed="speed_knots", to_mps=0.514444, max_gap_s=3600, heading="course",
                  features=["speed_knots", "abs_rate_of_turn", "speed_mismatch", "speed_change", "turn_rate",
                            "moving_while_moored"]),
}
MOORED = {1, 5}      # AIS navigational status: at anchor, moored


def haversine_m(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371000 * 2 * np.arcsin(np.sqrt(a))


def clean(df: pd.DataFrame, kind: str) -> pd.DataFrame:
    s = SPECS[kind]
    df = df.dropna(subset=[s["id"], "event_time", "latitude", "longitude", s["speed"]])
    if kind == "flights":
        df = df[~df["on_ground"].fillna(False).astype(bool)].dropna(subset=["altitude"])
        df["vertical_rate"] = df["vertical_rate"].fillna(0.0)
    df = df.drop_duplicates([s["id"], "event_time"]).sort_values([s["id"], "event_time"])
    return df.reset_index(drop=True)


def add_features(df: pd.DataFrame, kind: str) -> pd.DataFrame:
    """Movement features; comparisons with the previous fix of the same vehicle (0 when there is none
    or it is older than max_gap_s)."""
    s = SPECS[kind]
    df, g = df.copy(), df.groupby(s["id"])
    dt = g["event_time"].diff().dt.total_seconds()
    ok = dt.between(5, SPECS[kind]["max_gap_s"])
    dist = haversine_m(g["latitude"].shift(), g["longitude"].shift(), df["latitude"], df["longitude"])
    reported = (df[s["speed"]] + g[s["speed"]].shift()) / 2 * s["to_mps"]
    df["speed_mismatch"] = (dist / dt - reported).where(ok, 0.0).clip(-1000, 1000)
    df["speed_change"] = (g[s["speed"]].diff() / dt * 60).where(ok, 0.0)
    turn = (g[s["heading"]].diff() + 180) % 360 - 180
    df["turn_rate"] = (turn.abs() / dt * 60).where(ok & (df[s["speed"]] * s["to_mps"] > 1.5), 0.0)
    if kind == "flights":
        df["climb_mismatch"] = (g["altitude"].diff() / dt - df["vertical_rate"]).where(ok, 0.0).clip(-200, 200)
        df["speed_vs_altitude"] = df["velocity"] / (df["altitude"].clip(lower=0) + 1500)
    else:
        df["abs_rate_of_turn"] = df["rate_of_turn"].abs().where(df["rate_of_turn"].abs() < 127, 0.0).fillna(0.0)
        moored = pd.to_numeric(df["nav_status"], errors="coerce").isin(MOORED)
        df["moving_while_moored"] = df["speed_knots"].where(moored, 0.0)
    df[s["features"]] = df[s["features"]].fillna(0.0).astype(float)
    return df


def inject(df: pd.DataFrame, kind: str, share: float = INJECT_SHARE, seed: int = SEED) -> pd.DataFrame:
    """Overwrite raw values of a random `share` of rows; `injected` names the anomaly type."""
    rng, df = np.random.default_rng(seed), df.copy()
    df["injected"] = ""
    rows = rng.choice(df.index, size=max(4, int(len(df) * share)), replace=False)
    types = {"flights": ["speed_jump", "rapid_descent", "position_jump", "low_and_fast"],
             "ships": ["speed_jump", "position_jump", "moving_while_moored", "violent_turn"]}[kind]
    for name, idx in zip(types, np.array_split(rows, len(types))):
        n = len(idx)
        df.loc[idx, "injected"] = name
        if name == "speed_jump":
            col = SPECS[kind]["speed"]
            df.loc[idx, col] = df.loc[idx, col].astype(float) + (rng.uniform(120, 200, n) if kind == "flights"
                                                                 else rng.uniform(20, 40, n))
        elif name == "position_jump":
            df.loc[idx, "latitude"] += rng.choice([-1, 1], n) * rng.uniform(0.3, 1.0, n)
        elif name == "rapid_descent":
            df.loc[idx, "vertical_rate"] = -rng.uniform(25, 45, n)
        elif name == "low_and_fast":
            df.loc[idx, "altitude"] = rng.uniform(150, 600, n)
            df.loc[idx, "velocity"] = rng.uniform(220, 260, n)
        elif name == "moving_while_moored":
            df["nav_status"] = pd.to_numeric(df["nav_status"], errors="coerce")
            df.loc[idx, "nav_status"], df.loc[idx, "speed_knots"] = 5, rng.uniform(6, 15, n)
        elif name == "violent_turn":
            df["rate_of_turn"] = df["rate_of_turn"].astype(float)
            df.loc[idx, "rate_of_turn"], df.loc[idx, "speed_knots"] = rng.uniform(60, 120, n), rng.uniform(12, 20, n)
    return df


def scaler(train: np.ndarray):
    """Median-centred symmetric log scaling, fitted on the training part. Movement errors are heavy
    tailed: without it a few extreme values stretch the range and hide everything of medium size."""
    med = np.median(train, axis=0)
    unit = np.maximum(np.percentile(np.abs(train - med), 90, axis=0), 0.05 * np.abs(train - med).std(axis=0) + 1e-6)
    return lambda x: np.sign(x - med) * np.log1p(np.abs(x - med) / unit)


def robust_z(train: np.ndarray, x: np.ndarray) -> np.ndarray:
    """Largest deviation from the median over the features, in units of the 0.5-99.5 % training range."""
    lo, med, hi = np.percentile(train, [0.5, 50, 99.5], axis=0)
    return np.max(np.abs(x - med) / np.maximum(hi - lo, 1e-3), axis=1)


class StreamingTrees:
    """River's HalfSpaceTrees (streaming detector); inputs are mapped to [0, 1] with training quantiles."""

    def __init__(self, train: np.ndarray, seed: int = SEED):
        self.lo, hi = np.percentile(train, [0.5, 99.5], axis=0)
        self.span = np.maximum(hi - self.lo, 1e-6)
        self.model = anomaly.HalfSpaceTrees(n_trees=25, height=8, window_size=250, seed=seed)
        self.train_scores = self.run(self.model, train)[len(train) // 2:]     # skip the warm-up

    def run(self, model, x: np.ndarray) -> np.ndarray:
        """Score, then learn, row by row. The normal range maps to [0.25, 0.75]: values beyond stay visible."""
        out = np.empty(len(x))
        for i, row in enumerate(np.clip(0.25 + 0.5 * (x - self.lo) / self.span, 0, 1)):
            d = dict(enumerate(row))
            out[i] = model.score_one(d)
            model.learn_one(d)
        return out

    def score(self, x: np.ndarray) -> np.ndarray:
        return self.run(copy.deepcopy(self.model), x)


def metrics(y: np.ndarray, types: pd.Series, s_train: np.ndarray, s_test: np.ndarray) -> dict:
    flag = s_test > np.quantile(s_train, ALERT_QUANTILE)
    tp = int((flag & y).sum())
    p, r = tp / max(int(flag.sum()), 1), tp / max(int(y.sum()), 1)
    return {"precision": p, "recall": r, "f1": 2 * p * r / max(p + r, 1e-9),
            "roc_auc": roc_auc_score(y, s_test), "pr_auc": average_precision_score(y, s_test),
            "alert_rate_normal": float(flag[~y].mean()),
            **{f"recall_{t}": float(flag[(types == t).to_numpy()].mean()) for t in sorted(set(types) - {""})}}


def evaluate(raw: pd.DataFrame, kind: str, max_rows: int = 60000, seeds=INJECTION_SEEDS) -> dict:
    df, vid, feats = clean(raw, kind), SPECS[kind]["id"], SPECS[kind]["features"]
    if len(df) > max_rows:      # whole vehicles are kept when sampling, so tracks stay intact
        ids = pd.Series(df[vid].unique()).sample(frac=max_rows / len(df), random_state=SEED)
        df = df[df[vid].isin(ids)].reset_index(drop=True)
    cut = df["event_time"].quantile(TRAIN_SHARE)
    a = add_features(df[df["event_time"] <= cut], kind).sort_values("event_time")[feats].to_numpy()
    later = df[df["event_time"] > cut].reset_index(drop=True)
    scale = scaler(a)
    forest = IsolationForest(n_estimators=200, random_state=SEED, n_jobs=-1).fit(scale(a))
    trees = StreamingTrees(scale(a))
    train_scores = {"robust_z": robust_z(a, a), "isolation_forest": -forest.score_samples(scale(a)),
                    "half_space_trees": trees.train_scores}
    runs = {m: [] for m in train_scores}
    for seed in seeds:
        test = add_features(inject(later, kind, seed=seed), kind)
        # the fix right after an injected one is distorted too: neither normal nor labelled, so leave it out
        after = test.groupby(vid)["injected"].shift().fillna("").ne("") & test["injected"].eq("")
        test = test[~after].sort_values("event_time")
        b, y = test[feats].to_numpy(), test["injected"].ne("").to_numpy()
        scores = {"robust_z": robust_z(a, b), "isolation_forest": -forest.score_samples(scale(b)),
                  "half_space_trees": trees.score(scale(b))}
        for m, s_test in scores.items():
            runs[m].append(metrics(y, test["injected"], train_scores[m], s_test))
    out = {"train_rows": len(a), "test_rows": len(later), "injected_per_run": int(y.sum()), "runs": len(seeds),
           "vehicles": int(df[vid].nunique()), "from": str(df["event_time"].min()), "to": str(df["event_time"].max()),
           "models": {}}
    for m, r in runs.items():
        t = pd.DataFrame(r)
        mean = t.mean().round(3).to_dict()
        out["models"][m] = {k: v for k, v in mean.items() if not k.startswith("recall_")}
        out["models"][m]["f1_std"] = round(float(t["f1"].std()), 3) if len(r) > 1 else 0.0
        out["models"][m]["recall_by_type"] = {k[7:]: v for k, v in mean.items() if k.startswith("recall_")}
    return out


def main() -> None:
    out = {k: evaluate(pd.read_parquet(DATA / f"{s['table']}.parquet"), k) for k, s in SPECS.items()}
    (DATA / "models").mkdir(parents=True, exist_ok=True)
    (DATA / "models" / "anomaly.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
