# /// script
# requires-python = "==3.8.*"
# dependencies = ["scikit-learn==1.3.2", "numpy==1.24.4", "pandas==1.5.3", "pyarrow==17.0.0"]
# ///
"""Delay models per train category (histogram gradient boosting), the models used by score_delay_job.py.

    cd ml && uv run train_delay_hgb.py      # versions above = Spark image, so the pickle loads there

Why not one model: commuter trains are 90 % of the data and hide the behaviour of long-distance trains.
Why absolute error: we report MAE, and a few very large delay changes dominate squared error.

Same features, days and test period as spark/jobs/train_delay_job.py, but all training trains are used.
Settings and thresholds are chosen on the validation days. Output: data/models/delay_hgb.{joblib,json}
"""
import json
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.metrics import average_precision_score, roc_auc_score

DATA = Path(__file__).parent / "data"
NUMERIC = ["origin_delay_min", "prev_delay_min", "delay_trend_min", "horizon_k", "scheduled_duration_min",
           "hour_sin", "hour_cos", "weekday_sin", "weekday_cos", "is_weekend", "station_recent_delay",
           "target_recent_delay", "hist_delay_origin", "hist_delay_target", "hist_runs", "target_latitude",
           "target_longitude", "temperature_c", "precipitation_mm", "snowfall_cm", "wind_gust_kmh"]
CODED = ["train_type", "commuter_line"]
CLIP, SEED = (-15, 30), 42
GRID = {"Long-distance": [dict(max_leaf_nodes=l, max_iter=i, learning_rate=0.05) for l, i in ((15, 400), (31, 300), (31, 600), (63, 400))],
        "Commuter": [dict(max_leaf_nodes=63, max_iter=300, learning_rate=0.08)]}
BASE = dict(min_samples_leaf=100, early_stopping=False, random_state=SEED)


def matrix(df, codes):
    """Feature matrix; a category unknown to the training data becomes NaN, which the trees accept."""
    x = df[NUMERIC].astype(float).copy()
    for c in CODED:
        x[c] = df[c].map(codes[c]).astype(float)
    return x.to_numpy()


def best_f1(y, p):
    t = np.arange(0.05, 0.95, 0.01)
    f1 = [2 * (y & (p >= a)).sum() / max((p >= a).sum() + y.sum(), 1) for a in t]
    return round(float(t[int(np.argmax(f1))]), 2)


def main():
    df = pd.read_parquet(DATA / "delay_pairs.parquet")
    days = sorted(df["dt"].unique())
    part = {"train": df[df["dt"].isin(days[:-20])], "validation": df[df["dt"].isin(days[-20:-13])],
            "test": df[df["dt"].isin(days[-13:])]}
    codes = {c: {v: i for i, v in enumerate(sorted(part["train"][c].unique()))} for c in CODED}
    bundle, result, scored = {"codes": codes, "numeric": NUMERIC, "coded": CODED, "models": {}}, {"grid": []}, []
    for cat, grid in GRID.items():
        d = {k: v[v["train_category"] == cat] for k, v in part.items()}
        x = {k: matrix(v, codes) for k, v in d.items()}
        delta = (d["train"]["target_delay_min"] - d["train"]["origin_delay_min"]).clip(*CLIP)
        best = None
        for params in grid:
            t0 = time.time()
            m = HistGradientBoostingRegressor(loss="absolute_error", **params, **BASE).fit(x["train"], delta)
            v = d["validation"]
            mae = float((v["origin_delay_min"] + m.predict(x["validation"]) - v["target_delay_min"]).abs().mean())
            result["grid"].append({"category": cat, **params, "validation_mae": round(mae, 4), "seconds": round(time.time() - t0, 1)})
            print(result["grid"][-1], flush=True)
            if best is None or mae < best[0]:
                best = (mae, m)
        clf = HistGradientBoostingClassifier(max_leaf_nodes=31, max_iter=300, learning_rate=0.05, **BASE).fit(x["train"], d["train"]["is_late"])
        threshold = best_f1(d["validation"]["is_late"].to_numpy(bool), clf.predict_proba(x["validation"])[:, 1])
        bundle["models"][cat] = {"regression": best[1], "classification": clf, "threshold": threshold}
        t = d["test"][["train_id", "dt", "train_category", "horizon_k", "origin_delay_min", "target_delay_min", "is_late"]].copy()
        t["pred"], t["p"], t["threshold"] = t["origin_delay_min"] + best[1].predict(x["test"]), clf.predict_proba(x["test"])[:, 1], threshold
        scored.append(t)
    t = pd.concat(scored)
    e, b = (t["pred"] - t["target_delay_min"]).abs(), (t["origin_delay_min"] - t["target_delay_min"]).abs()
    t["mae"], t["persistence"], t["sq"], t["change"] = e, b, e ** 2, b
    # rows in the layout of metrics.json (train_delay_job.py), so plots.py and the report can join both files
    row = lambda c, k, v: {"model": "hgb", "category": c, "k": k, "n": len(v), "mae": round(v["mae"].mean(), 4), "rmse": round(v["sq"].mean() ** 0.5, 4)}
    result["regression_test"] = [row("all", None, t)] + [row(c, None, v) for c, v in t.groupby("train_category")] + [
        row(c, int(k), v) for (c, k), v in t.groupby(["train_category", "horizon_k"])]
    result["regression_daily"] = [{"dt": d, "train_category": c, "persistence": round(v["persistence"].mean(), 4), "model": round(v["mae"].mean(), 4)}
                                  for (d, c), v in t.groupby(["dt", "train_category"])]
    result["classification_test"] = []
    for cat in ("all", *GRID):
        c = t if cat == "all" else t[t["train_category"] == cat]
        y, flag = c["is_late"].to_numpy(bool), (c["p"] >= c["threshold"]).to_numpy()
        tp = int((y & flag).sum())
        result["classification_test"].append({
            "model": "hgb", "category": cat, "n": len(c), "late_share": round(y.mean(), 4), "threshold": None if cat == "all" else float(c["threshold"].iloc[0]),
            "precision": round(tp / flag.sum(), 4), "recall": round(tp / y.sum(), 4), "f1": round(2 * tp / (flag.sum() + y.sum()), 4),
            "roc_auc": round(roc_auc_score(y, c["p"]), 4), "pr_auc": round(average_precision_score(y, c["p"]), 4),
            "tp": tp, "fp": int(flag.sum()) - tp, "fn": int(y.sum()) - tp})
    result["calibration"] = [{"bin": int(b), "predicted": round(v["p"].mean(), 4), "observed": round(v["is_late"].mean(), 4), "n": len(v)}
                             for b, v in t.groupby((t["p"] * 10).astype(int).clip(0, 9))]
    # where the remaining error of long-distance trains comes from
    ld = t[t["train_category"] == "Long-distance"]
    g = ld.groupby(pd.cut(ld["change"], [-1, 0, 2, 5, 10, 30, 9999], labels=["0", "1-2", "3-5", "6-10", "11-30", ">30"]))["mae"]
    result["error_by_change"] = [{"change_min": str(k), "share_rows": round(len(v) / len(ld), 3), "share_error": round(v.sum() / ld["mae"].sum(), 3),
                                  "mae": round(v.mean(), 2)} for k, v in g]
    per_train = ld.groupby("train_id")["mae"].sum().sort_values(ascending=False)
    result["error_share_worst_10pct_trains"] = round(per_train.iloc[: len(per_train) // 10].sum() / per_train.sum(), 3)
    joblib.dump(bundle, DATA / "models" / "delay_hgb.joblib", compress=3)
    (DATA / "models" / "delay_hgb.json").write_text(json.dumps(result, indent=1))
    print(json.dumps({k: result[k] for k in ("regression_test", "classification_test", "calibration", "error_by_change")}))


if __name__ == "__main__":
    main()
