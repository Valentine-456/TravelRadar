"""Figures of the model evaluation: reads data/models/*.json, writes reports/models/fig*.png.

    cd ml && uv run python plots.py
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

HERE = Path(__file__).parent
SRC, OUT = HERE / "data" / "models", HERE / "reports" / "models"
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
# colour follows the model in every figure; baselines are grey
STYLE = {"zero": ("On time (zero)", "#b9b7ae", ":"), "persistence": ("Persistence", "#6b6a65", "--"),
         "gbt_depth6": ("GBT", "#2a78d6", "-"), "gbt": ("GBT", "#2a78d6", "-"),
         "hgb": ("HGB per category (used)", "#4a3aa7", "-"),
         "random_forest": ("Random Forest", "#eb6834", "-"),
         "linear_regression": ("Linear Regression", "#1baf7a", "-"),
         "logistic_regression": ("Logistic Regression", "#1baf7a", "-"),
         "sgd_linear": ("SGD linear", "#1baf7a", "-"),
         "hoeffding_adaptive_tree": ("Hoeffding Adaptive Tree", "#eb6834", "-"),
         "adaptive_random_forest": ("Adaptive Random Forest", "#2a78d6", "-"),
         "robust_z": ("Robust z-score", "#2a78d6", "-"), "isolation_forest": ("Isolation Forest", "#eb6834", "-"),
         "half_space_trees": ("Half-Space Trees", "#1baf7a", "-")}
CATS = ["Long-distance", "Commuter"]
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": GRID,
                     "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
                     "text.color": INK, "axes.labelcolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED,
                     "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlelocation": "left",
                     "legend.frameon": False, "savefig.dpi": 200})


def load(name: str) -> dict:
    return json.loads((SRC / f"{name}.json").read_text())


def save(fig, name: str, legend_of=None) -> None:
    """`legend_of`: axes whose legend goes below the whole figure."""
    fig.tight_layout()
    if legend_of is not None:
        fig.legend(*legend_of.get_legend_handles_labels(), loc="upper center", bbox_to_anchor=(0.5, 0.01), ncol=5)
    fig.savefig(OUT / name, bbox_inches="tight")
    plt.close(fig)


def horizon_panels(table: pd.DataFrame, models: list[str], name: str) -> None:
    """MAE by horizon, one panel per train category; `table` has columns category, k, model, mae."""
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for ax, cat in zip(axes, CATS):
        for m in models:
            t = table[(table["category"] == cat) & (table["model"] == m)].sort_values("k")
            label, color, ls = STYLE[m]
            ax.plot(t["k"], t["mae"], ls, color=color, lw=2, marker="o", ms=5, label=label)
        ax.set(title=cat, xlabel="Stops ahead (k)", xticks=[1, 2, 3, 5, 8])
        ax.set_ylim(0)
    axes[0].set_ylabel("Mean absolute error (min)")
    axes[1].legend(loc="upper left", bbox_to_anchor=(1, 1))
    save(fig, name)


def bars(ax, groups: list[str], values: dict[str, list[float]], fmt: str = "{:.2f}") -> None:
    width = 0.8 / len(values)
    for i, (m, v) in enumerate(values.items()):
        x = [g + (i - (len(values) - 1) / 2) * width for g in range(len(groups))]
        ax.bar(x, v, width * 0.92, color=STYLE[m][1], label=STYLE[m][0])
        for a, b in zip(x, v):
            ax.text(a, b + 0.01, fmt.format(b), ha="center", va="bottom", fontsize=8, color=MUTED)
    ax.set_xticks(range(len(groups)), groups)
    ax.grid(axis="x", visible=False)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    m, h = load("metrics"), load("delay_hgb")
    for key in ("regression_test", "classification_test"):
        m[key] = m[key] + h[key]
    best = m["best_regression"]
    reg = pd.DataFrame(m["regression_test"]).dropna(subset=["k"])
    horizon_panels(reg, ["zero", "persistence", "linear_regression", "random_forest", best, "hgb"], "fig07_mae_by_horizon.png")

    daily = pd.DataFrame(m["regression_daily"])
    daily = daily.merge(pd.DataFrame(h["regression_daily"])[["dt", "train_category", "model"]].rename(columns={"model": "hgb"}), on=["dt", "train_category"])
    daily["dt"] = pd.to_datetime(daily["dt"])
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6))
    for ax, cat in zip(axes, CATS):
        t = daily[daily["train_category"] == cat].sort_values("dt")
        for col, s in (("persistence", "persistence"), ("model", best), ("hgb", "hgb")):
            ax.plot(t["dt"], t[col], STYLE[s][2], color=STYLE[s][1], lw=2, marker="o", ms=4, label=STYLE[s][0])
        ax.set_title(cat); ax.set_ylim(0)
        ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%d %b"))
        ax.xaxis.set_major_locator(matplotlib.dates.DayLocator(interval=3))
    axes[0].set_ylabel("Mean absolute error (min)")
    axes[1].legend(loc="upper left", bbox_to_anchor=(1, 1))
    save(fig, "fig08_daily_error.png")

    cls = pd.DataFrame(m["classification_test"])
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.9), width_ratios=[1.3, 1.3, 1])
    order = ["persistence", "logistic_regression", "random_forest", "gbt", "hgb"]
    for ax, metric, title in ((axes[0], "f1", "F1 of the late class"), (axes[1], "pr_auc", "Area under precision-recall curve")):
        bars(ax, CATS, {o: [cls[(cls["model"] == o) & (cls["category"] == c)][metric].iloc[0] for c in CATS] for o in order})
        ax.set_title(title); ax.set_ylim(0, 1)
    cal = pd.DataFrame(h["calibration"])
    axes[2].plot([0, 1], [0, 1], "--", color=MUTED, lw=1)
    axes[2].plot(cal["predicted"], cal["observed"], "-o", color=STYLE["hgb"][1], lw=2, ms=5)
    axes[2].set(title="Calibration (HGB)", xlabel="Predicted probability", ylabel="Observed late share", xlim=(0, 1), ylim=(0, 1))
    save(fig, "fig09_classification.png", axes[0])

    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for ax, key, title in ((axes[0], "importance_regression", "Delay regression"), (axes[1], "importance_classification", "Late classification")):
        s = pd.Series(m[key]).sort_values().tail(10)
        ax.barh(s.index.str.replace("_idx", ""), s, color="#2a78d6", height=0.6)
        ax.set(title=title, xlabel="Feature importance"); ax.grid(axis="y", visible=False)
    save(fig, "fig10_importance.png")

    o = load("online")
    names = ["zero", "persistence", "sgd_linear", "hoeffding_adaptive_tree", "adaptive_random_forest"]
    on = pd.DataFrame([{"category": r["train_category"], "k": r["horizon_k"], "model": n, "mae": r[n]}
                       for r in o["test_period"] for n in names])
    horizon_panels(on, names, "fig11_online_by_horizon.png")

    e = pd.DataFrame(h["error_by_change"])
    fig, ax = plt.subplots(figsize=(9, 3.6))
    for i, (col, label, color) in enumerate((("share_rows", "Share of predictions", "#b9b7ae"), ("share_error", "Share of the total error", "#4a3aa7"))):
        x = [k + (i - 0.5) * 0.4 for k in range(len(e))]
        ax.bar(x, e[col] * 100, 0.37, color=color, label=label)
        for a_, b_ in zip(x, e[col] * 100):
            ax.text(a_, b_ + 0.7, f"{b_:.0f}", ha="center", fontsize=8, color=MUTED)
    ax.set_xticks(range(len(e)), e["change_min"]); ax.grid(axis="x", visible=False)
    ax.set(title="Long-distance trains: where the error comes from", xlabel="Real change of the delay until the target stop (min)", ylabel="%"); ax.legend()
    save(fig, "fig13_error_sources.png")

    a = load("anomaly")
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    for ax, kind in zip(axes, ("flights", "ships")):
        types = list(a[kind]["models"]["robust_z"]["recall_by_type"])
        bars(ax, [t.replace("_", "\n") for t in types],
             {d: [r["recall_by_type"][t] for t in types] for d, r in a[kind]["models"].items()})
        ax.set_title(f"{kind.capitalize()}: share of injected anomalies found"); ax.set_ylim(0, 1.1)
    save(fig, "fig12_anomaly_recall.png", axes[0])
    print("wrote", sorted(p.name for p in OUT.glob("fig*.png")))


if __name__ == "__main__":
    main()
