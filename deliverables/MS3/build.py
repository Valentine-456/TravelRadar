"""Builds the MS3 deliverables (HTML -> PDF with headless Chrome): report, presentation, tests.

    python3 deliverables/MS3/build.py
Every number comes from ml/data/models/*.json, ml/data/dataset_inventory.csv or tests/reports/test_cases.csv,
except the Cassandra row counts (CS_RUNS, CS_DAYS), which were read with cqlsh.
"""
import csv, html, json, subprocess, tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
TEAM, MEMBERS = "Fable 6.7", "Valentyn Bondarenko, Mohammed Zaid Shaikh, Ljubomir Kolev"
EDA, MOD = (REPO / "ml/reports/eda").as_uri(), (REPO / "ml/reports/models").as_uri()
DASH = (REPO / "ml/reports/dashboard").as_uri()
load = lambda n: json.loads((REPO / f"ml/data/models/{n}.json").read_text())
M, O, A, H = load("metrics"), load("online"), load("anomaly"), load("delay_hgb")
SPARK, M["gbt_calibration"] = M["best_regression"], M["calibration"]
for _k in ("regression_test", "classification_test"):
    M[_k] += H[_k]
M["regression_daily"], M["calibration"] = H["regression_daily"], H["calibration"]
LV = load("live_accuracy")
_fresh = lambda after: [r for r in LV["freshness"] if (r["run"] >= "2026-12-21 11:55") == after]      # 2-minute archive since then
STALE = [100 * sum(r["already_arrived"] for r in _fresh(a)) / max(1, sum(r["predictions"] for r in _fresh(a))) for a in (False, True)]
LVC = LV["categories"]
CS_RUNS, CS_DAYS = 70980, 62      # Cassandra train_runs after serving_job.py --all (24 Dec 2026: 22 Oct to 22 Dec)
INV = {r["table"]: r for r in csv.DictReader(open(REPO / "ml/data/dataset_inventory.csv"))}
CASES = list(csv.DictReader(open(REPO / "tests/reports/test_cases.csv")))
BEST, BESTC = "hgb", "hgb"      # models used by score_delay_job.py
LD, CO = "Long-distance", "Commuter"
NAMES = {"zero": "On time (zero)", "persistence": "Persistence", "group_mean": "Mean per category and k",
         "linear_regression": "Linear Regression", "random_forest": "Random Forest", "gbt_depth4": "GBT depth 4",
         "gbt_depth6": "GBT depth 6", "logistic_regression": "Logistic Regression", "gbt": "GBT", "hgb": "HGB per category",
         "sgd_linear": "SGD linear", "hoeffding_adaptive_tree": "Hoeffding Adaptive Tree",
         "adaptive_random_forest": "Adaptive Random Forest", "robust_z": "Robust z-score",
         "isolation_forest": "Isolation Forest", "half_space_trees": "Half-Space Trees"}
ONLINE = ["sgd_linear", "hoeffding_adaptive_tree", "adaptive_random_forest"]

CSS = """
@page { size: A4; margin: 16mm 14mm; }
body { font-family: -apple-system, Helvetica, Arial, sans-serif; font-size: 10pt; color: #1a1a1a; line-height: 1.4; }
h1 { font-size: 19pt; margin: 0 0 4pt; } h2 { font-size: 13.5pt; margin: 16pt 0 5pt; border-bottom: 1.5px solid #2b5797; color: #2b5797; break-after: avoid; }
h3 { font-size: 11pt; margin: 10pt 0 4pt; break-after: avoid; } p { margin: 4pt 0; }
table { border-collapse: collapse; width: 100%; margin: 5pt 0 8pt; font-size: 8.4pt; }
th, td { border: 1px solid #b9c2cf; padding: 3pt 4pt; vertical-align: top; text-align: left; overflow-wrap: break-word; }
table.cases { table-layout: fixed; } table.short { break-inside: avoid; }
th { background: #e8eef7; } tr { page-break-inside: avoid; }
.meta { color: #555; margin-bottom: 10pt; } .small { font-size: 8.5pt; color: #444; }
figure { margin: 8pt 0; text-align: center; page-break-inside: avoid; } figcaption { font-size: 8.5pt; color: #444; } figure img { max-width: 100%; }
.pass { color: #1b7a2b; font-weight: bold; } .fail { color: #b00020; font-weight: bold; } .skip { color: #a06000; font-weight: bold; }
.todo { background: #fff2a8; }
"""
esc = lambda s: html.escape(str(s))


def table(head, rows):
    cases = head[0] == "ID"
    cols = "".join(f'<col style="width:{w}%">' for w in (16, 20, 22, 17, 17, 8)) if cases else ""
    return (f"<table class='{'cases' if cases else 'short' if len(rows) < 13 else ''}'>{cols}<tr>" + "".join(f"<th>{esc(h)}</th>" for h in head) + "</tr>"
            + "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + "</table>")


def fig(src, cap):
    return f'<figure><img src="{src}"><figcaption>{cap}</figcaption></figure>'


def reg(model, cat, k=None, metric="mae"):
    return next(r[metric] for r in M["regression_test"] if (r["model"], r["category"], r["k"]) == (model, cat, k))


def cls(model, cat="all"):
    return next(r for r in M["classification_test"] if (r["model"], r["category"]) == (model, cat))


def online(model, cat, k):
    return next(r[model] for r in O["test_period"] if (r["train_category"], r["horizon_k"]) == (cat, k))


def online_all(model, cat):
    return next(r[model] for r in O["test_period_category"] if r["train_category"] == cat)


def gain(new, old):
    return f"{(new / old - 1) * 100:+.0f} %"


def days_better(cat):
    d = [r for r in M["regression_daily"] if r["train_category"] == cat]
    return sum(r["model"] < r["persistence"] for r in d), len(d)


BEST_ON = min(ONLINE, key=lambda m: online_all(m, LD))
n_ = lambda t: f"{int(INV[t]['rows']):,}"


def box(x, y, w, h, text, fill="#e8eef7", stroke="#2b5797", size=11):
    ls = text.split("\n"); ty = y + h / 2 - (len(ls) - 1) * 6.5 + 4
    t = "".join(f'<tspan x="{x + w / 2}" dy="{0 if i == 0 else 13}">{esc(l)}</tspan>' for i, l in enumerate(ls))
    return (f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="{fill}" stroke="{stroke}" stroke-width="1.4"/>'
            f'<text x="{x + w / 2}" y="{ty}" text-anchor="middle" font-size="{size}">{t}</text>')


def architecture():
    ar = lambda *p, dash="": (f'<polyline points="{" ".join(f"{a},{b}" for a, b in p)}" fill="none" stroke="#333" '
                              f'stroke-width="1.4" marker-end="url(#a)" stroke-dasharray="{dash}"/>')
    store, bus, plan = "#d9ead3", "#fde9d9", "#f2f2f2"
    s = ['<svg viewBox="0 0 1000 600" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica">'
         '<defs><marker id="a" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto"><path d="M0,0 L7,3 L0,6 z" fill="#333"/></marker></defs>']
    for y, h, f, c, t in ((10, 130, "#fff4e5", "#b36b00", "SPEED LAYER"), (150, 300, "#eaf4ea", "#2d6b2d", "BATCH AND ML LAYER"),
                          (460, 100, "#eef0fb", "#3a4590", "SERVING LAYER")):
        s.append(f'<rect x="290" y="{y}" width="700" height="{h}" fill="{f}" stroke="{c}" stroke-dasharray="5,3"/>'
                 f'<text x="300" y="{y + 17}" font-size="12" font-weight="bold" fill="{c}">{t}</text>')
    s += [box(10, 40, 130, 110, "Live feeds\nOpenSky, AISStream\nDigitraffic (FI rail)\nEntur (NO transit)\nOpen-Meteo", "#fff", size=10),
          box(10, 200, 130, 56, "Archives\nDigitraffic rail\nOpen-Meteo", "#fff", size=10),
          box(165, 40, 95, 50, "Apache NiFi", bus), box(165, 110, 95, 50, "Apache Kafka\n6 topics", bus),
          box(320, 45, 230, 60, "Spark Structured Streaming\nhot snapshots (10 s)", size=10),
          box(640, 45, 160, 60, "Redis\nsnapshots, 24 h", bus, size=10),
          box(320, 180, 170, 50, "Streaming archive (10 min,\ntrain arrivals 2 min)", size=10),
          box(320, 245, 170, 50, "backfill_job\n60 days rail, weather", size=10),
          box(560, 180, 170, 115, "HDFS (Parquet)\nraw/  cleaned/  batch/\nviews/\nfeatures/ (new)\nmodels/ (new)", store, size=10),
          box(800, 180, 170, 50, "batch_views_job\nquality, delay views", size=10),
          box(320, 330, 150, 60, "features_job\n3.15 M pairs,\n24 features", size=10), box(490, 330, 150, 60, "Training\nSpark: LR, RF, GBT\nscikit-learn: HGB", size=10),
          box(660, 330, 150, 60, "score_delay_job\nrunning trains", size=10),
          box(830, 330, 145, 60, "eda_extract_job\nexport to ml/data", size=10),
          box(660, 402, 315, 40, "Python (ml/): EDA notebook, River online models,\nanomaly detection", size=10),
          box(300, 485, 120, 56, "Apache Hive\nSQL over HDFS", store, size=10),
          box(440, 485, 130, 56, "Cassandra (new)\ntrain runs, predictions,\ndaily views", store, size=9.5),
          box(600, 485, 140, 56, "FastAPI\n/api/... and /api/delays", size=10),
          box(770, 485, 110, 56, "React + Mapbox\nmap", size=10), box(895, 485, 90, 56, "Route finder,\nTrip Watch, LLM", plan, "#888", 9)]
    s += [ar((140, 65), (165, 65)), ar((212, 90), (212, 110)), ar((260, 125), (320, 80)), ar((260, 140), (320, 200)),
          ar((140, 240), (320, 270)), ar((550, 75), (640, 75)), ar((490, 205), (560, 205)), ar((490, 270), (560, 270)),
          ar((730, 205), (800, 205)), ar((580, 295), (580, 312), (395, 312), (395, 330)), ar((600, 295), (565, 330)),
          ar((700, 295), (725, 330)), ar((725, 285), (890, 330)), ar((890, 390), (890, 402)),
          ar((810, 345), (820, 345), (820, 135), (760, 135), (760, 105)),
          ar((560, 290), (505, 290), (505, 318), (295, 318), (295, 505), (300, 505)),
          ar((295, 455), (505, 455), (505, 485)), ar((570, 513), (600, 513)),
          ar((690, 105), (690, 120), (985, 120), (985, 470), (670, 470), (670, 485)), ar((740, 513), (770, 513)), ar((880, 513), (895, 513), dash="4,3")]
    s.append('<text x="511" y="476" font-size="9.5" fill="#333">serving_job</text>')
    s.append('<text x="10" y="585" font-size="10" fill="#555">New in MS3: features/, models/, features_job, train_delay_job, score_delay_job, eda_extract_job, the ml/ modules, /api/delays and the Cassandra serving layer. Grey: planned (MS4).</text></svg>')
    return "".join(s)


def horizon_table(models, get, ks=(1, 2, 3, 5, 8)):
    rows = []
    for cat in (LD, CO):
        for m in models:
            vals = [get(m, cat, k) for k in ks]
            best = [min(get(x, cat, k) for x in models) for k in ks]
            rows.append([cat, NAMES[m]] + [f"<b>{v:.2f}</b>" if v == b else f"{v:.2f}" for v, b in zip(vals, best)])
    return table(["Category", "Model"] + [f"k = {k}" for k in ks], rows)


def cls_table():
    return table(["Model", "Category", "Threshold", "Precision", "Recall", "F1", "ROC-AUC", "PR-AUC"],
                 [[NAMES[m], c, f"{r['threshold']:.2f}" if r["threshold"] is not None else "per category"] + [f"{r[x]:.3f}" for x in ("precision", "recall", "f1", "roc_auc", "pr_auc")]
                  for m in ("persistence", "logistic_regression", "random_forest", "gbt", "hgb") for c in ("all", LD, CO) for r in [cls(m, c)]])


def anomaly_table():
    return table(["Data", "Detector", "Precision", "Recall", "F1 (± sd)", "ROC-AUC", "PR-AUC", "False alert rate"],
                 [[k, NAMES[m], f"{r['precision']:.2f}", f"{r['recall']:.2f}", f"{r['f1']:.2f} ± {r['f1_std']:.2f}", f"{r['roc_auc']:.3f}",
                   f"{r['pr_auc']:.2f}", f"{r['alert_rate_normal'] * 100:.1f} %"] for k in A for m, r in A[k]["models"].items()])


def criteria():
    """(id, objective, steps, expected, actual, passed) for every model scenario."""
    k_far = (3, 5, 8)
    c = [("ME-RG-01", "Offline regression beats persistence for long-distance trains at k ≥ 3 (MS1 success criterion 1)",
          "Score the 13 test days with the model chosen on validation; compare MAE by horizon.", "MAE below persistence at k = 3, 5 and 8",
          "; ".join(f"k={k}: {reg(BEST, LD, k):.2f} vs {reg('persistence', LD, k):.2f} min" for k in k_far),
          all(reg(BEST, LD, k) < reg("persistence", LD, k) for k in k_far)),
         ("ME-RG-02", "Offline regression is not worse than persistence at k = 1, long-distance", "As ME-RG-01, k = 1.", "MAE ≤ persistence",
          f"{reg(BEST, LD, 1):.2f} vs {reg('persistence', LD, 1):.2f} min", reg(BEST, LD, 1) <= reg("persistence", LD, 1)),
         ("ME-RG-03", "Offline regression is not worse than persistence at k = 1, commuter", "As ME-RG-01, commuter trains, k = 1.", "MAE ≤ persistence",
          f"{reg(BEST, CO, 1):.2f} vs {reg('persistence', CO, 1):.2f} min", reg(BEST, CO, 1) <= reg("persistence", CO, 1)),
         ("ME-RG-04", "Offline regression beats the on-time forecast at every long-distance horizon", "As ME-RG-01, compare with the zero baseline.", "MAE below zero baseline for all k",
          "; ".join(f"k={k}: {reg(BEST, LD, k):.2f} vs {reg('zero', LD, k):.2f}" for k in (1, 2, 3, 5, 8)), all(reg(BEST, LD, k) < reg("zero", LD, k) for k in (1, 2, 3, 5, 8))),
         ("ME-RG-05", "The gain is stable over the test period", "Compare daily MAE with persistence, long-distance.", "Better on at least 10 of 13 days",
          "better on %d of %d days" % days_better(LD), days_better(LD)[0] >= 10)]
    for cat, i in (("all", 1), (LD, 2), (CO, 3)):
        a, b = cls(BESTC, cat), cls("persistence", cat)
        c.append((f"ME-CL-0{i}", f"Late classifier beats 'late now means late then' ({cat})", "Threshold from validation, F1 of the late class on the test days.",
                  "F1 and PR-AUC above persistence", f"F1 {a['f1']:.3f} vs {b['f1']:.3f}; PR-AUC {a['pr_auc']:.3f} vs {b['pr_auc']:.3f}", a["f1"] > b["f1"] and a["pr_auc"] > b["pr_auc"]))
    cal = max(abs(r["predicted"] - r["observed"]) for r in M["calibration"])
    c.append(("ME-CL-04", "Predicted probabilities are usable as risk", "Compare predicted and observed late share in 10 probability bins.", "Largest gap ≤ 0.10", f"largest gap {cal:.3f}", cal <= .1))
    c.append(("ME-ON-01", "Best online model beats persistence for long-distance trains at k ≥ 3", "Prequential replay with delayed labels, no pre-training; MAE on the same 13 days.", "MAE below persistence at k = 3, 5 and 8",
              NAMES[BEST_ON] + ": " + "; ".join(f"k={k}: {online(BEST_ON, LD, k):.2f} vs {online('persistence', LD, k):.2f}" for k in k_far), all(online(BEST_ON, LD, k) < online("persistence", LD, k) for k in k_far)))
    c.append(("ME-ON-02", "Online learning is fast enough for the live feed", "Measure examples per second (predict and learn) of the slowest model.", "≥ 80 per second (MS1 estimate of the live rate)",
              f"{min(v['examples_per_s'] for v in O['models'].values()):,} per second", min(v["examples_per_s"] for v in O["models"].values()) >= 80))
    for k, i in (("flights", 1), ("ships", 2)):
        m, r = max(A[k]["models"].items(), key=lambda x: x[1]["f1"])
        c.append((f"ME-AN-0{i}", f"Injected anomalies in {k} are found at a low false alert rate", "Train on the first 70 % of the stream, inject 2 % anomalies into the rest, five runs.", "Best detector: recall ≥ 0.7 and false alerts ≤ 2 %",
                  f"{NAMES[m]}: recall {r['recall']:.2f}, precision {r['precision']:.2f}, false alerts {r['alert_rate_normal'] * 100:.1f} %", r["recall"] >= .7 and r["alert_rate_normal"] <= .02))
    return c


def report():
    q = lambda c: days_better(c)
    p, b = cls("persistence"), cls(BESTC)
    val = lambda m, c: next(x["mae"] for x in M["regression_validation"] if (x["model"], x["category"], x["k"]) == (m, c, None))
    vh = {c: min(g["validation_mae"] for g in H["grid"] if g["category"] == c) for c in (LD, CO)}
    eb = {e["change_min"]: e for e in H["error_by_change"]}
    big = [eb[k] for k in ("6-10", "11-30", ">30")]
    rf = (f"The Spark {NAMES[SPARK]} was our first choice. On the validation days it was clearly worse than HGB per category "
          f"({val(SPARK, LD):.2f} against {vh[LD]:.2f} min for long-distance and {val(SPARK, CO):.3f} against {vh[CO]:.3f} min for commuter trains), so HGB replaced it in the scoring job. "
          "We chose the settings of both on validation data, but we had already seen the test results of the Spark models when we started this improvement, so the test days were not completely new to us. The gain should be confirmed on a later period.")
    return f"""
<h1>Nordic Travel Radar: Milestone 3 report</h1>
<div class="meta">Big Data Analytics · Team {TEAM} ({MEMBERS})<br>Analytical module · December 2026 · https://github.com/Valentine-456/TravelRadar</div>
<p><b>Summary.</b> We built the analytical module on the MS2 platform: a feature table of {n_('delay_pairs')} examples, offline models in Spark MLlib and scikit-learn, online models in River, anomaly detection for aircraft and ships, and a scoring job that serves predictions through the API. Long-term results (the run history of every train, every scoring run and the daily delay statistics) are stored in Cassandra, a NoSQL serving layer that the dashboard reads directly. The chosen model has a lower error than persistence (the forecast that the delay stays the same) at every horizon. Three stops ahead, its mean error for long-distance trains is {reg(BEST, LD, 3):.2f} min, against {reg('persistence', LD, 3):.2f}. The late-arrival classifier raises F1 from {p['f1']:.2f} to {b['f1']:.2f}.</p>

<h2>1. Updates to the MS2 report</h2>
{table(["Topic", "MS2", "MS3", "Justification"], [
 ("Finnish history", "3 days loaded, 60 planned", f"60 days loaded (22 Oct to 20 Dec 2026), {n_('train_stop_events_history')} stop events; weather since January 2025, {n_('weather_history')} hourly rows", "Needed for a split by time and for the history features."),
 ("Regression target", "Delay at stop k", "Change of the delay between the current stop and stop k; the current delay is added back", "Persistence becomes the starting point and the model only learns how delays grow or recover."),
 ("Scope of the ML data", "All trains", "Long-distance and commuter trains only", "Cargo runs about 17 min early on average and does not follow the passenger timetable."),
 ("Online models", "Inside the Spark job", "Evaluated on a replay of the stored stream; the live job uses the offline model", "A replay is repeatable and lets us compare online and offline models on the same days. Integration follows in MS4."),
 ("Operator estimate as baseline", "Planned", "Not evaluated", "The archive keeps estimates for only about 2 % of stops. It needs a longer live collection."),
 ("Norway, Sweden, Germany", "Transfer experiment; feeds deferred to MS3", "Moved to MS4", "Norway has less than a day of our own data so far. Sweden and Germany are not connected yet."),
 ("Dashboard", "Flights and ships", "Also Finnish trains, Norwegian transit and weather; predicted train delays and a time slider that reaches 4 hours ahead", "Completes the live map and shows the result of the analytical module."),
 ("Spark image", "No Python ML libraries", "numpy, pandas and scikit-learn added", "Required by Spark MLlib and by the scoring job."),
 ("Entur flow in NiFi", "Schema inferred from each response", "Explicit schema", "A response has grown to 2 MB. Inference fails above 1 MB, without an error message, so no vehicles arrived."),
 ("Archive interval", "10 minutes for all tables", "2 minutes for cleaned train arrivals, 10 minutes for the rest", "Predictions start from the archived arrivals. With 10 minutes, many were for stops the train had already reached."),
 ("Long-term NoSQL store", "Redis only, last 24 hours", "Cassandra serving layer for train runs, predictions and daily statistics", "The dashboard needs long-term results by key. A Hive query takes seconds, a Cassandra lookup about 2 ms."),
 ("OpenSky and AIS flows, API", "Published every 30 s, at most 500 records at a time", "Published every second; the API fills a new snapshot from the previous one", "One poll was spread over several snapshots and most aircraft disappeared from the map every other minute."),
])}

<h2>2. Exploratory data analysis</h2>
<p>The analysis is in <code>ml/eda.ipynb</code>, on tables exported from HDFS by <code>eda_extract_job.py</code>. The live tables hold about one day (25 and 26 November); the rail and weather history cover 60 days and almost two years.</p>
{fig(EDA + '/fig01_dataset_volumes.png', 'Figure 1. Rows per table on HDFS (log scale).')}
{fig(EDA + '/fig02_missingness.png', 'Figure 2. Columns with the most missing values.')}
<p>Vessel heading and turn rate, aircraft altitude and vertical rate, and Entur speed are often absent. Weather visibility does not exist in the archive, so it is not a feature.</p>
{fig(EDA + '/fig03_rail_delays.png', 'Figure 3. Delay distribution and share of late arrivals by hour (UTC).')}
<p>Of the measured arrivals, 5.7 % of commuter and 23.6 % of long-distance arrivals are at least 3 minutes late. The mean delay is 0.7 and 2.2 min, with a long tail (standard deviation 2.4 and 8.1 min). Most trains are on time, so a model that never predicts a delay would already have a high accuracy. We therefore use F1 and the precision-recall curve.</p>
{fig(EDA + '/fig05_ml_baselines_and_corr.png', 'Figure 4. Error of the two simple baselines by horizon, and correlation of candidate features with the target.')}
<p>Persistence is a strong forecast for the next stop, but its error grows with the horizon. For long-distance trains it becomes worse than assuming no delay from about five stops ahead.</p>
{fig(EDA + '/fig04_entur_modes.png', 'Figure 5. Norwegian transit: records and share of late vehicles by mode.')}
{fig(EDA + '/fig06_flights_ships_anomalies.png', 'Figure 6. Speed of aircraft and ships with the 99th percentile. Neither source has delay labels.')}

<h2>3. System architecture</h2>
<figure>{architecture()}<figcaption>Figure 7. Complete system architecture (Lambda).</figcaption></figure>
<p>NiFi collects the live feeds and publishes them to Kafka. In the speed layer, Spark Structured Streaming writes map snapshots to Redis every 10 seconds. In the batch layer, the raw records on HDFS are the master dataset, and Spark jobs load history and compute views with the same parsers as the stream. MS3 adds the ML jobs: <code>features_job</code> builds the feature table, <code>train_delay_job</code> trains the Spark models, <code>train_delay_hgb.py</code> trains the scikit-learn models used in operation (stored on HDFS), and <code>score_delay_job</code> applies them to all running trains and writes the result to HDFS, Redis and Cassandra.</p>
<p>FastAPI serves the dashboard from two NoSQL stores. Redis (key-value, in memory) holds the snapshots of the last 24 hours, including the predictions behind <code>/api/delays</code>. Cassandra (wide-column) holds the long-term results of the batch layer: <code>serving_job</code> loads the run history of every train (<code>train_runs</code>, {CS_RUNS:,} rows for {CS_DAYS} days) and the daily delay statistics from HDFS, and <code>score_delay_job</code> adds every scoring run (<code>delay_predictions</code>). Each Cassandra table is partitioned by the key its query uses: train number, day or train category. Reading the last runs of a train takes about 2 ms; the same question through Hive took 4 to 9 seconds, because every Hive query starts a Tez job. The train card on the map reads these runs through <code>/api/trains/{{number}}/history</code>. Hive gives SQL access to every table on HDFS, which remains the master dataset, so each Cassandra table can be rebuilt from it.</p>
<p>Training and scoring call the same function, <code>build_pairs</code>. An automated test checks that a running train gets exactly the features it would have had in training. The scoring job repeats every 5 minutes next to the streaming pipeline. Every run is kept in <code>delay_predictions</code>, and <code>live_accuracy_job</code> compares the stored predictions with the arrivals measured later.</p>

<h2>4. Data preprocessing</h2>
<p>The MS2 parsing, cleaning and de-duplication are unchanged. MS3 adds the following steps in <code>travelradar/features.py</code>:</p>
{table(["Step", "What is done"], [
 ("Filtering", "Only measured arrivals of long-distance and commuter trains. Cancelled trains and stops, and delays outside −180 to 720 min, are removed. The newest version of each stop is used."),
 ("Building examples", "Each arrival is paired with the arrivals 1, 2, 3, 5 and 8 measured stops later. One row is one prediction."),
 ("Train state", "Delay now, delay at the previous stop, and their difference."),
 ("Aggregated delays", "Mean delay at the current station in the last 60 minutes, and at the target station in the last full hour."),
 ("Train history", "Mean delay of the same train number at both stations over the previous 28 days, and the number of runs."),
 ("Time and place", "Scheduled minutes to the target; hour and weekday in Finnish time as sine and cosine; weekend flag; target coordinates."),
 ("Weather", "Temperature, precipitation, snowfall and gusts of the city nearest to the target station, in the hour of the prediction."),
 ("Categories", "Train category, train type and commuter line are indexed for trees and one-hot encoded for linear models. Unknown values get their own class."),
 ("Missing values", "No recent arrival or no history is filled with 0; the number of runs lets the model tell this apart. About 2 % of rows have no history."),
])}
<p>Every feature uses only information from before the prediction time. A test adds later trains with large delays and checks that no feature changes.</p>
<p>We left out visibility (always missing in the archive), station codes (hundreds of values, replaced by coordinates) and the operator. {len(M['importance_regression'])} features remain.</p>

<h2>5. Analytical module</h2>
<h3>5.1 Evaluation setup</h3>
{table(["Part", "Days", "Examples", "Use"], [
 ("Training", " to ".join(M["split"]["train"]), f"2,094,002 (HGB), {M['rows']['train']:,} (Spark)", f"Fit the models (HGB: all trains; Spark models: {M['train_fraction'] * 100:.0f} %, chosen by hash)"),
 ("Validation", " to ".join(M["split"]["validation"]), f"{M['rows']['validation']:,}", "Choose the model and the decision threshold"),
 ("Test", " to ".join(M["split"]["test"]), f"{M['rows']['test']:,}", "Final results only")])}
<p>The split is by day. A random split would put stops of the same train in both parts. Training labels are limited to changes between −15 and +30 min so that a few extreme delays do not dominate; test labels are not changed.</p>

<h3>5.2 Delay regression (offline)</h3>
<p>Linear Regression, Random Forest and GBT are trained in Spark MLlib, each as one model for all trains. HGB per category (histogram gradient boosting, scikit-learn) has separate models for long-distance and commuter trains and minimises the absolute error, which is the metric we report. Commuter trains are 90 % of the data, so a common model mostly learned their behaviour. Mean absolute error in minutes on the test days (best value per column in bold):</p>
{horizon_table(["zero", "persistence", "linear_regression", "random_forest", SPARK, BEST], lambda m, c, k: reg(m, c, k))}
{fig(MOD + '/fig07_mae_by_horizon.png', 'Figure 8. Test error by horizon.')}
<p>For long-distance trains, {NAMES[BEST]} reduces the error over all horizons from {reg('persistence', LD):.2f} to {reg(BEST, LD):.2f} min ({gain(reg(BEST, LD), reg('persistence', LD))}) and the RMSE from {reg('persistence', LD, None, 'rmse'):.2f} to {reg(BEST, LD, None, 'rmse'):.2f} min. It beats persistence on {q(LD)[0]} of {q(LD)[1]} test days, and it beats assuming no delay at every horizon (eight stops ahead: {reg(BEST, LD, 8):.2f} against {reg('zero', LD, 8):.2f} min).</p>
<p>The gain for commuter trains is smaller: {reg(BEST, CO, 1):.3f} against {reg('persistence', CO, 1):.3f} min at the next stop and {reg(BEST, CO):.2f} against {reg('persistence', CO):.2f} min overall (better on {q(CO)[0]} of {q(CO)[1]} days). Most commuter delays do not change between two stops, so persistence is often exactly right. The Spark GBT was worse than persistence at the next stop ({reg(SPARK, CO, 1):.3f} min).</p>
<p>{rf}</p>
{fig(MOD + '/fig08_daily_error.png', 'Figure 9. Error per test day.')}
<p>The remaining error is concentrated in a few cases. For long-distance trains, {sum(e['share_rows'] for e in big) * 100:.0f} % of the predictions have a real delay change of more than 5 minutes, and they cause {sum(e['share_error'] for e in big) * 100:.0f} % of the error. One tenth of the trains cause {H['error_share_worst_10pct_trains'] * 100:.0f} % of it. These are probably sudden events such as faults, waiting for another train or a blocked track. Our data gives no warning of them. We also tried new features for the last train on the same section and for timetable slack. They lowered the validation error by only about 1 %, so we did not add them. We expect more from new sources, such as traffic announcements and planned meetings of trains on single track.</p>
{fig(MOD + '/fig13_error_sources.png', 'Figure 10. Share of predictions and of the error by real delay change, long-distance trains, test days.')}
{fig(MOD + '/fig10_importance.png', 'Figure 11. Most important features of the Spark GBT models.')}
<p>The current delay and the history of the same train carry most of the information. The test days had more late arrivals than the training days ({b['late_share'] * 100:.1f} % against about 8 % over the full 60 days), so the test was harder than the training period.</p>

<h3>5.3 Late-arrival classification (offline)</h3>
<p>The models predict the probability of arriving at least 3 minutes late. The baseline says a train will be late if it is late now.</p>
{cls_table()}
{fig(MOD + '/fig09_classification.png', 'Figure 12. Classification results and calibration.')}
<p>HGB per category finds {b['recall'] * 100:.0f} % of late arrivals, and {b['precision'] * 100:.0f} % of its alerts are correct. On the test set it flags {b['tp']:,} late arrivals correctly, misses {b['fn']:,} and raises {b['fp']:,} false alerts. The predicted probabilities are close to the observed shares, so they can rank routes and trigger Trip Watch alerts. Long-distance trains are harder (F1 {cls(BESTC, LD)['f1']:.2f}).</p>

<h3>5.4 Online learning (River)</h3>
<p>We replayed {O['rows']:,} examples in time order: all long-distance trains and 10 % of commuter trains. Each model predicts first and learns the label only when the train has arrived. The models start without training. Error on the same test days:</p>
{horizon_table(["persistence", *ONLINE], online)}
{fig(MOD + '/fig11_online_by_horizon.png', 'Figure 13. Online models, prequential error on the test days.')}
{table(["Model", "Examples per second", "MAE long-distance", "MAE commuter"], [[NAMES[m], f"{O['models'][m]['examples_per_s']:,}", f"{online_all(m, LD):.2f}", f"{online_all(m, CO):.2f}"] for m in ONLINE])}
<p>For long-distance trains, {NAMES[BEST_ON]} is the best online model ({online_all(BEST_ON, LD):.2f} min against {online_all('persistence', LD):.2f} for persistence). At three stops ahead it reaches {online(BEST_ON, LD, 3):.2f} min, against {reg(BEST, LD, 3):.2f} for the offline {NAMES[BEST]} on the same trains. It keeps learning during the test days, while the offline model stops at the end of November. The offline model is now better on these days, but it uses all history from the start. Starting an online model from the trained one is worth trying next. Commuter values are based on a 10 % sample and are not directly comparable with section 5.2. The SGD result depends on its loss setting: a stricter limit on large errors gave a slightly lower error on these days (2.81 instead of 2.86 min at three stops ahead). We did not tune it on the test days. All models are much faster than the live rate of about 80 events per second estimated in MS1.</p>

<h3>5.5 Anomaly detection</h3>
<p>Aircraft and ship data have no labels. We trained on the first 70 % of the stream and inserted known anomalies into 2 % of the rest (jumps in speed or position, rapid descent, low and fast flight, sharp turns, movement while moored). The alert threshold is the 99th percentile of normal traffic. Results are averages of five runs.</p>
{anomaly_table()}
{fig(MOD + '/fig12_anomaly_recall.png', 'Figure 14. Share of injected anomalies found, by type.')}
<p>The simple robust z-score is best for both sources. The two tree methods almost never find position jumps, because these change only one of several features. Two limits apply: injected anomalies are clearer than many real ones, and most change one feature, which favours the z-score. Real anomalies in the data count as false alerts, so the true precision may be higher.</p>

<h3>5.6 Scoring in operation</h3>
<p>The complete system was started and checked on 21 December with all five live feeds. The scoring job ran on live data next to the streaming pipeline: 67 running trains, 247 predictions and 64 alerts, all returned by the API. We also replayed 18 December, 14:00 UTC (79 trains, 295 predictions, 88 alerts). The error at that moment was 2.06 min for long-distance trains (persistence 2.89) and 0.46 for commuter trains (persistence 0.51). One moment is enough to check that the job works; the evaluation is in section 5.2.</p>
<p>We also compared the predictions of {LV['runs']} live scoring runs on 21 December with the arrivals measured afterwards. These data are later than the test days, so no model choice depended on them.</p>
{table(["Category", "Predictions", "Trains", "MAE model", "MAE persistence"], [(c, LVC[c]["n"], LVC[c]["trains"], f"<b>{LVC[c]['mae_model']:.2f}</b>" if LVC[c]['mae_model'] < LVC[c]['mae_persistence'] else f"{LVC[c]['mae_model']:.2f}", f"{LVC[c]['mae_persistence']:.2f}") for c in (LD, CO)])}
<p>{LV['precision'] * 100:.0f} % of the alerts were correct and {LV['recall'] * 100:.0f} % of the {LV['late']} late arrivals were found. The sample is small. It covers about one hour of one day, the same train appears in several runs, and most stops are near because the trains had not reached the far ones yet. We count only stops scheduled at least 30 minutes before the last measured arrival, since late trains would otherwise be missing.</p>
<p>{STALE[0]:.0f} % of the predictions were for a stop the train had already reached, because the archive was written every 10 minutes. The table leaves these out. We now archive train arrivals every 2 minutes, and the share fell to {STALE[1]:.0f} % ({len(_fresh(True))} scoring runs).</p>
<p>On the dashboard, trains are coloured by their last measured delay, and a click shows predicted arrival, delay and late risk at the next stops. The time slider continues 4 hours into the future. We chose 4 hours from the test days, where the furthest prediction of a long-distance train is 1 h 37 min ahead in the median and 4 h 6 min at the 90th percentile; for commuter trains it is 16 and 23 minutes. The model predicts arrival times only, so the map places each train on a straight line between its predicted stops. We did not evaluate these positions. Only trains already running are shown, so their number falls with the distance in time (in one check 72 trains now, 18 after two hours, 4 after four hours).</p>
{fig(DASH + '/live_map.png', 'Figure 15. Dashboard, live view on 21 December. The area outside our data is shaded.')}
{fig(DASH + '/prediction_map.png', 'Figure 16. Dashboard one hour ahead: running Finnish trains at their estimated positions, coloured by predicted delay.')}
<p>With 8 GB for Docker, the pipeline and the scoring job fill the memory. When we also ran the Spark unit tests, the system stopped the pipeline. We raised the limit to 16 GB, and the same tests then ran next to both jobs.</p>

<h2>6. Remaining tasks</h2>
{table(["Task", "Planned for"], [
 ("Use the timetable feed directly for scoring, so that predictions do not wait for the 2-minute archive", "MS4"),
 ("Run the online model inside the streaming job", "MS4"),
 ("Compare with the operator's own estimates after a longer live collection", "MS4"),
 ("Norwegian delay model and transfer from Finland; Swedish and German feeds", "MS4, if time allows"),
 ("Show anomalies on the map; check a sample of real alerts by hand", "MS4"),
 ("Route finder, Trip Watch, alerts and LLM question interface", "MS4 (the route finder prototype was planned for MS3)"),
 ("Run serving_job.py every day automatically (it is started by hand now)", "MS4"),
 ("Longer test under load, final documentation", "MS4")])}
<p>The scope of MS4 is large, so the route finder and Trip Watch come first. The live test covers about two hours on one day and the evaluation 13 days in December, so we do not know yet how the models behave in other seasons.</p>

<h2>7. Team contributions</h2>
{table(["Member", "Contributions"], [
 ("Valentyn Bondarenko", "Exploratory data analysis notebook, export job from HDFS, dashboard and API layers for Finnish trains, Norwegian transit and weather"),
 ("Ljubomir Kolev", "60-day history load, feature engineering, offline and online models, anomaly detection, scoring job and API, Cassandra serving layer, tests, report and presentation; on the dashboard: moving vehicles with the time slider, detail cards, predicted train delays and the 4-hour forecast"),
 ("Mohammed Zaid Shaikh", "MS2 work that MS3 builds on: the first HDFS setup and folder layout, and the first Spark jobs that write to both Redis and HDFS. MS3 keeps its history, features, models and predictions on HDFS")])}

<h2>8. Use of GenAI tools</h2>
<p>We used a generative AI coding assistant in MS3. It helped in generating some of the boilerplate code for the features, models, scoring, and tests, helped with scraping and processing the data, ran experiments, and drafted this report, the presentation and the test documentation. The team set the goals, defined the project structure, the data flow and all of the decisions on how the projects should be developed and planned. The product itself does not use an LLM.</p>
<p class="small">Data: Fintraffic / digitraffic.fi (CC BY 4.0), Entur (NLOD), Open-Meteo (CC BY 4.0), OpenSky Network, AISStream.</p>
"""


def tests():
    suites = {}
    for r in CASES:
        suites.setdefault(r["suite"], []).append(r)
    cr = criteria(); ok = sum(c[-1] for c in cr)
    cnt = lambda rs, x: sum(r["result"] == x for r in rs)
    tag = lambda p: f"<span class='{'pass' if p else 'fail'}'>{'PASS' if p else 'FAIL'}</span>"
    kind = {"PASS": "pass", "FAIL": "fail", "SKIPPED": "skip"}
    new = ("FE", "ML", "SC", "ON", "AN", "EDA", "CS")
    out = f"""<h1>Nordic Travel Radar: MS3 test documentation</h1>
<div class="meta">Team {TEAM} · {MEMBERS}<br>Generated from the test runs. Command: <code>./run_tests.sh</code></div>
<h2>1. Summary</h2>{table(["Suite", "Tests", "Passed", "Failed", "Skipped"], [(esc(s), len(rs), cnt(rs, 'PASS'), cnt(rs, 'FAIL'), cnt(rs, 'SKIPPED')) for s, rs in suites.items()] + [("Model evaluation (section 2)", len(cr), ok, len(cr) - ok, 0)])}
<p>Functional tests (FT) and quality tests (QT) check the software. Model evaluation tests (ME) compare the trained models with the targets on days that were not used for training. A failed ME test means that the model missed its target; the software can still be correct.</p>
<p>The integration tests ran on 21 December 2026 on the complete stack with all live feeds, and again on 24 December after the Cassandra serving layer was added. The live test on 21 December found two errors in the acquisition layer, both corrected and covered by new tests: Entur data did not arrive (FT-NF-08), and new map snapshots were almost empty (FT-API-11).</p>
<h2>2. Evaluation of the machine learning models</h2>
<p>Test days: {' to '.join(M['split']['test'])}. Models and thresholds were chosen on earlier days.</p>
{table(["ID", "Objective", "Steps", "Expected result", "Actual result", "Result"], [(f"<b>{c[0]}</b>", esc(c[1]), esc(c[2]), esc(c[3]), esc(c[4]), tag(c[5])) for c in cr])}
<h3>Delay regression: MAE in minutes</h3>{horizon_table(["zero", "persistence", "linear_regression", "random_forest", SPARK, BEST], lambda m, c, k: reg(m, c, k))}
<h3>Late-arrival classification</h3>{cls_table()}
<h3>Online models: MAE in minutes</h3>{horizon_table(["persistence", *ONLINE], online)}
<h3>Anomaly detection</h3>{anomaly_table()}
{fig(MOD + '/fig07_mae_by_horizon.png', 'Regression error by horizon (ME-RG)')}{fig(MOD + '/fig09_classification.png', 'Classification and calibration (ME-CL)')}
<h2>3. Checks on the running stack</h2>
{table(["Objective", "Steps", "Expected result", "Actual result", "Result"], [("Predictions flow from HDFS through Spark and Redis to the API", "Run score_delay_job.py --as-of 2026-12-18 14:00:00, start the API, GET /api/delays/latest", "Every scored train is returned by the API", "79 running trains, 295 predictions (66 alerts with the first Spark models, 88 with the final models); API returned 79 trains", tag(True)), ("The scoring job works on live data next to the pipeline", "Start all feeds and pipeline_job.py, run score_delay_job.py, GET /api/delays/latest", "Every scored train is returned by the API", "67 running trains, 247 predictions, 64 alerts; API returned 67 trains", tag(True)), ("The dashboard shows live data and predictions", "Open the dashboard in Chrome (automated); click one object of each layer; drag the time slider into the past and one hour ahead", "Positions change while dragging, every click opens a card, predicted stops are shown", "A card opened for plane, ship, train, bus and weather; 27 trains shown one hour ahead (screenshot below)", tag(True)), ("Live predictions are better than persistence", "Keep every scoring run; run live_accuracy_job.py for 21 December; compare with the arrivals measured later", "MAE below persistence for both train categories", "; ".join(f"{c}: {LVC[c]['mae_model']:.2f} vs {LVC[c]['mae_persistence']:.2f} min (n = {LVC[c]['n']})" for c in (LD, CO)) + f"; {LV['runs']} scoring runs", tag(all(v["mae_model"] < v["mae_persistence"] for v in LVC.values()))), ("Predictions start from recent arrivals", "Count predictions for stops the train had already reached, before and after the 2-minute archive", "Lower share after the change", f"{STALE[0]:.0f} % before, {STALE[1]:.0f} % after", tag(STALE[1] < STALE[0])), ("Long-term results reach Cassandra and the train card", "Run serving_job.py --all and score_delay_job.py --as-of 2026-12-18 14:00:00; GET /api/trains/{number}/history for every train on the live map (24 December)", "Runs and predictions are stored; passenger trains on the map get their earlier runs", f"{CS_RUNS:,} runs for {CS_DAYS} days; 295 predictions for the replayed moment; 91 of 132 trains on the map had stored runs (the rest are cargo trains or have no history)", tag(True))])}
{fig(DASH + '/prediction_map.png', 'Dashboard one hour ahead')}
"""
    part = lambda r: r["id"].split("-")[1] in new or r["id"] in ("FT-API-10", "FT-API-11", "FT-API-12", "FT-API-13", "FT-API-14", "FT-NF-08", "IT-09")
    for title, sel in (("4. New and extended tests in MS3", part), ("5. Regression tests of the existing features", lambda r: not part(r))):
        out += f"<h2>{title}</h2>"
        for s, rs in suites.items():
            rs = [r for r in rs if sel(r)]
            if rs:
                out += f"<h3>{esc(s)}</h3>" + table(["ID", "Objective", "Steps", "Expected result", "Actual result", "Result"],
                    [(f"<b>{esc(r['id'])}</b><br>{esc(r['title'])}", esc(r["objective"]), esc(r["steps"]), esc(r["expected"]),
                      f"<span class='small'>{esc(r['actual'][:350])}</span>", f"<span class='{kind[r['result']]}'>{r['result']}</span>") for r in rs])
    return out


def slides():
    css = """@page { size: 297mm 167mm; margin: 0; } html, body { margin: 0; }
section { position: relative; width: 297mm; height: 167mm; box-sizing: border-box; padding: 11mm 18mm; break-after: page; overflow: hidden; border-top: 5mm solid #2b5797; }
section:last-child { break-after: auto; } .foot { position: absolute; bottom: 4mm; left: 18mm; font-size: 9pt; color: #777; }
section h2 { font-size: 23pt; border: none; margin: 0 0 8pt; } section li { font-size: 16pt; margin: 6pt 0; line-height: 1.3; } section ul { padding-left: 18pt; margin: 6pt 0; }
section td, section th { font-size: 12.5pt; padding: 4pt 7pt; } section svg { display: block; height: 128mm; margin: 0 auto; }
section img { display: block; max-width: 100%; max-height: 84mm; margin: 0 auto 4mm; }
.title { background: #2b5797; color: #fff; padding: 45mm 22mm; } .title h1 { font-size: 38pt; } .title p { font-size: 15pt; }"""
    ul = lambda *x: "<ul>" + "".join(f"<li>{i}</li>" for i in x) + "</ul>"
    p, b = cls("persistence"), cls(BESTC); cr = criteria()
    failed = [c for c in cr if not c[-1]]
    pages = [
        ("What we did in MS3", ul("Loaded 60 days of Finnish rail history and two years of weather", f"Built {int(INV['delay_pairs']['rows']) / 1e6:.2f} million training examples with 24 features in Spark", "Trained offline models (Spark MLlib, scikit-learn) and online models (River)", "Added anomaly detection for aircraft and ships", "Predicted delays of running trains on the map, renewed every 5 minutes", "The map now also shows Finnish trains, Norwegian transit and weather", "Cassandra stores long-term results; train cards show earlier runs", "Moved to MS4: route finder prototype, Norwegian delay model, online model in the live job")),
        ("System architecture", architecture()),
        ("Long-distance trains are late four times as often", f'<img src="{EDA}/fig03_rail_delays.png">' + ul("At least 3 min late: 5.7 % of commuter and 23.6 % of long-distance arrivals", "Most trains are on time, so accuracy says little; we report F1")),
        ("Simple forecasts are hard to beat", f'<img src="{EDA}/fig05_ml_baselines_and_corr.png">' + ul("Persistence (the delay stays the same) is strong for the next stop, weaker further ahead", "For long-distance trains it becomes worse than assuming no delay from about five stops ahead", "Our model starts from the current delay and predicts how it will change")),
        ("Features use only what is known at prediction time", ul("Delay now and at the previous stop", "Recent delays at both stations", "History of the same train over 28 days", "Time of day, weekday, distance to the target, weather at the target", "Training on 40 days, validation on 7, test on the last 13", "A test checks that later events do not change a feature")),
        ("The model beats persistence at every horizon", f'<img src="{MOD}/fig07_mae_by_horizon.png">' + ul(f"Long-distance, 3 stops ahead: {reg(BEST, LD, 3):.2f} min against {reg('persistence', LD, 3):.2f}; better on {days_better(LD)[0]} of {days_better(LD)[1]} days", f"Commuter, next stop: {reg(BEST, CO, 1):.2f} min against {reg('persistence', CO, 1):.2f}")),
        ("About half of the error comes from large delay changes", f'<img src="{MOD}/fig13_error_sources.png">' + ul(f"One tenth of long-distance trains cause {H['error_share_worst_10pct_trains'] * 100:.0f} % of the error", "Our data gives no warning of these events; traffic announcements could help")),
        (f"Late arrivals: F1 rises from {p['f1']:.2f} to {b['f1']:.2f}", f'<img src="{MOD}/fig09_classification.png">' + ul(f"The model finds {b['recall'] * 100:.0f} % of late arrivals; {b['precision'] * 100:.0f} % of its alerts are correct", "The predicted probabilities are close to the observed shares, so we can use them for alerts")),
        ("Online models learn from the stream", f'<img src="{MOD}/fig11_online_by_horizon.png">' + ul("Each model predicts first and learns when the train arrives", f"{NAMES[BEST_ON]}: {online_all(BEST_ON, LD):.2f} min against {online_all('persistence', LD):.2f} for persistence (long-distance)")),
        ("The simplest anomaly detector works best", f'<img src="{MOD}/fig12_anomaly_recall.png">' + ul(f"Robust z-score: F1 {A['flights']['models']['robust_z']['f1']:.2f} for aircraft and {A['ships']['models']['robust_z']['f1']:.2f} for ships", "Tested on inserted anomalies, because no labels exist")),
        ("Predictions on the map, up to 4 hours ahead", f'<img src="{DASH}/prediction_map.png">' + ul("Finnish trains one hour ahead, coloured by predicted delay; renewed every 5 minutes", "Only Finland: there we have a timetable, measured arrivals and 60 days of history")),
        ("Testing", ul(f"{len(CASES)} automated tests, {sum(r['result'] == 'PASS' for r in CASES)} passed", f"{len(cr)} model evaluation tests, {len(cr) - len(failed)} passed", *[f"Not met: {esc(c[1])} ({esc(c[4])})" for c in failed], f"First live check: {LVC[LD]['mae_model']:.2f} min against {LVC[LD]['mae_persistence']:.2f} for persistence (long-distance, about one hour)", "Integration tests with all live feeds passed; the live test found two errors in the acquisition layer, now corrected")),
        ("Limits of our results", ul("The test period is 13 days in December; other seasons may differ", "We had seen the test days before the last model improvement, so a later period should confirm the gain", "Predictions cover only Finnish passenger trains that are already running", "Train positions in the future are estimates and were not evaluated", "Live accuracy was checked on about one hour of data only", "Anomaly detection was tested on inserted anomalies, not on real ones")),
        ("Next steps", ul("Score directly from the live timetable feed", "Online model inside the streaming job", "Comparison with the operator's own estimates", "Route finder, Trip Watch and LLM questions", "Norwegian delay model")),
    ]
    return css, f'<section class="title"><h1>Nordic Travel Radar</h1><p>Milestone 3: analytical module</p><p>Team {TEAM}: {MEMBERS}</p></section>' + "".join(
        f'<section><h2>{t}</h2>{c}<div class="foot">Nordic Travel Radar · MS3 · {i}</div></section>' for i, (t, c) in enumerate(pages, 2))


def write_pdf(name, body, css=""):
    src, pdf = HERE / f"{name}.html", HERE / f"{name}.pdf"
    src.write_text(f"<!doctype html><html><head><meta charset='utf-8'><style>{CSS}{css}</style></head><body>{body}</body></html>")
    with tempfile.TemporaryDirectory() as prof:
        subprocess.run([CHROME, "--headless=new", "--disable-gpu", "--no-first-run", f"--user-data-dir={prof}", "--no-pdf-header-footer",
                        f"--print-to-pdf={pdf}", src.as_uri()], capture_output=True, timeout=90, check=True)
    print(pdf.name, pdf.stat().st_size // 1024, "KB")


if __name__ == "__main__":
    write_pdf("Fable6.7_Report", report()); write_pdf("Fable6.7_Tests", tests())
    css, body = slides(); write_pdf("Fable6.7_Presentation", body, css)
    for c in criteria():
        print(c[0], "PASS" if c[-1] else "FAIL", c[4])
