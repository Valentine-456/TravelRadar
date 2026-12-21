# TravelRadar ML & EDA

## Quickstart

```bash
# 1. Activate ml/data mount on Spark (one-time)
cd TravelRadar && mkdir -p ml/data && docker compose up -d spark-master spark-worker

# 2. Export HDFS tables to ml/data/
cd spark && ./submit.sh eda_extract_job.py

# 3. Install dependencies and open the notebook
cd ../ml && uv sync && uv run jupyter lab eda.ipynb
```

## Models

Export the tables first (step 2 above, after `features_job.py`), then:

```bash
uv run train_delay_hgb.py        # delay models per category, used by score_delay_job.py (upload: main README)
uv run python online_delay.py   # River models on the replayed stream, about 12 min (--only MODEL re-runs one)
uv run python anomaly.py        # aircraft and ship anomalies, evaluated on injected anomalies
uv run python plots.py          # reports/models/fig07-fig13 (needs metrics.json from train_delay_job.py)
uv run pytest                   # tests
```

Results are JSON files in `data/models/`. The offline Spark models are in `spark/jobs/train_delay_job.py`.
