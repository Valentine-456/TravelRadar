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
