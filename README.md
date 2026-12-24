# Nordic Travel Radar Dashboard

*Multimodal travel intelligence with streaming delay prediction*

```
 sources                 acquisition      buffer        processing (Spark)                 storage / serving
 ─────────────────────   ─────────────    ─────────     ──────────────────────────────     ─────────────────────────
 OpenSky (flights)  ─┐                                  speed layer:  hot_planes/ships ──▶ Redis ──▶ FastAPI ──▶ map
 AISStream (ships)   │                                  (10 s)
 Digitraffic MQTT    ├─▶ NiFi ──────────▶ Kafka ──────▶ archive:  raw_<source>      ──▶ HDFS raw/      ┐
   (trains, GPS)     │   (6 flows)        (6 topics,    (10 min)  cleaned_<table>   ──▶ HDFS cleaned/  ├─▶ Hive
 Entur (NO vehicles) │                     72 h)                                                         │  (SQL)
 Open-Meteo weather ─┘                                  batch layer: backfill_job ────▶ HDFS batch/    │
 Digitraffic / Open-Meteo archives ─────────────────────────────────  batch_views_job ─▶ HDFS views/  ┘
                                                                      serving_job ─────▶ Cassandra ──▶ FastAPI
```

Lambda architecture: Kafka feeds a speed layer (Redis, map) and an immutable master dataset on HDFS
(raw records). Batch jobs load history and recompute views from the master dataset with the same
parsers as the stream; `consistency_daily` shows that both give the same rows.

Two NoSQL stores serve the results. Redis (key-value, in memory) holds the last 24 h of map
snapshots for the speed layer. Cassandra (wide-column) is the serving layer for the batch views:
the run history of every train, every scoring run of the delay models and the daily delay
statistics. Both answer lookups by key in milliseconds, which Hive cannot; HDFS stays the master
dataset and every Cassandra table can be rebuilt from it.

| Folder | Content |
| --- | --- |
| [`nifi/`](nifi/README.md) | acquisition flows (JSON) and `deploy.py` |
| [`kafka/`](kafka/topics.txt) | topic list, created by `kafka-init` |
| [`spark/`](spark/README.md) | streaming pipeline, backfills, batch views, unit tests |
| [`hdfs/`](hdfs/README.md), [`hive/`](hive/README.md) | HDFS config and layout, Hive tables |
| [`cassandra/`](cassandra/README.md) | serving-layer tables (`schema.cql`) |
| [`ml/`](ml/README.md) | EDA notebook, online learning, anomaly detection, evaluation figures |
| [`backend/`](backend/README.md), [`frontend/`](frontend/README.md) | API and map |
| [`tests/`](tests/README.md) | NiFi flow checks, integration tests, test report |

## Setup

Requirements: Docker Desktop with 16 GB memory (Settings > Resources) and 15 GB free disk, [uv](https://docs.astral.sh/uv/),
Node.js, Python 3.9+.

### 1. Secrets

```bash
cp nifi/.env.example nifi/.env         # OpenSky client id/secret, AISStream API key
cp backend/.env.example backend/.env   # Mapbox token
```

Digitraffic, Entur and Open-Meteo need no key. Without `nifi/.env` the OpenSky and AIS flows stay
stopped; everything else works.

### 2. Infrastructure

```bash
docker compose up -d --build
```

Starts Kafka, NiFi, Redis, Cassandra, HDFS (namenode + datanode), Hive and Spark. One-shot services
create the Kafka topics (`kafka-init`), the HDFS folders (`hdfs-init`) and the Cassandra tables
(`cassandra-init`); Hive creates its tables on start.

| UI | URL |
| --- | --- |
| NiFi | https://localhost:8443/nifi (`admin` / `travelradar123`) |
| Spark master | http://localhost:8080 |
| HDFS namenode | http://localhost:9870 |
| HiveServer2 | http://localhost:10002 (JDBC `jdbc:hive2://localhost:10000/travelradar`) |

### 3. NiFi flows

```bash
python3 nifi/deploy.py            # import all flows, load keys from nifi/.env, start them
python3 nifi/deploy.py --status   # state of every flow
```

### 4. Spark

```bash
cd spark
./submit.sh -d pipeline_job.py                       # streaming pipeline (all sources), runs forever
./submit.sh backfill_job.py rail --days 60           # Finnish rail history
./submit.sh backfill_job.py weather --days 720       # hourly weather up to yesterday
./submit.sh batch_views_job.py --all                 # batch views (volume, quality, consistency, delays)
./submit.sh serving_job.py --all                     # batch views -> Cassandra (then daily, for yesterday and today)
```

Logs are in `spark/logs/`. To stop a background job, open http://localhost:8080 and click "(kill)" next to it.

Delay models (after both backfills; stop the pipeline first, training needs the worker's memory):

```bash
EXECUTOR_MEMORY=1800m CORES=4 ./submit.sh features_job.py        # -> HDFS features/delay_pairs
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1800m CORES=4 ./submit.sh train_delay_job.py   # -> HDFS models/, ml/data/models/metrics.json
./submit.sh eda_extract_job.py                                   # -> ml/data/delay_pairs.parquet
(cd ../ml && uv run train_delay_hgb.py)                          # models used for scoring, about 2 min -> ml/data/models/
docker compose exec -T namenode hdfs dfs -put -f - /travelradar/models/delay_hgb.joblib < ../ml/data/models/delay_hgb.joblib
EXECUTOR_MEMORY=700m CORES=1 ./submit.sh -d score_delay_job.py --every 300   # dashboard: score running trains every 5 min, next to the pipeline
EXECUTOR_MEMORY=700m CORES=1 ./submit.sh score_delay_job.py      # the same, once
./submit.sh score_delay_job.py --as-of 2026-12-18 14:00:00       # replay a past moment
EXECUTOR_MEMORY=512m CORES=1 ./submit.sh live_accuracy_job.py --start 2026-12-21 --end 2026-12-21   # live predictions against real arrivals
```

With the pipeline and the scoring job running, the stack uses about 10 GB, so Docker needs 16 GB.
Stop the scoring job before `./run_tests.sh --integration`: the Spark worker offers 2.3 GB, which is
enough for two applications, and the integration tests submit their own.

Predictions are served at `/api/delays/latest`; `/api/delays/forecast/<unix time>` estimates train positions in the
next hours (violet part of the time slider, 4 h). `/api/trains/<number>/history` returns the earlier runs of a
train from Cassandra; run `serving_job.py` once a day to keep them current.

### 5. Backend + frontend

```bash
cd backend
(cd ../frontend && npm ci && npm run build) && rm -rf static && cp -r ../frontend/dist static
uv sync
uv run fastapi run
```

Open http://localhost:8000. For frontend development: `uv run fastapi dev` in `backend/` and
`npm run dev` in `frontend/`.

### 6. Query the data

```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000/travelradar -n hive \
  -e "SELECT train_category, AVG(delay_min) FROM train_stop_events WHERE is_actual GROUP BY train_category;"
```

Cassandra:

```bash
docker compose exec cassandra cqlsh -e "SELECT departure_date, late_arrivals, arrivals, final_delay_min FROM travelradar.train_runs WHERE train_number = 1 LIMIT 7;"
```

## Tests

```bash
./run_tests.sh                 # Spark unit, ML, backend API, NiFi flow checks (no stack needed)
./run_tests.sh --integration   # + integration tests against the running stack
```

Every run writes `tests/reports/test_cases.md` / `.csv`: one row per test case with objective, steps,
expected and actual result. See [`tests/README.md`](tests/README.md).
