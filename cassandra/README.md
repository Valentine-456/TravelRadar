# Cassandra

Serving layer for the batch views. Hive needs seconds or minutes per query; Cassandra answers a
lookup by partition key in milliseconds, so the dashboard can read long-term results directly.
HDFS stays the master dataset: every table here can be rebuilt with `spark/jobs/serving_job.py --all`.

- Single node, `cassandra:4.1`, heap 768 MB (about 1.5 GB in total), CQL on `localhost:9042`
- `schema.cql` is applied by the one-shot `cassandra-init` service (idempotent)
- Spark writes through the Spark Cassandra connector (`spark/submit.sh` adds it); writes are upserts by primary key

| Table | Partition key | Clustering | Written by | Read by |
| --- | --- | --- | --- | --- |
| `train_runs` | `train_number` | `departure_date` DESC | `serving_job.py` | `/api/trains/{number}/history`, train card |
| `delay_predictions` | `day` | `scored_at` DESC, `train_id`, `horizon_k` | `score_delay_job.py`, every run | cqlsh, evaluation |
| `rail_delay_daily` | `train_category` | `dt` DESC | `serving_job.py` | cqlsh |

Each table is laid out for the query that reads it: a train's last runs, the predictions of one day,
the daily statistics of one category. Partitions stay small (one train has one row per day; one day
of predictions is about 288 runs of 300 rows).

```bash
docker compose exec cassandra cqlsh -e "SELECT * FROM travelradar.train_runs WHERE train_number = 1 LIMIT 5;"
docker compose exec cassandra cqlsh -e "SELECT count(*) FROM travelradar.delay_predictions WHERE day = '2026-12-21';"
```

`docker compose down -v` deletes the Cassandra volume; reload it with `serving_job.py --all`.
