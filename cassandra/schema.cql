-- Serving layer for the batch views: answers lookups by key in milliseconds, which Hive cannot.
-- HDFS stays the master dataset; every table here can be rebuilt with spark/jobs/serving_job.py.
-- Applied by the one-shot `cassandra-init` service (idempotent).

CREATE KEYSPACE IF NOT EXISTS travelradar
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- One row per train and operating day, newest first. Dashboard: the last runs of a train number.
CREATE TABLE IF NOT EXISTS travelradar.train_runs (
  train_number int,
  departure_date date,
  train_category text,
  train_type text,
  commuter_line text,
  first_station text,
  last_station text,
  arrivals int,
  late_arrivals int,
  mean_delay_min double,
  max_delay_min int,
  final_delay_min int,
  PRIMARY KEY ((train_number), departure_date)
) WITH CLUSTERING ORDER BY (departure_date DESC);

-- Every scoring run of score_delay_job.py, partitioned by day (about 300 rows per run).
CREATE TABLE IF NOT EXISTS travelradar.delay_predictions (
  day date,
  scored_at timestamp,
  train_id text,
  horizon_k int,
  train_number int,
  train_category text,
  origin_station text,
  target_station text,
  target_scheduled_time timestamp,
  origin_delay_min int,
  predicted_delay_min double,
  late_probability double,
  late_alert boolean,
  PRIMARY KEY ((day), scored_at, train_id, horizon_k)
) WITH CLUSTERING ORDER BY (scored_at DESC, train_id ASC, horizon_k ASC);

-- The rail_delay_daily batch view, one partition per train category.
CREATE TABLE IF NOT EXISTS travelradar.rail_delay_daily (
  train_category text,
  dt date,
  arrivals bigint,
  mean_delay_min double,
  std_delay_min double,
  p50_delay_min int,
  p90_delay_min int,
  late_share double,
  min_delay_min int,
  max_delay_min int,
  PRIMARY KEY ((train_category), dt)
) WITH CLUSTERING ORDER BY (dt DESC);
