-- =============================================================================
-- Catalogue Hive de l'architecture Lambda
-- =============================================================================
-- Exécuté une fois par le service `hive-init` de docker-compose (beeline).
-- Toutes les tables sont EXTERNES : Hive ne possède pas les fichiers, il les
-- décrit. Spark (streaming et batch) écrit dans les mêmes dossiers, Hive et
-- Zeppelin les interrogent en SQL. Le script est idempotent (IF NOT EXISTS).
--
--   lambda_raw      master dataset, Avro (échange et sérialisation)
--   lambda_batch    vues batch, Parquet (analytique) + curseur `watermark`
--   lambda_speed    journal des mises à jour temps réel (Parquet) + vue "dernière version"
--   lambda_serving  vues fusionnées, comparaison et historique de cohérence
-- =============================================================================

CREATE DATABASE IF NOT EXISTS lambda_raw;
CREATE DATABASE IF NOT EXISTS lambda_batch;
CREATE DATABASE IF NOT EXISTS lambda_speed;
CREATE DATABASE IF NOT EXISTS lambda_serving;

-- Curseur de fusion : une partition par jeu de données, déclarée explicitement
-- (pas de MSCK REPAIR nécessaire). Le batch y publie son `cutoff` à chaque recalcul.
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_batch.watermark (
  cutoff TIMESTAMP, run_at TIMESTAMP, raw_events BIGINT, minute_rows BIGINT)
PARTITIONED BY (dataset STRING)
STORED AS PARQUET
LOCATION '/data/views/batch/watermark';


-- ============================================================================
-- NYC TLC - courses de taxi  (topic Kafka : taxi_trips)
-- ============================================================================

-- 1) Master dataset : événements bruts, Avro. Le schéma vient du MÊME fichier .avsc
--    que celui utilisé par le producteur et par Spark (source de vérité unique).
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_raw.taxi_events
STORED AS AVRO
LOCATION '/data/lake/raw/taxi_events'
TBLPROPERTIES ('avro.schema.url' = 'file:///opt/schemas/trip_event.avsc');

-- 2) Vue batch (exacte, minutes complètes) et son cumul horaire, en Parquet.
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_batch.taxi_minute (
  window_start TIMESTAMP, window_end TIMESTAMP, pu_location_id INT,
  events BIGINT,
  revenue DOUBLE,
  distance DOUBLE,
  tips DOUBLE, passengers BIGINT)
STORED AS PARQUET
LOCATION '/data/views/batch/taxi_minute';

CREATE EXTERNAL TABLE IF NOT EXISTS lambda_batch.taxi_hourly (
  hour_start TIMESTAMP, pu_location_id INT,
  events BIGINT,
  revenue DOUBLE,
  distance DOUBLE,
  tips DOUBLE, passengers BIGINT)
STORED AS PARQUET
LOCATION '/data/views/batch/taxi_hourly';

ALTER TABLE lambda_batch.watermark ADD IF NOT EXISTS PARTITION (dataset = 'taxi')
LOCATION '/data/views/batch/watermark/dataset=taxi';

-- 3) Speed layer : journal append-only (une ligne par mise à jour d'une fenêtre),
--    puis vue qui ne garde que la DERNIÈRE version de chaque (fenêtre, pu_location_id).
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_speed.taxi_minute_log (
  window_start TIMESTAMP, window_end TIMESTAMP, pu_location_id INT,
  events BIGINT,
  revenue DOUBLE,
  distance DOUBLE,
  tips DOUBLE, passengers BIGINT,
  updated_at TIMESTAMP, micro_batch_id BIGINT)
STORED AS PARQUET
LOCATION '/data/views/speed/taxi_minute';

CREATE VIEW IF NOT EXISTS lambda_speed.taxi_minute AS
SELECT window_start, window_end, pu_location_id, events, revenue, distance, tips, passengers
FROM (
  SELECT l.*, ROW_NUMBER() OVER (PARTITION BY window_start, pu_location_id ORDER BY updated_at DESC) AS rn
  FROM lambda_speed.taxi_minute_log l
) latest
WHERE rn = 1;

-- 4) Serving layer, vue fusionnée : batch avant le cutoff, speed à partir du cutoff.
--    COALESCE : tant que le batch n'a pas tourné, tout vient de la speed layer.
CREATE VIEW IF NOT EXISTS lambda_serving.taxi_merged AS
SELECT 'batch' AS `source`, b.window_start, b.pu_location_id, b.events, b.revenue, b.distance, b.tips, b.passengers
FROM lambda_batch.taxi_minute b
UNION ALL
SELECT 'speed' AS `source`, s.window_start, s.pu_location_id, s.events, s.revenue, s.distance, s.tips, s.passengers
FROM lambda_speed.taxi_minute s
CROSS JOIN (
  SELECT COALESCE(MAX(cutoff), CAST('1970-01-01 00:00:00' AS TIMESTAMP)) AS cutoff
  FROM lambda_batch.watermark WHERE dataset = 'taxi'
) w
WHERE s.window_start >= w.cutoff;

-- 5) Comparaison : pour chaque fenêtre déjà couverte par le batch, ce que la
--    speed layer avait calculé (colonnes *_speed) face à la valeur exacte (*_batch).
CREATE VIEW IF NOT EXISTS lambda_serving.taxi_comparison AS
SELECT b.window_start, b.pu_location_id,
  b.events AS events_batch, COALESCE(s.events, 0) AS events_speed, b.events - COALESCE(s.events, 0) AS events_diff,
  b.revenue AS revenue_batch, COALESCE(s.revenue, 0) AS revenue_speed, b.revenue - COALESCE(s.revenue, 0) AS revenue_diff,
  b.distance AS distance_batch, COALESCE(s.distance, 0) AS distance_speed, b.distance - COALESCE(s.distance, 0) AS distance_diff,
  b.tips AS tips_batch, COALESCE(s.tips, 0) AS tips_speed, b.tips - COALESCE(s.tips, 0) AS tips_diff,
  b.passengers AS passengers_batch, COALESCE(s.passengers, 0) AS passengers_speed, b.passengers - COALESCE(s.passengers, 0) AS passengers_diff
FROM lambda_batch.taxi_minute b
LEFT JOIN lambda_speed.taxi_minute s ON b.window_start = s.window_start AND b.pu_location_id = s.pu_location_id;


-- ============================================================================
-- UCI Online Retail - lignes de facture  (topic Kafka : retail_events)
-- ============================================================================

-- 1) Master dataset : événements bruts, Avro. Le schéma vient du MÊME fichier .avsc
--    que celui utilisé par le producteur et par Spark (source de vérité unique).
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_raw.retail_events
STORED AS AVRO
LOCATION '/data/lake/raw/retail_events'
TBLPROPERTIES ('avro.schema.url' = 'file:///opt/schemas/retail_event.avsc');

-- 2) Vue batch (exacte, minutes complètes) et son cumul horaire, en Parquet.
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_batch.retail_minute (
  window_start TIMESTAMP, window_end TIMESTAMP, country STRING,
  events BIGINT,
  units BIGINT,
  revenue DOUBLE, cancelled_events BIGINT)
STORED AS PARQUET
LOCATION '/data/views/batch/retail_minute';

CREATE EXTERNAL TABLE IF NOT EXISTS lambda_batch.retail_hourly (
  hour_start TIMESTAMP, country STRING,
  events BIGINT,
  units BIGINT,
  revenue DOUBLE, cancelled_events BIGINT)
STORED AS PARQUET
LOCATION '/data/views/batch/retail_hourly';

ALTER TABLE lambda_batch.watermark ADD IF NOT EXISTS PARTITION (dataset = 'retail')
LOCATION '/data/views/batch/watermark/dataset=retail';

-- 3) Speed layer : journal append-only (une ligne par mise à jour d'une fenêtre),
--    puis vue qui ne garde que la DERNIÈRE version de chaque (fenêtre, country).
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_speed.retail_minute_log (
  window_start TIMESTAMP, window_end TIMESTAMP, country STRING,
  events BIGINT,
  units BIGINT,
  revenue DOUBLE, cancelled_events BIGINT,
  updated_at TIMESTAMP, micro_batch_id BIGINT)
STORED AS PARQUET
LOCATION '/data/views/speed/retail_minute';

CREATE VIEW IF NOT EXISTS lambda_speed.retail_minute AS
SELECT window_start, window_end, country, events, units, revenue, cancelled_events
FROM (
  SELECT l.*, ROW_NUMBER() OVER (PARTITION BY window_start, country ORDER BY updated_at DESC) AS rn
  FROM lambda_speed.retail_minute_log l
) latest
WHERE rn = 1;

-- 4) Serving layer, vue fusionnée : batch avant le cutoff, speed à partir du cutoff.
--    COALESCE : tant que le batch n'a pas tourné, tout vient de la speed layer.
CREATE VIEW IF NOT EXISTS lambda_serving.retail_merged AS
SELECT 'batch' AS `source`, b.window_start, b.country, b.events, b.units, b.revenue, b.cancelled_events
FROM lambda_batch.retail_minute b
UNION ALL
SELECT 'speed' AS `source`, s.window_start, s.country, s.events, s.units, s.revenue, s.cancelled_events
FROM lambda_speed.retail_minute s
CROSS JOIN (
  SELECT COALESCE(MAX(cutoff), CAST('1970-01-01 00:00:00' AS TIMESTAMP)) AS cutoff
  FROM lambda_batch.watermark WHERE dataset = 'retail'
) w
WHERE s.window_start >= w.cutoff;

-- 5) Comparaison : pour chaque fenêtre déjà couverte par le batch, ce que la
--    speed layer avait calculé (colonnes *_speed) face à la valeur exacte (*_batch).
CREATE VIEW IF NOT EXISTS lambda_serving.retail_comparison AS
SELECT b.window_start, b.country,
  b.events AS events_batch, COALESCE(s.events, 0) AS events_speed, b.events - COALESCE(s.events, 0) AS events_diff,
  b.units AS units_batch, COALESCE(s.units, 0) AS units_speed, b.units - COALESCE(s.units, 0) AS units_diff,
  b.revenue AS revenue_batch, COALESCE(s.revenue, 0) AS revenue_speed, b.revenue - COALESCE(s.revenue, 0) AS revenue_diff,
  b.cancelled_events AS cancelled_events_batch, COALESCE(s.cancelled_events, 0) AS cancelled_events_speed, b.cancelled_events - COALESCE(s.cancelled_events, 0) AS cancelled_events_diff
FROM lambda_batch.retail_minute b
LEFT JOIN lambda_speed.retail_minute s ON b.window_start = s.window_start AND b.country = s.country;


-- Historique de cohérence batch / speed, alimenté par la dernière tâche du DAG Airflow.
CREATE EXTERNAL TABLE IF NOT EXISTS lambda_serving.consistency_history (
  dataset STRING, run_at TIMESTAMP, cutoff TIMESTAMP,
  windows_compared BIGINT, windows_with_diff BIGINT,
  events_batch BIGINT, events_speed BIGINT, events_missing BIGINT, missing_pct DOUBLE,
  revenue_batch DOUBLE, revenue_speed DOUBLE)
STORED AS PARQUET
LOCATION '/data/views/serving/consistency';
