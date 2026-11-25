-- Catalog của data plane. Chạy một lần trước mọi job; mọi câu đều IF NOT EXISTS.
-- Giá trị endpoint lấy theo docker compose của deploy/ (Task 10), cùng tên service.
-- Iceberg REST catalog ở đây CHƯA được xác minh trong spike (spike chỉ xác minh Fluss);
-- nếu Lakekeeper từ chối thì sửa ngay ở file này, không sửa trong job.

CREATE CATALOG IF NOT EXISTS fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
);

CREATE DATABASE IF NOT EXISTS fluss.fraud;

CREATE CATALOG IF NOT EXISTS lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://lakekeeper:8181/catalog',
  'warehouse' = 'fraud',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.path-style-access' = 'true'
);

CREATE DATABASE IF NOT EXISTS lake.bronze;
CREATE DATABASE IF NOT EXISTS lake.silver;
CREATE DATABASE IF NOT EXISTS lake.gold;
CREATE DATABASE IF NOT EXISTS lake.ops;

-- events_inbound (webhook) là bảng Postgres `events_inbound_staging` — xem
-- docs/spikes + ledger Task 5: Fluss 1.0 không có client Python nên chặng
-- webhook→Flink đi bằng postgres-cdc.
CREATE TABLE IF NOT EXISTS fluss.fraud.events_normalized (
  event_id STRING,
  source_id STRING,
  entity_id STRING,
  entity_type STRING,
  event_type STRING,
  amount DECIMAL(18, 2),
  ts_event TIMESTAMP_LTZ(3),
  received_at TIMESTAMP_LTZ(3),
  -- Event time cho cửa sổ HOP của Job B (spec §8). Fluss giữ khai báo này ở catalog
  -- dưới dạng `schema.watermark.*` — đã kiểm trong FlinkCatalogITCase của apache/fluss.
  WATERMARK FOR ts_event AS ts_event - INTERVAL '5' SECOND
);

-- Hàng đợi candidate cho tầng agent (Task 7 đọc). Cột theo R1 trong ledger.
CREATE TABLE IF NOT EXISTS fluss.fraud.detect_candidates (
  candidate_id STRING,
  hit_id STRING,
  rule_id STRING,
  rule_version INT,
  rule_name STRING,
  entity_type STRING,
  entity_id STRING,
  event_id STRING,
  severity STRING,
  route STRING,
  reasons STRING,
  evidence STRING,
  window_start TIMESTAMP_LTZ(3),
  window_end TIMESTAMP_LTZ(3)
);

CREATE TABLE IF NOT EXISTS fluss.fraud.ops_dead_letter (
  row_id STRING,
  event_id STRING,
  reason STRING,
  payload STRING,
  received_at TIMESTAMP_LTZ(3)
);

-- Iceberg: bronze append, silver upsert theo (entity_type, event_id).
-- v1 dùng một bảng silver.events có cột entity_type thay vì silver.<entity>_events:
-- Flink SQL không đổi được tên bảng theo dữ liệu, và mỗi Job A chỉ có một sink.
CREATE TABLE IF NOT EXISTS lake.bronze.events (
  event_id STRING,
  source_id STRING,
  entity_id STRING,
  entity_type STRING,
  event_type STRING,
  amount DECIMAL(18, 2),
  ts_event TIMESTAMP_LTZ(3),
  received_at TIMESTAMP_LTZ(3),
  ingested_at TIMESTAMP_LTZ(3)
) WITH (
  'format-version' = '3',
  'write.format.default' = 'parquet'
);

CREATE TABLE IF NOT EXISTS lake.silver.events (
  event_id STRING,
  entity_type STRING,
  source_id STRING,
  entity_id STRING,
  event_type STRING,
  amount DECIMAL(18, 2),
  ts_event TIMESTAMP_LTZ(3),
  received_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (entity_type, event_id) NOT ENFORCED
) WITH (
  'format-version' = '3',
  'write.format.default' = 'parquet',
  'write.upsert.enabled' = 'true'
);

CREATE TABLE IF NOT EXISTS lake.gold.rule_hits (
  hit_id STRING,
  rule_id STRING,
  rule_version INT,
  entity_id STRING,
  event_id STRING,
  severity STRING,
  mode STRING,
  route STRING,
  reasons STRING,
  evidence STRING,
  hit_at TIMESTAMP_LTZ(3)
) WITH (
  'format-version' = '3',
  'write.format.default' = 'parquet'
);

-- Verdict của Job C (jobs/agent). Cột khớp AgentJob.VERDICT_SCHEMA; bảng Postgres `alerts`
-- (JDBC, upsert theo verdict_id) là bản sao cho UI đọc.
CREATE TABLE IF NOT EXISTS lake.gold.verdicts (
  verdict_id STRING,
  candidate_id STRING,
  prompt_version STRING,
  rule_id STRING,
  rule_version INT,
  entity_id STRING,
  event_id STRING,
  severity STRING,
  decision STRING,
  reasons STRING,
  confidence DOUBLE
) WITH (
  'format-version' = '3',
  'write.format.default' = 'parquet'
);

