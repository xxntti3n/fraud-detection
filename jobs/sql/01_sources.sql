-- Nguồn của Job A. v1: webhook → Postgres `events_inbound_staging` → postgres-cdc.
-- Nguồn SQL bên ngoài (MySQL/PG) dùng cùng khung này, chỉ đổi connector + config:
--   'connector' = 'mysql-cdc' | 'postgres-cdc', hostname/port/username/password/
--   database-name, table-name (và 'schema-name' với Postgres).
-- Mật khẩu KHÔNG nằm trong repo: deploy/ thay placeholder từ biến môi trường
-- trước khi submit (xem docs/ops/runbook.md).

CREATE TEMPORARY TABLE inbound (
  id STRING,
  source_id STRING,
  event_id STRING,
  payload STRING,
  received_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres',
  'port' = '5432',
  'username' = 'fraud',
  'password' = '__POSTGRES_PASSWORD__',
  'database-name' = 'fraud',
  'schema-name' = 'public',
  'table-name' = 'events_inbound_staging',
  'slot.name' = 'job_a_inbound',
  'decoding.plugin.name' = 'pgoutput'
);
