-- Bootstrap đã xác nhận trên Flink 2.3.0 + Fluss 1.0.0 (spike, 2026-11-26).
-- Chạy bằng sql-client.sh -f, hoặc gửi từng câu qua SQL Gateway REST.

CREATE CATALOG fluss WITH ('type'='fluss','bootstrap.servers'='coordinator-server:9123');

CREATE DATABASE IF NOT EXISTS fluss.fraud;

CREATE TABLE IF NOT EXISTS fluss.fraud.spike_log (
  id STRING,
  ts TIMESTAMP_LTZ(3)
);

-- Nguồn sinh dữ liệu test: datagen có sẵn trong image Flink, không cần jar thêm.
CREATE TEMPORARY TABLE IF NOT EXISTS gen (
  x INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '200000',
  'fields.x.kind' = 'sequence',
  'fields.x.start' = '1',
  'fields.x.end' = '200000'
);

-- Streaming insert: statement này trả job id trong results.data[0].fields[0].
-- INSERT INTO fluss.fraud.spike_log SELECT CAST(x AS STRING), CURRENT_TIMESTAMP FROM gen;
