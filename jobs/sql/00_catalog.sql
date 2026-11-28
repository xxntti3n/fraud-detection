-- Catalog Fluss + database + bảng đích của CDC. Chạy cùng session với 10_ingest.sql
-- (scripts/run_sql.py nhận nhiều file, dùng một session).
CREATE CATALOG fluss WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'fluss-coordinator:9123'
);

CREATE DATABASE IF NOT EXISTS fluss.fraud;

-- Dimension: bảng PK, nguồn của lookup join ở Job DETECT.
CREATE TABLE IF NOT EXISTS fluss.fraud.accounts (
    account_id STRING,
    name       STRING,
    country    STRING,
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (account_id) NOT ENFORCED
);

-- Giao dịch: bảng log (không khai PRIMARY KEY) để MATCH_RECOGNIZE nhận đầu vào append-only.
CREATE TABLE IF NOT EXISTS fluss.fraud.transactions (
    transaction_id STRING,
    account_id     STRING,
    amount         DECIMAL(12, 2),
    merchant       STRING,
    country        STRING,
    created_at     TIMESTAMP_LTZ(3),
    WATERMARK FOR created_at AS created_at - INTERVAL '5' SECOND
) WITH (
    -- Tiering sang Iceberg do Fluss làm (code của mình không ghi Iceberg).
    -- freshness 30s là mục tiêu, không phải bảo đảm đã đo (quan sát 17-50s, docs/ops/runbook.md mục 5).
    -- Bảng đã tồn tại KHÔNG có datalake thì CREATE ... IF NOT EXISTS là no-op im lặng: chạy
    -- ALTER TABLE fluss.fraud.transactions SET ('table.datalake.enabled'='true','table.datalake.freshness'='30s')
    -- (đã kiểm trên bảng thử, xem docs/spikes/2026-11-27-tiering-iceberg.md).
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '30s'
);

-- Candidate: ca nghi ngờ do luật DETECT sinh ra. Bảng log (không khai PRIMARY KEY) vì Flink Agents
-- `fromTable` cần đầu vào insert-only. `candidate_id` = hash(rule, account_id, giao dịch kích hoạt),
-- nên cùng một trigger luôn ra cùng id; chặng sau (Task 6/7) upsert theo id là lớp chống trùng thứ hai.
-- `evidence` là JSON dạng chuỗi.
CREATE TABLE IF NOT EXISTS fluss.fraud.candidates (
    candidate_id STRING,
    rule         STRING,
    account_id   STRING,
    account_name STRING,
    evidence     STRING,
    detected_at  TIMESTAMP_LTZ(3)
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '30s'
);

-- Verdict: kết luận của job AGENT cho một candidate. Bảng log: `verdict_id` = `candidate_id`, nên một lần
-- DETECT restart (candidate phát lại) cho ra dòng verdict trùng id; Task 7 upsert theo id.
-- `decision` = fraud | legit | error (error khi LLM trả JSON hỏng, confidence = 0); `reasons` là mảng JSON dạng chuỗi.
CREATE TABLE IF NOT EXISTS fluss.fraud.verdicts (
    verdict_id STRING,
    account_id STRING,
    decision   STRING,
    confidence DOUBLE,
    reasons    STRING,
    model      STRING,
    decided_at TIMESTAMP_LTZ(3)
) WITH (
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '30s'
);
