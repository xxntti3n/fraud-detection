-- Job SINK: fluss.fraud.verdicts -> ngưỡng cố định -> Postgres shop.alerts (JDBC upsert theo alert_id).
-- Chạy: python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/30_alerts.sql
-- Ngưỡng: ALERT_MIN_CONFIDENCE (jobs/sql/params.env). Credential/URL: POSTGRES_* như 10_ingest.sql (không nằm trong file này).
--
-- Ánh xạ (quyết định do code, không do LLM):
--   fraud AND confidence >= ngưỡng            -> alert
--   legit AND confidence IS NOT NULL           -> dismiss
--   mọi trường hợp khác (fraud dưới ngưỡng, error = "chưa có kết luận", decision lạ/NULL, confidence NULL) -> review
-- Nhánh ELSE là review chứ không phải dismiss: dữ liệu bất thường phải tới người duyệt, không bị đóng im lặng.
--
-- Trùng: verdicts là bảng log, một verdict_id có thể xuất hiện nhiều lần (DETECT phát lại candidate -> AGENT chấm lại).
-- Sink có PRIMARY KEY (alert_id) nên JDBC ghi `INSERT ... ON CONFLICT (alert_id) DO UPDATE`: mỗi id đúng một dòng,
-- dòng verdict đến sau thắng (last-write-wins). Chi tiết và cái giá: docs/spikes/2026-11-27-sink-alerts.md.

SET 'pipeline.name' = 'fraud-alerts';
-- Connector JDBC 4.1.0-2.2 không hỗ trợ TIMESTAMP_LTZ ("UnsupportedOperationException: Unsupported type:TIMESTAMP_LTZ(3)",
-- đo ở Task 7): ép decided_at sang TIMESTAMP(3) theo múi giờ phiên. Ghim UTC để giá trị không phụ thuộc máy.
SET 'table.local-time-zone' = 'UTC';

CREATE TEMPORARY TABLE default_catalog.default_database.pg_alerts (
    alert_id   STRING,
    account_id STRING,
    status     STRING,
    confidence DOUBLE,
    reasons    STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (alert_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/${POSTGRES_DB}',
    'table-name' = 'shop.alerts',
    'username' = '${POSTGRES_USER}',
    'password' = '${POSTGRES_PASSWORD}'
);

-- WORKAROUND(đọc lai Iceberg+log của bảng datalake cần credential S3 phía Flink, lỗi "Unable to load credentials
-- ... Failed to generate hybrid lake fluss splits"; bỏ khi Flink có credential S3 cho Lakekeeper/MinIO):
-- scan.startup.mode=earliest đọc log Fluss từ đầu thay vì mặc định (full). Đọc lại từ đầu an toàn nhờ upsert.
INSERT INTO default_catalog.default_database.pg_alerts
SELECT
    verdict_id,
    account_id,
    CASE
        WHEN decision = 'fraud' AND confidence IS NOT NULL AND confidence >= CAST('${ALERT_MIN_CONFIDENCE}' AS DOUBLE) THEN 'alert'
        WHEN decision = 'legit' AND confidence IS NOT NULL THEN 'dismiss'
        ELSE 'review'
    END,
    confidence,
    reasons,
    CAST(decided_at AS TIMESTAMP(3))
FROM fluss.fraud.verdicts /*+ OPTIONS('scan.startup.mode' = 'earliest') */;
