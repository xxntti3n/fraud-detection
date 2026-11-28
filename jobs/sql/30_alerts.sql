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
-- Trùng: verdicts là bảng log, một verdict_id có thể xuất hiện nhiều lần (DETECT phát lại candidate -> AGENT chấm lại,
-- kết quả không tất định: 0.85 rồi 0.7). Sink có PRIMARY KEY (alert_id) nên JDBC ghi `INSERT ... ON CONFLICT (alert_id)
-- DO UPDATE`: mỗi id đúng một dòng. Dòng đến sau KHÔNG hạ bậc: trigger shop.alerts_keep_highest_status (03-alerts.sql)
-- giữ nguyên dòng cũ khi bậc mới thấp hơn (alert > review > dismiss), áp dụng khi bằng hoặc cao hơn.
-- Lý do: bỏ sót gian lận là lỗi đắt, alert sai thì người duyệt đóng rẻ. Cái giá: verdict được sửa đúng không tự gỡ alert.
-- Chi tiết: docs/spikes/2026-11-27-sink-alerts.md.

SET 'pipeline.name' = 'fraud-alerts';
-- WORKAROUND(connector JDBC 4.1.0-2.2 không hỗ trợ TIMESTAMP_LTZ: "UnsupportedOperationException: Unsupported type:TIMESTAMP_LTZ(3)",
-- đo ở Task 7; remove when một bản flink-connector-jdbc cho Flink 2.2 đọc/ghi được TIMESTAMP_LTZ, thử bằng cách đổi cột đích
-- về TIMESTAMP_LTZ(3) và bỏ CAST + SET bên dưới): ép decided_at sang TIMESTAMP(3) theo múi giờ phiên, ghim UTC để giá trị
-- không phụ thuộc máy.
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
