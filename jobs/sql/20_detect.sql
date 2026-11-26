-- Job DETECT: fluss.fraud.transactions -> luật SQL -> fluss.fraud.candidates (bảng log).
-- Chạy: python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/20_detect.sql
-- Mọi luật nằm trong jobs/sql/rules/*.sql (mỗi file một câu INSERT) và chạy chung một statement set.
-- Thêm luật = thêm một file rồi thêm một dòng `--@include` bên dưới. Tham số: jobs/sql/params.env.

SET 'pipeline.name' = 'fraud-detect';
-- State của dedup giữ transaction_id đã thấy tối đa DEDUP_STATE_TTL; bản trùng đến muộn hơn thế không bị loại.
SET 'table.exec.state.ttl' = '${DEDUP_STATE_TTL}';

-- Bảng log không upsert; ingest nộp lại không savepoint ghi trùng mọi dòng (spike cdc-fluss-shape).
-- Keep-first theo thuộc tính thời gian (created_at, ASC) -> planner chọn Deduplicate(FirstRow, ROWTIME)
-- và giữ luồng append-only, nên MATCH_RECOGNIZE/cửa sổ vẫn nhận được đầu vào.
-- WORKAROUND(đọc lai Iceberg+log của bảng datalake cần credential S3 phía Flink, lỗi "Unable to load credentials
-- ... Failed to generate hybrid lake fluss splits"; bỏ khi Flink có credential S3 cho Lakekeeper/MinIO):
-- scan.startup.mode=earliest đọc log Fluss từ đầu thay vì mặc định (full). Chi tiết: docs/spikes/2026-11-27-detect-rules.md.
CREATE TEMPORARY VIEW tx_dedup AS
SELECT transaction_id, account_id, amount, merchant, country, created_at
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY created_at ASC) AS rn
    FROM fluss.fraud.transactions /*+ OPTIONS('scan.startup.mode' = 'earliest') */
)
WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN
--@include rules/small_then_large.sql
--@include rules/burst_count.sql
END;
