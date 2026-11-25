-- Job B — khung chạy MỘT rule (spec §8 cửa sổ, §9 dedupe).
-- API (control/api/rules.py) nạp khối session + logic của file này rồi nối SQL của rule
-- do control/fraud_control/rule_sql.py sinh vào cuối.
--
-- Session phải đã nạp 00_catalog.sql: catalog `fluss` (nguồn + hàng đợi candidate) và
-- `lake` (Iceberg). Nguồn `events_normalized` có WATERMARK trên ts_event (00_catalog.sql).
-- Sink ghi bằng tên đầy đủ nên không phụ thuộc catalog đang dùng ở câu lệnh của rule.
--
-- `table.exec.state.ttl` KHÔNG đặt được bằng câu SQL (executeSql từ chối SET — Task 6);
-- đặt trong FLINK_PROPERTIES của service sql-gateway (deploy/, Task 10), cùng chỗ với
-- `execution.runtime-mode` (Task 0 ruling).

-- >>> session begin
USE CATALOG fluss;
USE fraud;
-- >>> session end

-- >>> logic begin
-- Spec §9: một event_id chỉ được tính một lần trước khi vào cửa sổ HOP của rule.
CREATE TEMPORARY VIEW events AS
SELECT event_id, source_id, entity_id, entity_type, event_type, amount, ts_event, received_at
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts_event) AS rn
  FROM events_normalized
) AS deduped
WHERE rn = 1;
-- >>> logic end
