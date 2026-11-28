-- Đích của Job SINK (Flink SQL JDBC upsert): mỗi verdict thành một alert/review/dismiss.
-- Idempotent: chạy tự động khi volume mới (docker-entrypoint-initdb.d) hoặc bằng `make db-init`.
--
-- Nằm trong schema `shop`, KHÔNG trong `public`: `public.alerts` là bảng còn sót từ v1 (khác cột, kiểu jsonb) và
-- `dbz_publication` (FOR ALL TABLES, cũng còn sót từ v1) sẽ phát mọi bảng mới. Bảng này KHÔNG được vào CDC để khỏi
-- chảy ngược vào ingest: `shop_publication` liệt kê tường minh `shop.accounts, shop.transactions` (02-source.sql) và
-- job ingest dùng đúng publication đó (`autocreate.mode=disabled`), nên không có `shop.alerts`.
--
-- alert_id = verdict_id = candidate_id (một candidate một alert; phát lại ghi đè, không nhân đôi dòng).
-- status: alert | review | dismiss (ánh xạ nằm ở jobs/sql/30_alerts.sql, ngưỡng ALERT_MIN_CONFIDENCE).
-- created_at = decided_at của dòng verdict đang thắng (không phải giờ chèn: phát lại không dịch thời điểm quyết định
-- theo giờ replay); default now() chỉ cho dòng chèn tay.
CREATE TABLE IF NOT EXISTS shop.alerts (
    alert_id   text PRIMARY KEY,
    account_id text NOT NULL,
    status     text NOT NULL CHECK (status IN ('alert', 'review', 'dismiss')),
    confidence double precision,
    reasons    text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_shop_alerts_status_created_at ON shop.alerts (status, created_at);
