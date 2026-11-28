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

-- Bảo vệ đơn điệu: một dòng verdict đến sau (DETECT phát lại candidate -> AGENT chấm lại, kết quả không tất định:
-- 0.85 rồi 0.7 trên cùng candidate, xem docs/spikes/2026-11-27-flink-agents-run.md) KHÔNG được hạ bậc alert đã có.
-- Bậc: alert (3) > review (2) > dismiss (1). UPDATE có bậc thấp hơn bậc hiện tại bị bỏ qua nguyên dòng (trả OLD: status,
-- confidence, reasons, created_at vẫn khớp nhau); bậc bằng hoặc cao hơn thì áp dụng. JDBC sink của Flink ghi
-- `INSERT ... ON CONFLICT (alert_id) DO UPDATE`, nên trigger BEFORE UPDATE chạy cho mỗi lần phát lại.
-- Lý do: bỏ sót gian lận là lỗi đắt; alert sai người duyệt đóng rẻ. Cái giá: verdict được sửa đúng (vd. fraud -> legit)
-- không tự gỡ alert; muốn gỡ phải tắt trigger rồi UPDATE tay (ALTER TABLE shop.alerts DISABLE TRIGGER trg_alerts_keep_highest_status);
-- chờ owner quyết (spec mục 10).
CREATE OR REPLACE FUNCTION shop.alerts_keep_highest_status() RETURNS trigger AS $$
DECLARE
    old_rank int := CASE OLD.status WHEN 'alert' THEN 3 WHEN 'review' THEN 2 ELSE 1 END;
    new_rank int := CASE NEW.status WHEN 'alert' THEN 3 WHEN 'review' THEN 2 ELSE 1 END;
BEGIN
    IF new_rank < old_rank THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_alerts_keep_highest_status ON shop.alerts;
CREATE TRIGGER trg_alerts_keep_highest_status
    BEFORE UPDATE ON shop.alerts
    FOR EACH ROW EXECUTE FUNCTION shop.alerts_keep_highest_status();
