-- Nguồn dữ liệu nghiệp vụ của flow v2 (Postgres → Flink CDC → Fluss).
-- Idempotent: chạy tự động khi volume mới (docker-entrypoint-initdb.d) hoặc
-- bằng `make db-init` khi volume pgdata đã tồn tại.
-- `wal_level=logical` do deploy/docker-compose.yml bật cho service postgres.

CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE IF NOT EXISTS shop.accounts (
    account_id text PRIMARY KEY,
    name       text NOT NULL,
    country    text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.transactions (
    transaction_id text PRIMARY KEY,
    account_id     text NOT NULL,
    amount         numeric(12,2) NOT NULL,
    merchant       text NOT NULL,
    country        text NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- Flink CDC cần giá trị "before" khi nhận UPDATE/DELETE. `accounts` bị generator upsert (ON CONFLICT DO UPDATE) nên phải
-- REPLICA IDENTITY FULL; mặc định (DEFAULT) job ingest lỗi `The "before" field of UPDATE/DELETE message is null`.
-- Idempotent. Chi tiết: docs/spikes/2026-11-27-tiering-iceberg.md.
ALTER TABLE shop.accounts REPLICA IDENTITY FULL;

-- Publication cho Flink CDC (postgres-cdc đọc bằng pgoutput). Task 3 trỏ nguồn
-- vào publication này qua `debezium.publication.name`, hoặc để Debezium tự tạo
-- publication riêng; tạo sẵn ở đây để schema là nguồn sự thật.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'shop_publication') THEN
        CREATE PUBLICATION shop_publication FOR TABLE shop.accounts, shop.transactions;
    END IF;
END
$$;
