-- Job INGEST: Postgres (shop.*) -> Flink CDC -> Fluss.
-- Biến ${...} do scripts/run_sql.py thay từ môi trường (nạp deploy/.env trước khi chạy).
--
-- Publication: đặt rõ `shop_publication` và tắt autocreate (`disabled`) để Debezium không
-- rơi về mặc định `dbz_publication` (publication FOR ALL TABLES còn sót từ v1).
-- Tên property lấy từ PostgresConnectorConfig trong jar flink-sql-connector-postgres-cdc-3.7.0-2.2
-- (`publication.name`, `publication.autocreate.mode`, `skipped.operations`), truyền qua tiền tố `debezium.`.

CREATE TEMPORARY TABLE default_catalog.default_database.pg_accounts (
    account_id STRING,
    name       STRING,
    country    STRING,
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (account_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = '${POSTGRES_USER}',
    'password' = '${POSTGRES_PASSWORD}',
    'database-name' = '${POSTGRES_DB}',
    'schema-name' = 'shop',
    'table-name' = 'accounts',
    'slot.name' = 'fraud_accounts',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'shop_publication',
    'debezium.publication.autocreate.mode' = 'disabled'
);

-- Giao dịch chỉ-chèn: bỏ update/delete ở Debezium, rồi đọc mọi thay đổi còn lại thành INSERT
-- để planner coi nguồn là append-only (sink log table không nhận update/delete).
CREATE TEMPORARY TABLE default_catalog.default_database.pg_transactions (
    transaction_id STRING,
    account_id     STRING,
    amount         DECIMAL(12, 2),
    merchant       STRING,
    country        STRING,
    created_at     TIMESTAMP_LTZ(3),
    PRIMARY KEY (transaction_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = '${POSTGRES_USER}',
    'password' = '${POSTGRES_PASSWORD}',
    'database-name' = '${POSTGRES_DB}',
    'schema-name' = 'shop',
    'table-name' = 'transactions',
    'slot.name' = 'fraud_transactions',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'shop_publication',
    'debezium.publication.autocreate.mode' = 'disabled',
    'debezium.skipped.operations' = 'u,d',
    'scan.read-changelog-as-append-only.enabled' = 'true'
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO fluss.fraud.accounts SELECT * FROM default_catalog.default_database.pg_accounts;
INSERT INTO fluss.fraud.transactions SELECT * FROM default_catalog.default_database.pg_transactions;
END;
