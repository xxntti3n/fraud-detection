# Spike — CDC → Fluss: bảng giao dịch là log hay PK (spec §8.1)

Ngày chạy: 2026-11-27 (giờ máy). Stack: `deploy/docker-compose.yml` (Flink 2.2.1, Fluss 1.0.0,
postgres-cdc 3.7.0-2.2). Mọi câu SQL chạy qua SQL Gateway `:18083` bằng `scripts/run_sql.py`.

## Kết luận

**Chốt (a): `fluss.fraud.transactions` là bảng log**, nguồn `postgres-cdc` chỉ phát insert.
`MATCH_RECOGNIZE` (nhỏ → lớn trong 1 phút) chạy được trên bảng này và trả 7 dòng với dữ liệu có cài mẫu gian lận.
Cùng câu `MATCH_RECOGNIZE` trên bảng PK bị planner từ chối. `accounts` vẫn là bảng PK (dimension).

**Rủi ro còn mở:** bảng log không có upsert, nên chạy lại job ingest mà không có savepoint làm snapshot CDC ghi lại
toàn bộ dòng cũ (đã đo: 80 → 159 dòng, vẫn 80 `transaction_id` khác nhau). Phải dedupe theo `transaction_id`
ở DETECT (Task 5) hoặc ở ingest; xem mục "Replay / trùng giao dịch". Vì vậy §8.1 chưa coi là xong hoàn toàn.

## Jar

Image Flink (`deploy/flink/Dockerfile`) đã có sẵn, không phải thêm gì:
`fluss-flink-2.2-1.0.0.jar`, `flink-sql-connector-postgres-cdc-3.7.0-2.2.jar` (kiểm bằng `ls /opt/flink/lib`).

## Publication (carry-over từ v1)

Trong DB còn `dbz_publication` (FOR ALL TABLES) và `shop_publication`. Doc CDC 3.7 (trang postgres-cdc) **không
liệt kê** option publication; tên lấy từ class `PostgresConnectorConfig` trong chính jar CDC 3.7.0-2.2
(chuỗi `publication.name`, `publication.autocreate.mode`, `skipped.operations`) và đi qua tiền tố `debezium.*`
(doc: "Pass-through Debezium's properties to Debezium Embedded Engine"). Đã dùng:

```
'debezium.publication.name' = 'shop_publication'
'debezium.publication.autocreate.mode' = 'disabled'
```

Log TaskManager xác nhận: `publication.name = shop_publication`, `publication.autocreate.mode = disabled`.
`dbz_publication` **không bị đụng** (vẫn còn; xoá cần người dùng xác nhận). Mỗi bảng CDC có slot riêng
(`fraud_accounts`, `fraud_transactions`) vì doc khuyên một slot/bảng để tránh lỗi "active for PID".

## (a) Bảng log + nguồn chỉ-insert

`jobs/sql/00_catalog.sql` + `jobs/sql/10_ingest.sql`. Option của nguồn `transactions`:

```
'debezium.skipped.operations' = 'u,d'
'scan.read-changelog-as-append-only.enabled' = 'true'
```

`debezium.skipped.operations` KHÔNG có trong doc CDC 3.7 nhưng có trong jar (`CommonConnectorConfig`) và hoạt động
(đo bên dưới). `scan.read-changelog-as-append-only.enabled` có trong doc.

Đo (job ingest `RUNNING`, một statement set cho cả hai bảng):

| Bước | Kết quả |
|------|---------|
| Snapshot ban đầu 50 giao dịch + 20 account | `COUNT(*)` bảng log = **50**, `accounts` = 20 |
| `MATCH_RECOGNIZE` trên 50 dòng (1 cặp gian lận) | **1 dòng**: acc-006, 852.81 → 7411673.69 |
| Sinh thêm 30 giao dịch (`--fraud-ratio 0.3 --seed 7`) | `COUNT(*)` = **80** |
| `MATCH_RECOGNIZE` trên 80 dòng | **7 dòng** |
| `UPDATE amount=1.00` + `DELETE` một dòng ở Postgres | Fluss vẫn **80**, không có dòng amount<2 → update/delete bị bỏ, không có lỗi |

Câu đếm: `SELECT COUNT(*) FROM fluss.fraud.transactions /*+ OPTIONS('scan.startup.mode'='earliest','scan.bounded.mode'='latest-offset') */`
(gateway in changelog của COUNT, giá trị cuối = số đếm). Câu `MATCH_RECOGNIZE`: `PARTITION BY account_id ORDER BY created_at`
(watermark `created_at - 5s`), `PATTERN (S L) WITHIN INTERVAL '1' MINUTE`, `S.amount < 1000`, `L.amount > 5000000`.

Hệ quả: update/delete trên `shop.transactions` bị bỏ qua có chủ ý (giao dịch là sự kiện bất biến). Dữ liệu đổi sau
khi đã vào Fluss sẽ không phản ánh.

## (b) Thử để so sánh — và các lỗi nguyên văn

Hai thử nghiệm phụ để chứng minh vì sao cần cả hai option ở (a):

1. Sink vào bảng log, nguồn chỉ có `skipped.operations=u,d` mà KHÔNG có `scan.read-changelog-as-append-only` (nguồn vẫn
   khai PK nên planner coi là changelog):

   ```
   TableException: Table sink 'fluss.fraud.tx_probe_log' doesn't support consuming update and delete changes
   which is produced by node TableSourceScan(table=[[default_catalog, default_database, pg_tx_probe2]], ...)
   ```

2. `MATCH_RECOGNIZE` đọc bảng PK Fluss (`fluss.fraud.tx_probe_pk`, PK `transaction_id`):

   ```
   TableException: Match Recognize doesn't support consuming update and delete changes which is produced by node
   TableSourceScan(table=[[fluss, fraud, tx_probe_pk, watermark=[-(created_at, 5000:INTERVAL SECOND)], ...
   ```

Tức (b) (bảng PK + đọc changelog) không dùng được với `MATCH_RECOGNIZE`; cửa sổ/OVER trên changelog không thử vì (a) đã đủ.
Hai bảng probe đã `DROP`.

## Replay / trùng giao dịch (đã đo 2026-11-27)

Câu hỏi của review: bảng log không có PK nên mất upsert idempotent; chạy lại ingest có ghi trùng không?

Cách đo: huỷ job ingest (`PATCH /jobs/<id>?mode=cancel`, trạng thái `CANCELED`), nộp lại `00_catalog.sql` + `10_ingest.sql`
(không savepoint). Slot replication còn nguyên giữa hai lần chạy (`fraud_accounts`, `fraud_transactions` ở trạng thái
`active=f` sau khi huỷ, `active=t` sau khi nộp lại; không tạo slot mới). Postgres có 79 giao dịch; Fluss đang có 80 dòng
(dòng bị DELETE ở Postgres khi thử trước đó vẫn nằm trong bảng log, do `skipped.operations=u,d`).

```
SELECT COUNT(*) AS n, COUNT(DISTINCT transaction_id) AS d FROM fluss.fraud.transactions /*+ OPTIONS(...earliest, latest-offset) */
-> n = 159, d = 80        (giá trị cuối của changelog COUNT; trước khi nộp lại bảng có n = 80)
```

Tức là **mỗi lần chạy lại không savepoint, CDC snapshot lại và ghi thêm toàn bộ dòng hiện có của Postgres vào bảng log: 80 → 159 dòng (+79), vẫn 80
`transaction_id` duy nhất.** Câu `MATCH_RECOGNIZE` nhỏ → lớn chạy trên bảng đã nhân đôi (159 dòng) vẫn trả **7 dòng, không phải 14**: mẫu `S L` đòi hai
dòng liền nhau, nên bản sao `S` đứng trước `L` gốc không tạo thêm khớp (kết quả này phụ thuộc thứ tự/ties của `created_at`,
không bảo đảm). Tuy vậy các luật khác (đếm/tổng theo cửa sổ, `COUNT` theo account) sẽ bị cộng đôi, và đầu vào
của Flink Agents sẽ có giao dịch trùng, nên dedupe vẫn bắt buộc. Bảng PK `accounts` thì idempotent (upsert theo `account_id`).

Hệ quả / yêu cầu: DETECT (Task 5) hoặc ingest phải dedupe theo `transaction_id`. Đề xuất, **chưa kiểm chứng đến khi Task 5 chạy**:
Flink keep-first dedup trước `MATCH_RECOGNIZE`
(`ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY proc_time) = 1`, cần cột `proc_time` thuộc tính thời gian xử lý).
Khôi phục từ savepoint/checkpoint thì không snapshot lại, nên rủi ro này chủ yếu ở lần nộp lại "sạch".

Dọn sau khi đo: huỷ job thứ hai, `DROP TABLE fluss.fraud.transactions`, tạo lại bằng `00_catalog.sql`, nộp lại ingest.
Kết quả: `n = 79, d = 79`, đúng một job ingest `RUNNING`. Không dùng `down -v`, không xoá volume.

## Chưa kiểm / giới hạn

- Cửa sổ TVF (TUMBLE/HOP) trên bảng log: chưa chạy (thuộc Task 5). Bảng log là append-only nên nhiều khả năng nhận được.
- Chưa thử bỏ khai `PRIMARY KEY` ở nguồn thay cho `scan.read-changelog-as-append-only` (không cần vì cách hiện tại chạy).
- Exactly-once của sink chưa đo (xem spike 2026-11-26).
- Bộ nhớ khi cả stack chạy: TM ~670MiB/1.75G, gateway ~410MiB/1G, JM ~490MiB/1.25G (đo lúc ingest chạy, không có litellm).
