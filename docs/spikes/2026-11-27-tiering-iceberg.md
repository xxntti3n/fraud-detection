# Spike — Fluss tiering sang Iceberg qua Lakekeeper + Silo (spec §8.3)

Ngày chạy: 2026-11-27 (giờ máy, UTC+7). Stack: `deploy/docker-compose.yml` (Flink 2.2.1, Fluss 1.0.0, Lakekeeper v0.15.1,
Silo = S3 tương thích MinIO, Trino 484). Code của mình KHÔNG ghi Iceberg; chỉ Fluss tiering (`table.datalake.enabled`) ghi.

## Kết luận

**Chạy được.** `fluss.fraud.transactions` (bảng log, `table.datalake.enabled=true`, `table.datalake.freshness=30s`) được job
tiering của Fluss ghi sang Iceberg `lake.fraud.transactions`; Trino đọc được qua Lakekeeper. Số đếm khớp ba nguồn:

| Nguồn | COUNT(*) | COUNT(DISTINCT transaction_id) |
|-------|----------|-------------------------------|
| Postgres `shop.transactions` | 171 | (PK) |
| Fluss `fraud.transactions` (sink ingest `write-records`; bảng tạo lại sạch, ingest một lần) | 171 | (không đếm riêng) |
| Iceberg `lake.fraud.transactions` qua Trino | 171 | 171 |

Bảng Fluss được tạo lại sạch và ingest nộp một lần sau khi sửa REPLICA IDENTITY (vòng sửa 1), nên không có bản sao do replay: 139 -> 146 -> 171, đều bằng Postgres. Các mốc trước (vòng đầu): 79/79/79, 109/109/109 và 139/139/139 (Fluss = changelog COUNT bounded cuối).
Các lỗi và cách sửa ở mục "Lỗi gặp" (7 mục, sửa bằng cấu hình/jar); mọi sửa đều là cấu hình/jar, không viết code ghi Iceberg,
không đổi phiên bản Flink/Fluss/Iceberg-flink-runtime.

## Phiên bản, Java, jar

- Java: container Fluss (`apache/fluss:1.0.0`) Temurin 17.0.20; container Flink 17.0.21. Iceberg cần JDK 11+ ở cả hai (doc Fluss 1.0).
- Fluss bundle Iceberg 1.10.1. Image Flink giữ `iceberg-flink-runtime-2.2-1.12.0` (có từ trước, cho catalog Iceberg phía Flink).
- Image Fluss mới `deploy/fluss/Dockerfile` (`fraud-fluss:1.0.0`), thêm vào `/opt/fluss/plugins/iceberg/`:
  `hadoop-apache-3.3.5-2.jar`, `iceberg-aws-1.10.1.jar`, `iceberg-aws-bundle-1.10.1.jar`.
- Image Flink (`deploy/flink/Dockerfile`) thêm vào `/opt/flink/lib`: `fluss-lake-iceberg-1.0.0.jar`, `iceberg-aws-1.10.1.jar`,
  `iceberg-aws-bundle-1.10.1.jar` (thay bản 1.12.0); và
  `/opt/flink/tiering/fluss-flink-tiering-1.0.0.jar` (jar job tiering, Main-Class `FlussLakeTieringEntrypoint`).
- Nguồn: doc Fluss 1.0 "Streaming Lakehouse" / "Deploying Streaming Lakehouse", "Iceberg", "Lakekeeper"
  (https://fluss.apache.org/docs/streaming-lakehouse/), kiểm theo tag v1.0.0.

## Cấu hình chốt

1. `jobs/sql/00_catalog.sql`: `transactions` tạo với `'table.datalake.enabled'='true'`, `'table.datalake.freshness'='30s'`.
   **Bẫy triển khai có sẵn:** `CREATE TABLE IF NOT EXISTS` trên bảng `transactions` đã tồn tại mà không bật datalake là no-op im lặng (không lỗi,
   không datalake; job tiering chạy nhưng không có gì để ghi). Cách sửa cho bảng cũ: `ALTER TABLE fluss.fraud.transactions SET ('table.datalake.enabled'='true','table.datalake.freshness'='30s')`
   (doc Fluss v1.0.0 `engine-flink/ddl.md`, mục Alter Table, có ví dụ `SET ('table.datalake.enabled' = 'true')`). **Đã kiểm (vòng sửa 1) trên bảng thử mới `fraud.alter_probe`**
   (không đụng dữ liệu thật): `ALTER ... SET` trả OK, bảng Iceberg `lake.fraud.alter_probe` xuất hiện trong Trino (`show tables`), `count(*)` = 0; đã DROP bảng thử ở Fluss và Iceberg.
   **Chưa kiểm** ALTER trên `transactions` đã có dữ liệu (dữ liệu có sẵn có được tier không). Cách đã chạy thật với bảng có sẵn: DROP bảng Fluss + DROP bảng Iceberg qua Trino rồi tạo lại (cần huỷ ingest trước, nộp lại sau).
2. Coordinator và tablet (`FLUSS_PROPERTIES`): `datalake.format: iceberg`, `datalake.iceberg.type: rest`,
   `datalake.iceberg.uri: http://lakekeeper:8181/catalog`, `datalake.iceberg.warehouse: fraud`.
3. Volume `fluss-remote` gắn chung `/tmp/fluss-remote-data` cho coordinator và tablet (xem lỗi 6).
4. Warehouse Lakekeeper `deploy/lakekeeper/create-default-warehouse.json`: `"remote-signing-enabled": false` (xem lỗi 5). **Chỉ có tác dụng khi tạo warehouse mới**:
   script `lakekeeper-warehouse` trong compose bỏ qua nếu warehouse `fraud` đã có (`warehouse fraud đã có, bỏ qua`). Lựa chọn nhỏ nhất: **runbook, không đổi script**
   (stack dev có một warehouse; sửa script thành idempotent-update là thêm logic cho trường hợp hiếm). Với warehouse đã tồn tại, chạy một lần:
   ```
   WID=$(curl -s localhost:18181/management/v1/warehouse | python3 -c "import json,sys;print([w['id'] for w in json.load(sys.stdin)['warehouses'] if w['name']=='fraud'][0])")
   python3 -c "import json;d=json.load(open('deploy/lakekeeper/create-default-warehouse.json'));print(json.dumps({'storage-profile':d['storage-profile'],'storage-credential':d['storage-credential']}))" > /tmp/wh-storage.json
   curl -s -o /dev/null -w "%{http_code}\n" -X POST localhost:18181/management/v1/warehouse/$WID/storage -H 'Content-Type: application/json' -d @/tmp/wh-storage.json
   ```
   Đã chạy lại đúng lệnh này ở vòng sửa 1: HTTP `200`; `remote-signing-enabled` đọc lại từ `GET /management/v1/warehouse` = `false` (idempotent). File `/tmp/wh-storage.json` chứa credential, xoá sau khi dùng.
5. Service `tiering` (one-shot, idempotent) nộp job vào cluster Flink có sẵn với MỌI `datalake.*` (doc: job tiering phải nhận lại
   các option của server.yaml) cộng `datalake.iceberg.io-impl=org.apache.iceberg.aws.s3.S3FileIO`, `s3.endpoint`,
   `s3.path-style-access=true`, `s3.access-key-id`/`secret-access-key` (lấy từ env `SILO_*`, không ghi giá trị thật vào repo),
   `client.region`. Chạy bằng `docker compose -f deploy/docker-compose.yml run --rm --no-deps tiering`.

## Lỗi gặp (nguyên văn) và cách sửa

1. Tạo bảng:
   `'table.datalake.enabled' is enabled for the table, but the Fluss cluster doesn't enable datalake tables.`
   Sửa: thêm `datalake.*` vào coordinator + tablet, tạo lại hai container.
2. Coordinator khởi động:
   `Cannot initialize FileIO implementation org.apache.iceberg.io.ResolvingFileIO ... NoClassDefFoundError: org/apache/hadoop/conf/Configurable`
   Sửa: image Fluss riêng có `hadoop-apache-3.3.5-2.jar` (doc trang Lakekeeper yêu cầu) + `iceberg-aws` + `iceberg-aws-bundle`.
3. Tiering writer:
   `java.lang.NoClassDefFoundError: software/amazon/awssdk/http/apache/ApacheHttpClient$Builder`
   (từ `HttpClientProperties.loadHttpClientConfigurations`, `iceberg-aws-1.10.1.jar`). Quét jar: bundle 1.10.1 có 48 class
   `http/apache`, bundle 1.12.0 có 0 (chỉ `apache5`). Sửa: dùng `iceberg-aws-bundle-1.10.1`.
   **WORKAROUND(iceberg-aws 1.10.1 cần `http.apache`, bundle 1.12.0 chỉ có `apache5`; bỏ khi Fluss bundle Iceberg >= 1.12 hoặc tiering chạy image riêng
   không có iceberg-flink-runtime 1.12).** Lưu ý: build lại phải thay cả jobmanager, taskmanager, sql-gateway, tiering (cùng image).
4. `NoClassDefFoundError: com/fasterxml/jackson/databind/JsonSerializer` (tại `S3V4RestSignerClient.httpClient`) -> lúc đó thêm jackson 2.19.2. Sau đó:
   `java.lang.VerifyError: Bad type on operand stack ... S3ObjectMapper.initModule ... RESTSerializers$ErrorResponseSerializer ... is not assignable to com/fasterxml/jackson/databind/JsonSerializer`.
   **Vòng sửa 1: jackson không còn cần.** Sau khi tắt remote signing (lỗi 5), build lại image Flink không có 3 jar jackson và ARG `JACKSON_VERSION`, tạo lại jobmanager/taskmanager/sql-gateway/tiering
   (`ls /opt/flink/lib | grep -ci jackson` = 0): tiering ghi 139 dòng sang Iceberg (Trino 139/139), rồi 146, 171; log jobmanager/taskmanager có 0 dòng `VerifyError|NoClassDefFoundError|FileNotFound`. Đã xoá jar + ARG khỏi `deploy/flink/Dockerfile`.
   Kết quả này chỉ đúng khi remote signing tắt; nếu bật lại remote signing (S3V4RestSigner) thì cần kiểm lại (chưa thử).
5. Nguyên nhân gốc lỗi 4: Lakekeeper trả config ký S3 từ xa (`s3.signer=S3V4RestSigner`, `s3.remote-signing-enabled=true`), lớp signer
   xung đột với `iceberg-flink-runtime` 1.12. Jackson chỉ là triệu chứng (signer cần jackson, thêm vào thì VerifyError). Sửa: `remote-signing-enabled:false` ở storage-profile warehouse (schema OpenAPI Lakekeeper:
   "When disabled, clients cannot use remote signing even if STS is disabled"), client dùng khoá tĩnh truyền qua
   `--datalake.iceberg.s3.*`. Áp dụng lên warehouse đang chạy qua `POST /management/v1/warehouse/<id>/storage`. Kết quả: Iceberg 79/79.
6. Phát hiện khi restart tiering sau khi có dữ liệu mới (Iceberg đứng yên ở 109 trong khi Fluss 129). `TieringSourceEnumerator`:
   `Fail to generate Tiering splits for table fraud.transactions.` ... `Failed to get lake table snapshot for table: fraud.transactions, table id: 13`
   ... `Caused by: java.io.FileNotFoundException: /tmp/fluss-remote-data/lake/fraud/transactions-13/metadata/1154f490-....offsets (No such file or directory)`
   (`LakeTable.toLakeTableSnapshot` ở `RpcServiceBase.getLakeSnapshot`). File `.offsets` có ở container coordinator nhưng không có ở tablet
   (`remote.data.dir` mặc định `/tmp/fluss-remote-data` là ổ riêng mỗi container). Sửa: volume `fluss-remote` dùng chung.
   Kiểm sau sửa: tạo lại bảng (id 15), tiering lần 1 ghi 129; nộp lại tiering với dữ liệu mới (+10 dòng) -> Iceberg lên 139, không trùng.
   Đây là cấu hình dev; thật nên đặt `remote.data.dir` ở storage chung (S3/Silo). **unverified** với S3.
7. Tạo lại bảng Fluss khi Iceberg đã có bảng: `LakeTableAlreadyExistException: The table fraud.transactions already exists in Iceberg catalog, and the table is not empty. Please first drop the table in Iceberg catalog or use a new table name.`
   Sửa: `drop table lake.fraud.transactions` qua Trino rồi tạo lại.

## Bằng chứng đo

- Lần đầu sau tạo lại: tiering ghi Iceberg ~5 giây sau khi nộp job khi dữ liệu đã nằm sẵn trong Fluss (109 dòng).
- **Lag tách ingest và tiering (job tiering `b1956d70` chạy liên tục, KHÔNG nộp lại; ingest `90202ad1` khỏe).** Thăm dò mỗi ~3 giây (`/tmp/probe.sh`: `write-records` của
  `Sink(fraud.transactions)`, số snapshot Iceberg và `max(committed_at)` từ `lake.fraud."transactions$snapshots"`, `count(*)` Trino). Giờ UTC của snapshot = giờ máy - 7h.
  - Lô A (20 giao dịch, sinh lúc 01:50:29): Fluss nhận đủ (sink 139 -> 146) giữa 01:50:28 và 01:50:38 (~<=9s ingest); snapshot #2 commit `18:50:55.681 UTC` (= 01:50:55); Trino 146.
    Từ lúc Fluss nhận đến commit Iceberg: **khoảng 17 đến 27s** (cận trên theo lần thăm dò 01:50:38); từ lúc sinh đến commit: ~26s.
  - Lô B (40 giao dịch, sinh lúc 01:52:55; account cũng bị upsert): Fluss nhận đủ giữa 01:53:02 và 01:53:06 (sink 146 -> 171, ~7 đến 11s ingest);
    snapshot #3 commit `18:53:56.346 UTC` (= 01:53:56); Trino 171. Từ lúc Fluss nhận đến commit Iceberg: **khoảng 50s**; từ lúc sinh: ~61s.
  - Log `TieringSourceEnumerator` cho thấy các vòng tiering bắt đầu đều đặn mỗi **60 giây** (`18:49:55`, `18:50:55`, `18:51:55`, `18:52:55`, `18:53:55`, ...). Vòng `18:52:55`
    chạy trước khi lô B vào Fluss (`Generate Tiering 0 splits ... is empty`), vòng `18:53:55` mới lấy được (`Generate Tiering 1 splits`). Nên lag tiering phụ thuộc pha của vòng 60s so với lúc dữ liệu đến:
    17 đến 50s trong hai mẫu; **mẫu 2 vượt freshness 30s đã cấu hình**. Hai mẫu là quá ít để kết luận; nguyên nhân chu kỳ 60s (so với `table.datalake.freshness=30s`) **chưa tra** (unverified).
  - Tiering tăng dần liên tục không cần nộp lại: đã chứng minh (hai lô liên tiếp, một job, Iceberg 139 -> 146 -> 171, snapshot 1 -> 2 -> 3).
- Nộp lại tiering không có dữ liệu mới: Iceberg giữ nguyên, không trùng.
- Mỗi tiering lần ghi một snapshot `append` mới; hai snapshot sau hai lô.
- `docker stats --no-stream` (file `/tmp/stats-final.txt`, ingest + tiering + Trino đang chạy, không có litellm):
  stack `fraud-*` tổng ~3,5 GiB (3579 MiB): taskmanager 866, trino 920, jobmanager 586, sql-gateway 396, fluss-tablet 214,
  fluss-coordinator 206, postgres 142, silo 107, zookeeper 84, lakekeeper 57. Cùng lúc 8 container khác (`delibi-*` + 1 container tên ngẫu nhiên) còn chạy trên cùng VM Colima, ~1,1 GiB;
  VM có 5,77 GiB (docker info 6198099968 byte), tổng ~4,7 GiB. Đầu vào cho §8.5: stack fraud một mình vừa 6 GiB, còn dư ~2,3 GiB (chưa tính DETECT/AGENT/SINK).

## Hạn chế / chưa kiểm chứng

- **Freshness 30s**: chưa chứng minh. Hai mẫu sạch: 17 đến 27s và ~50s từ lúc Fluss nhận đến commit Iceberg, vòng tiering mỗi 60s (xem Bằng chứng đo); cần nhiều mẫu hơn và tìm nguyên nhân chu kỳ 60s.
- **Compaction / tối ưu file nhỏ Iceberg**: chưa kiểm. Mỗi round tạo file Parquet nhỏ; chưa xem tăng file theo thời gian.
- **Restart**: đã thử nộp lại tiering với dữ liệu mới (OK sau lỗi 6); chưa thử restart coordinator/tablet, chưa thử job tiering tự phục hồi sau lỗi giữa chừng. Tiering tăng dần liên tục KHÔNG nộp lại: đã chứng minh (vòng sửa 1).
- **Xoá bảng**: `DROP TABLE` Fluss không xoá bảng Iceberg (phải drop qua Trino); dữ liệu trong Silo sau drop chưa kiểm.
- **Bảng `accounts`** (PK) chưa bật datalake; chưa thử tiering bảng PK.
- **REPLICA IDENTITY (đã sửa ở vòng sửa 1)**: lúc đầu `shop.accounts` có `relreplident = d` (DEFAULT); generator upsert `accounts` (ON CONFLICT DO UPDATE) sinh UPDATE và job ingest hỏng với
  `IllegalStateException: The "before" field of UPDATE/DELETE message is null, please check the Postgres table has been set REPLICA IDENTITY to FULL level ... ALTER TABLE shop.accounts REPLICA IDENTITY FULL`.
  Sửa: thêm `ALTER TABLE shop.accounts REPLICA IDENTITY FULL;` (idempotent) vào `deploy/postgres/init/02-source.sql`, nạp bằng `make db-init`; kiểm: `accounts|f` (FULL), `transactions|d` (giữ nguyên, chỉ-insert nên không cần).
  Sau khi nộp lại ingest, hai lô generator (có upsert account, `max(updated_at)` của `shop.accounts` đổi sang 18:52:55 UTC) không làm job ingest `90202ad1` rời trạng thái `RUNNING`.
- Hai slot ghi trùng slot TaskManager: 2 slot/TM đủ cho ingest (2 task) + tiering (2) nhưng một câu đếm bounded phải huỷ job khác trước, nếu không hết thời gian chờ. (Cập nhật Task 8: TaskManager nay có 6 slot, xem `docs/ops/runbook.md`.)
- Iceberg 1.10.1 (Fluss) cùng classpath với `iceberg-flink-runtime` 1.12: chạy được nhờ workaround ở lỗi 3, nhưng chưa kiểm các đường khác của runtime 1.12.

## Vòng sửa 1 (sau review)

Trạng thái đầu vòng: ingest `3ced6c28` FAILED (REPLICA IDENTITY), tiering `c092c39c` RUNNING. Việc đã làm, theo thứ tự:

1. REPLICA IDENTITY FULL cho `shop.accounts` (xem mục Hạn chế), `make db-init` in `ALTER TABLE` / `đã nạp deploy/postgres/init/02-source.sql`.
2. Bỏ jackson khỏi image Flink, build lại cả 4 service dùng image đó, huỷ tiering cũ `c092c39c`.
3. Huỷ ingest/tiering cũ, DROP bảng Fluss `transactions`/`accounts` (qua `run_sql.py`) và bảng Iceberg `lake.fraud.transactions` (qua Trino), tạo lại bằng `00_catalog.sql`, nộp ingest (`90202ad1`)
   và tiering (`b1956d70`) một lần. Không `down -v`, không xoá volume. Iceberg 139/139 sau ~2,5 phút (vòng tiering đầu bị trễ do bảng mới; không đo riêng).
4. Đo lag tách ingest/tiering (mục Bằng chứng đo), không nộp lại tiering.
5. Kiểm ALTER trên bảng thử `fraud.alter_probe` và chạy lại POST storage warehouse (mục Cấu hình chốt).

Trạng thái cuối: đúng một job ingest `90202ad1` RUNNING và một job tiering `b1956d70` RUNNING; Postgres 171, Iceberg 171 (count = distinct = 171). `delibi-*` vẫn chạy (không phải của mình).
