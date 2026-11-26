# Spike — Fluss tiering sang Iceberg qua Lakekeeper + Silo (spec §8.3)

Ngày chạy: 2026-11-27 (giờ máy, UTC+7). Stack: `deploy/docker-compose.yml` (Flink 2.2.1, Fluss 1.0.0, Lakekeeper v0.15.1,
Silo = S3 tương thích MinIO, Trino 484). Code của mình KHÔNG ghi Iceberg; chỉ Fluss tiering (`table.datalake.enabled`) ghi.

## Kết luận

**Chạy được.** `fluss.fraud.transactions` (bảng log, `table.datalake.enabled=true`, `table.datalake.freshness=30s`) được job
tiering của Fluss ghi sang Iceberg `lake.fraud.transactions`; Trino đọc được qua Lakekeeper. Số đếm khớp ba nguồn:

| Nguồn | COUNT(*) | COUNT(DISTINCT transaction_id) |
|-------|----------|-------------------------------|
| Postgres `shop.transactions` | 139 | (PK) |
| Fluss `fraud.transactions` (đếm bounded earliest→latest) | 139 | 139 |
| Iceberg `lake.fraud.transactions` qua Trino | 139 | 139 |

Cũng khớp ở các mốc trước: 79/79/79 và 109/109/109 (Postgres/Fluss/Iceberg), 129 (Iceberg, count = distinct) với Postgres 129. Số Fluss 139 lấy từ changelog COUNT cuối của câu bounded.
Các lỗi và cách sửa ở mục "Lỗi gặp" (7 mục, sửa bằng cấu hình/jar); mọi sửa đều là cấu hình/jar, không viết code ghi Iceberg,
không đổi phiên bản Flink/Fluss/Iceberg-flink-runtime.

## Phiên bản, Java, jar

- Java: container Fluss (`apache/fluss:1.0.0`) Temurin 17.0.20; container Flink 17.0.21. Iceberg cần JDK 11+ ở cả hai (doc Fluss 1.0).
- Fluss bundle Iceberg 1.10.1. Image Flink giữ `iceberg-flink-runtime-2.2-1.12.0` (có từ trước, cho catalog Iceberg phía Flink).
- Image Fluss mới `deploy/fluss/Dockerfile` (`fraud-fluss:1.0.0`), thêm vào `/opt/fluss/plugins/iceberg/`:
  `hadoop-apache-3.3.5-2.jar`, `iceberg-aws-1.10.1.jar`, `iceberg-aws-bundle-1.10.1.jar`.
- Image Flink (`deploy/flink/Dockerfile`) thêm vào `/opt/flink/lib`: `fluss-lake-iceberg-1.0.0.jar`, `iceberg-aws-1.10.1.jar`,
  `iceberg-aws-bundle-1.10.1.jar` (thay bản 1.12.0), `jackson-{core,databind,annotations}-2.19.2.jar`; và
  `/opt/flink/tiering/fluss-flink-tiering-1.0.0.jar` (jar job tiering, Main-Class `FlussLakeTieringEntrypoint`).
- Nguồn: doc Fluss 1.0 "Streaming Lakehouse" / "Deploying Streaming Lakehouse", "Iceberg", "Lakekeeper"
  (https://fluss.apache.org/docs/streaming-lakehouse/), kiểm theo tag v1.0.0.

## Cấu hình chốt

1. `jobs/sql/00_catalog.sql`: `transactions` tạo với `'table.datalake.enabled'='true'`, `'table.datalake.freshness'='30s'`.
   Doc ddl v1.0.0 nói `ALTER TABLE ... SET` cũng được; mình tạo lại bảng thay vì ALTER (ALTER **unverified**).
2. Coordinator và tablet (`FLUSS_PROPERTIES`): `datalake.format: iceberg`, `datalake.iceberg.type: rest`,
   `datalake.iceberg.uri: http://lakekeeper:8181/catalog`, `datalake.iceberg.warehouse: fraud`.
3. Volume `fluss-remote` gắn chung `/tmp/fluss-remote-data` cho coordinator và tablet (xem lỗi 6).
4. Warehouse Lakekeeper `deploy/lakekeeper/create-default-warehouse.json`: `"remote-signing-enabled": false` (xem lỗi 5).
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
4. `NoClassDefFoundError: com/fasterxml/jackson/databind/JsonSerializer` (tại `S3V4RestSignerClient.httpClient`)
   -> thêm jackson 2.19.2 (bản của iceberg-bom 1.10.1). Sau đó:
   `java.lang.VerifyError: Bad type on operand stack ... S3ObjectMapper.initModule ... RESTSerializers$ErrorResponseSerializer ... is not assignable to com/fasterxml/jackson/databind/JsonSerializer`.
5. Nguyên nhân gốc lỗi 4: Lakekeeper trả config ký S3 từ xa (`s3.signer=S3V4RestSigner`, `s3.remote-signing-enabled=true`), lớp signer
   xung đột với `iceberg-flink-runtime` 1.12. Sửa: `remote-signing-enabled:false` ở storage-profile warehouse (schema OpenAPI Lakekeeper:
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
- Lag một lô gia tăng: sinh 30 giao dịch lúc 01:38:33 (Postgres 109 -> 139 theo đếm cuối; Iceberg trước đó 129), Trino thấy 139 lúc 01:40:24, snapshot `append`
  `2026-11-26 18:40:18 UTC`: **~105 giây** từ lúc sinh đến commit Iceberg, dù freshness cấu hình 30s. Thời điểm dữ liệu vào Fluss không đo riêng
  (ingest lúc đó đang lỗi/khởi động lại, xem REPLICA IDENTITY), nên phần lag do ingest và phần do tiering chưa tách được. **Freshness 30s: không chứng minh được.**
- Nộp lại tiering không có dữ liệu mới: Iceberg giữ nguyên, không trùng.
- Mỗi tiering lần ghi một snapshot `append` mới; hai snapshot sau hai lô.
- `docker stats --no-stream` (file `/tmp/stats-final.txt`, ingest + tiering + Trino đang chạy, không có litellm):
  stack `fraud-*` tổng ~3,5 GiB (3579 MiB): taskmanager 866, trino 920, jobmanager 586, sql-gateway 396, fluss-tablet 214,
  fluss-coordinator 206, postgres 142, silo 107, zookeeper 84, lakekeeper 57. Cùng lúc 8 container khác (`delibi-*` + 1 container tên ngẫu nhiên) còn chạy trên cùng VM Colima, ~1,1 GiB;
  VM có 5,77 GiB (docker info 6198099968 byte), tổng ~4,7 GiB. Đầu vào cho §8.5: stack fraud một mình vừa 6 GiB, còn dư ~2,3 GiB (chưa tính DETECT/AGENT/SINK).

## Hạn chế / chưa kiểm chứng

- **Freshness**: đo ~105 giây thay vì 30s ở một lô; chưa lặp lại.
- **Compaction / tối ưu file nhỏ Iceberg**: chưa kiểm. Mỗi round tạo file Parquet nhỏ; chưa xem tăng file theo thời gian.
- **Restart**: đã thử nộp lại tiering với dữ liệu mới (OK sau lỗi 6); chưa thử restart coordinator/tablet, chưa thử job tiering tự phục hồi sau lỗi giữa chừng.
- **ALTER TABLE SET datalake**: chưa thử (doc nói được).
- **Xoá bảng**: `DROP TABLE` Fluss không xoá bảng Iceberg (phải drop qua Trino); dữ liệu trong Silo sau drop chưa kiểm.
- **Bảng `accounts`** (PK) chưa bật datalake; chưa thử tiering bảng PK.
- **REPLICA IDENTITY**: `shop.accounts` và `shop.transactions` đang `d` (DEFAULT). Generator upsert `accounts` (ON CONFLICT DO UPDATE) sinh UPDATE; job ingest hỏng với
  `IllegalStateException: The "before" field of UPDATE/DELETE message is null, please check the Postgres table has been set REPLICA IDENTITY to FULL level ... ALTER TABLE shop.accounts REPLICA IDENTITY FULL`.
  Không liên quan tiering; chưa sửa (đổi Postgres ngoài phạm vi). Job ingest `3ced6c28` đã chuyển `FAILED` (hết 30 lần restart) vì lỗi này sau lô cuối; ingest cần nộp lại trước khi dùng tiếp. Task sau cần chọn: `REPLICA IDENTITY FULL` cho `accounts`
  hoặc ingest bỏ update của accounts.
- Hai slot ghi trùng slot TaskManager: 2 slot/TM đủ cho ingest (2 task) + tiering (2) nhưng một câu đếm bounded phải huỷ job khác trước, nếu không hết thời gian chờ.
- Iceberg 1.10.1 (Fluss) cùng classpath với `iceberg-flink-runtime` 1.12: chạy được nhờ workaround ở lỗi 3, nhưng chưa kiểm các đường khác của runtime 1.12.
