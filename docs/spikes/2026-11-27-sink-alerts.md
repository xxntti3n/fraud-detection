# Spike S5: Job SINK, `fluss.fraud.verdicts` -> ngưỡng cố định -> Postgres `shop.alerts` (Task 7, 2026-11-28)

Flink 2.2.1, Fluss 1.0.0, connector JDBC `4.1.0-2.2` + driver `postgresql 42.7.7`. Job: `jobs/sql/30_alerts.sql`
(`pipeline.name = fraud-alerts`), bảng: `deploy/postgres/init/03-alerts.sql`, test: `tests/test_alerts_e2e.py`.

## Kết luận

- JDBC sink upsert theo `PRIMARY KEY (alert_id) NOT ENFORCED` chạy được: mỗi `verdict_id` đúng một dòng, đo cả bản trùng y hệt lẫn bản trùng đổi confidence.
- Ánh xạ trạng thái do `CASE` trong SQL, ngưỡng `ALERT_MIN_CONFIDENCE` (mặc định `0.8`, khai MỘT lần ở `jobs/sql/params.env`):
  `fraud AND confidence >= ngưỡng` -> `alert`; `legit` có confidence -> `dismiss`; MỌI trường hợp khác -> `review`
  (fraud dưới ngưỡng, `error`, decision lạ, decision NULL, confidence NULL). Chọn `ELSE review` thay vì `ELSE dismiss`: dữ liệu bất thường tới người duyệt, không bị đóng im lặng.
  Biên: confidence đúng bằng ngưỡng -> `alert` (đã test).
- `shop.alerts` KHÔNG vào CDC: `shop_publication` liệt kê tường minh `shop.accounts, shop.transactions`, job ingest dùng publication đó với `autocreate.mode=disabled`. Đã đối chiếu `pg_publication_tables`: `shop.alerts` chỉ nằm trong `dbz_publication` (FOR ALL TABLES, còn sót từ v1, không có slot nào dùng; slot đang hoạt động là `fraud_accounts`, `fraud_transactions`, đều dùng `shop_publication`).

**Ruling: dòng verdict đến sau thắng (last-write-wins) — đó là hành vi mặc định của upsert, không thêm state/điều kiện — nếu sai: một bản chấm lại (candidate phát lại) có thể hạ `alert` xuống `review` (đo: 0.95 -> 0.5 thành `review`), hoặc xuống `dismiss` nếu LLM đổi `fraud` thành `legit`; giá là bỏ sót một alert có thể đã đúng, nhưng chỉ khi AGENT thực sự chấm lại và kết luận mới thấp hơn.**
Cân nhắc phương án "không bao giờ hạ alert": cần so sánh với dòng cũ (trigger Postgres hoặc `ON CONFLICT ... WHERE` mà JDBC sink của Flink không sinh được), thêm một bộ phận chỉ để che sự không tất định của LLM; chưa có dữ liệu cho thấy bản sau kém tin cậy hơn bản trước, nên không làm. Thứ tự "sau" là thứ tự log Fluss (bảng 1 bucket). Đọc lại từ đầu (restart không savepoint) cho ra cùng trạng thái cuối vì replay theo đúng thứ tự log.
`created_at` = `decided_at` của dòng verdict đang thắng (không phải giờ chèn): replay không làm trôi thời điểm quyết định.

## Phát hiện khi chạy (lỗi thật)

1. **Image Flink thiếu `openlineage-java`.** Nộp `INSERT` vào sink jdbc lỗi ở SQL Gateway:
   `ServiceConfigurationError: org.apache.flink.connector.jdbc.lineage.JdbcLocationExtractorFactory: ...PostgresLocationExtractorFactory Unable to get public no-arg constructor` <- `NoClassDefFoundError: io/openlineage/client/utils/jdbc/JdbcExtractor`.
   Nguyên nhân (đọc POM): `flink-connector-jdbc-core:4.1.0-2.2` khai `io.openlineage:openlineage-java` (không phải `openlineage-sql-java`) làm dependency và jar jdbc không bundle nó. Sửa: thêm `openlineage-java-1.32.0.jar` (bản của `openlineage.version` trong `flink-connector-jdbc-parent:4.1.0-2.2`) vào `deploy/flink/Dockerfile` (có comment WORKAROUND + điều kiện bỏ). Build lại image và chỉ recreate `sql-gateway` (nơi nộp job; thử trước bằng `docker cp` + restart). jobmanager/taskmanager KHÔNG đổi: job chạy bình thường trên TM chưa có jar này, nên lineage chỉ cần ở phía gateway/planner (lúc nộp). Lần recreate kế của jobmanager/TM sẽ lấy image mới. Docs Flink JDBC không nhắc lineage (đã đọc).
2. **`TIMESTAMP_LTZ` không được connector JDBC hỗ trợ:** `UnsupportedOperationException: Unsupported type:TIMESTAMP_LTZ(3)`. Sửa: cột đích khai `TIMESTAMP(3)`, `CAST(decided_at AS TIMESTAMP(3))`, và `SET 'table.local-time-zone' = 'UTC'` trong file (Postgres `timestamptz` nhận giá trị UTC; kiểm: `created_at` các dòng cũ hiện đúng `decided_at`).
3. **Slot:** SINK là job thứ tư trên TM 4 slot (ingest, tiering, DETECT, SINK) nên không còn slot cho bất cứ truy vấn đọc hay `INSERT INTO verdicts` nào (`NoResourceAvailableException: Could not acquire the minimum required resources`). Test e2e của mình ghi verdict giả bằng `INSERT` (một job/lần) nên cần 1 slot rảnh: test fail với thông báo rõ nếu `slots-available < 1`. Lúc đo mình tạm huỷ job tiering, chạy test, nộp lại tiering bằng `docker compose up -d --no-deps --force-recreate tiering` (one-shot idempotent). **Stack hiện tại: 0 slot rảnh khi AGENT tắt.** Cần tăng slot hoặc hạ độ song song (đã ghi ở S4 mục 8, việc của Task 10).

## Đo

- Trong khi test: `INSERT INTO fluss.fraud.verdicts` -> dòng `alerts` xuất hiện **1.5s** (đã gồm thời gian nộp job INSERT); bản trùng hạ `fraud 0.95 -> 0.5` hiện ở Postgres sau **7.4s** (một mẫu; JDBC flush + checkpoint 10s tuỳ pha), nâng lại 0.99 sau 1.9s. Một mẫu mỗi loại: chỉ là cỡ độ lớn, không phải SLA.
- Dòng cũ từ các task trước (`t6fix-1`, `t6fix-2` -> `review`, `t6-spike-1` -> `dismiss` 0.7, ...) được đọc từ đầu log lúc job khởi động: 5 dòng `alerts` (3 `dismiss`, 2 `review`) khớp ánh xạ.
- Test: 13 test (`tests/test_alerts_e2e.py`) PASS trong 23s; toàn bộ `tests/` 24 PASS.

## Chưa kiểm chứng

- Throughput/độ trễ ở tải thực; checkpoint/restart của job SINK (chỉ đọc lại từ đầu lúc khởi động, không thử `stop with savepoint` rồi khôi phục); hành vi khi Postgres tạm ngắt (JDBC retry mặc định, không thử).
- `scan.startup.mode=earliest` đọc lại toàn bộ log mỗi lần nộp job mới không state: đúng với upsert, nhưng chi phí tăng theo số verdict (chưa đo ở quy mô lớn). WORKAROUND S3 credential của DETECT (xem `jobs/sql/20_detect.sql`) áp dụng giống hệt.
- Giá trị `reasons` lưu dạng `text` (mảng JSON dạng chuỗi), không `jsonb`; không kiểm tính hợp lệ JSON ở Postgres.
- Verdict giả của test nằm lại trong `fluss.fraud.verdicts` (và Iceberg sau tiering) dưới tiền tố `t7-`; dòng Postgres của test đã xoá, nhưng nếu SINK nộp lại từ earliest thì các dòng `t7-` được upsert lại vào `shop.alerts`.
- `public.alerts` (bảng v1) và `dbz_publication` còn sót: báo cáo, không xoá (ngoài phạm vi).
