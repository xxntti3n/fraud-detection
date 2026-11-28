# Spike S5: Job SINK, `fluss.fraud.verdicts` -> ngưỡng cố định -> Postgres `shop.alerts` (Task 7, 2026-11-28)

Flink 2.2.1, Fluss 1.0.0, connector JDBC `4.1.0-2.2` + driver `postgresql 42.7.7`. Job: `jobs/sql/30_alerts.sql`
(`pipeline.name = fraud-alerts`), bảng: `deploy/postgres/init/03-alerts.sql`, test: `tests/test_alerts_e2e.py`.

## Kết luận

- JDBC sink upsert theo `PRIMARY KEY (alert_id) NOT ENFORCED` chạy được: mỗi `verdict_id` đúng một dòng; bậc không bao giờ giảm nhờ trigger (xem Ruling).
- Ánh xạ trạng thái do `CASE` trong SQL, ngưỡng `ALERT_MIN_CONFIDENCE` (mặc định `0.8`, khai MỘT lần ở `jobs/sql/params.env`):
  `fraud AND confidence >= ngưỡng` -> `alert`; `legit` có confidence -> `dismiss`; MỌI trường hợp khác -> `review`
  (fraud dưới ngưỡng, `error`, decision lạ, decision NULL, confidence NULL). Chọn `ELSE review` thay vì `ELSE dismiss`: dữ liệu bất thường tới người duyệt, không bị đóng im lặng.
  Biên: confidence đúng bằng ngưỡng -> `alert` (đã test).
- `shop.alerts` KHÔNG vào CDC: `shop_publication` liệt kê tường minh `shop.accounts, shop.transactions`, job ingest dùng publication đó với `autocreate.mode=disabled`. Đã đối chiếu `pg_publication_tables`: `shop.alerts` chỉ nằm trong `dbz_publication` (FOR ALL TABLES, còn sót từ v1, không có slot nào dùng; slot đang hoạt động là `fraud_accounts`, `fraud_transactions`, đều dùng `shop_publication`).

**Ruling: không bao giờ hạ bậc (monotonic guard) — trigger Postgres `BEFORE UPDATE` trên `shop.alerts` (`03-alerts.sql`) trả `OLD` khi bậc mới thấp hơn bậc hiện tại (alert > review > dismiss); bằng hoặc cao hơn thì áp dụng — vì bỏ sót gian lận là lỗi đắt còn alert sai người duyệt đóng rẻ, và phát lại là việc thường xuyên (mỗi lần nộp lại DETECT phát lại candidate, AGENT chấm lại; cùng candidate đã ra 0.85 rồi 0.7, không tất định kể cả temperature=0) — cái giá nếu sai: verdict được sửa đúng (vd. fraud -> legit) không tự gỡ alert, phải tắt trigger rồi UPDATE tay (`ALTER TABLE shop.alerts DISABLE TRIGGER trg_alerts_keep_highest_status`). Owner có thể muốn last-write-wins thuần hoặc đường gỡ tường minh: ghi ở spec mục 10 như quyết định còn mở.**
Trigger trả `OLD` nguyên dòng nên `status`, `confidence`, `reasons`, `created_at` luôn khớp nhau (không trộn confidence mới với status cũ). Hệ quả: dòng `review` có thể bị nâng lên `alert` bởi bản chấm lại cao hơn; hai bản cùng bậc thì bản sau thắng (confidence/reasons mới).
Lịch sử ruling: bản đầu của task này chọn last-write-wins (đo 0.95 -> 0.5 hạ `alert` xuống `review`; fraud -> legit sẽ im lặng thành `dismiss`, không còn bản ghi bậc trước). Review chỉ ra lý do "JDBC sink không sinh được ON CONFLICT ... WHERE" không đúng vì trigger nằm ở Postgres, và "không có dữ liệu" mâu thuẫn với 0.85 vs 0.7 của S4; đã đổi.
`created_at` = `decided_at` của dòng verdict đang thắng (không phải giờ chèn): replay không làm trôi thời điểm quyết định.

## Phát hiện khi chạy (lỗi thật)

1. **Image Flink thiếu `openlineage-java`.** Nộp `INSERT` vào sink jdbc lỗi ở SQL Gateway:
   `ServiceConfigurationError: org.apache.flink.connector.jdbc.lineage.JdbcLocationExtractorFactory: ...PostgresLocationExtractorFactory Unable to get public no-arg constructor` <- `NoClassDefFoundError: io/openlineage/client/utils/jdbc/JdbcExtractor`.
   Nguyên nhân (đọc POM): `flink-connector-jdbc-core:4.1.0-2.2` khai `io.openlineage:openlineage-java` (không phải `openlineage-sql-java`) làm dependency và jar jdbc không bundle nó. Sửa: thêm `openlineage-java-1.32.0.jar` (bản của `openlineage.version` trong `flink-connector-jdbc-parent:4.1.0-2.2`) vào `deploy/flink/Dockerfile` (có comment WORKAROUND + điều kiện bỏ). Build lại image và chỉ recreate `sql-gateway` (nơi nộp job; thử trước bằng `docker cp` + restart). jobmanager/taskmanager KHÔNG đổi: job chạy bình thường trên TM chưa có jar này, nên lineage chỉ cần ở phía gateway/planner (lúc nộp). Lần recreate kế của jobmanager/TM sẽ lấy image mới. Docs Flink JDBC không nhắc lineage (đã đọc).
2. **`TIMESTAMP_LTZ` không được connector JDBC hỗ trợ:** `UnsupportedOperationException: Unsupported type:TIMESTAMP_LTZ(3)`. Sửa: cột đích khai `TIMESTAMP(3)`, `CAST(decided_at AS TIMESTAMP(3))`, và `SET 'table.local-time-zone' = 'UTC'` trong file (Postgres `timestamptz` nhận giá trị UTC; kiểm: `created_at` các dòng cũ hiện đúng `decided_at`).
3. **Slot:** SINK là job thứ tư trên TM 4 slot (ingest, tiering, DETECT, SINK) nên không còn slot cho bất cứ truy vấn đọc hay `INSERT INTO verdicts` nào (`NoResourceAvailableException: Could not acquire the minimum required resources`). Test e2e của mình ghi verdict giả bằng `INSERT` (một job/lần) nên cần 1 slot rảnh: test fail với thông báo rõ nếu `slots-available < 1`. Lúc đo mình tạm huỷ job tiering, chạy test, nộp lại tiering bằng `docker compose up -d --no-deps --force-recreate tiering` (one-shot idempotent). **Stack hiện tại: 0 slot rảnh khi AGENT tắt.** Cần tăng slot hoặc hạ độ song song (đã ghi ở S4 mục 8, việc của Task 10).
   > Cập nhật (Task 8): TaskManager nay có 6 slot, xem `docs/ops/runbook.md` mục 1.

## Đo

- Trong khi test: `INSERT INTO fluss.fraud.verdicts` -> dòng `alerts` xuất hiện **1.5s** (đã gồm thời gian nộp job INSERT); (đo TRƯỚC khi có trigger, last-write-wins) bản trùng hạ `fraud 0.95 -> 0.5` hiện ở Postgres sau **7.4s** (một mẫu; JDBC flush + checkpoint 10s tuỳ pha), nâng lại 0.99 sau 1.9s. Sau khi có trigger hành vi đó bị chặn (test e2e: hạ bậc không đổi dòng). Một mẫu mỗi loại: chỉ là cỡ độ lớn, không phải SLA.
- Dòng cũ từ các task trước (`t6fix-1`, `t6fix-2` -> `review`, `t6-spike-1` -> `dismiss` 0.7, ...) được đọc từ đầu log lúc job khởi động: 5 dòng `alerts` (3 `dismiss`, 2 `review`) khớp ánh xạ.
- Test: lần đo đầu 13 test PASS trong 23s. Số hiện tại (`pytest --collect-only`, 2026-11-28): 14 test trong `tests/test_alerts_e2e.py`, 30 trong `tests/` (sau Task 9); lần chạy e2e gần nhất 14/14 PASS (`docs/ops/runbook.md` mục 6).

## Chưa kiểm chứng

- Throughput/độ trễ ở tải thực; checkpoint/restart của job SINK (chỉ đọc lại từ đầu lúc khởi động, không thử `stop with savepoint` rồi khôi phục); hành vi khi Postgres tạm ngắt (JDBC retry mặc định, không thử).
- `scan.startup.mode=earliest` đọc lại toàn bộ log mỗi lần nộp job mới không state: đúng với upsert, nhưng chi phí tăng theo số verdict (chưa đo ở quy mô lớn). WORKAROUND S3 credential của DETECT (xem `jobs/sql/20_detect.sql`) áp dụng giống hệt.
- Giá trị `reasons` lưu dạng `text` (mảng JSON dạng chuỗi), không `jsonb`; không kiểm tính hợp lệ JSON ở Postgres.
- Verdict giả của test nằm lại trong `fluss.fraud.verdicts` (và Iceberg sau tiering) dưới tiền tố `t7-`; dòng Postgres của test đã xoá, nhưng nếu SINK nộp lại từ earliest thì các dòng `t7-` được upsert lại vào `shop.alerts`.
- `public.alerts` (bảng v1) và `dbz_publication` còn sót: báo cáo, không xoá (ngoài phạm vi).
