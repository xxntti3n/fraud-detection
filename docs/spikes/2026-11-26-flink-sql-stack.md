# Spike — Flink 2.3 + Fluss 1.0.0 + SQL Gateway

> Lưu ý (Task 9): spike lịch sử chạy Flink 2.3.0. Phiên bản đang dùng là Flink 2.2.1 (CDC và JDBC chưa có build 2.3), xem `deploy/flink/Dockerfile` và `docs/ops/runbook.md`.

Ngày chạy: 2026-11-26 (giờ máy). Stack: `spike/docker-compose.yml`.
Câu hỏi: 3 câu trong plan Task 0.

## Kết luận ngắn

| # | Câu hỏi | Kết luận |
|---|---------|----------|
| 1 | Fluss đọc/ghi được từ Flink SQL? | **CÓ** — catalog + DDL + INSERT…SELECT chạy thật |
| 2 | SQL Gateway submit được job streaming từ REST? | **CÓ** — job lên cluster, có job id, chạy `RUNNING` rồi `FINISHED` |
| 3 | Exactly-once qua checkpoint? | **CHƯA ĐO ĐƯỢC** — recovery từ checkpoint chạy đúng, nhưng không đọc lại được số dòng (xem dưới). Dedupe tầng đọc (`ROW_NUMBER` của Task 6) là phương án chốt |

**Quyết định: đi tiếp với Fluss, không cần fallback Kafka.**

## Image đã dùng (lấy từ release thật)

- `apache/flink:2.3.0`
- `apache/fluss:1.0.0` (lệnh `coordinatorServer` / `tabletServer`)
- `zookeeper:3.9`
- Jar: `org.apache.fluss:fluss-flink-2.3:1.0.0` chép vào `/opt/flink/lib/` của cả JobManager, TaskManager, SQL Gateway
  (`curl -sSL https://repo1.maven.org/maven2/org/apache/fluss/fluss-flink-2.3/1.0.0/fluss-flink-2.3-1.0.0.jar`)

## Câu 1 — Fluss qua Flink SQL: ĐƯỢC

Cú pháp chạy được (đúng nguyên văn, đã chạy):

```sql
CREATE CATALOG fluss WITH ('type'='fluss','bootstrap.servers'='coordinator-server:9123');
CREATE DATABASE IF NOT EXISTS fluss.fraud;
CREATE TABLE fluss.fraud.spike_log (id STRING, ts TIMESTAMP_LTZ(3));
INSERT INTO fluss.fraud.spike_log SELECT CAST(UUID() AS STRING), CURRENT_TIMESTAMP FROM (VALUES (1),(2),(3));
SELECT COUNT(*) FROM fluss.fraud.spike_log;   -- trả 3
```

`FlinkCatalogFactory` + `FlinkTableFactory` của Fluss có mặt trong jar `fluss-flink-2.3`, nên không phải tự viết Table connector.

## Câu 2 — SQL Gateway submit job: ĐƯỢC

Endpoint và field name thật (Flink 2.x dùng camelCase):

```bash
# 1. tạo session
curl -s -X POST localhost:8083/v1/sessions -H 'Content-Type: application/json' -d '{}'
# -> {"sessionHandle":"0a8be3e4-..."}

# 2. chạy statement
curl -s -X POST localhost:8083/v1/sessions/$SID/statements \
  -H 'Content-Type: application/json' -d '{"statement":"INSERT INTO ..."}'
# -> {"operationHandle":"52e4cf7f-..."}

# 3. lấy kết quả — PHẢI poll
curl -s localhost:8083/v1/sessions/$SID/operations/$OID/result/0
# -> {"resultType":"NOT_READY","nextResultUri":"..."}   (lặp lại theo nextResultUri)
# -> {"resultType":"PAYLOAD","results":{"data":[{"kind":"INSERT","fields":["52e4cf7f..."]}]}}
# -> {"resultType":"EOS"}
```

Job id nằm trong `results.data[0].fields[0]` của một statement `INSERT`.
Job lên cluster thật (`GET /jobs/overview` thấy `insert-into_fluss.fraud.spike_log`, state `RUNNING`).

**Bắt buộc** trong `FLINK_PROPERTIES` của service SQL Gateway, nếu không job sẽ chết với `Connection refused: /0.0.0.0:8081`:

```
rest.address: jobmanager
rest.port: 8081
execution.target: remote
sql-gateway.endpoint.rest.address: 0.0.0.0
sql-gateway.endpoint.rest.port: 8083
```

## Câu 3 — Exactly-once: chưa đo được

Đã làm và đã quan sát:

- Job `INSERT` 200.000 dòng (nguồn `datagen`), checkpoint 5s.
- Chờ `counts.completed = 2` rồi `docker compose kill taskmanager`.
- TaskManager dựng lại mất ~40s; job `RESTARTING` → `RUNNING` → `FINISHED`.
- `GET /jobs/<jid>/checkpoints` → `{"restored": 8, "completed": 6, "failed": 5}`.

Tức là **chuỗi checkpoint → restore → chạy tiếp hoạt động**.

Không đo được `COUNT(*)` vs `COUNT(DISTINCT id)` sau khi job xong, vì đường đọc qua SQL Gateway hỏng ở 3 điểm (mục dưới). Vì vậy câu "sink Fluss có ghi trùng không" **vẫn mở**. Phương án chốt: dedupe ở tầng đọc bằng view `ROW_NUMBER() OVER (PARTITION BY event_id ...)` của Task 6 — đúng như spec, và không phụ thuộc vào việc sink có exactly-once hay không.

## Ràng buộc phát hiện được — ảnh hưởng trực tiếp tới thiết kế

1. **`execution.runtime-mode` chỉ đặt được ở config của gateway.** Ba cách sau đều bị **bỏ qua** (job vẫn chạy streaming):
   - `SET 'execution.runtime-mode' = 'batch'` trong session
   - `{"properties":{"execution.runtime-mode":"batch"}}` khi tạo session
   - `{"statement": "...", "executionConfig": {"execution.runtime-mode": "batch"}}`

   Hệ quả: **preview / backtest / đọc dữ liệu không đi qua SQL Gateway.** Muốn đọc theo lô phải có một gateway thứ hai cấu hình `execution.runtime-mode: batch` (đã dựng thử `sql-gateway-batch`, cổng 8084), hoặc đọc bằng Trino — hướng spec đã chọn.

2. **Fetch nhiều trang kết quả bị lỗi.** Query trả nhiều hơn một trang thì trang thứ hai nổ:
   `SqlExecutionException: Expecting token to be 12 or 11, but found 1`. Trang 0 của query batch trả `data: []` kèm `nextResultUri`, và trang kế tiếp lỗi.
   Hệ quả: gateway **không dùng để đọc dữ liệu lớn**. Chỉ dùng để submit job và nhận job id (một dòng).

3. **Khởi động nguội rất chậm**: SQL Gateway mất ~105s để nhận request đầu tiên (nạp jar Fluss 70MB vào classpath). Healthcheck/retry của control API phải chịu được điều này.

4. **`SEQUENCE()` không có trong Flink SQL** (`No match found for function signature SEQUENCE(<NUMERIC>, <NUMERIC>)`). Dùng `datagen` để sinh dữ liệu test:
   `WITH ('connector'='datagen','number-of-rows'='200000','fields.x.kind'='sequence','fields.x.start'='1','fields.x.end'='200000')`. datagen có sẵn trong image, không cần thêm jar.

5. **Memory**: TaskManager mặc định 1728m (`task heap` 384MB) chết khi ghi 1 triệu dòng. Phải nâng `taskmanager.memory.process.size: 3g` (task heap ~1GB).

6. **Restart strategy phải rộng tay**: TaskManager dựng lại mất ~40s, nên `restart-strategy.fixed-delay.attempts: 3, delay: 3s` là fail ngay. Dùng `attempts: 30, delay: 5s`.

7. **Tablet server Fluss phải khai `zookeeper.address`** trong `FLUSS_PROPERTIES`, nếu không nó dial `localhost:2181`, không đăng ký được, và lỗi phía client là `StaleMetadataException: Alive tablet server is empty`.

8. **Máy local không đủ RAM cho cả stack**: khi chạy đồng thời JM 1.6g + TM 3g + 2 gateway + Fluss, container JobManager/TaskManager bị mất giữa chừng (Docker VM hết bộ nhớ). Đây là lý do chuỗi thử nghiệm phải chạy lại nhiều lần. Với máy này: chạy 1 gateway, TM ≤ 2g.

## Chạy lại

```bash
cd spike
docker compose build          # cần jars/fluss-flink-2.3-1.0.0.jar
docker compose up -d
# đợi ~2 phút cho gateway sẵn sàng
curl -s -X POST localhost:8083/v1/sessions -d '{}' -H 'Content-Type: application/json'
```

`spike/bootstrap.sql` là bản DDL đã xác nhận, chạy được bằng `sql-client.sh -f` hoặc qua gateway.
