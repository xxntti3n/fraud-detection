# Runbook: flow v2 (đo ngày 2026-11-28)

Flow: Postgres `shop.*` -> Flink CDC -> Fluss (`accounts`, `transactions`) -> tiering -> Iceberg (Lakekeeper + Silo; Trino đọc);
DETECT (SQL) -> Fluss log `fraud.candidates` -> AGENT (Java, Flink Agents 0.3.0 + litellm) -> `fraud.verdicts` -> SINK (SQL) -> Postgres `shop.alerts`.
Quyết định alert là ngưỡng cố định `ALERT_MIN_CONFIDENCE` (`jobs/sql/params.env`), không bao giờ do LLM.

Cổng host (từ `deploy/.env`): trino 18080, flink 18081, gateway 18083, postgres 15432, litellm 14000, fluss 19123.
Máy ảo Colima 6GiB dùng chung với các container `delibi-*` và `cranky_williams`: KHÔNG phải của stack này, đừng dừng/xoá chúng.
Compose cần `NINEROUTER_API_KEY` và `LITELLM_MASTER_KEY` trong `deploy/.env` (không commit, không in ra). Chỉ kiểm cấu hình thì dùng `NINEROUTER_API_KEY=dummy`.

## 1. Khởi động và nộp job (đúng thứ tự)

Mọi lệnh chạy từ repo root, sau `set -a && . deploy/.env && set +a`.

1. Hạ tầng: `make up` (hoặc `docker compose -f deploy/docker-compose.yml up -d <dịch vụ>`). Postgres dùng volume có sẵn thì chạy `make db-init` để nạp `02-source.sql` + `03-alerts.sql`.
2. TaskManager có **6 slot** (`taskmanager.numberOfTaskSlots: 6`, jobmanager và taskmanager cùng giá trị): 5 job (ingest, tiering, DETECT, SINK, AGENT) chiếm 5, còn 1 slot rảnh cho test e2e (mỗi `INSERT INTO` của test là một job). Slot là logic: bộ nhớ process của TM giữ 1536m; TM đo ~955-1005MiB trước và sau khi tăng 4 -> 6 slot, không thấy chênh lệch.
3. Nộp theo thứ tự (SQL job qua SQL Gateway, `scripts/run_sql.py` nạp `deploy/.env` + `jobs/sql/params.env`):
   - INGEST: `python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/10_ingest.sql`
   - TIERING: container one-shot, idempotent: `docker compose -f deploy/docker-compose.yml up -d --no-deps tiering` (bỏ qua nếu đã có job "Fluss Lake Tiering Service")
   - DETECT: `python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/20_detect.sql`
   - SINK: `python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/30_alerts.sql`
   - litellm: `docker compose -f deploy/docker-compose.yml up -d --no-deps litellm` (chờ `curl localhost:14000/health/liveliness` = 200, ~20s)
   - AGENT (chưa có target Makefile; đây là lệnh đã dùng, jar build bằng `cd jobs/agent && mvn -q package`):
     ```bash
     docker cp jobs/agent/target/agent-0.1.0.jar fraud-jobmanager-1:/tmp/agent.jar
     docker exec -e LITELLM_API_KEY="$LITELLM_MASTER_KEY" -e LITELLM_BASE_URL=http://litellm:4000/v1 \
       -e AGENT_STARTUP_TIMESTAMP=$(python3 -c "import time;print(int(time.time()*1000))") \
       fraud-jobmanager-1 /opt/flink/bin/flink run -m jobmanager:8081 -d /tmp/agent.jar
     ```
     `AGENT_STARTUP_TIMESTAMP` (epoch ms) làm AGENT chỉ đọc candidate từ lúc nộp. **Không có mặc định:** thiếu cả `AGENT_STARTUP_TIMESTAMP` lẫn `AGENT_STARTUP_MODE` (`earliest|latest|full`) thì job dừng ngay với thông báo nêu tên hai biến (`earliest` đọc lại mọi candidate cũ qua LLM, mỗi cái 20-73s, làm ngập litellm). Chỉ đặt `AGENT_STARTUP_MODE=earliest` khi chủ ý chấm lại toàn bộ. Các biến `AGENT_*` khác: javadoc của `jobs/agent/src/main/java/vn/fraud/agent/AgentJob.java` (nguồn duy nhất; API Flink Agents 0.3.0 đã kiểm: `docs/spikes/2026-11-27-flink-agents-run.md`).
4. Dừng: `docker compose -f deploy/docker-compose.yml stop <dịch vụ>` (chỉ container `fraud-*`). Muốn giữ vị trí đọc thì dừng job bằng savepoint trước (mục 2).

## 2. Đọc trạng thái job và restart có savepoint

- Job: `curl -s localhost:18081/jobs/overview` (tên: ingest = `insert-into_fluss.fraud.accounts,fluss.fraud.transactions`, `fraud-detect`, `fraud-alerts`, `Fluss Lake Tiering Service - iceberg`, AGENT = `insert-into_fluss.fraud.verdicts`). Slot: `curl -s localhost:18081/overview` (`slots-available`). UI: http://localhost:18081.
- `scripts/smoke.sh` tự kiểm các job này RUNNING trước khi chạy.
- Dừng có savepoint (đã chạy được cho ingest, DETECT, SINK): `POST /jobs/<jid>/stop` với `{"targetDirectory":"file:///opt/flink/checkpoints/savepoints","drain":false}`, rồi `GET /jobs/<jid>/savepoints/<request-id>` tới `COMPLETED`. Khôi phục: thêm một file SQL `SET 'execution.state-recovery.path' = 'file:///opt/flink/checkpoints/savepoints/<savepoint>';` giữa `00_catalog.sql` và file job khi gọi `run_sql.py`. Xác nhận bằng `GET /jobs/<jid>/checkpoints` (`latest.restored.external_path`).
- Recreate jobmanager/taskmanager làm mất job đang chạy (checkpoint dir là volume nhưng job không tự nộp lại): savepoint trước, nộp lại sau.

## 3. Smoke

`make smoke` = `scripts/smoke.sh` (nạp `deploy/.env`, preflight thất bại nhanh rồi `python3 -m scripts.smoke`).

Preflight (thoát mã 2, in `PREFLIGHT FAIL: ...`): container postgres/jobmanager/taskmanager/litellm/trino chạy; job ingest, DETECT, SINK, tiering và AGENT RUNNING; Trino trả lời; cảnh báo (không chặn) khi VM còn dưới `SMOKE_MIN_FREE_MIB` (300) MiB RAM khả dụng.

Các bước (tên ổn định, in `FAIL <bước>` và thoát mã 1): `seed`, `fraud-alerts`, `lake-parity`, `normal-quiet`; lỗi môi trường ngoài các bước: `FAIL environment`. Cuối cùng in `SMOKE OK`.
- Sinh dữ liệu bằng `scripts/generator.py` (`SMOKE_FRAUD_ACCOUNTS`=2 account mỗi cặp nhỏ -> lớn, `SMOKE_NORMAL_ACCOUNTS`=3 account chỉ giao dịch thường, dưới `BURST_MIN_COUNT`), cộng một giao dịch "đẩy watermark" sau ~9s (DETECT dùng event time, watermark = created_at - 5s; luồng chỉ có dữ liệu smoke thì đứng yên).
- `fraud-alerts`: đợi `shop.alerts` có MỘT dòng mỗi account gian lận (bất kể status; status là thứ LLM + ngưỡng quyết, không tất định). `lake-parity`: đợi Trino `lake.fraud.transactions` (lọc tiền tố của lần chạy) bằng số dòng Postgres. `normal-quiet`: account bình thường không có dòng alerts.
- Timeout (env, có mặc định): `SMOKE_ALERT_TIMEOUT_S`=300, `SMOKE_LAKE_TIMEOUT_S`=180, `SMOKE_POLL_INTERVAL_S`=3. Cách chọn: LLM đo được 40-73s mỗi candidate (`docs/spikes/2026-11-27-flink-agents-run.md`), nhân đôi mốc xấu nhất (~146s) cộng ~60s cho CDC + watermark + checkpoint SINK ~ 206s, làm tròn 300 để có lề; tiering đo 17-50s với vòng 60s (`docs/spikes/2026-11-27-tiering-iceberg.md`), cho ~3 vòng = 180s.
- Id của lần chạy: `smoke-<run-id>-...`. Smoke chỉ xoá dòng Postgres mang tiền tố đó (alerts, transactions, accounts). Bảng log Fluss/Iceberg không xoá được dòng: dòng `smoke-` còn lại ở đó (như `t5-`, `t6-spike-`, `t6fix-`, `t7-`).
- Máy thiếu RAM (không đủ chạy AGENT + litellm cùng Trino): chạy hai nửa. `make smoke ARGS="--phase alerts"` in `run_id=<id>` (giữ dữ liệu Postgres), rồi dừng litellm, bật Trino, `make smoke ARGS="--phase lake --run-id <id>"` (nửa này dọn dẹp). Thứ tự dừng/bật: `docker stop fraud-trino-1` -> bật litellm -> nửa alerts -> `docker stop fraud-litellm-1` -> `docker start fraud-trino-1` (Trino lên sau ~3s, `healthy` sau ít chục giây) -> nửa lake.
- Test: `make test` (pytest không cần stack + `mvn -o test` của job AGENT, cần cache Maven offline); `make test-e2e` (cần stack, DETECT/SINK RUNNING, 1 slot rảnh; ghi dữ liệu thật dưới tiền tố `t5-`/`t7-`).

Kết quả đã chạy thật: xem mục 7.

## 4. Bộ nhớ (`docker stats --no-stream`, đo 2026-11-28 sau khi tăng 6 slot)

Hai lần đo, vì Trino và litellm không cùng chạy được (mục 7). Cả 5 job đều RUNNING ở cả hai lần (AGENT RUNNING nhưng chỉ xử lý được khi litellm chạy).

| Container | limit | Lần A: AGENT + litellm chạy, Trino dừng (MiB) | Lần B: Trino chạy, litellm dừng (MiB) |
|-|-|-|-|
| fraud-taskmanager-1 | 1792 | 954 | 964 |
| fraud-jobmanager-1 | 1280 | 570 | 567 |
| fraud-sql-gateway-1 | 1024 | 505 | 496 |
| fraud-litellm-1 | 1200 | 1000 | (dừng) |
| fraud-trino-1 | 1152 | (dừng) | 884 |
| fraud-fluss-tablet-1 | 768 | 297 | 291 |
| fraud-fluss-coordinator-1 | 640 | 219 | 220 |
| fraud-postgres-1 | 384 | 149 | 146 |
| fraud-silo-1 | 512 | 82 | 92 |
| fraud-zookeeper-1 | 320 | 87 | 86 |
| fraud-lakekeeper-1 | 320 | 49 | 58 |
| **Tổng `fraud-*`** | | **3911** | **3804** |

- Tổng **ước tính** khi mọi thứ chạy cùng lúc (cộng A + Trino 884): **~4795MiB (4,68GiB) cho `fraud-*`**; chưa đo đồng thời vì làm vậy có thể OOM-kill container `delibi-*` (không phải của mình).
- Các container ngoài stack trên cùng VM: `delibi-*` + `cranky_williams` ~980MiB (app-db 296, src-mysql 466, src-s3 148, còn lại < 25 mỗi cái).
- VM `free -m` (total 5910MiB): lần A `available` 458MiB, lần B `available` 582MiB. Cộng ước tính 4795 + 980 = 5775MiB trên 5910MiB: **không còn chỗ cho cache/kernel**, nên chạy cả Trino lẫn litellm cùng lúc cùng với `delibi-*` là không an toàn trên máy này. Dưới 6GiB nếu chỉ tính `fraud-*` (4,68GiB), nhưng máy dùng chung. Đã báo cho controller, không cắt tính năng.
- litellm: `mem_limit` 1200m, đo ~1000MiB (83%); ở 512m và 900m bị OOM-kill (exit 137, `OOMKilled=true`).

## 5. Lỗi đã đo / hành vi cần biết

- **Candidate bị phát lại -> verdict trùng -> alert đơn điệu.** DETECT nộp lại KHÔNG savepoint ghi lại mọi candidate cũ (41 -> 84 dòng, id không đổi: `detect-rules.md`); AGENT gọi LLM lại và cho verdict khác (0.85 rồi 0.7 trên cùng id: `flink-agents-run.md`); SINK upsert theo `alert_id` và trigger `trg_alerts_keep_highest_status` không cho hạ bậc (alert > review > dismiss). Hệ quả: gian lận đã alert không tự gỡ khi verdict sau nhẹ hơn; gỡ tay: `ALTER TABLE shop.alerts DISABLE TRIGGER trg_alerts_keep_highest_status` rồi UPDATE. Quyết định còn mở (spec mục 10). **Restart có savepoint không phát lại** (đo 2026-11-28 trên DETECT: `COUNT(*)` / `COUNT(DISTINCT candidate_id)` = 152 / 75 trước và sau khôi phục từ savepoint, chờ ~25s sau khi job RUNNING); nên dùng savepoint khi nộp lại DETECT.
- **Gỡ alert bằng tay không bền.** `DISABLE TRIGGER` + UPDATE chỉ sửa dòng hiện tại; log `fraud.verdicts` vẫn giữ verdict `alert` cũ. Nộp lại SINK từ `earliest` (SINK đọc lại toàn bộ verdicts) hoặc DETECT/AGENT phát lại sẽ nâng alert lên lại. Chưa có cột `cleared_at`/`reviewed_by`; quyết định mở ở spec mục 10.
- **Đường duy nhất để đầu ra LLM chặn alert:** một verdict `legit` có confidence ánh xạ thành `dismiss`. Nếu candidate bị tiêm prompt và LLM trả `legit` tự tin thì không có alert. Giảm nhẹ: dữ kiện candidate vào prompt là dữ liệu có đóng khung, tool ghim account. **Chưa kiểm chứng với LLM thật.** Quyết định mở ở spec mục 10.
- **litellm OOM-kill ở 512m (và 900m)**: xem mục 4. Đừng hạ `mem_limit`.
- **Đường verdict `error`**: lỗi gọi LLM (mạng, 5xx, quá hạn) hoặc phản hồi không parse được -> `decision=error`, `confidence=0` thay vì làm chết job. Nghĩa là "chưa có kết luận", KHÔNG phải kết luận; candidate đó không tự thử lại. SINK ánh xạ nó thành `review`. Chỉ lỗi UnknownHost (litellm dừng) đã kiểm trực tiếp; 5xx và quá hạn chưa kiểm (`flink-agents-run.md` mục 2b). Tăng tỉ lệ lỗi thấy ngay ở hai truy vấn dưới đây.
- **Tiering**: độ trễ quan sát 17-50s (vòng tiering 60s); mục tiêu freshness 30s **chưa được chứng minh**. Smoke 2026-11-28: Trino khớp Postgres sau 2s vì nửa lake chạy sau nửa alerts (đã trôi hàng phút).
- DETECT đọc `fraud.transactions` bằng `scan.startup.mode=earliest` (WORKAROUND: Flink thiếu credential S3 để đọc hybrid lake+log); dữ liệu hết retention log Fluss sẽ không được đọc lại (retention chưa kiểm).
- Dữ liệu đến trễ hơn watermark 5s bị luật event-time bỏ qua; generator giữ `created_at` trong [now - 2s, now].

### Truy vấn: tỉ lệ verdict `error` cao?

Chính xác (verdict thô, độ trễ tiering 17-50s) qua Trino:

```bash
python3 - <<'EOF'
import json, time, urllib.request
sql = """SELECT count_if(decision = 'error') AS errors, count(*) AS total,
  round(100.0 * count_if(decision = 'error') / count(*), 1) AS error_pct
FROM lake.fraud.verdicts WHERE decided_at > current_timestamp - INTERVAL '1' HOUR"""
req = urllib.request.Request("http://localhost:18080/v1/statement", data=sql.encode(), method="POST", headers={"X-Trino-User": "ops"})
while True:
    page = json.loads(urllib.request.urlopen(req, timeout=60).read())
    if "error" in page: raise SystemExit(page["error"]["message"])
    if page.get("data"): print(page["columns"] and [c["name"] for c in page["columns"]], page["data"])
    if "nextUri" not in page: break
    time.sleep(0.4); req = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": "ops"})
EOF
```

Xấp xỉ, ngay trong Postgres (không cần Trino): một verdict `error` luôn thành `review` với `confidence = 0`; một `fraud` dưới ngưỡng vẫn có confidence > 0, nên `review` + `confidence = 0` là dấu hiệu của `error` (một `fraud` với confidence đúng 0.0 cũng khớp, hiếm):

```bash
docker compose -f deploy/docker-compose.yml exec -T postgres psql -U fraud -d fraud -c "
SELECT count(*) FILTER (WHERE status = 'review' AND confidence = 0) AS error_like,
       count(*) AS total,
       round(100.0 * count(*) FILTER (WHERE status = 'review' AND confidence = 0) / NULLIF(count(*), 0), 1) AS error_pct
FROM shop.alerts WHERE created_at > now() - interval '1 hour';"
```

Cả hai truy vấn trên đã chạy thật ngày 2026-11-28. Trino: 8 `error` / 78 verdict (10,3%) với cửa sổ "1 giờ"; Postgres: 0 dòng trong 1 giờ (5 dòng `shop.alerts` còn lại đều từ 2026-11-26, 2 trong số đó là `review` confidence 0). Con số Trino gồm các lần thử lỗi (litellm dừng) của spike Task 6 và verdict giả `t7-`, nên 10% KHÔNG phải tỉ lệ lỗi vận hành. Chưa giải thích được vì sao cửa sổ 1 giờ trả nhiều dòng hơn số đếm 24 giờ đo lúc trước (6/60): nghi `decided_at` của dữ liệu test mang múi giờ/đồng hồ lệch; đừng tin tuyệt đối bộ lọc thời gian trên dữ liệu test. Chưa có ngưỡng cảnh báo được chọn: chọn theo tải thật.

## 6. Việc mở / chưa kiểm chứng

- `dbz_publication` (FOR ALL TABLES, còn từ v1) vẫn còn; chưa xoá theo chỉ thị. Replication slot `job_a_inbound` (còn từ v1) **không hoạt động** (`active=f`): slot không hoạt động giữ WAL của Postgres, cần xem xét xoá (chưa đo dung lượng WAL bị giữ).
- Postgres ngừng tạm thời: hành vi của CDC, SINK (JDBC retry mặc định) và HistoryTool **chưa kiểm**.
- SINK restart bằng savepoint: đã dừng bằng savepoint, nộp lại có `execution.state-recovery.path`, job RUNNING, `latest.restored.external_path` khớp, test `tests/test_alerts_e2e.py` 14/14 PASS sau đó. **Chưa đo** việc SINK có đọc lại toàn bộ log verdicts hay không, và khôi phục từ checkpoint sau crash (không phải stop có savepoint) chưa thử.
- AGENT: khôi phục từ savepoint và gọi LLM lặp khi job tự restart (Action State Store tắt) chưa kiểm; `uid` của operator chưa kiểm bằng restore.
- Ghim tài khoản của tool: **đã thấy trực tiếp** trên LLM thật rằng lời gọi tool ở lượt chat thứ hai mang `pinnedAccountId` do hệ thống điền, bằng chính `accountId` của candidate (sự kiện `_tool_request_event` trong event log của TaskManager: `{"limit":20,"accountId":"smoke-1b1b8dae-fraud0","pinnedAccountId":"smoke-1b1b8dae-fraud0"}`). **Chưa kiểm** trường hợp LLM đòi account khác (bị từ chối): LLM không làm thế trong lần chạy này; chỉ có unit test.
- Chưa kiểm: tải thật/throughput, giới hạn rate của 9router, 5xx và quá hạn từ litellm, tiêm prompt với LLM thật, chất lượng quyết định.
- Fluss `transactions` có bản trùng từ các lần nộp ingest không savepoint trước đó (đo 2026-11-28: 382 dòng / 352 `transaction_id` khác nhau, Postgres 171); chưa tách phần do khôi phục savepoint lần này.
- Slot `fraud_accounts`/`fraud_transactions` đang dùng `shop_publication`; replication slot không dùng sẽ giữ WAL: kiểm `pg_replication_slots` định kỳ.
- **Credential Silo khai ở hai nơi.** `deploy/lakekeeper/create-default-warehouse.json` ghi cứng `access-key-id` / `secret-access-key` (JSON không có comment, và chưa dùng template). Chúng PHẢI bằng `SILO_ROOT_USER` / `SILO_ROOT_PASSWORD` trong `deploy/.env` (mặc định compose: `fraud` / `fraud-local-only`). Lệch nhau thì Lakekeeper/Fluss tiering gọi Silo bị từ chối (dự kiến 403 ở tiering; chưa tái hiện lỗi này). Warehouse chỉ được tạo một lần, nên đổi credential sau đó phải xoá/tạo lại warehouse.
- **Múi giờ SINK.** `jobs/sql/30_alerts.sql` ghim `table.local-time-zone=UTC` và ghi `decided_at` thành `TIMESTAMP(3)` (không múi giờ; JDBC không nhận `TIMESTAMP_LTZ`), tức giờ UTC. Cột `shop.alerts.created_at` là `timestamptz`, nên dòng đúng chỉ khi `TimeZone` của phiên Postgres là UTC: giá trị `TIMESTAMP` không múi giờ được diễn giải theo múi giờ phiên. Đo 2026-11-28: `SHOW timezone` trên container postgres = `UTC` (mặc định image; compose không đặt). Đổi múi giờ máy chủ Postgres hoặc role sẽ làm lệch `created_at`.
- **Ngoại lệ đã biết (không sửa):** (1) literal trong mạng compose `postgres:5432` ở `jobs/sql/10_ingest.sql` và URL JDBC của `jobs/sql/30_alerts.sql`; (2) dòng test với tiền tố `t5-`, `t6-spike-`, `t6fix-`, `t7-` còn trong Fluss/Iceberg (log không xoá được dòng); (3) một lệnh `make smoke` liền (cả hai nửa) chưa bao giờ chạy thành công trên máy này, chỉ chạy hai nửa riêng (mục 7); (4) CI (`.github/workflows/ci.yml`) chưa từng chạy trên GitHub.
- **Image Flink không đồng bộ với `deploy/flink/Dockerfile` (đo 2026-11-28, chỉ đọc `docker image inspect` và `ls /opt/flink/lib`).** Nội dung Dockerfile đổi lần cuối ở commit 101fe98 (thêm jar `openlineage-java-1.32.0`; commit sau chỉ sửa comment). `fraud-taskmanager-1` (image tạo 11:43) và `fraud-sql-gateway-1` (11:10, build từ working tree trước commit) CÓ jar này; **`fraud-jobmanager-1` và `fraud-tiering` chạy image cũ** (tạo 2026-11-27 01:46, không có jar; image tag `fraud-jobmanager`/`fraud-tiering` trên đĩa cũng là bản cũ). Chạy image cũ: cần `docker compose -f deploy/docker-compose.yml build` rồi recreate jobmanager và tiering. Chưa làm vì recreate jobmanager làm mất job đang chạy (savepoint trước, mục 2). Tác động chưa kiểm: jar theo spike `sink-alerts.md` chỉ cần ở phía SQL Gateway lúc nộp INSERT jdbc, nên có thể vô hại cho jobmanager; chưa chứng minh.
- **Mặc định cổng.** Mặc định trong mã (`scripts/run_sql.py`, `scripts/smoke.py`, `scripts/smoke.sh`, `tests/*e2e*.py`) là cổng host của máy này (18080/18081/18083), khớp `deploy/.env` và bảng cổng ở đầu runbook. `deploy/.env.example` và mặc định `${..._PORT:-...}` trong compose dùng cổng gốc (8080/8081/8083, 5432, 4000, 9123, 9000, 8181): chỉ khác khi tạo `.env` từ mẫu mà không đổi cổng; khi đó phải đặt `SQL_GATEWAY_URL`, `FLINK_REST_URL`, `TRINO_URL` (mẫu đã có đúng các biến này) cho khớp.

## 7. Kết quả smoke thực tế (2026-11-28)

Máy chỉ đủ RAM chạy hai nửa riêng (Trino và litellm không cùng chạy; mục 4), nên đã chạy `make smoke ARGS="--phase alerts"` rồi `make smoke ARGS="--phase lake --run-id <id>"`, không phải một lệnh `make smoke` liền. Một lệnh `make smoke` đủ cả hai nửa chưa được chạy thành công trên máy này vì preflight thất bại (Trino dừng) như thiết kế.

```
$ make smoke ARGS="--phase alerts --run-id 1b1b8dae"
[smoke] seed: 2 account gian lận, 3 bình thường, 8 giao dịch (tiền tố smoke-1b1b8dae-)
[smoke] seed: chờ 9s rồi gửi giao dịch đẩy watermark của DETECT
[smoke] fraud-alerts: đủ dòng sau 29s
[smoke]   smoke-1b1b8dae-fraud0 -> status=alert confidence=0.95
[smoke]   smoke-1b1b8dae-fraud1 -> status=alert confidence=0.95
SMOKE PHASE alerts OK run_id=1b1b8dae (38s)

$ make smoke ARGS="--phase lake --run-id 1b1b8dae"
[smoke] lake-parity: Trino = Postgres = 9 dòng sau 2s
[smoke] normal-quiet: account bình thường không có dòng alerts
[smoke] dọn dẹp dòng Postgres của smoke-1b1b8dae-
SMOKE OK (3s)
```

Độ trễ quan sát: hai candidate -> hai verdict `fraud 0.95` sau ~20s và ~25s kể từ lúc AGENT nhận input (thấp hơn mốc 40-73s của spike S4; hai candidate, route 9router nhanh hơn lúc đó). Chỉ một mẫu, không phải SLA.
