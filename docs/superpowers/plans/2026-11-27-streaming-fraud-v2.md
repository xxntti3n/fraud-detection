# Streaming fraud detection v2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dựng lại data plane fraud: Postgres → Flink CDC → Fluss → Flink SQL (luật) → Flink Agents (verdict) → Postgres `alerts`, Fluss tự tiering sang Iceberg.

**Architecture:** Xoá toàn bộ code ứng dụng v1 (control, web, job SQL/agent cũ), giữ hạ tầng docker (Fluss, Silo, Lakekeeper, Flink, Trino, Postgres, litellm). Làm theo thứ tự spike-trước: mỗi task chứng minh một điểm "chưa kiểm chứng" của spec rồi mới xây tiếp. UI làm lại ở spec/plan riêng, không nằm trong plan này.

**Tech Stack:** Flink 2.2.1, Fluss 1.0.0, Flink CDC 3.7.0 (`postgres-cdc` 3.7.0-2.2), Flink Agents 0.3.0, Iceberg 1.12 + Lakekeeper, Postgres, Java 17+ (jobs/agent), Python 3 stdlib (generator).

**Spec:** `docs/superpowers/specs/2026-11-26-streaming-fraud-flow-v2-design.md` (§8 là danh sách điểm cần chứng minh).

## Global Constraints

- Mỗi version đã chốt: Flink `2.2.1`, Fluss `1.0.0`, Flink CDC `3.7.0`, Flink Agents `0.3.0`. Không nâng.
- Code của mình **không** ghi Iceberg; chỉ Fluss tiering ghi (`table.datalake.enabled=true`).
- Đầu vào agent là bảng **log** (insert-only), keyed theo `account_id`.
- Quyết định alert do code cố định áp ngưỡng cấu hình; LLM không tự đóng/mở alert.
- Không hardcode ngưỡng/URL/khoá; dùng cấu hình hoặc hằng có tên.
- Colima 6GiB: stack delibi phải tắt khi chạy stack fraud (đã bị OOM exit 137 trước đó).
- Host ports fraud: web bỏ; control bỏ; trino 18080, flink 18081, gateway 18083, lakekeeper 18181, silo 19000, fluss 19123, postgres 15432, litellm 14000.
- Backup v1 đã có: `~/Desktop/fraud-detection-v1-backup-20261127.tar.gz` (gồm file chưa commit).

## Review Focus

- Giao dịch trùng `transaction_id` do CDC replay/snapshot lại: không được sinh candidate hai lần cho cùng một giao dịch.
- Tài khoản không có trong `ods.accounts` (lookup join không khớp): candidate vẫn phải ra (LEFT JOIN), tên rỗng.
- LLM trả JSON sai schema hoặc timeout: không được làm job chết; ghi verdict `decision=error`, rơi vào hàng chờ người duyệt.
- Giao dịch đến trễ quá watermark: không làm sai kết quả luật đã phát; chỉ bị bỏ khỏi cửa sổ.
- Job restart từ checkpoint: không sinh alert trùng (khoá `verdict_id` = `candidate_id`, sink upsert).

---

### Task 1: Dọn sạch v1

**Files:**
- Delete: `control/`, `web/`, `spike/`, `tests/`, `scripts/{deploy_job_a.py,smoke.py,smoke.sh,e2e_check.py}`, `jobs/sql/`, `jobs/sql-tests/`, `jobs/agent/src/`, `deploy/control/`, `deploy/web/`, `docs/ops/runbook.md`, `docs/superpowers/plans/2026-11-25-fraud-detection-v1.md`, `.github/workflows/ci.yml` (viết lại ở Task 9)
- Keep: `deploy/` (trừ control/web), `jobs/pom.xml`, `jobs/agent/pom.xml`, `docs/spikes/`, `docs/ops/{9router,flink-agents}.md`, `docs/superpowers/specs/`, `scripts/generator.py` (sẽ viết lại ở Task 2)
- Modify: `deploy/docker-compose.yml` (bỏ service `control`, `web`), `Makefile` (còn `up down logs test lint smoke`; `test`/`lint`/`smoke` tạm in "chưa có"), `jobs/pom.xml` (bỏ module `sql-tests`)

- [ ] **Step 1: Chốt backup còn đó**

Run: `tar tzf ~/Desktop/fraud-detection-v1-backup-20261127.tar.gz | grep -c 'deploy/docker-compose.yml'`
Expected: `1`

- [ ] **Step 2: Xoá các đường dẫn ở mục Delete bằng `git rm -r` cho file tracked, `rm -rf` cho file untracked**

- [ ] **Step 3: Sửa `deploy/docker-compose.yml`, `Makefile`, `jobs/pom.xml` như mục Modify**

- [ ] **Step 4: Compose còn hợp lệ**

Run: `set -a && . deploy/.env && set +a && docker compose -f deploy/docker-compose.yml config -q && echo OK`
Expected: `OK`

- [ ] **Step 5: Commit** `chore: xoá v1 (control, web, job cũ) trước khi dựng lại v2`

### Task 2: Postgres nguồn + bộ sinh dữ liệu

**Files:**
- Create: `deploy/postgres/init/02-source.sql` (schema `shop`: `accounts`, `transactions`; `wal_level=logical` đã/phải bật — kiểm trong compose; publication cho CDC)
- Create: `scripts/generator.py`, `tests/test_generator.py`

**Interfaces:**
- Produces: bảng `shop.accounts(account_id text PK, name text, country text, updated_at timestamptz)`, `shop.transactions(transaction_id text PK, account_id text, amount numeric(12,2), merchant text, country text, created_at timestamptz)`; hàm `generate_batch(rng: random.Random, now: datetime, accounts: list[str]) -> list[Transaction]` và `FRAUD_LABEL` trong `Transaction.is_fraud` (chỉ để kiểm recall, không ghi vào DB).

- [ ] **Step 1: Test** `test_generate_batch_contains_labeled_fraud_pattern`: với `Random(1)`, 20 account, sinh 200 giao dịch → có ≥1 cặp (nhỏ <1000, lớn >5_000_000 VND-quy-đổi do hằng `LARGE_AMOUNT`) cùng account trong 60 giây, đều `is_fraud=True`; `test_generate_batch_deterministic`: cùng seed ra cùng kết quả.
- [ ] **Step 2: Run** `python3 -m pytest tests/test_generator.py -q` → FAIL (chưa có module).
- [ ] **Step 3: Implement** `generator.py` bằng stdlib (`random`, `datetime`, `dataclasses`, ghi bằng `psycopg` nếu có sẵn, không thì `psql` qua subprocess — chọn cái project đã có trong `control` cũ? control đã xoá nên dùng `psql`); tham số `--rate`, `--fraud-ratio` qua argparse.
- [ ] **Step 4: Run** lại → PASS.
- [ ] **Step 5: Up Postgres, nạp schema, sinh 50 giao dịch**

Run: `make up` rồi `python3 scripts/generator.py --count 50` rồi `docker compose -f deploy/docker-compose.yml exec postgres psql -U fraud -c "select count(*) from shop.transactions"`
Expected: `50`
- [ ] **Step 6: Commit**

### Task 3: Spike S1+S2 — CDC → Fluss, log hay PK (điểm §8.1)

**Files:**
- Create: `jobs/sql/00_catalog.sql`, `jobs/sql/10_ingest.sql`, `docs/spikes/2026-11-27-cdc-fluss-shape.md`
- Create: `scripts/run_sql.py` (đưa file SQL vào SQL Gateway `:18083`, tách statement, in job id)

**Interfaces:**
- Produces: catalog `fluss` (db `fraud`); bảng `fluss.fraud.accounts` (PK `account_id`), `fluss.fraud.transactions`; job ingest chạy được. Spike ghi kết luận: bảng giao dịch là log hay PK, và `MATCH_RECOGNIZE`/window có chạy trên nó không.

- [ ] **Step 1: Thử (a)** — `transactions` là bảng log; nguồn `postgres-cdc` lọc chỉ insert (`'debezium.skipped.operations'='u,d'` nếu connector hỗ trợ — kiểm tên option trong doc CDC 3.7 trước khi dùng). Chạy `10_ingest.sql`, sinh 50 giao dịch.
- [ ] **Step 2: Kiểm** `select count(*) from fluss.fraud.transactions` qua SQL Gateway = 50 và một câu `MATCH_RECOGNIZE` thử (small→large trong `WITHIN INTERVAL '1' MINUTE`) trả ≥1 dòng với dữ liệu có cài mẫu gian lận.
- [ ] **Step 3: Nếu (a) không được**, thử (b) bảng PK + đọc changelog, ghi lại lỗi nguyên văn. Chốt phương án vào spike doc và cập nhật §4/§8.1 của spec.
- [ ] **Step 4: Commit** (kèm spike doc)

### Task 4: Spike S3 — tiering sang Iceberg qua Lakekeeper + Silo (điểm §8.3)

**Files:**
- Modify: `deploy/docker-compose.yml` (cấu hình coordinator `datalake.format=iceberg`, `datalake.iceberg.type=rest`, `datalake.iceberg.uri`, `warehouse`, `s3.endpoint`, `s3.path-style-access`; thêm service `tiering` chạy `fluss-flink-tiering-1.0.0.jar`), `deploy/flink/Dockerfile` (thêm jar tiering nếu cần)
- Create: `docs/spikes/2026-11-27-tiering-iceberg.md`

**Interfaces:**
- Consumes: bảng Fluss từ Task 3. Produces: bảng Fluss `fraud.transactions` có `table.datalake.enabled=true`, `table.datalake.freshness='30s'`; bảng Iceberg cùng tên đọc được qua Trino.

- [ ] **Step 1: Bật `table.datalake.enabled` trên `transactions`** (tạo lại bảng, vì cần bật lúc tạo — kiểm doc Fluss `iceberg.md` xem có `ALTER` được không).
- [ ] **Step 2: Chạy tiering job**; xử lý lỗi Java 17/Iceberg 1.12 vs 1.10.1 bundle (spec §7). Ghi nguyên văn lỗi và cách sửa.
- [ ] **Step 3: Kiểm** (đợi ≥ freshness + 1 vòng)

Run: `curl -s -X POST localhost:18080/v1/statement -H 'X-Trino-User: t' -d 'select count(*) from lake.fraud.transactions'` (đi theo `nextUri` tới khi có `data`)
Expected: số dòng > 0 và khớp Postgres.
- [ ] **Step 4: Nếu không đạt sau 2 lần sửa có căn cứ**, dừng và báo user (không đổi sang tự ghi Iceberg — vi phạm Global Constraints).
- [ ] **Step 5: Commit**

### Task 5: Job DETECT — luật SQL → `dwd.candidates`

**Files:**
- Create: `jobs/sql/20_detect.sql`, `jobs/sql/rules/small_then_large.sql`, `jobs/sql/rules/burst_count.sql`
- Test: `tests/test_detect_e2e.py`

**Interfaces:**
- Consumes: `fluss.fraud.transactions`, `fluss.fraud.accounts`.
- Produces: bảng log `fluss.fraud.candidates(candidate_id STRING, rule STRING, account_id STRING, account_name STRING, evidence STRING /*JSON*/, detected_at TIMESTAMP_LTZ(3))`; `candidate_id` = hash của (rule, account_id, transaction_id kích hoạt) để cùng một giao dịch không ra hai candidate (Review Focus 1).

- [ ] **Step 1: Test** `test_labeled_fraud_becomes_candidate`: chạy generator với seed cố định, đợi, kiểm mọi account có mẫu `is_fraud` đều có ≥1 candidate; `test_no_duplicate_candidate_on_replay`: ghi lại cùng giao dịch lần hai → số candidate không đổi; `test_unknown_account_still_emits`: giao dịch của account không có trong `accounts` → candidate có `account_name` rỗng.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Viết hai luật** (small→large bằng `MATCH_RECOGNIZE ... WITHIN INTERVAL '1' MINUTE`; burst: đếm ≥ N trong cửa sổ HOP, N lấy từ tham số). Làm giàu bằng `LEFT JOIN accounts FOR SYSTEM_TIME AS OF proc_time`. Gộp trong một `STATEMENT SET`. Nếu Spike 3 cho thấy chia sẻ nguồn không xảy ra, ghi vào spec §8.4 (không sửa thiết kế).
- [ ] **Step 4: Run** → PASS.
- [ ] **Step 5: Commit**

### Task 6: Job AGENT — Flink Agents đọc candidates, ghi verdicts

**Files:**
- Create: `jobs/agent/src/main/java/.../AgentJob.java`, `FraudReviewAgent.java`, `Verdict.java`, `HistoryTool.java`; Test: `jobs/agent/src/test/java/.../VerdictParsingTest.java`, `HistoryToolTest.java`
- Modify: `deploy/litellm/config.yaml` nếu cần model alias; `deploy/.env` (`NINEROUTER_API_KEY` thật — **việc của user, tao không tự điền**)

**Interfaces:**
- Consumes: `fluss.fraud.candidates` (Task 5).
- Produces: bảng log `fluss.fraud.verdicts(verdict_id STRING /*= candidate_id*/, account_id STRING, decision STRING /*fraud|legit|error*/, confidence DOUBLE, reasons STRING, model STRING, decided_at TIMESTAMP_LTZ(3))`. `Verdict.parse(String json): Verdict` trả `decision=error`, `confidence=0` khi JSON sai/thiếu trường (Review Focus 3). `HistoryTool.recentTransactions(String accountId, int limit): String` (`@Tool`, chỉ đọc, `limit` bị chặn bởi hằng `MAX_HISTORY`).

- [ ] **Step 1: Test** `Verdict.parse` với JSON đúng, JSON thiếu `confidence`, chuỗi không phải JSON → ba kết quả như trên; `HistoryTool` với `limit` quá lớn bị cắt về `MAX_HISTORY`.
- [ ] **Step 2: Run** `cd jobs && mvn -q -pl agent test` → FAIL.
- [ ] **Step 3: Implement** theo docs Flink Agents: `AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv).fromTable(candidates, keySelector).apply(agent).toTable(schema)`; `ReActAgent` với chat model qua litellm, `output_schema` = `Verdict`; chạy async mặc định, đặt `max-in-flight-input-records` và `num-async-threads` qua cấu hình job, UID operator cố định. Action State Store **không bật** (spec §4).
- [ ] **Step 4: Run** unit test → PASS.
- [ ] **Step 5: Spike S4** — chạy job với LLM thật trên 3 candidate; ghi vào `docs/spikes/2026-11-27-flink-agents-run.md`: chạy được hay lỗi gì trên Flink 2.2 + log table Fluss. Nếu chưa có `NINEROUTER_API_KEY` thì dừng ở đây và báo user.
- [ ] **Step 6: Commit**

### Task 7: Job SINK — ngưỡng cố định → Postgres `alerts`

**Files:**
- Create: `deploy/postgres/init/03-alerts.sql`, `jobs/sql/30_alerts.sql`
- Test: `tests/test_alerts_e2e.py`

**Interfaces:**
- Consumes: `fluss.fraud.verdicts`. Produces: bảng Postgres `alerts(alert_id text PK /*= verdict_id*/, account_id, status text /*alert|review|dismiss*/, confidence, reasons, created_at)`; ánh xạ: `decision='fraud' AND confidence >= ALERT_MIN_CONFIDENCE` → `alert`; `decision='error'` hoặc fraud dưới ngưỡng → `review`; còn lại → `dismiss`. Ngưỡng là tham số của `30_alerts.sql` (mặc định `0.8`, theo spec §3 bản trước, đặt tên hằng).

- [ ] **Step 1: Test** chèn thẳng verdict giả vào Fluss (ba trường hợp trên) → `alerts` có đúng `status`; chèn lại cùng `verdict_id` → vẫn một dòng (Review Focus 5).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** bằng JDBC sink upsert (connector đã có trong image). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit**

### Task 8: End-to-end + runbook

**Files:**
- Create: `scripts/smoke.py` (stdlib), `scripts/smoke.sh`, `docs/ops/runbook.md`; Modify: `Makefile` (`smoke`, `test`)

- [ ] **Step 1: smoke.py**: sinh giao dịch có nhãn → đợi `alerts` có dòng cho account gian lận (timeout cấu hình) → đợi Trino đọc được `lake.fraud.transactions` khớp số dòng Postgres → in `SMOKE OK` hoặc `FAIL <bước>`.
- [ ] **Step 2: Run** `make smoke` → `SMOKE OK`.
- [ ] **Step 3: Đo bộ nhớ** `docker stats --no-stream` khi toàn bộ job chạy; ghi vào runbook (spec §8.5). Vượt 6GiB thì báo user, không tự giảm tính năng.
- [ ] **Step 4: Commit**

### Task 9: CI + dọn spec

**Files:**
- Create: `.github/workflows/ci.yml` (chỉ còn job `agent` Java + `generator` pytest)
- Modify: `docs/superpowers/specs/2026-11-26-streaming-fraud-flow-v2-design.md` (§8: điền kết quả spike, bỏ mục đã chứng minh), `README.md`

- [ ] **Step 1:** Viết lại CI, chạy `mvn -B test` và `python3 -m pytest tests -q` cục bộ trước.
- [ ] **Step 2:** Cập nhật spec/README theo kết quả thật. **Step 3: Commit**

---

## Self-review

- **Spec coverage:** CDC→Fluss (T3), tiering→Iceberg (T4), luật+lookup join+candidates (T5), agent+verdict+tool+schema (T6), ngưỡng cố định→alerts (T7), nguồn dữ liệu giả (T2), bỏ v1 (T1), §8.1–8.5 có spike ở T3/T4/T5/T6/T8, §8.6 ở T6 step 5. Không có task UI (spec nói riêng).
- **Chưa chắc, cố ý để spike quyết:** tên option CDC lọc insert (T3), `ALTER` bật datalake (T4), tên package Java (T6 dùng `...` — implementer chọn theo `jobs/agent/pom.xml`).
- **Rủi ro lớn nhất:** T4 và T6 step 5; nếu một trong hai fail, thiết kế phải quay lại bàn với user chứ không đổi hướng âm thầm.
