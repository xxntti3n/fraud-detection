# Fraud Detection Platform v1 — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship v1: analyst tạo rule trong UI, mỗi rule thành một Flink SQL job chấm trên luồng sự kiện, hit lưu vào Iceberg, candidate được một Flink Agents job chấm bằng LLM qua LiteLLM, analyst chốt alert.

**Architecture:** Control plane (Postgres + FastAPI) sinh SQL từ form, validate bằng `EXPLAIN`, submit qua Flink SQL Gateway. Data plane toàn bộ là Flink SQL job: Job A ingest (CDC + Fluss → Iceberg + `events_normalized`), mỗi rule một Job B, Job C là Flink Agents. Không có rule engine, window, aggregate, hay consumer tự viết.

**Tech Stack:** Flink 2.3.0 + SQL Gateway, Flink CDC 3.6.0-2.2, Iceberg 1.12.0, Fluss 1.0.0 (Table connector), Flink Agents 0.4, Java 17, Python 3.11 + uv (FastAPI, SQLAlchemy, Alembic), Postgres 17, Lakekeeper 0.13.6 + SeaweedFS, Trino 483, LiteLLM v1.111.0, Next.js 15 + TypeScript.

**Spec:** `docs/superpowers/specs/2026-11-25-fraud-detection-design.md`

## Global Constraints

- **Framework-first.** Không tự viết rule engine, window, aggregate, CDC connector, sink, hay agent loop. Nếu một việc phải tự viết, dừng lại và báo.
- Flink **2.3.0** + Flink SQL Gateway; Fluss **1.0.0** dùng qua `CREATE CATALOG fluss`; Iceberg **1.12.0** (`format-version=3`).
- Flink CDC **3.6.0-2.2**; Flink Agents **0.4** (`release-0.4.0`, `flink.version=2.3.0`).
- Python **3.11** + `uv`; Node **22** + Next.js 15 + TypeScript strict.
- LiteLLM **v1.111.0**; job C không biết provider, chỉ biết `base_url` của LiteLLM.
- Không Kafka, không RisingWave.
- Tối đa **50 rule** đang chạy; window tối đa **24h**, slide 1 phút.
- Rule mới **luôn** `mode=shadow`; đổi sang `enforce` bằng endpoint riêng.
- Mọi định danh (bảng, cột) đi vào SQL phải nằm trong whitelist của entity schema. Không nội suy chuỗi thô từ request.
- Không commit secret; chỉ `.env.example`.
- Commit message không kèm trailer `Co-Authored-By`.

## Review Focus

Năm lỗi dễ lọt, mỗi lỗi có test ở task sở hữu code:

1. **Rule không khớp event nào** — job phải chạy, ghi 0 hit, không chết, không ghi row rỗng. (Task 6)
2. **Cùng `event_id` đến hai lần** — phải ra đúng **một** hit, không nhân đôi count. (Task 6)
3. **Sửa rule khi job đang chạy** — job version cũ phải bị cancel; không được tồn tại hai version cùng ghi hit. (Task 4)
4. **LLM trả JSON hỏng hoặc timeout** — phải thành `decision=needs_review` + `llm_error`, alert đúng **một** dòng, không mất candidate. (Task 7)
5. **Rule `shadow` bắn** — có hit trong `gold.rule_hits`, **không** có row trong `detect_candidates`. (Task 6)

---

## File Structure

```
fraud-detection/
├── Makefile, .env.example, README.md
├── .github/workflows/ci.yml
├── docs/{superpowers/{specs,plans},spikes,ops}
├── control/                         # control plane
│   ├── pyproject.toml, alembic.ini, migrations/
│   ├── fraud_control/
│   │   ├── config.py, db.py, models.py
│   │   ├── rule_sql.py              # form -> SQL (phần duy nhất "tự viết", có test injection)
│   │   ├── sql_gateway.py           # client REST của Flink SQL Gateway
│   │   ├── api/{main,rules,entities,sources,alerts,traffic,ingest,backtests}.py
│   │   └── cli.py
│   └── tests/
├── jobs/                            # data plane
│   ├── pom.xml (parent)
│   ├── sql/                         # DDL + SQL mẫu cho Job A, fixture cho test SQL
│   ├── sql-tests/                   # JUnit chạy SQL bằng TableEnvironment
│   └── agent/                       # Job C: Flink Agents
├── web/                             # Next.js
├── scripts/{generator.py,e2e_check.py,smoke.sh}
└── deploy/{docker-compose.yml,litellm/config.yaml,fluss/bootstrap.sql}
```

Không còn `engine/`, `ingest/`, `detect/` dạng Java: Job A và Job B là SQL + một submitter chung ở `control`. Java chỉ còn `agent/` và `sql-tests/`.

---

### Task 0: Spike — ba câu hỏi phải trả lời trước khi viết dòng nào

**Files:**
- Create: `docs/spikes/2026-11-26-flink-sql-stack.md`
- Create: `spike/docker-compose.yml`, `spike/bootstrap.sql`

**Interfaces:**
- Produces: ba kết luận go/no-go + image tag + cú pháp catalog chính xác, dùng lại ở Task 1/5/6.

- [ ] **Step 1: Dựng Flink 2.3 + Fluss 1.0.0 + SQL Gateway**

Compose tối thiểu: JobManager, TaskManager, SQL Gateway, ZooKeeper, Fluss coordinator + tablet. Tag lấy từ release thật (`https://github.com/apache/flink/releases/tag/release-2.3.0`, `.../fluss/releases/tag/v1.0.0`), không đoán.

- [ ] **Step 2: Trả lời câu 1 — Fluss đọc/ghi được từ Flink SQL không**

```sql
CREATE CATALOG fluss WITH ('type'='fluss', 'bootstrap.servers'='fluss-coordinator:9123');
CREATE DATABASE IF NOT EXISTS fluss.fraud;
CREATE TABLE fluss.fraud.spike_log (id STRING, ts TIMESTAMP_LTZ(3));
INSERT INTO fluss.fraud.spike_log VALUES ('a', CURRENT_TIMESTAMP);
SELECT * FROM fluss.fraud.spike_log;
```
Expected: insert và select chạy. Ghi cú pháp thật vào file spike. Nếu fail vì catalog/connector không đủ: **dừng, báo** — fallback duy nhất là Kafka (có Table connector trưởng thành), vì luật framework-first cấm tự viết Table connector.

- [ ] **Step 3: Trả lời câu 2 — SQL Gateway submit được streaming job từ REST**

```bash
SID=$(curl -s -X POST localhost:8083/v1/sessions -d '{"properties":{"execution.target":"remote"}}' | jq -r .session_handle)
curl -s -X POST localhost:8083/v1/sessions/$SID/statements -d '{"statement":"INSERT INTO fluss.fraud.spike_log SELECT CAST(RANDOM() AS STRING), CURRENT_TIMESTAMP FROM (VALUES (1))"}'
```
Expected: trả về `operation_handle`, và `flink list` thấy một RUNNING job. Ghi lại endpoint + payload chính xác.

- [ ] **Step 4: Trả lời câu 3 — exactly-once qua checkpoint**

Chạy job sinh 100k bản ghi với checkpoint 5s; `docker kill` TaskManager giữa chừng; restart; đếm:
```sql
SELECT COUNT(*) AS total, COUNT(DISTINCT id) AS distinct_id FROM fluss.fraud.spike_log;
```
Ghi ba số vào file spike. Nếu `total != distinct`: ghi rõ và chốt phương án dedupe ở tầng đọc (view `ROW_NUMBER` của Task 6 đã làm việc này).

- [ ] **Step 5: Chốt và commit**

File spike kết luận: dùng được / không, kèm tag image và mọi cú pháp đã xác nhận.

```bash
git add spike docs/spikes && git commit -m "spike: verify flink sql gateway + fluss table connector"
```

---

### Task 1: Repo + scaffold + xác nhận 9router

**Files:**
- Create: `README.md`, `.gitignore`, `.env.example`, `Makefile`, `.github/workflows/ci.yml`
- Create: `docs/ops/9router.md`
- Copy: spec + plan vào `docs/superpowers/`

**Interfaces:**
- Produces: repo + toàn bộ biến env mà các task sau đọc.

- [ ] **Step 1: Tạo repo**

```bash
mkdir -p fraud-detection && cd fraud-detection && git init
gh repo create fraud-detection --private --source=. --remote=origin
mkdir -p control worker web jobs scripts deploy docs/superpowers/{specs,plans} docs/ops
```

- [ ] **Step 2: Viết `.env.example`**

```
APP_NAME=Fraud Detection
POSTGRES_URL=postgresql+psycopg://fraud:fraud@localhost:5432/fraud
POSTGRES_JDBC_URL=jdbc:postgresql://postgres:5432/fraud
FLUSS_BOOTSTRAP=fluss-coordinator:9123
SQL_GATEWAY_URL=http://sql-gateway:8083
ICEBERG_CATALOG_URI=http://lakekeeper:8181/catalog
ICEBERG_WAREHOUSE=fraud
S3_ENDPOINT=http://seaweedfs:8333
TRINO_URL=http://trino:8080
LITELLM_BASE_URL=http://litellm:4000
LITELLM_API_KEY=sk-changeme
NINEROUTER_BASE_URL=
NINEROUTER_API_KEY=
JWT_SECRET=changeme
```

- [ ] **Step 3: Xác nhận 9router**

```bash
curl -s "$NINEROUTER_BASE_URL/v1/models" -H "Authorization: Bearer $NINEROUTER_API_KEY"
```
Expected: JSON có `data[].id`. Ghi base URL + model vào `docs/ops/9router.md`. Fail → **dừng**, báo người dùng.

- [ ] **Step 4: Makefile + CI**

Target `up`, `down`, `test`, `lint`, `seed`, `smoke`. CI: `control` (pytest), `jobs` (`mvn test`), `web` (`npm run build && npm test`).

- [ ] **Step 5: Verify + commit**

```bash
docker compose -f deploy/docker-compose.yml config -q && echo OK
git add -A && git commit -m "chore: scaffold repo, ci, env contract" && git push -u origin main
```

---

### Task 2: Control DB

**Files:**
- Create: `control/pyproject.toml`, `control/fraud_control/{db,models,config}.py`
- Create: `control/alembic.ini`, `control/migrations/versions/0001_init.py`
- Test: `control/tests/conftest.py`, `control/tests/test_schema.py`

**Interfaces:**
- Produces: `session_factory(url) -> sessionmaker`, `Base`, và các model `EntityType, Source, Rule, RuleVersion, RuleDeployment, Backtest, Alert, User` đúng spec §7.

- [ ] **Step 1: Viết test**

```python
def test_rule_version_row_cannot_be_updated(session): ...   # trigger append-only -> IntegrityError
def test_alert_upsert_by_verdict_id_keeps_one_row(session):
    session.merge(Alert(verdict_id="v1", decision="confirm", ...)); session.commit()
    session.merge(Alert(verdict_id="v1", decision="dismiss", ...)); session.commit()
    assert session.query(Alert).count() == 1
```

- [ ] **Step 2: Chạy để fail**

Run: `cd control && uv run pytest tests/test_schema.py -v` → FAIL chưa có bảng.

- [ ] **Step 3: Viết models + migration**

8 bảng theo spec §7; trigger `BEFORE UPDATE OR DELETE ON rule_versions` raise; PK `alerts.verdict_id`; index `rule_deployments(status)`, `alerts(status, created_at)`.

- [ ] **Step 4: Chạy**

Run: `cd control && uv run alembic upgrade head && uv run pytest tests/test_schema.py -v` → 2 passed.

- [ ] **Step 5: Commit**

```bash
git add control && git commit -m "feat(control): control-plane schema"
```

---

### Task 3: Sinh SQL từ form (phần duy nhất tự viết — phải test injection)

**Files:**
- Create: `control/fraud_control/rule_sql.py`
- Create: `jobs/sql/fixtures/rule_shadow.sql`, `rule_enforce.sql` (sinh ra bởi test, dùng ở Task 6)
- Test: `control/tests/test_rule_sql.py`

**Interfaces:**
- Produces:
  ```python
  class RuleForm(BaseModel):        # entity, window{type,size}, all[conditions], aggregate{count?,sum?}
      ...
  class RuleSql(BaseModel):
      view_sql: str                 # CREATE TEMPORARY VIEW hits AS ...
      hit_insert: str
      candidate_insert: str | None  # None khi mode=shadow
      statements: list[str]         # [view_sql, hit_insert, candidate_insert?]
  def validate_form(form: dict, entity_schema: dict) -> RuleForm
  def build_rule_sql(rule: RuleForm, rule_id: str, version: int) -> RuleSql
  ```

- [ ] **Step 1: Viết test cấu trúc SQL**

```python
def test_shadow_rule_has_no_candidate_insert():
    sql = build_rule_sql(valid_form(mode="shadow"), "r1", 3)
    assert sql.candidate_insert is None and len(sql.statements) == 2

def test_enforce_rule_inserts_into_candidates():
    sql = build_rule_sql(valid_form(mode="enforce"), "r1", 3)
    assert "detect_candidates" in sql.candidate_insert and len(sql.statements) == 3

def test_sliding_window_uses_hop_with_one_minute_slide():
    sql = build_rule_sql(valid_form(window="sliding", size="10m"), "r1", 1)
    assert "HOP(TABLE events" in sql.view_sql and "INTERVAL '1' MINUTE" in sql.view_sql

def test_aggregate_condition_lands_in_having():
    sql = build_rule_sql(valid_form(count_gte=3, sum_gte=50_000_000), "r1", 1)
    assert "HAVING COUNT(*) >= 3" in sql.view_sql and "SUM(amount) >= 50000000" in sql.view_sql
```

- [ ] **Step 2: Viết test injection (quan trọng nhất)**

```python
@pytest.mark.parametrize("evil", [
    "amount; DROP TABLE x", "amount) OR (1=1", "amount' --", "1e9; SELECT * FROM secrets",
])
def test_identifier_not_in_entity_schema_is_rejected(evil):
    with pytest.raises(ValidationError):
        validate_form({**FORM, "all": [{"field": evil, "op": "gt", "value": 1}]}, SCHEMA)

def test_string_literal_is_escaped_not_interpolated():
    sql = build_rule_sql(valid_form(eq_value="pay'ment"), "r1", 1)
    assert "pay''ment" in sql.view_sql or "pay\\'ment" in sql.view_sql
    assert "pay'ment" not in sql.view_sql

def test_numeric_value_must_be_number():
    with pytest.raises(ValidationError):
        validate_form({**FORM, "all": [{"field": "amount", "op": "gt", "value": "1 OR 1=1"}]}, SCHEMA)
```

- [ ] **Step 3: Chạy để fail**

Run: `cd control && uv run pytest tests/test_rule_sql.py -v` → FAIL import.

- [ ] **Step 4: Cài đặt**

`validate_form` kiểm identifier với `^[a-z_][a-z0-9_]*$` **và** có trong `entity_schema["properties"]`; literal ép kiểu theo kiểu cột trong schema; chuỗi escape nháy đơn. `build_rule_sql` dựng HOP/TUMBLE, HAVING, và INSERT candidate chỉ khi `mode=enforce`.

- [ ] **Step 5: Sinh fixture cho Task 6**

```python
def test_emit_fixtures(tmp_path):   # ghi jobs/sql/fixtures/*.sql để JUnit đọc
```

- [ ] **Step 6: Chạy + commit**

Run: `cd control && uv run pytest tests/test_rule_sql.py -v` → tất cả pass.

```bash
git add control jobs/sql && git commit -m "feat(control): form-to-sql generator with injection guards"
```

---

### Task 4: Control API + SQL Gateway client

**Files:**
- Create: `control/fraud_control/sql_gateway.py`
- Create: `control/fraud_control/api/{main,rules,entities,sources,alerts,ingest,backtests}.py`
- Create: `control/fraud_control/auth.py`
- Test: `control/tests/test_api_rules.py`

**Interfaces:**
- Produces:
  ```python
  class SqlGateway:
      def explain(self, statements: list[str]) -> None      # raise SqlError(message)
      def submit(self, statements: list[str], name: str) -> str   # job_id
      def cancel(self, job_id: str) -> None
      def status(self, job_id: str) -> str                  # RUNNING|FINISHED|FAILED|CANCELED
  ```
- HTTP: `POST /api/rules` (luôn shadow), `PUT /api/rules/{id}`, `POST /api/rules/{id}/publish`, `POST /api/rules/{id}/stop`, `POST /api/rules/{id}/backtest`, `GET /api/rules/{id}/versions`, `POST /api/rulesets/...` bỏ, `GET/PATCH /api/alerts`, `POST /api/ingest/{source}`.

- [ ] **Step 1: Viết test vòng đời rule**

```python
def test_new_rule_is_always_shadow(client):
    r = client.post("/api/rules", json={**FORM, "mode": "enforce"}).json()
    assert r["mode"] == "shadow"

def test_publish_explains_then_submits(client, fake_gateway):
    rule = create_rule(client)
    res = client.post(f"/api/rules/{rule['id']}/publish")
    assert res.status_code == 200
    assert fake_gateway.explained[-1]           # EXPLAIN chạy trước
    assert res.json()["flink_job_id"] == fake_gateway.jobs[-1]

def test_publish_surfaces_sql_error_as_422(client, fake_gateway):
    fake_gateway.explain_error = SqlError("line 4: column 'amout' not found")
    res = client.post(f"/api/rules/{id}/publish")
    assert res.status_code == 422 and "amout" in res.text

def test_republish_cancels_previous_job(client, fake_gateway):
    rule = create_rule(client); first = client.post(f"/api/rules/{rule['id']}/publish").json()
    client.put(f"/api/rules/{rule['id']}", json={**FORM, "name": "v2"})
    second = client.post(f"/api/rules/{rule['id']}/publish").json()
    assert fake_gateway.cancelled == [first["flink_job_id"]]      # Review Focus #3
    assert second["flink_job_id"] != first["flink_job_id"]

def test_publish_rejects_51st_running_rule(client): ...           # 422
```

- [ ] **Step 2: Chạy để fail**

Run: `cd control && uv run pytest tests/test_api_rules.py -v` → FAIL.

- [ ] **Step 3: Cài đặt `sql_gateway.py`**

Dùng đúng endpoint đã xác nhận ở Task 0 Step 3. `explain` gọi `EXPLAIN <stmt>` cho từng câu và gom lỗi. `submit` mở session với `execution.target=remote`, chạy câu INSERT cuối cùng, trả `job_id` từ operation.

- [ ] **Step 4: Cài đặt API**

`POST /rules` lưu `form_json` + sinh SQL + lưu `rule_versions` version 1, `mode` bị ép `shadow`. `publish` = `explain` → `submit` → ghi `rule_deployments`. `stop` = `cancel`.

- [ ] **Step 5: Chạy toàn bộ + commit**

Run: `cd control && uv run pytest -v` → pass.

```bash
git add control && git commit -m "feat(control): rule api with sql gateway publish/stop"
```

---

### Task 5: Job A — ingest bằng SQL

**Files:**
- Create: `jobs/sql/00_catalog.sql`, `01_sources.sql`, `10_job_a.sql`
- Create: `control/fraud_control/api/ingest.py` (webhook → Fluss `events_inbound`)
- Test: `control/tests/test_api_ingest.py`, `jobs/sql-tests/src/test/java/.../JobASqlTest.java`

**Interfaces:**
- Produces: SQL đã chạy được cho Job A; `POST /api/ingest/{source}` trả 202.

- [ ] **Step 1: Viết test webhook**

```python
def test_unknown_source_is_404(client): ...
def test_missing_event_id_is_422(client): ...
def test_valid_event_is_published(client, fake_producer):
    assert client.post("/api/ingest/payments", json={"event_id": "e1", "amount": 100}).status_code == 202
```

- [ ] **Step 2: Viết `10_job_a.sql`**

`CREATE TEMPORARY TABLE` cho nguồn CDC (`connector='mysql-cdc'` hoặc `'postgres-cdc'`) và Fluss inbound; ba INSERT (bronze, silver upsert, `events_normalized`); nhánh lỗi parse đi `ops.dead_letter`.

- [ ] **Step 3: Chạy thử bằng SQL Gateway**

Run: `curl` submit `10_job_a.sql`; `flink list` thấy job RUNNING; bắn 1 webhook; `SELECT * FROM fluss.fraud.events_normalized` có 1 row.

- [ ] **Step 4: Test SQL trên dữ liệu bounded**

`JobASqlTest` dùng `TableEnvironment` + `fromElements`, thay nguồn bằng VALUES, assert số row bronze/silver/normalized.

- [ ] **Step 5: Commit**

```bash
git add jobs/sql control && git commit -m "feat: job a ingest in sql, webhook producer"
```

---

### Task 6: Job B — một rule, chạy thật

**Files:**
- Create: `jobs/sql/20_job_b_template.sql` (khung: catalog, view `events` dedupe, view `hits`, sink `rule_hits`, sink `detect_candidates`)
- Create: `jobs/sql-tests/src/test/java/.../RuleSqlTest.java`
- Test: đọc fixture `jobs/sql/fixtures/*.sql` do Task 3 sinh

**Interfaces:**
- Consumes: `RuleSql.statements` (Task 3), cú pháp catalog (Task 0).
- Produces: chứng minh một rule chạy đúng end-to-end.

- [ ] **Step 1: Viết test SQL đọc fixture**

```java
@Test void matchesThreeLargePaymentsInWindow() { /* 3 event 25tr trong 10' -> 1 hit */ }
@Test void emptyInputProducesNoHit() {            // Review Focus #1
    /* nguồn rỗng -> 0 row, job vẫn chạy */
}
@Test void duplicateEventIdCountsOnce() {          // Review Focus #2
    /* cùng event_id 3 lần -> với dedupe view còn 1 -> 0 hit */
}
@Test void shadowRuleWritesHitButNoCandidate() {   // Review Focus #5
    /* chạy fixture shadow, assert candidate sink rỗng */
}
```

- [ ] **Step 2: Chạy để fail**

Run: `cd jobs && mvn -q -pl sql-tests test -Dtest=RuleSqlTest` → FAIL chưa có fixture/test.

- [ ] **Step 3: Viết view dedupe + template**

View `events` dùng `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts_event) = 1` (spec §9), kèm `table.exec.state.ttl` đặt trong session config. Sink `rule_hits` = Iceberg; `detect_candidates` = Fluss.

- [ ] **Step 4: Chạy test**

Run: `cd jobs && mvn -q -pl sql-tests test` → 4 pass.

- [ ] **Step 5: Chạy một rule thật trên compose**

Publish qua API, bắn 3 event webhook, đợi ≤60s, `SELECT count(*) FROM lake.gold.rule_hits` qua Trino = 1.

- [ ] **Step 6: Commit**

```bash
git add jobs && git commit -m "feat(jobs): rule sql template with dedupe view"
```

---

### Task 7: Job C — Flink Agents

**Files:**
- Create: `jobs/agent/pom.xml`
- Create: `jobs/agent/src/main/java/com/example/fraud/agent/{AgentJob,FraudAgent,VerdictParser,Candidate,Verdict}.java`
- Test: `jobs/agent/src/test/java/com/example/fraud/agent/VerdictParserTest.java`, `AgentJobIT.java`

**Interfaces:**
- Consumes: `detect_candidates` (Fluss), LiteLLM `base_url`.
- Produces: `VerdictParser.parse(String llmOutput, String candidateId, String promptVersion) -> Verdict` (thuần, không Flink); `AgentJob.main(String[])`.

- [ ] **Step 1: Đọc API Flink Agents trước khi viết**

Đọc `docs/content/.../integrate_with_flink` của tag `release-0.4.0` để lấy đúng chữ ký `fromDataStream`/`apply`/`toDataStream` và cách khai báo chat-model `openai` với `base_url`. Ghi lại vào `docs/ops/flink-agents.md`. Không đoán method name.

- [ ] **Step 2: Viết test cho `VerdictParser`**

```java
@Test void parsesValidJson() { ... }
@Test void invalidJsonBecomesNeedsReview() {        // Review Focus #4
    Verdict v = VerdictParser.parse("not json", "c1", "v1");
    assertEquals("needs_review", v.decision());
    assertTrue(v.reasons().get(0).startsWith("llm_error:"));
}
@Test void missingFieldBecomesNeedsReview() { ... }
@Test void verdictIdIsStableForSameCandidateAndPrompt() { ... }
```

- [ ] **Step 3: Chạy để fail**

Run: `cd jobs && mvn -q -pl agent test -Dtest=VerdictParserTest` → FAIL compile.

- [ ] **Step 4: Cài đặt agent + job**

`FraudAgent` nhận candidate, dựng prompt (system nêu sản phẩm trung tính domain, cấm bịa; user chứa rule, window, n, total), gọi model, đưa output qua `VerdictParser`. Job: nguồn Fluss → `keyBy(entityId)` → `.apply(agent)` → hai sink: Iceberg `gold.verdicts`, JDBC `alerts` (upsert theo `verdict_id`).

- [ ] **Step 5: Chạy test**

Run: `cd jobs && mvn -q -pl agent test` → parser 4 pass; `-Dgroups=integration` 1 pass (cần compose + LiteLLM).

- [ ] **Step 6: Commit**

```bash
git add jobs/agent docs/ops && git commit -m "feat(agent): flink agents job with resilient verdict parsing"
```

---

### Task 8: Generator + E2E có nhãn

**Files:**
- Create: `scripts/generator.py`, `scripts/e2e_check.py`
- Test: `tests/e2e/test_generator.py`, `tests/e2e/test_pipeline.py`

**Interfaces:**
- Produces: `generator.py --days 30 --entities 5000 --fraud-rate 0.02 --seed 42 --sink webhook|mysql`; nhãn ghi bảng `labels(entity_id, event_id, is_fraud, pattern)`; `e2e_check.py --min-recall 0.9` exit 0/1.

- [ ] **Step 1: Viết test generator**

```python
PATTERNS = {"burst", "amount_spike", "new_device"}
def test_deterministic_with_seed(): ...
def test_injected_fraud_has_known_pattern(): ...
def test_burst_pattern_trips_its_rule(): ...   # 3 payment > 20tr trong 10' -> rule mẫu match
```

- [ ] **Step 2: Chạy để fail** → `uv run pytest tests/e2e/test_generator.py -v`

- [ ] **Step 3: Cài đặt generator**

Giờ cao điểm 9–11h và 19–22h; entity lặp theo Zipf; 2% fraud chia 3 pattern.

- [ ] **Step 4: Viết test E2E**

```python
@pytest.mark.integration
def test_pipeline_detects_labeled_fraud(compose_up, published_rules):
    # nạp 7 ngày, chờ tới khi rule_hits ổn định
    # assert recall >= 0.9 và mỗi event_id có đúng 1 hit
```

- [ ] **Step 5: Chạy**

Run: `make up && make seed && uv run pytest tests/e2e -m integration -v`
Expected: generator 3 pass, pipeline 1 pass. Recall thấp → sửa rule mẫu hoặc generator, **không** hạ ngưỡng test.

- [ ] **Step 6: Commit**

```bash
git add scripts tests && git commit -m "test: labeled generator and e2e recall check"
```

---

### Task 9: UI

**Files:**
- Create: `web/` (Next.js 15 App Router, TS strict)
- Create: `web/src/app/{traffic,rules,alerts}/page.tsx`, `web/src/app/alerts/[id]/page.tsx`
- Create: `web/src/components/{RuleForm,SqlPreview,AlertQueue}.tsx`
- Test: `web/src/components/*.test.tsx`

- [ ] **Step 1: Viết test**

```tsx
it("submit luôn gửi mode=shadow dù form chọn enforce", async () => { ... });
it("SQL preview hiển thị đúng câu sinh ra từ API", async () => { ... });
it("alert needs_review hiện badge llm_error", () => { ... });
```

- [ ] **Step 2: Chạy để fail** → `cd web && npm test -- --run`

- [ ] **Step 3: Cài đặt 4 trang**

`/rules`: form → `POST /api/rules/preview` lấy SQL → hiện preview → Publish/Stop → lịch sử version. `/traffic`: event/s, backlog, hit/phút. `/alerts`: bảng + lọc. `/alerts/[id]`: window evidence + verdict + nút chốt.

- [ ] **Step 4: Chạy test + build** → `npm test -- --run && npm run build`

- [ ] **Step 5: Commit** → `git add web && git commit -m "feat(web): traffic, rules, alerts"`

---

### Task 10: Deploy + smoke + runbook

**Files:**
- Create: `deploy/docker-compose.yml`, `deploy/litellm/config.yaml`, `deploy/fluss/bootstrap.sql`
- Create: `docs/ops/runbook.md`, `scripts/smoke.sh`

- [ ] **Step 1: Compose đủ service**

ZK, Fluss coordinator + tablet, Postgres, Lakekeeper, SeaweedFS, Flink JM/TM, **SQL Gateway**, Trino, LiteLLM, control, web. Healthcheck từng cái; `control` đợi postgres; SQL Gateway đợi JM.

- [ ] **Step 2: LiteLLM config**

`model_list` → `api_base: ${NINEROUTER_BASE_URL}`, model đã xác nhận ở Task 1; virtual key cho Job C kèm `max_budget`, `rpm_limit` lấy từ env.

- [ ] **Step 3: `smoke.sh`**

4 healthcheck → bắn 1 webhook → sau ≤60s Trino thấy ≥1 row `gold.rule_hits` → `GET /api/traffic` có `events_per_min > 0`. Fail ở đâu exit 1 ở đó.

- [ ] **Step 4: Chạy**

Run: `make up && sleep 60 && ./scripts/smoke.sh` → `SMOKE OK`, exit 0.

- [ ] **Step 5: Runbook**

Thứ tự khởi động, đọc log từng service, rollback rule (publish version cũ), cách dựng lại từ đầu, danh sách port.

- [ ] **Step 6: Commit + push**

```bash
git add deploy docs/ops scripts Makefile && git commit -m "feat(deploy): full stack, litellm gateway, runbook" && git push
```

---

## Self-Review Notes

- **Spec coverage:** §3 goals → Task 4 (thêm rule = submit job), Task 6/8 (shadow + backtest), Task 5/6/7 (Iceberg), Task 7 (LLM ngoài hot path), Task 10 (compose). §8 rule=SQL → Task 3/6. §9 dedupe → Task 6. §10 agent → Task 7. §11 gateway → Task 1/10. §12 UI → Task 9. §15 risks → Task 0.
- **Chỗ phải kiểm khi làm, không đoán:** cú pháp catalog Fluss (Task 0), endpoint SQL Gateway (Task 0), chữ ký Flink Agents (Task 7 Step 1).
- **Ngoài v1:** tool cho agent, label/case table, k8s, multi-tenant.
