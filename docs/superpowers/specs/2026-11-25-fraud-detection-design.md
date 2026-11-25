# Fraud Detection Platform — Thiết kế v1 (framework-first)

**Ngày:** 2026-11-25 (sửa 2026-11-26)
**Trạng thái:** chờ duyệt
**Repo:** `fraud-detection` (chưa tạo)

---

## 1. Sản phẩm

Nền tảng phát hiện bất thường trên luồng sự kiện, trung tính domain. Người dùng khai báo *entity → source → rule → action* trong UI; Flink chấm rule, Iceberg giữ lịch sử, LLM điều tra các ca rule bắn ra trước khi báo cho người.

**Nguyên tắc chi phối toàn bộ thiết kế: framework-first.** Window, aggregate, CDC, sink, agent đều do framework làm. Code tự viết chỉ còn: sinh SQL từ form, gọi REST API, và ba trang UI.

## 2. Người dùng

| Vai | Việc |
| :- | :- |
| Analyst | tạo/sửa rule bằng form, xem alert, chốt case |
| Operator | theo dõi traffic, job nào đang chạy, rule nào bắn nhiều |
| Admin | khai báo entity/source, quản lý user |

## 3. Goals

1. Analyst thêm rule mà **không deploy lại code** — thêm một Flink SQL job.
2. Rule mới chạy **shadow** trên traffic thật trước khi bật.
3. Rule test được trên **30 ngày lịch sử** trước khi publish.
4. Mọi event/hit/verdict nằm trong Iceberg, truy vấn bằng Trino.
5. LLM chỉ điều tra candidate, không nằm trên đường quyết định đồng bộ.
6. `docker compose up` dựng được toàn stack trên một máy.

## 4. Non-goals / Anti-goals

**Non-goals v1:** không train model; không blocking dưới 100ms; không multi-tenant/SSO; không CEP sequence; không k8s; agent không dùng tool (v1.5).

**Anti-goals:** tự viết rule engine; tự viết window/aggregate; dùng Iceberg làm hàng đợi; rule không version; LLM gọi cho từng event.

## 5. Quyết định

| Quyết định | Chọn | Vì sao |
| :- | :- | :- |
| Rule engine | **Flink SQL, mỗi rule một job** | window/aggregate là việc của engine, không phải của mình |
| Ngôn ngữ rule | **SQL sinh từ form**, validate bằng `EXPLAIN` | engine tự kiểm cú pháp và field |
| Publish rule | submit job qua **Flink SQL Gateway** REST | API có sẵn của Flink |
| Agent | **Flink Agents 0.4**, chat-model `openai` → LiteLLM | framework; hỗ trợ Flink 2.3.0 (đã kiểm `pom.xml`: `flink.version=2.3.0`) |
| Bus | **Fluss 1.0.0** | có Flink Table connector (`FlinkCatalogFactory`/`FlinkTableFactory`) |
| Ingest | **Flink SQL** (CDC connector + Fluss source) | không viết Java |
| Dedupe event trùng | `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts_event) = 1` + state TTL | recipe chính thức của Flink |
| Không dùng | RisingWave, Kafka, engine tự viết, Python worker | — |

## 6. Kiến trúc

```
CONTROL PLANE
  Postgres: entities, sources, rules, rule_versions, rule_deployments, backtests, alerts, users
  FastAPI : CRUD · sinh SQL từ form · EXPLAIN · submit/cancel qua SQL Gateway

DATA PLANE (toàn bộ là Flink SQL job)
  Job A  ingest      CDC(MySQL/PG) + Fluss inbound → bronze · silver · events_normalized
  Job B₁..Bₙ rule    mỗi rule một job: events_normalized → window → rule_hits (+ candidates)
  Job C  agent       Flink Agents: detect_candidates → verdict → gold.verdicts · alerts

STORAGE
  Iceberg (Lakekeeper + SeaweedFS), đọc bằng Trino
  Fluss: events_inbound · events_normalized · detect_candidates · ops_dead_letter

UI  Next.js: traffic · rules · alerts
```

Ranh giới giữ lại:

- `events_normalized` — Job A và Job B độc lập vòng đời; thêm consumer không đụng Job A.
- `detect_candidates` — LLM chậm 5–60s; job C chết không kéo Job B theo.
- Mỗi rule một job — publish/tắt một rule không đụng rule khác, và lỗi SQL của rule này không làm chết rule kia.

## 7. Dữ liệu

### Postgres

```sql
entity_types(id uuid pk, name text unique, schema_json jsonb, created_at)
sources(id uuid pk, name text unique, kind text, config_json jsonb,
        entity_type_id uuid fk, enabled bool, created_at)
rules(id uuid pk, name text, entity_type_id uuid fk, form_json jsonb,
      sql_text text, mode text, severity text, route text,
      enabled bool, current_version int, created_at, updated_at)
rule_versions(id uuid pk, rule_id uuid fk, version int, form_json jsonb,
              sql_text text, created_by text, created_at)     -- append-only
rule_deployments(id uuid pk, rule_id uuid fk, rule_version int,
                 flink_job_id text, runtime_mode text, status text,
                 submitted_at, stopped_at)
backtests(id uuid pk, rule_id uuid fk, rule_version int, flink_job_id text,
          status text, hit_count bigint, created_at)
alerts(verdict_id text pk, rule_id uuid, rule_version int, entity_id text,
       event_id text, severity text, decision text, confidence real,
       reasons jsonb, status text, created_at)
users(id uuid pk, email text unique, password_hash text, role text)
```

`alerts.verdict_id` là khóa chính để sink JDBC upsert idempotent.

### Iceberg (`lake`)

| Bảng | Ghi bởi | Kiểu |
| :- | :- | :- |
| `bronze.events` | Job A | append |
| `silver.<entity>_events` | Job A | upsert theo `event_id` |
| `gold.rule_hits` | mỗi Job B | append |
| `gold.verdicts` | Job C | append, dedupe khi đọc theo `verdict_id` |
| `gold.backtest_hits` | backtest job | append, kèm `backtest_id` |
| `ops.dead_letter` | Job A, Job C | append |

### Fluss (`fraud`)

`events_inbound` (webhook → Job A) · `events_normalized` (Job A → Job B) · `detect_candidates` (Job B → Job C) · `ops_dead_letter`. Tất cả Log Table.

## 8. Rule = SQL

Form của analyst là dữ liệu; SQL là thứ được lưu và chạy. Generator sinh từ form, giới hạn chặt:

- toán hạng chỉ là **identifier có trong entity schema** hoặc **literal đã ép kiểu**; không nhận chuỗi thô từ analyst
- `op` ∈ `eq, neq, gt, gte, lt, lte, in, not_in, exists`
- window: `HOP` (sliding, slide = 1 phút) hoặc `TUMBLE`, size ≤ 24h
- aggregate: `count` và/hoặc `sum(field)`

SQL sinh ra (mode shadow, chưa có candidate):

```sql
CREATE TEMPORARY VIEW hits AS
SELECT entity_id,
       MAX(event_id)  AS event_id,
       window_start, window_end,
       COUNT(*)       AS n,
       SUM(amount)    AS total
FROM TABLE(HOP(TABLE events, DESCRIPTOR(ts_event),
               INTERVAL '1' MINUTE, INTERVAL '10' MINUTES))
WHERE event_type = 'payment' AND amount > 20000000
GROUP BY entity_id, window_start, window_end
HAVING COUNT(*) >= 3 AND SUM(amount) >= 50000000;

INSERT INTO rule_hits
SELECT UUID(), 'r-1024', 3, entity_id, event_id, 'high', 'shadow', 'agent',
       'count>=3, sum>=50000000',
       CONCAT('n=', CAST(n AS STRING), ';total=', CAST(total AS STRING)),
       window_end
FROM hits;
```

Rule `enforce` sinh thêm INSERT thứ hai vào `detect_candidates`. Rule `shadow` không có INSERT đó — không cần `if` ở runtime.

`hit.event_id` là một event bất kỳ trong window (`MAX` trên chuỗi), đủ làm con trỏ evidence; window_start/window_end mới là bằng chứng chính.

**Publish:** `EXPLAIN` → submit qua SQL Gateway → lưu `rule_deployments`. **Tắt:** cancel job. **Sửa:** cancel job cũ, submit version mới (state window mất — ghi rõ trong UI).

Trần **50 rule đang chạy**: mỗi rule là một job đọc toàn bộ `events_normalized`, nhân bản đọc theo số rule.

## 9. Dedupe

Mọi job rule dùng view chung, tạo trong Job A và lặp lại ở đầu Job B:

```sql
CREATE TEMPORARY VIEW events AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts_event) AS rn
  FROM fluss_catalog.fraud.events_normalized
) WHERE rn = 1;
```

Đặt `table.exec.state.ttl` để state của `rn` không phình vô hạn. Đây là recipe dedup chính thức của Flink, không phải code tự viết.

## 10. Tầng agent

Job C dùng **Flink Agents**: input là DataStream đã keyed theo `entity_id`, agent chấm, output là DataStream verdict. Không dùng tool ở v1 — candidate tự chứa đủ bằng chứng.

````java
AgentsExecutionEnvironment env = AgentsExecutionEnvironment.getExecutionEnvironment(flinkEnv);
DataStream<Verdict> out = env.fromDataStream(candidates, Candidate::getEntityId)
    .apply(new FraudAgent())
    .toDataStream(Verdict.class);
````

Verdict:

```json
{ "verdict_id": "sha256(candidate_id + prompt_version)", "candidate_id": "...",
  "decision": "confirm | dismiss | needs_review", "confidence": 0.0,
  "reasons": ["..."], "prompt_version": "v1" }
```

**Lỗi LLM** (timeout, JSON hỏng) → agent trả `decision=needs_review`, `reasons=["llm_error: <loại>"]`. Candidate không mất, người vẫn thấy. Phần parse và fallback là một hàm thuần, test được không cần Flink.

Sink: `gold.verdicts` (Iceberg, append) và `alerts` (JDBC upsert theo `verdict_id` — chạy lại không nhân đôi).

## 11. LLM gateway

LiteLLM **v1.111.0** đứng giữa. Flink Agents dùng chat-model `openai` với `base_url` trỏ LiteLLM; LiteLLM trỏ 9router. Đổi model = sửa config LiteLLM, không rebuild job. Virtual key riêng cho Job C, có `max_budget` + `rpm_limit`.

**Chưa xác nhận:** endpoint OpenAI-compatible của 9router + key. Task 1 phải chạy `GET /v1/models` và dừng nếu fail.

## 12. UI

| Trang | Nội dung |
| :- | :- |
| `/traffic` | event/s theo source, backlog Fluss, hit/phút |
| `/rules` | danh sách + form sinh SQL, preview SQL, EXPLAIN, Backtest, Publish/Stop, lịch sử version |
| `/alerts` | hàng đợi, lọc severity/decision/status |
| `/alerts/[id]` | event gốc, window evidence, verdict, nút chốt |

## 13. Test

| Tầng | Cách |
| :- | :- |
| Generator SQL | unit: assert chuỗi SQL sinh ra; **injection**: tên field/giá trị độc hại phải bị từ chối, không lọt vào SQL |
| Rule SQL | JUnit + `TableEnvironment` với `fromElements`, chạy đúng câu SQL, assert rows |
| Job C | unit cho hàm parse verdict; integration với Flink Agents |
| E2E | generator sinh 30 ngày dữ liệu có nhãn, assert recall ≥ 0.9 và không hit trùng |

"Dữ liệu thật" ở v1 = generator phân phối thực tế (giờ cao điểm, entity lặp, 2% fraud có nhãn) + trỏ được vào DB thật qua `sources.config_json`.

## 14. Deploy

`docker compose up`: ZooKeeper, Fluss coordinator + tablet, Postgres, Lakekeeper, SeaweedFS, Flink JM + TM, **Flink SQL Gateway**, Trino, LiteLLM, control API, web.

## 15. Rủi ro

| Rủi ro | Xử lý |
| :- | :- |
| Fluss exactly-once với checkpoint chưa có tài liệu | spike Task 0 |
| Fluss Table connector hành xử khác DataStream | spike Task 0, đọc + ghi qua `CREATE CATALOG` |
| SQL Gateway submit/cancel streaming job | spike Task 0 |
| Flink Agents 0.4 API còn đổi | pin version, cô lập trong một module, không dùng tool ở v1 |
| 9router endpoint chưa xác nhận | Task 1 dừng nếu fail |
| N job cùng đọc một stream | trần 50 rule, ghi rõ trong UI |

## 16. Phần để builder tự quyết

Tên hiển thị (`APP_NAME`); prompt chi tiết của agent (miễn output đúng schema §10); layout UI; partition Iceberg (`days(ts_event)` cho bronze/silver, `days(created_at)` cho gold).
