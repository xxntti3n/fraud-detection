# Fraud detection v2 — flow streaming (thay flow v1)

Trạng thái: **DRAFT v2, chờ duyệt**. Thay phần data plane của `2026-11-25-fraud-detection-design.md`.
UI làm lại ở spec riêng sau khi flow này được duyệt.

Bản trước của file này tự bịa nhiều phần (job FEATURES, làn "screen"). Bản này bỏ chúng và chỉ
dùng mẫu có trong tài liệu/blog, ghi rõ nguồn ở §7.

## 1. Ý định

Phát hiện gian lận giao dịch gần thời gian thực, dùng đủ 5 thành phần, mỗi thành phần một việc thật:
Flink CDC (đưa dữ liệu vào), Fluss (kho nóng), Flink (phát hiện), Flink Agents (kết luận ca nghi ngờ),
Iceberg (kho lâu dài, do Fluss tự đẩy sang).

## 2. Mục tiêu / không mục tiêu

Mục tiêu
- Dữ liệu vào bằng CDC từ DB nghiệp vụ, không qua bảng trung gian.
- Fluss là nơi duy nhất mình ghi; Iceberg do tiering của Fluss cập nhật, code của mình không ghi Iceberg.
- Agent chỉ nhận ca đã qua bộ lọc rẻ (luật), không nhận mọi giao dịch.
- Quyết định cuối do code cố định, LLM không tự đóng/mở alert.
- Chạy trong Colima 6GiB.

Không mục tiêu: chặn giao dịch đồng bộ; huấn luyện ML; webhook ingest.
Anti-goal: thêm thành phần/bước chỉ để đủ tên công nghệ.

## 3. Flow

```
Postgres `fraud`, schema `shop`: transactions, accounts   (+ bộ sinh dữ liệu giả)
   │ Flink CDC (postgres-cdc)
   ▼
Fluss
  fluss.fraud.accounts      bảng PK (account_id)        ← dimension
  fluss.fraud.transactions  bảng log (chỉ thêm)         ← đã chốt, xem §8 mục 1
   │
   ▼  Job DETECT (Flink SQL)
   luật (MATCH_RECOGNIZE / cửa sổ)  →  lookup join fluss.fraud.accounts
   │
   ▼
Fluss  fluss.fraud.candidates  bảng log (chỉ thêm)  ← ca nghi ngờ + bằng chứng
   │
   ▼  Job AGENT (Flink Agents, Java)
   keyed theo account_id, Agent tự viết + tool tra lịch sử; lời LLM qua Verdict.parse (xem §4)
   │
   ▼
Fluss  fluss.fraud.verdicts    bảng log             ← decision, confidence, reasons
   │
   ├─ Fluss tiering (table.datalake.enabled) ─▶ Iceberg (candidates, verdicts, transactions)
   └─ Job SINK (Flink SQL, ngưỡng cố định) ─▶ Postgres `shop.alerts` ─▶ UI
```

Tên thật (không có tầng `ods.*`/`dwd.*`): Postgres database `fraud`, schema `shop` (`shop.accounts`, `shop.transactions`, `shop.alerts`);
Fluss database `fraud` (`fluss.fraud.accounts`, `fluss.fraud.transactions`, `fluss.fraud.candidates`, `fluss.fraud.verdicts`);
Iceberg đọc qua Trino là `lake.fraud.*`.

## 4. Mỗi chặng (và căn cứ)

- **CDC → Fluss**: `postgres-cdc` (SQL source) ghi vào Fluss. Dimension là bảng PK. Giao dịch là **bảng log**: nguồn CDC bỏ update/delete (`debezium.skipped.operations=u,d`) và đọc thành append-only (`scan.read-changelog-as-append-only.enabled=true`); xem spike `docs/spikes/2026-11-27-cdc-fluss-shape.md`. **Phải dedupe theo `transaction_id`** (ở DETECT hoặc ingest): bảng log không upsert, chạy lại ingest không savepoint ghi trùng toàn bộ dòng (đã đo 80 → 159 dòng, 80 `transaction_id` khác nhau).
- **DETECT**: luật là câu SQL. `MATCH_RECOGNIZE` cho chuỗi (vd. giao dịch nhỏ rồi lớn trong 1 phút,
  dùng `WITHIN`); `COUNT(*) OVER` RANGE trượt theo event time cho đếm (HOP đã bị bỏ, xem §5). Làm giàu bằng lookup join
  `FOR SYSTEM_TIME AS OF proc_time` vào `fluss.fraud.accounts` (mẫu của blog Fluss, thay cache ngoài).
  Kết quả ghi `fluss.fraud.candidates` là **bảng log**, vì Flink Agents `fromTable` yêu cầu đầu vào insert-only.
  **Lỗi gọi LLM:** Flink Agents 0.3.0 KHÔNG thể phát `decision=error` qua `error-handling-strategy` (FAIL = job chết và restart gọi lại LLM; RETRY = thử rồi chết; IGNORE = bỏ im lặng input). Job bắt lỗi trong kết nối chat tự viết (`PinnedChatConnection`) và phát `decision=error, confidence=0` (kiểm trực tiếp với litellm dừng); thời hạn gọi LLM luôn có giới hạn. Dòng `error` = chưa có kết luận, Task 7 không được coi là legit, và candidate không tự được thử lại. Tool chỉ tra account của candidate (ghim trong kết nối); dữ kiện candidate vào prompt là dữ liệu có đóng khung.
  **Đã chạy (2026-11-27):** dedup keep-first `ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY created_at ASC) = 1` giữ luồng append-only (plan: `Deduplicate(keep=[FirstRow], ... outputInsertOnly=[true])`), nên `MATCH_RECOGNIZE` và `COUNT(*) OVER` RANGE nhận được (HOP đã thay bằng `COUNT(*) OVER` RANGE vì cửa sổ chồng nhau cho hai candidate cho một đợt burst, xem §5). `candidate_id` = MD5(rule, account_id, `transaction_id` của giao dịch kích hoạt; không dùng timestamp ép STRING); nộp lại DETECT không state ghi lại candidate cũ (đo: 41 -> 84 dòng, id không đổi), nên chặng sau phải upsert theo `candidate_id`. Chi tiết: `docs/spikes/2026-11-27-detect-rules.md`.
- **AGENT**: `AgentsExecutionEnvironment.fromTable(candidates, keySelector).apply(agent).toDataStream()` rồi ghi `fluss.fraud.verdicts`.
  Agent là `Agent` tự viết (không phải `ReActAgent` có `output_schema`: JSON hỏng làm job chết hoặc bỏ input, không ra được `decision=error`); lời LLM đi qua `Verdict.parse`. Tool là static method
  `@Tool` tra lịch sử giao dịch của account (Postgres, chỉ đọc, `MAX_HISTORY`). Gọi LLM là async (mặc định của action chat/tool).
  **Đã chạy (2026-11-27):** 3 candidate -> 3 verdict qua LLM thật, 40-73s mỗi candidate; candidate phát lại gọi LLM lặp và ra verdict trùng `verdict_id` (kết quả khác nhau, 0.85 vs 0.7); `max-in-flight-input-records` không có trong 0.3.0. Chi tiết: `docs/spikes/2026-11-27-flink-agents-run.md`.
- **Độ tin cậy**: bật checkpoint exactly-once. Action State Store (Fluss, mỗi operator một bảng riêng)
  là tuỳ chọn; v2 đầu tiên **không bật** (chấp nhận gọi LLM lặp khi recovery), ghi rõ trong runbook.
- **Verdict → alert**: ngưỡng cố định (cấu hình, không hardcode) quyết định `alert` / `review` / `dismiss`.
  **Đã chạy (2026-11-28):** Job SINK (`jobs/sql/30_alerts.sql`, JDBC upsert theo `alert_id = verdict_id` vào `shop.alerts`, không nằm trong `shop_publication` nên không chảy ngược vào CDC). `fraud` và `confidence >= ALERT_MIN_CONFIDENCE` (mặc định 0.8, `jobs/sql/params.env`) -> `alert`; `legit` có confidence -> `dismiss`; mọi trường hợp khác (fraud dưới ngưỡng, `error`, decision lạ/NULL, confidence NULL) -> `review`. **Ruling:** không bao giờ hạ bậc: trigger Postgres `BEFORE UPDATE` trên `shop.alerts` giữ nguyên dòng cũ khi bậc mới thấp hơn (alert > review > dismiss), bậc bằng/cao hơn thì áp dụng; lý do: bỏ sót gian lận đắt, alert sai rẻ, phát lại/chấm lại thường xuyên và không tất định (0.85 vs 0.7); cái giá: verdict được sửa đúng không tự gỡ alert (xem mục 10). Cần `openlineage-java` trong image Flink (phía SQL Gateway) và cột `TIMESTAMP(3)` (JDBC không hỗ trợ `TIMESTAMP_LTZ`). SINK là job thứ tư nên TM 4 slot hết chỗ khi AGENT tắt (đã tăng lên 6 slot ở Task 8, xem `docs/ops/runbook.md`). Chi tiết: `docs/spikes/2026-11-27-sink-alerts.md`.
- **Iceberg**: `table.datalake.enabled=true` trên các bảng cần lưu; coordinator cấu hình
  `datalake.format=iceberg`, `datalake.iceberg.type=rest`, warehouse/uri trỏ Lakekeeper + Silo.
  Tiering là job Flink riêng của Fluss (`fluss-flink-tiering`), mặc định freshness 3 phút. **Đã chạy (2026-11-27):** `transactions` tiering sang Iceberg liên tục (một job, không nộp lại), Trino đếm khớp Fluss/Postgres (171/171/171, không trùng `transaction_id`); cần plugin Iceberg + hadoop + aws trong image Fluss,
  `remote-signing-enabled:false` ở warehouse Lakekeeper (chỉ áp lúc tạo warehouse; xem runbook trong spike), `remote.data.dir` dùng chung coordinator/tablet, `shop.accounts` REPLICA IDENTITY FULL cho ingest.
  Lag Fluss -> Iceberg đo được ~17-27s và ~50s ở hai lô, vòng tiering quan sát mỗi 60s; freshness 30s **chưa chứng minh** (hai mẫu, chưa tra chu kỳ 60s); compaction **unverified**.
  Chi tiết: `docs/spikes/2026-11-27-tiering-iceberg.md`.

## 5. Luật

Mỗi luật là một câu SQL trong `jobs/sql/rules/`, chạy chung trong một job DETECT (statement set). Ngưỡng và kích thước cửa sổ là tham số có tên (`jobs/sql/params.env`, ghi đè bằng `deploy/.env` hoặc shell), không hardcode trong SQL. Luật hiện có: `small_then_large` (`MATCH_RECOGNIZE`), `burst_count` (`COUNT(*) OVER` RANGE trượt theo event time; trigger là giao dịch thứ `BURST_MIN_COUNT` trong cửa sổ, nên một đợt burst ra một candidate; bỏ HOP vì cửa sổ chồng nhau cho hai candidate cho cùng một đợt). Giới hạn còn lại (hai giao dịch cùng mili-giây chạm ngưỡng): xem spike `docs/spikes/2026-11-27-detect-rules.md`.
Thêm luật = thêm một câu SQL, deploy lại job. Form luật của UI (nếu giữ) sinh ra câu SQL này; chi tiết
để spec UI. Hệ quả: luật tuỳ ý trong khả năng của Flink SQL, không bị giới hạn bởi danh mục đặc trưng.

## 6. Approaches đã cân nhắc

| | Ý | Được | Mất |
|-|-|-|-|
| A | Giữ v1 (webhook → Postgres → CDC → Fluss, mỗi luật một job, Job A ghi tay Iceberg) | Không phải làm lại | Chặng thừa, ghi đôi vào lake, nhiều job đọc lại nguồn |
| **B** | **CDC → Fluss → DETECT (SQL) → candidates → AGENT → verdicts; Iceberg bằng tiering (khuyến nghị)** | Khớp mẫu của blog Fluss + AWS CEP→agent; ít bộ phận; không ghi Iceberg bằng tay | Cần xác minh các điểm ở §8 |
| C | Thêm tầng đặc trưng dùng chung + làn sàng lọc cho agent (bản nháp trước) | Agent bắt được ca luật bỏ sót | Tự chế, không có tài liệu nào mô tả; thêm job và state |

Chọn B. Đây là lựa chọn của tôi, chưa được bạn xác nhận.

## 7. Nguồn (đã đọc 2026-11-26)

- Fluss fraud blog: https://fluss.apache.org/blog/fluss_fraud_detection/ (log table giao dịch, PK table dimension,
  lookup join, bảng fraud có `table.datalake.enabled`, Iceberg REST).
- Fluss tiering part 1: https://fluss.apache.org/blog/fluss-tiering-service-deep-dive-part1/ (job Flink không state,
  commit nguyên tử mỗi vòng, lag lake ≥ freshness + thời gian một vòng).
- AWS, CEP + Flink Agents: https://builder.aws.com/content/39iEDP7GmLo1PuIed1DJ7CGarXi/when-your-stream-processing-pipeline-can-think-apache-flink-agents-aws
  (CEP lọc ~1%, agent trả VERDICT/CONFIDENCE/REASON; bài demo, không có code, không có số đánh giá).
- Repo tham khảo: https://github.com/tomjenningss/real-time-fraud-detection (luật quyết định trước, LLM chạy sau và
  không được duyệt thanh toán, chính sách cuối là code cố định, có trần ngân sách).
- Flink Agents docs (apache/flink-agents, `docs/content`): actions, tool use, structured output,
  consistency, best practices, configuration. Flink SQL docs (apache/flink): match_recognize, window TVF,
  over, joins.
- Phiên bản: Flink 2.2.1, Fluss 1.0.0, Flink CDC 3.7.0, Flink Agents 0.3.0 (bản 0.x, API còn thử nghiệm).
- Paper: SR-Fraud (arXiv 2609.27287) chỉ mới đọc phần tóm tắt, **chưa đọc kỹ**; không dùng làm căn cứ thiết kế.

## 8. Kết quả spike và phần chưa kiểm chứng

Số đo ngày 2026-11-26..28 trên Colima 6GiB. Số đo vận hành tổng hợp ở `docs/ops/runbook.md`.

### Đã kiểm chứng

| # | Điều cần chứng minh | Kết quả | Chi tiết |
|-|-|-|-|
| 1 | Giao dịch vào Fluss dạng bảng log được | Nguồn `postgres-cdc` chỉ-insert (`debezium.skipped.operations=u,d` + `scan.read-changelog-as-append-only.enabled=true`) vào bảng log; `MATCH_RECOGNIZE` trả 7 dòng; trên bảng PK bị từ chối. Bảng log trùng dòng khi nộp lại ingest không savepoint (80 -> 159 dòng, 80 `transaction_id`), nên DETECT dedupe keep-first theo `transaction_id`; replay không tạo candidate trùng | [`cdc-fluss-shape`](../../spikes/2026-11-27-cdc-fluss-shape.md), [`detect-rules`](../../spikes/2026-11-27-detect-rules.md) |
| 2 | Flink Agents 0.3.0 chạy trên Flink 2.2.1 với đầu vào là bảng log Fluss | 3 candidate -> 3 verdict qua LLM thật (litellm). Lỗi 0.3.0: tham số tool kiểu `int` làm job chết (dùng `Integer`) | [`flink-agents-run`](../../spikes/2026-11-27-flink-agents-run.md) |
| 3 | Tiering sang Iceberg qua Lakekeeper + Silo | Trino đếm Iceberg = Fluss = Postgres (139, rồi 171 ở lần sau), không trùng `transaction_id`. Cần WORKAROUND jar Iceberg 1.10.1 trong image Flink | [`tiering-iceberg`](../../spikes/2026-11-27-tiering-iceberg.md) |
| 4 | Nhiều luật trong một statement set dùng chung một lần đọc nguồn | Có: job graph chỉ có 1 `TableSourceScan` cho hai luật (mỗi nhánh vẫn có `Deduplicate` riêng) | [`detect-rules`](../../spikes/2026-11-27-detect-rules.md) |
| 5 | Verdict -> alert bằng ngưỡng cố định | JDBC upsert theo `verdict_id` vào `shop.alerts`, trigger đơn điệu (xem §4, §10) | [`sink-alerts`](../../spikes/2026-11-27-sink-alerts.md) |
| 6 | `NINEROUTER_API_KEY` thật chạy qua litellm | Completion thử HTTP 200 (3.4s). litellm cần ~1GiB RAM (OOM-kill ở 512m và 900m), compose đặt 1200m | [`flink-agents-run`](../../spikes/2026-11-27-flink-agents-run.md) |
| 7 | Đầu-cuối thật | `make smoke` chạy hai nửa: 2 account gian lận -> 2 alert (`fraud` 0.95) sau 29s, Trino = Postgres = 9 dòng, account bình thường không có alert. Một mẫu, không phải SLA | `docs/ops/runbook.md` mục 7 |
| 8 | DETECT restart có savepoint không phát lại candidate | `COUNT(*)` / `COUNT(DISTINCT candidate_id)` = 152 / 75 trước và sau khôi phục | `docs/ops/runbook.md` mục 5 |

### Bộ nhớ (ước tính cộng dồn không còn chỗ dự phòng)

Fluss + Flink (ingest, tiering, DETECT, SINK, AGENT) + Lakekeeper + Silo + Trino + litellm **không chạy đồng thời trên máy 6GiB dùng chung** với các container `delibi-*`: cộng ước tính ~4,68GiB cho `fraud-*` và ~0,98GiB của container khác là ~5775MiB trên 5910MiB, không còn chỗ cho cache/kernel. Vì vậy smoke chạy hai nửa (Trino và litellm không cùng chạy). TaskManager 6 slot (5 job + 1 rảnh cho test e2e); số đo ở `docs/ops/runbook.md` mục 4. Ước tính cộng A + Trino chưa đo đồng thời.

### Chưa kiểm chứng (unverified)

- **Tiering:** freshness 30s (đo 17-27s và ~50s ở hai lô, vòng tiering quan sát 60s); compaction; restart coordinator/tablet; `ALTER TABLE` bật datalake trên bảng đã có dữ liệu (trên bảng mới thì đã kiểm); `remote.data.dir` trên S3.
- **AGENT:** nhánh `decision=error` mới kiểm với UnknownHost (litellm dừng), chưa kiểm 5xx và quá hạn; khôi phục từ savepoint/checkpoint, `uid` operator và gọi LLM lặp khi job tự restart (Action State Store tắt); tải; giới hạn rate của 9router; tiêm prompt với LLM thật; chất lượng quyết định. Ghim account của tool đã thấy trên LLM thật, nhưng trường hợp LLM đòi account khác chỉ có unit test.
- **SINK/Postgres:** khôi phục từ checkpoint sau crash (stop có savepoint đã chạy được); việc SINK đọc lại toàn bộ log verdicts; hành vi khi Postgres tạm ngắt (CDC, SINK, HistoryTool).
- **DETECT:** `scan.startup.mode=earliest` là WORKAROUND thiếu credential S3 để đọc hybrid lake+log; retention log Fluss chưa kiểm.
- Dọn dẹp từ v1: `dbz_publication` và replication slot `job_a_inbound` (không hoạt động, giữ WAL) còn lại, xem runbook mục 6.

## 9. Việc sẽ bỏ khỏi v1 nếu duyệt

Webhook ingest + `events_inbound_staging`; `rule_sql.py` sinh một job mỗi luật; ghi tay `lake.bronze/silver`
trong Job A (và lỗi trùng khoá `event_id` vs `(entity_type, event_id)` đi theo); Trino khỏi đường nóng.
UI hiện tại làm lại theo spec riêng.

## 10. Để người làm quyết định

Tên cột, bộ luật mẫu và ngưỡng, định dạng tool trả về, cách sinh dữ liệu giả (tôi chọn: Postgres có
`transactions` + `accounts`, một script sinh giao dịch có chèn sẵn vài mẫu gian lận), thứ tự migrate từ v1.

- **Gỡ alert khi verdict được sửa (mở, owner quyết).** `shop.alerts` hiện đơn điệu (alert > review > dismiss, trigger `trg_alerts_keep_highest_status` trong `deploy/postgres/init/03-alerts.sql`): bản chấm lại thấp hơn không hạ alert đã có, nên một verdict được sửa đúng (fraud -> legit) không tự gỡ alert, chỉ gỡ tay (tắt trigger rồi UPDATE). Chọn: giữ đơn điệu (rẻ, an toàn hướng bỏ sót), last-write-wins thuần (bỏ trigger; alert có thể bị hạ im lặng bởi một lần chấm lại không tất định), hoặc thêm đường gỡ tường minh (vd. cột `cleared_by`/API đóng alert do người duyệt).
- **Gỡ alert có bền không (mở, owner quyết).** Gỡ tay (tắt trigger + UPDATE) không bền: log `verdicts` vẫn giữ verdict `alert`, nên nộp lại SINK từ `earliest` hoặc DETECT/AGENT phát lại sẽ nâng alert lên lại. Chọn: chấp nhận (gỡ tay là tạm thời, ghi rõ trong runbook), hoặc thêm cột `cleared_at`/`reviewed_by` mà trigger tôn trọng (alert đã gỡ không bị nâng lại bởi verdict cũ; cần đổi schema, chưa làm).
- **`legit` bị tiêm prompt thành `dismiss` (mở, owner quyết; **chưa kiểm chứng với LLM thật**).** Đây là đường duy nhất để đầu ra LLM chặn alert: verdict `legit` có confidence ánh xạ `dismiss` (spec §4, `jobs/sql/30_alerts.sql`). Giảm nhẹ hiện có: dữ kiện candidate được đóng khung là dữ liệu, tool ghim account. Chọn: chấp nhận, hoặc ánh xạ `legit` dưới một ngưỡng confidence (hoặc `legit` có dấu hiệu tiêm) thành `review` thay vì `dismiss`.
