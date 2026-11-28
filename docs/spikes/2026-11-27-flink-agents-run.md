# Spike S4: Flink Agents 0.3.0 trên Flink 2.2.1, bảng log Fluss, LLM thật (2026-11-27)

Câu hỏi (spec §8 mục 2 và 6): Flink Agents 0.3.0 chạy thật trên Flink 2.2.1 với đầu vào là bảng log Fluss, qua litellm tới LLM thật?
Trả lời: **có**, sau 1 lỗi của Flink Agents (bên dưới). Job `fraud-agent` đọc `fluss.fraud.candidates`, ghi `fluss.fraud.verdicts`.

## Đã chạy (số thật)

- Job: `vn.fraud.agent.AgentJob` (jar 41MB, `flink run -d`), 2 vertex: `Source: candidates -> TableToDataStream` và `flink-agents:fraud-review -> ... -> Sink(fraud.verdicts)`.
- LLM: litellm alias `fraud-judge` -> `openai/ocg/glm-5.3` (9router). Một completion thử trước: HTTP 200 sau 3.4s (model trả `reasoning_content`, `content` rỗng khi `max_tokens` nhỏ).
- Đầu vào: 3 candidate tự chèn `t6-spike-1..3` (account `acc-015`, `acc-002`, `acc-012`, có giao dịch thật trong Postgres), job đọc từ mốc timestamp (`AGENT_STARTUP_TIMESTAMP`). Job thấy đúng 3 candidate (3 `_input_event`). Không dùng dòng `t5-`.
- Kết quả: 3 dòng verdict, cả 3 `decision=legit`, `confidence=0.85`, `reasons` là mảng JSON, `model=fraud-judge`. LLM có gọi tool `recentTransactions` (`accountId`, `limit=20`), tool đọc Postgres qua JDBC chỉ đọc, trả về lịch sử thật; LLM trích dẫn đúng số liệu đó trong `reasons`.
- Độ trễ (log sự kiện của Flink Agents, 1 slot, 3 account chạy xen kẽ, LLM chung 1 route): mỗi candidate cần 2 lượt chat (hỏi tool rồi kết luận); mỗi lượt 8-27s. Input -> verdict: 40.5s, 53.8s, 73.4s (đã gồm xếp hàng sau 2 candidate kia). Tool Postgres: 40-130ms.
- Cấu hình: `num-async-threads=4` (từ `AGENT_NUM_ASYNC_THREADS`), `chat.async`/`tool-call.async` mặc định true, Action State Store không bật.

## Lỗi và quyết định

1. **Bug Flink Agents 0.3.0**: tham số tool kiểu nguyên thuỷ (`int limit`) làm job chết lúc chạy: `JsonMappingException: ... Failed to deserialize parameter type` (gốc: `FunctionToolJsonDeserializer` gọi `Class.forName("int")`). Unit test không bắt được (không qua plan JSON). Sửa: dùng `Integer` (đánh dấu WORKAROUND trong `HistoryTool`). Job nộp lại chạy bình thường.
2. **Không dùng `ReActAgent` có `output_schema`** (spec cũ). Đọc mã 0.3.0: `ChatModelAction.generateStructuredOutput` ném lỗi khi JSON hỏng; theo `error-handling-strategy` đó là FAIL (job chết), RETRY (thử lại rồi ném) hoặc IGNORE (bỏ im lặng input). Không có đường nào ra dòng `decision=error`. Thay bằng `FraudReviewAgent extends Agent` tự gửi `ChatRequestEvent`, nhận `ChatResponseEvent.getContent()` rồi `Verdict.parse`: JSON hỏng/thiếu confidence/decision lạ/confidence ngoài [0,1] -> `decision=error`, `confidence=0`, `reasons` giữ 300 ký tự đầu của lời gốc. **Chỉ kiểm bằng unit test; LLM thật trong 3 lần đều trả JSON hợp lệ nên nhánh JSON hỏng chưa gặp trên đường chạy thật.**
2b. **Lỗi gọi LLM (mạng, 5xx, quá hạn) — đọc mã nguồn 0.3.0, `ChatModelAction.chat`.** `error-handling-strategy` có 3 giá trị: FAIL (mặc định, ném exception: job chết, restart-strategy chạy lại và gọi LLM lại), RETRY (`max-retries` lần, chờ `retry-wait-interval` luỹ thừa 2, hết lần thì ném: job chết), IGNORE (log WARN rồi `return`: **input bị bỏ im lặng, không ra verdict**). Không có sự kiện lỗi để action của mình bắt; `ChatResponseEvent` chỉ gửi khi gọi thành công. Vì vậy **chiến lược framework không thể phát `decision=error`**. Cách làm được: `PinnedChatConnection` (kế thừa `OpenAICompletionsConnection`) bắt exception trong `chat()` và trả tin nhắn assistant rỗng có `extra_args.llm_error` (chỉ tên lớp lỗi, chi tiết vào log TM); `FraudReviewAgent.verdictOf` đổi nó (và phản hồi null) thành `decision=error, confidence=0`. Chiến lược đặt tường minh FAIL cho các lỗi còn lại (nội bộ/tool). Thời hạn: `AGENT_LLM_TIMEOUT_S` mặc định 90 và `AGENT_LLM_MAX_RETRIES` mặc định 1 (SDK OpenAI tự thử lại), không còn vô hạn.
   **Kiểm trực tiếp (litellm đang dừng = lỗi truyền tải thật):** nộp job 1f62d847, 2 candidate `t6fix-1`, `t6fix-2` -> 2 dòng `verdicts` `decision=error, confidence=0.0, reasons=["llm call failed: RuntimeException <- OpenAIIoException <- UnknownHostException"]`, job vẫn RUNNING, không restart. Unit test: lỗi truyền tải thật qua SDK (cổng 127.0.0.1:1 đóng) cho verdict error. **Không kiểm:** 5xx và quá hạn thật từ litellm (chỉ UnknownHost/refused), RETRY và IGNORE trên 0.3.0 (chỉ đọc mã). Hệ quả cho Task 7: dòng `error` nghĩa là "chưa có kết luận", KHÔNG phải kết luận; candidate đó không được tự động thử lại (cần phát lại candidate hoặc job bù); lỗi trong chính action/tool (không phải LLM) vẫn làm chết job (FAIL).
2c. **Tiêm prompt và ghim tài khoản của tool.** Dữ kiện candidate (`account_name`, `evidence`...) vào prompt dưới dạng JSON giữa `<candidate_data>...</candidate_data>`, `<` được escape thành `\u003c` nên dữ liệu không đóng thẻ được; system prompt nói rõ đó là dữ liệu không tin cậy. Tool `recentTransactions` nhận thêm `pinnedAccountId` do kết nối ghi đè theo account của candidate (mang trong `extra_args` của tin USER); `accountId` của LLM lệch thì tool trả `{"error":"accountId does not match the candidate under review..."}` (LLM thấy lời nhắn, không có exception), thiếu ghim thì từ chối hết. Unit test cho cả hai. **Không kiểm:** LLM thật có nghe chỉ dẫn "bỏ qua" hay không (không chạy litellm ở vòng sửa vì RAM); khung prompt giảm chứ không loại trừ nguy cơ, `reasons` vẫn là chữ do LLM viết và Task 7 không được tin `decision` mù quáng (ngưỡng cấu hình + người duyệt).
3. **`max-in-flight-input-records` không có trong 0.3.0** (kiểm bằng `javap` trên `AgentExecutionOptions`; chỉ có từ 0.4.0). Độ song song gọi LLM chỉ chặn được bằng `num-async-threads` và độ song song của operator; không có trần số input đang chờ. Cần ghi nhận khi nâng bản.
4. **Operator UID**: `fromTable` không cho đặt uid. Job lấy `DataStream<Object>` từ `toDataStream()` và gọi `.uid("fraud-agent-action-execute")` + `.name(...)` trên operator trả về. **Chưa kiểm** bằng savepoint/restore (chưa thử khôi phục từ savepoint); vertex hiện tên `flink-agents:fraud-review`.
5. **Đóng gói**: không dùng `flink-agents-dist-flink-2.2` (206MB, kèm fluss-client 0.9.0 và kafka-clients 4.0.0 sẽ đè fluss-flink-2.2 1.0.0 của cluster). Dùng 4 artifact mỏng, loại fluss-client/kafka-clients/log4j/slf4j (chỉ Action State Store cần, không bật). Jar 41MB, không có lớp `org.apache.fluss` hay `org.apache.kafka`. Chạy đúng với Fluss 1.0.0 trong `/opt/flink/lib`.
6. **Ruling: nguồn HistoryTool** = Postgres `shop.transactions` qua JDBC chỉ đọc (`autoCommit=false` + `setReadOnly(true)` => pgjdbc gửi `BEGIN READ ONLY`; với autoCommit bật `setReadOnly` mặc định không có tác dụng, nên vòng 1 chưa đúng), SQL cố định có tham số, `LIMIT` bị chặn bởi `MAX_HISTORY=20`; cấu hình bằng env `POSTGRES_JDBC_URL/USER/PASSWORD` trên TaskManager (thêm vào compose). Lý do: Postgres là nguồn sự thật, driver đã có trong image, không cần scan Fluss có biên cho mỗi lần gọi. Chi phí nếu sai: thêm một kết nối từ TaskManager tới Postgres nguồn (dùng chung tài khoản `fraud`, chưa có role chỉ-đọc riêng) và lịch sử có thể chậm hơn Fluss vài giây; đổi sang scan Fluss chỉ cần thay `HistoryTool.Source`.
7. **litellm bị OOM-kill ở `mem_limit: 512m`** (exit 137, `OOMKilled=true`, không log) và cả ở 900m; chạy được ở 1200m, thực đo ~975MiB đến 1GiB khi chạy. Đã nâng `mem_limit` lên 1200m trong compose. Tác dụng phụ: phải tạm dừng `fraud-trino-1` để đủ RAM (VM 6GiB, `MemAvailable` xuống ~270MB khi AGENT + litellm chạy cùng DETECT/ingest/tiering).
8. **Không đủ slot**: TaskManager có 4 slot, ingest(1)+tiering(1)+DETECT(1)+AGENT(1) đầy; mọi query SQL đọc (bounded) cần thêm slot nên phải hủy AGENT để đọc `verdicts`. Cần tăng slot hoặc hạ độ song song ở Task 10.
   > Cập nhật (Task 8): TaskManager nay có 6 slot, xem `docs/ops/runbook.md` mục 1.

Về chỉ-đọc: unit test chỉ kiểm thứ tự gọi trên kết nối giả (`setAutoCommit(false)` -> `setReadOnly(true)` -> prepare, có `rollback`, `setQueryTimeout`), KHÔNG kiểm Postgres thật từ chối ghi; JDBC có `loginTimeout/connectTimeout/socketTimeout` = `HISTORY_DB_TIMEOUT_S` (mặc định 5). Tài khoản DB vẫn là tài khoản chủ chung `fraud` (chưa có role chỉ-đọc), nên đây là lớp bảo vệ phía client, không phải quyền hạn.

## Gọi trùng khi candidate bị phát lại (đo)

Chèn lại `candidate_id = t6-spike-1` (đúng như DETECT restart phát lại), AGENT mới nộp đọc từ mốc đó: litellm nhận thêm 2 lượt chat (8 -> 10 completion), và `verdicts` có **2 dòng cùng `verdict_id`** (`legit 0.85` rồi `legit 0.7`). Tức là: gọi LLM lặp lại, tốn tiền, và kết quả không tất định kể cả `temperature=0`. Không có dedup store (đúng chỉ thị). Task 7 phải upsert theo `verdict_id` và chấp nhận dòng sau thắng.

> **Đính chính (Task 9):** "dòng sau thắng" không phải quyết định đã chốt. Task 7 chốt trigger đơn điệu trên `shop.alerts` (alert > review > dismiss, không bao giờ hạ bậc), xem `2026-11-27-sink-alerts.md` và spec mục 10.

Lưu ý: ở lần chạy 2 job khởi động mới từ timestamp, nên chưa đo trường hợp một job đang chạy tự khôi phục từ checkpoint (Action State Store tắt: spec đã chấp nhận gọi lặp khi recovery).

## Bộ nhớ (`docker stats`, lúc AGENT + litellm đang chạy)

taskmanager 970MiB/1.75GiB, jobmanager 718MiB/1.25GiB, sql-gateway 561MiB/1GiB, litellm 975MiB (limit mới 1.17GiB), fluss-tablet 264MiB, fluss-coordinator 211MiB, postgres 145MiB, silo 95MiB, lakekeeper 62MiB, zookeeper 80MiB. VM `MemAvailable` ~270-285MB (trino đang dừng). Trino ~930MiB khi chạy: **Fluss + Flink (4 job) + litellm + Trino không vừa 6GiB cùng lúc** (đo ở §8 mục 5).

## KHÔNG kiểm chứng

- `decision=error` do JSON hỏng trên LLM thật (chỉ unit test); nhánh lỗi gọi LLM đã kiểm trực tiếp ở mục 2b (UnknownHost), chưa kiểm 5xx/quá hạn.
- Recovery từ checkpoint/savepoint (uid có tác dụng không, gọi lặp khi restart job đang chạy).
- Tải: chỉ 3 candidate + 1 trùng; không đo throughput, giới hạn rate của 9router, hay hành vi khi hàng đợi dài (không có `max-in-flight-input-records`).
- `AGENT_LLM_TIMEOUT_S` đã dùng nhưng chưa thử LLM chậm quá hạn.
- Chất lượng quyết định của LLM (cả 3 `legit` vì candidate tự chèn không khớp lịch sử thật; không phải thước đo độ chính xác).
- Chưa chạy lại AGENT sau khi hoàn tất: theo chỉ thị, litellm đã dừng và AGENT **không còn chạy** (xem báo cáo).
