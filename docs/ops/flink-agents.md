# Flink Agents 0.4 — API đã đối chiếu (Task 7)

Nguồn: repo `apache/flink-agents`, tag `release-0.4.0` (kiểm 2026-11-26), artifact
`org.apache.flink:flink-agents-dist-flink-2.3:0.4.0` có trên Maven Central (HTTP 200
cho `.pom`). Mọi chữ ký dưới đây lấy từ source của tag đó, không phải từ trí nhớ.

## Bản đồ API đã xác minh

| Việc | Chữ ký | Nguồn |
|---|---|---|
| Env cho DataStream | `AgentsExecutionEnvironment.getExecutionEnvironment(env)` | `docs/content/docs/development/integrate_with_flink.md` |
| Env cho Table | `AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv)` | cùng file |
| Nối DataStream | `agentsEnv.fromDataStream(inputStream, keySelector).apply(agent).toDataStream()` | cùng file |
| Nối Table | `agentsEnv.fromTable(input, keySelector).apply(agent).toTable(schema)` | cùng file |
| Output có kiểu | `toDataStream(TypeInformation<T> \| Class<T>)`, `toTable(TypeInformation<T> \| Class<T> \| Schema)` | `api/.../AgentBuilder.java` |
| Agent | `class X extends org.apache.flink.agents.api.agents.Agent` (KHÔNG phải `api.Agent`) | `api/.../agents/Agent.java` |
| Action | `@Action(EventType.InputEvent) static void f(Event, RunnerContext)` | `examples/.../agents/ReviewAnalysisAgent.java` |
| Gọi model | `ctx.sendEvent(new ChatRequestEvent(model, List<ChatMessage>, Map<String,Object> promptArgs, Object outputSchema))` | `api/.../event/ChatRequestEvent.java` |
| Nhận kết quả | `@Action(EventType.ChatResponseEvent)` + `((ChatResponseEvent) e).getResponse().getText()` | ví dụ trên |
| Bộ nhớ ngắn hạn | `ctx.getShortTermMemory().set(k, v)` / `.get(k).getValue()` | ví dụ trên |
| Ra ngoài | `ctx.sendEvent(new OutputEvent(obj))` | ví dụ trên |
| Khai báo model | `@ChatModelSetup static ResourceDescriptor` với `ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP).addInitialArgument(...)` | ví dụ trên |
| Đăng ký connection | `agentsEnv.addResource(name, ResourceType.CHAT_MODEL_CONNECTION, descriptor)` | `examples/.../WorkflowSingleAgentExample.java` |

## OpenAI-compatible (để trỏ vào LiteLLM)

`OpenAICompletionsConnection` nhận `api_key` (bắt buộc), `api_base_url`
(mặc định `https://api.openai.com/v1`), `max_retries`, `timeout`, `model`. Nhờ
`api_base_url` nên cùng một connection trỏ được vào LiteLLM của 9router.
Nguồn: `docs/content/docs/development/calling-llms/chat-models/providers.md` (mục OpenAI).

`prompt` trong setup là tuỳ chọn: bỏ trống khi action tự gửi `messages` trong
`ChatRequestEvent` (`BaseChatModelSetup.open()` chỉ resolve prompt khi argument là chuỗi).

## Cấu hình job C (biến môi trường)

| Biến | Ý nghĩa |
|---|---|
| `CATALOG_SQL_FILE` | DDL catalog, mặc định `jobs/sql/00_catalog.sql` (mọi câu `IF NOT EXISTS`) |
| `LITELLM_BASE_URL` | endpoint OpenAI-compatible, ví dụ `http://litellm:4000/v1` |
| `LITELLM_API_KEY` | khoá LiteLLM (không in ra log) |
| `AGENT_MODEL` | tên model LiteLLM định tuyến tới; mặc định `gpt-4o-mini` |
| `POSTGRES_JDBC_URL` | `jdbc:postgresql://postgres:5432/fraud?stringtype=unspecified` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | tài khoản bảng `alerts` |

## Chưa xác minh (Task 10 phải chứng minh)

1. Statement set chứa Table do `AgentBuilder.toTable(Schema)` sinh ra chạy được cùng lúc với
   `INSERT INTO lake.gold.verdicts` và `INSERT INTO alerts` trong một job.
2. `stringtype=unspecified` đủ để ghi `reason`/`rule_id` (text/uuid/jsonb) qua JDBC connector.
3. `AgentJobIT` chạy với LiteLLM thật (hiện tự skip khi thiếu `LITELLM_BASE_URL`/`_API_KEY`).
