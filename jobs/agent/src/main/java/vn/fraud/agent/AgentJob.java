package vn.fraud.agent;

import java.lang.reflect.Method;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.agents.AgentExecutionOptions;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceName;
import org.apache.flink.agents.api.resource.ResourceType;
import org.apache.flink.agents.api.tools.Tool;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/**
 * Job AGENT: {@code fluss.fraud.candidates} (bảng log) → Flink Agents (litellm) → {@code
 * fluss.fraud.verdicts} (bảng log). Cấu hình qua biến môi trường của tiến trình client:
 *
 * <ul>
 *   <li>{@code FLUSS_BOOTSTRAP} (mặc định {@code fluss-coordinator:9123})
 *   <li>{@code LITELLM_BASE_URL} (mặc định {@code http://litellm:4000/v1}), {@code LITELLM_API_KEY} (bắt buộc)
 *   <li>{@code AGENT_MODEL} alias trong deploy/litellm/config.yaml (mặc định {@code fraud-judge}),
 *       {@code AGENT_TEMPERATURE} (mặc định 0)
 *   <li>{@code AGENT_STARTUP_MODE} chế độ đọc đầu vào của Fluss: earliest (mặc định) | latest | full
 *   <li>{@code AGENT_STARTUP_TIMESTAMP} epoch ms; có thì ghi đè AGENT_STARTUP_MODE và đọc từ mốc này
 *   <li>{@code AGENT_NUM_ASYNC_THREADS} số luồng gọi LLM/tool bất đồng bộ (mặc định 4)
 * </ul>
 *
 * Tool đọc Postgres đọc {@code POSTGRES_JDBC_URL/USER/PASSWORD} trên TaskManager (xem {@link HistoryTool}).
 * Action State Store KHÔNG bật. Flink Agents 0.3.0 không có {@code max-in-flight-input-records}
 * (chỉ có từ 0.4.0); độ song song gọi LLM bị chặn bởi {@code num-async-threads}.
 */
public final class AgentJob {

  static final String OPERATOR_UID = "fraud-agent-action-execute";

  /** Một cột composite duy nhất {@code f0}: Flink Agents 0.3.0 xuất output Java thành cột ẩn danh f0. */
  static final Schema OUTPUT_SCHEMA =
      Schema.newBuilder()
          .column(
              "f0",
              DataTypes.ROW(
                  DataTypes.FIELD("verdict_id", DataTypes.STRING()),
                  DataTypes.FIELD("account_id", DataTypes.STRING()),
                  DataTypes.FIELD("decision", DataTypes.STRING()),
                  DataTypes.FIELD("confidence", DataTypes.DOUBLE()),
                  DataTypes.FIELD("reasons", DataTypes.STRING()),
                  DataTypes.FIELD("model", DataTypes.STRING()),
                  DataTypes.FIELD("decided_at", DataTypes.TIMESTAMP_LTZ(3))))
          .build();

  /** Khoá theo account_id: mỗi account được xử lý tuần tự, các account song song. */
  public static final class AccountKey implements KeySelector<Object, String> {
    @Override
    public String getKey(Object value) {
      return String.valueOf(((Row) value).getField("account_id"));
    }
  }

  private AgentJob() {}

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

    tableEnv.executeSql(
        "CREATE CATALOG IF NOT EXISTS fluss WITH ('type'='fluss','bootstrap.servers'='"
            + env("FLUSS_BOOTSTRAP", "fluss-coordinator:9123")
            + "')");
    Table candidates = tableEnv.sqlQuery("SELECT * FROM fluss.fraud.candidates " + startupHint());

    AgentsExecutionEnvironment agentsEnv =
        AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv);
    agentsEnv
        .getConfig()
        .set(AgentExecutionOptions.NUM_ASYNC_THREADS, Integer.parseInt(env("AGENT_NUM_ASYNC_THREADS", "4")));
    agentsEnv.addResource(FraudReviewAgent.CONNECTION, ResourceType.CHAT_MODEL_CONNECTION, connection());
    Method history =
        HistoryTool.class.getMethod("recentTransactions", String.class, Integer.class);
    agentsEnv.addResource("recentTransactions", ResourceType.TOOL, Tool.fromMethod(history));

    DataStream<Object> out =
        agentsEnv
            .fromTable(candidates, new AccountKey())
            .apply(new FraudReviewAgent())
            .toDataStream();
    // fromTable không cho đặt uid; operator trả về SingleOutputStreamOperator nên đặt ngay sau đó.
    ((SingleOutputStreamOperator<Object>) out).uid(OPERATOR_UID).name("flink-agents:fraud-review");

    tableEnv.createTemporaryView("verdicts_out", tableEnv.fromDataStream(out, OUTPUT_SCHEMA));
    tableEnv
        .executeSql(
            "INSERT INTO fluss.fraud.verdicts SELECT f0.verdict_id, f0.account_id, f0.decision,"
                + " f0.confidence, f0.reasons, f0.model, f0.decided_at FROM verdicts_out")
        .getJobClient()
        .ifPresent(c -> System.out.println("submitted job " + c.getJobID()));
  }

  /** Điểm bắt đầu đọc candidates; có AGENT_STARTUP_TIMESTAMP (epoch ms) thì đọc từ mốc đó. */
  static String startupHint() {
    String ts = System.getenv("AGENT_STARTUP_TIMESTAMP");
    if (ts != null && !ts.isBlank()) {
      return "/*+ OPTIONS('scan.startup.mode'='timestamp','scan.startup.timestamp'='"
          + Long.parseLong(ts.trim())
          + "') */";
    }
    return "/*+ OPTIONS('scan.startup.mode'='" + env("AGENT_STARTUP_MODE", "earliest") + "') */";
  }

  static ResourceDescriptor connection() {
    ResourceDescriptor.Builder b =
        ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION)
            .addInitialArgument("api_key", requireEnv("LITELLM_API_KEY"))
            .addInitialArgument("api_base_url", env("LITELLM_BASE_URL", "http://litellm:4000/v1"));
    String timeout = System.getenv("AGENT_LLM_TIMEOUT_S");
    if (timeout != null && !timeout.isBlank()) {
      b.addInitialArgument("timeout", Integer.parseInt(timeout));
    }
    return b.build();
  }

  static String modelAlias() {
    return env("AGENT_MODEL", "fraud-judge");
  }

  static double temperature() {
    return Double.parseDouble(env("AGENT_TEMPERATURE", "0"));
  }

  private static String env(String key, String fallback) {
    String v = System.getenv(key);
    return v == null || v.isBlank() ? fallback : v;
  }

  private static String requireEnv(String key) {
    String v = System.getenv(key);
    if (v == null || v.isBlank()) {
      throw new IllegalStateException("missing env " + key);
    }
    return v;
  }
}
