package vn.fraud.agent;

import java.lang.reflect.Method;
import java.util.function.UnaryOperator;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.agents.AgentExecutionOptions;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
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
 *   <li>{@code AGENT_STARTUP_MODE} chế độ đọc đầu vào của Fluss: earliest | latest | full. KHÔNG có mặc định:
 *       phải đặt AGENT_STARTUP_MODE hoặc AGENT_STARTUP_TIMESTAMP, thiếu cả hai thì job không chạy
 *       (earliest đọc lại mọi candidate cũ qua LLM)
 *   <li>{@code AGENT_STARTUP_TIMESTAMP} epoch ms; có thì ghi đè AGENT_STARTUP_MODE và đọc từ mốc này
 *   <li>{@code AGENT_NUM_ASYNC_THREADS} số luồng gọi LLM/tool bất đồng bộ (mặc định 4)
 *   <li>{@code AGENT_LLM_TIMEOUT_S} (mặc định 90) và {@code AGENT_LLM_MAX_RETRIES} (mặc định 1) cho mỗi lần gọi LLM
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
    String startup = startupHint(System::getenv); // lỗi sớm, trước khi đụng cluster
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

    tableEnv.executeSql(
        "CREATE CATALOG IF NOT EXISTS fluss WITH ('type'='fluss','bootstrap.servers'='"
            + env("FLUSS_BOOTSTRAP", "fluss-coordinator:9123")
            + "')");
    Table candidates = tableEnv.sqlQuery("SELECT * FROM fluss.fraud.candidates " + startup);

    AgentsExecutionEnvironment agentsEnv =
        AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv);
    agentsEnv
        .getConfig()
        .set(AgentExecutionOptions.NUM_ASYNC_THREADS, Integer.parseInt(env("AGENT_NUM_ASYNC_THREADS", "4")));
    // Lỗi gọi LLM đã được PinnedChatConnection đổi thành decision=error nên không tới đây. FAIL đặt tường
    // minh cho phần còn lại (lỗi nội bộ/tool): to và dễ thấy; IGNORE sẽ bỏ im lặng input, RETRY chỉ gọi lại.
    agentsEnv.getConfig().set(AgentExecutionOptions.ERROR_HANDLING_STRATEGY, Agent.ErrorHandlingStrategy.FAIL);
    agentsEnv.addResource(FraudReviewAgent.CONNECTION, ResourceType.CHAT_MODEL_CONNECTION, connection());
    Method history =
        HistoryTool.class.getMethod(
            "recentTransactions", String.class, Integer.class, String.class);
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

  /**
   * Điểm bắt đầu đọc candidates: AGENT_STARTUP_TIMESTAMP (epoch ms) thắng AGENT_STARTUP_MODE. Thiếu cả hai thì
   * lỗi, không chọn mặc định âm thầm.
   */
  static String startupHint(UnaryOperator<String> getenv) {
    String ts = getenv.apply("AGENT_STARTUP_TIMESTAMP");
    if (ts != null && !ts.isBlank()) {
      return "/*+ OPTIONS('scan.startup.mode'='timestamp','scan.startup.timestamp'='"
          + Long.parseLong(ts.trim())
          + "') */";
    }
    String mode = getenv.apply("AGENT_STARTUP_MODE");
    if (mode == null || mode.isBlank()) {
      throw new IllegalStateException(
          "AGENT_STARTUP_TIMESTAMP (epoch ms) hoặc AGENT_STARTUP_MODE (earliest|latest|full) phải được đặt:"
              + " không có mặc định vì earliest đọc lại mọi candidate cũ qua LLM");
    }
    return "/*+ OPTIONS('scan.startup.mode'='" + mode.trim() + "') */";
  }

  /** Giây tối đa cho một lần gọi LLM, và số lần SDK tự thử lại; đổi bằng env, không bao giờ vô hạn. */
  static final String DEFAULT_LLM_TIMEOUT_S = "90";

  static final String DEFAULT_LLM_MAX_RETRIES = "1";

  static ResourceDescriptor connection() {
    return ResourceDescriptor.Builder.newBuilder(PinnedChatConnection.class.getName())
        .addInitialArgument("api_key", Env.require("LITELLM_API_KEY"))
        .addInitialArgument("api_base_url", env("LITELLM_BASE_URL", "http://litellm:4000/v1"))
        .addInitialArgument("timeout", Integer.parseInt(env("AGENT_LLM_TIMEOUT_S", DEFAULT_LLM_TIMEOUT_S)))
        .addInitialArgument(
            "max_retries", Integer.parseInt(env("AGENT_LLM_MAX_RETRIES", DEFAULT_LLM_MAX_RETRIES)))
        .build();
  }

  static String modelAlias() {
    return env("AGENT_MODEL", "fraud-judge");
  }

  static double temperature() {
    return Double.parseDouble(env("AGENT_TEMPERATURE", "0"));
  }

  private static String env(String key, String fallback) {
    return Env.get(key, fallback);
  }
}
