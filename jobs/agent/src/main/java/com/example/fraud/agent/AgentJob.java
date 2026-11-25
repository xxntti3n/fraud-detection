package com.example.fraud.agent;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceName;
import org.apache.flink.agents.api.resource.ResourceType;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * Job C: Fluss {@code detect_candidates} → agent (LiteLLM) → Iceberg {@code lake.gold.verdicts}
 * + Postgres {@code alerts} (upsert theo verdict_id). Cấu hình qua biến môi trường:
 *
 * <ul>
 *   <li>{@code CATALOG_SQL_FILE} — mặc định {@code jobs/sql/00_catalog.sql}
 *   <li>{@code LITELLM_BASE_URL}, {@code LITELLM_API_KEY} — connection OpenAI-compatible của LiteLLM
 *   <li>{@code AGENT_MODEL} — model mà LiteLLM định tuyến tới (mặc định {@code gpt-4o-mini})
 *   <li>{@code POSTGRES_JDBC_URL}, {@code POSTGRES_USER}, {@code POSTGRES_PASSWORD} — bảng alerts
 * </ul>
 */
public final class AgentJob {

  static final String CONNECTION = "litellmConnection";

  /** Khoá của bảng alerts/verdicts; agent ghi Map khớp theo tên các cột này. */
  static final Schema VERDICT_SCHEMA =
      Schema.newBuilder()
          .column("verdict_id", DataTypes.STRING())
          .column("candidate_id", DataTypes.STRING())
          .column("prompt_version", DataTypes.STRING())
          .column("rule_id", DataTypes.STRING())
          .column("rule_version", DataTypes.INT())
          .column("entity_id", DataTypes.STRING())
          .column("event_id", DataTypes.STRING())
          .column("severity", DataTypes.STRING())
          .column("decision", DataTypes.STRING())
          .column("reasons", DataTypes.STRING())
          .column("confidence", DataTypes.DOUBLE())
          .build();

  private AgentJob() {}

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

    // Cùng một nguồn catalog với Job A/B: chạy lại file DDL (mọi câu đều IF NOT EXISTS).
    Path catalogFile = Path.of(env("CATALOG_SQL_FILE", "jobs/sql/00_catalog.sql"));
    for (String statement : statements(Files.readString(catalogFile))) {
      tableEnv.executeSql(statement);
    }
    tableEnv.executeSql(alertsDdl());

    DataStream<Candidate> candidates =
        tableEnv
            .toDataStream(tableEnv.from("fluss.fraud.detect_candidates"))
            .map(Candidate::from)
            .returns(Candidate.class);

    AgentsExecutionEnvironment agentsEnv =
        AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv);
    agentsEnv.addResource(CONNECTION, ResourceType.CHAT_MODEL_CONNECTION, connection());

    Table verdicts =
        agentsEnv
            .fromDataStream(candidates, (KeySelector<Candidate, String>) Candidate::getEntityId)
            .apply(new FraudAgent())
            .toTable(VERDICT_SCHEMA);

    // Statement set: một job, một lần chạy agent, hai sink.
    tableEnv.createTemporaryView("verdicts", verdicts);
    StatementSet sink = tableEnv.createStatementSet();
    sink.addInsert("lake.gold.verdicts", verdicts);
    sink.addInsert(
        "alerts",
        tableEnv.sqlQuery(
            """
            SELECT verdict_id, rule_id, rule_version, entity_id, event_id, severity,
                   decision, confidence, reasons, 'new' AS status
            FROM verdicts
            """));
    sink.execute();
  }

  static ResourceDescriptor connection() {
    return ResourceDescriptor.Builder.newBuilder(
            ResourceName.ChatModel.OPENAI_COMPLETIONS_CONNECTION)
        .addInitialArgument("api_key", requireEnv("LITELLM_API_KEY"))
        .addInitialArgument("api_base_url", env("LITELLM_BASE_URL", "http://litellm:4000/v1"))
        .build();
  }

  static String modelName() {
    return env("AGENT_MODEL", "gpt-4o-mini");
  }

  /** Bảng alerts là JDBC (upsert theo verdict_id); `stringtype=unspecified` để Postgres tự suy
   * uuid/jsonb từ tham số chuỗi. */
  static String alertsDdl() {
    String url = requireEnv("POSTGRES_JDBC_URL");
    return """
        CREATE TEMPORARY TABLE alerts (
          verdict_id STRING,
          rule_id STRING,
          rule_version INT,
          entity_id STRING,
          event_id STRING,
          severity STRING,
          decision STRING,
          confidence DOUBLE,
          reasons STRING,
          status STRING,
          PRIMARY KEY (verdict_id) NOT ENFORCED
        ) WITH (
          'connector' = 'jdbc',
          'url' = '%s',
          'table-name' = 'alerts',
          'username' = '%s',
          'password' = '%s'
        )
        """
        .formatted(url, requireEnv("POSTGRES_USER"), requireEnv("POSTGRES_PASSWORD"));
  }

  /** Cắt file DDL theo ';' sau khi bỏ comment dòng. */
  static List<String> statements(String sql) {
    List<String> statements = new ArrayList<>();
    for (String chunk : sql.replaceAll("(?m)^\\s*--.*$", "").split(";")) {
      String statement = chunk.trim();
      if (!statement.isEmpty()) {
        statements.add(statement);
      }
    }
    return statements;
  }

  private static String env(String key, String fallback) {
    String value = System.getenv(key);
    return value == null || value.isBlank() ? fallback : value;
  }

  private static String requireEnv(String key) {
    String value = System.getenv(key);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException("thiếu biến môi trường " + key);
    }
    return value;
  }
}
