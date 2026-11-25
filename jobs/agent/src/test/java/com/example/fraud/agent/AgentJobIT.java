package com.example.fraud.agent;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;
import java.util.Map;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.agents.api.resource.ResourceType;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Chạy agent qua LiteLLM thật (bounded, một candidate). Cần {@code LITELLM_BASE_URL} +
 * {@code LITELLM_API_KEY}; thiếu thì test tự skip — Task 10 chạy nó trong compose.
 */
@Tag("integration")
class AgentJobIT {

  @Test
  void agentProducesVerdictThroughLiteLLM() throws Exception {
    assumeTrue(
        System.getenv("LITELLM_BASE_URL") != null && System.getenv("LITELLM_API_KEY") != null,
        "cần LITELLM_BASE_URL + LITELLM_API_KEY (compose của Task 10)");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
    AgentsExecutionEnvironment agentsEnv =
        AgentsExecutionEnvironment.getExecutionEnvironment(env, tableEnv);
    agentsEnv.addResource(
        AgentJob.CONNECTION, ResourceType.CHAT_MODEL_CONNECTION, AgentJob.connection());

    Candidate candidate = new Candidate();
    candidate.candidateId = "c1";
    candidate.ruleId = "r-1";
    candidate.ruleName = "3 lần/phút";
    candidate.ruleVersion = 1;
    candidate.entityType = "driver";
    candidate.entityId = "d1";
    candidate.eventId = "e1";
    candidate.severity = "high";
    candidate.reasons = "count>=3";
    candidate.evidence = "n=3;total=75000000.00";
    candidate.windowStart = "2026-11-26T10:00";
    candidate.windowEnd = "2026-11-26T10:10";

    DataStream<Candidate> input = env.fromElements(candidate).returns(Candidate.class);
    List<Object> outputs =
        agentsEnv
            .fromDataStream(input, (KeySelector<Candidate, String>) Candidate::getEntityId)
            .apply(new FraudAgent())
            .toDataStream()
            .executeAndCollect(1);

    assertFalse(outputs.isEmpty(), "agent phải trả về một verdict");
    @SuppressWarnings("unchecked")
    Map<String, Object> row = (Map<String, Object>) outputs.get(0);
    assertTrue(
        List.of("confirm", "dismiss", "needs_review").contains(row.get("decision")),
        "decision hợp lệ, nhận: " + row.get("decision"));
    assertFalse(String.valueOf(row.get("verdict_id")).isBlank(), "có verdict_id");
  }
}
