package vn.fraud.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** Thiếu điểm bắt đầu đọc thì job phải dừng, không âm thầm đọc lại mọi candidate cũ qua LLM. */
class AgentJobStartupTest {

  private static UnaryOperator<String> env(Map<String, String> m) {
    return m::get;
  }

  @Test
  void neitherVariableSetFailsNamingBoth() {
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> AgentJob.startupHint(env(Map.of())));
    assertTrue(e.getMessage().contains("AGENT_STARTUP_TIMESTAMP"), e.getMessage());
    assertTrue(e.getMessage().contains("AGENT_STARTUP_MODE"), e.getMessage());
  }

  @Test
  void timestampWinsOverMode() {
    String hint =
        AgentJob.startupHint(env(Map.of("AGENT_STARTUP_TIMESTAMP", "123", "AGENT_STARTUP_MODE", "earliest")));
    assertTrue(hint.contains("'timestamp'") && hint.contains("'123'"), hint);
  }

  @Test
  void explicitModeIsUsed() {
    assertEquals(
        "/*+ OPTIONS('scan.startup.mode'='latest') */",
        AgentJob.startupHint(env(Map.of("AGENT_STARTUP_MODE", "latest"))));
  }
}
