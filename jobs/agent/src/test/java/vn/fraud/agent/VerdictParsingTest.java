package vn.fraud.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Lời LLM là đầu vào không tin cậy: mọi trường hợp hỏng phải ra decision=error, không làm job chết. */
class VerdictParsingTest {

  @Test
  void validJsonKeepsDecisionConfidenceAndReasons() {
    Verdict v =
        Verdict.parse(
            "{\"decision\":\"fraud\",\"confidence\":0.92,\"reasons\":[\"3 giao dich nho\",\"quoc gia la\"]}");
    assertEquals("fraud", v.decision);
    assertEquals(0.92, v.confidence, 1e-9);
    assertTrue(v.reasons.contains("quoc gia la"), v.reasons);
  }

  @Test
  void missingConfidenceBecomesError() {
    Verdict v = Verdict.parse("{\"decision\":\"fraud\",\"reasons\":[\"x\"]}");
    assertEquals("error", v.decision);
    assertEquals(0.0, v.confidence, 0.0);
  }

  @Test
  void nonJsonTextBecomesError() {
    Verdict v = Verdict.parse("Xin loi, toi khong the tra loi bang JSON.");
    assertEquals("error", v.decision);
    assertEquals(0.0, v.confidence, 0.0);
    assertTrue(v.reasons.contains("Xin loi"), "reasons giữ lại bằng chứng để debug: " + v.reasons);
  }

  @Test
  void unknownDecisionOrOutOfRangeConfidenceBecomesError() {
    assertEquals("error", Verdict.parse("{\"decision\":\"maybe\",\"confidence\":0.5}").decision);
    assertEquals("error", Verdict.parse("{\"decision\":\"legit\",\"confidence\":7}").decision);
  }

  @Test
  void reasonsAreCappedInCountAndLength() {
    StringBuilder arr = new StringBuilder("[");
    for (int i = 0; i < Verdict.MAX_REASONS + 5; i++) {
      arr.append(i == 0 ? "" : ",").append('"').append("x".repeat(Verdict.MAX_REASON_CHARS * 3)).append('"');
    }
    arr.append(']');
    Verdict v = Verdict.parse("{\"decision\":\"legit\",\"confidence\":0.9,\"reasons\":" + arr + "}");
    assertEquals("legit", v.decision);
    assertTrue(v.reasons.length() <= Verdict.MAX_REASONS * (Verdict.MAX_REASON_CHARS + 3) + 2, "" + v.reasons.length());
    assertEquals(Verdict.MAX_REASONS, v.reasons.split("\",\"", -1).length);
  }
}
