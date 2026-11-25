package com.example.fraud.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class VerdictParserTest {

  private static final String VALID =
      "{\"decision\": \"confirm\", \"confidence\": 0.82, \"reasons\": [\"3 lần/10 phút\", \"tổng 75tr\"]}";

  @Test
  void parsesValidJson() {
    Verdict verdict = VerdictParser.parse(VALID, "c1", "v1");
    assertEquals("confirm", verdict.decision());
    assertEquals(0.82, verdict.confidence(), 1e-9);
    assertEquals(2, verdict.reasons().size());
    assertEquals("3 lần/10 phút", verdict.reasons().get(0));
    assertEquals("c1", verdict.candidateId());
    assertEquals("v1", verdict.promptVersion());
    assertTrue(verdict.verdictId() != null && !verdict.verdictId().isBlank());
  }

  @Test
  void invalidJsonBecomesNeedsReview() {
    // Review Focus #4: model trả rác thì phải thành needs_review, không làm chết job.
    Verdict verdict = VerdictParser.parse("not json", "c1", "v1");
    assertEquals("needs_review", verdict.decision());
    assertTrue(verdict.reasons().get(0).startsWith("llm_error:"));
  }

  @Test
  void missingFieldBecomesNeedsReview() {
    Verdict verdict = VerdictParser.parse("{\"reasons\": [\"x\"]}", "c1", "v1");
    assertEquals("needs_review", verdict.decision());
    assertTrue(verdict.reasons().get(0).startsWith("llm_error:"));
  }

  @Test
  void reasonsSerializeAsJsonArrayForAlertsJsonb() {
    // alerts.reasons là JSONB (control/models.py): chuỗi nối "; " không cast được sang
    // jsonb qua stringtype=unspecified, nên agent phải ghi một mảng JSON.
    Verdict verdict = VerdictParser.parse(VALID, "c1", "v1");
    assertEquals(
        "[\"3 lần/10 phút\",\"tổng 75tr\"]",
        VerdictParser.reasonsJson(verdict.reasons()),
        "reasons phải là JSON array hợp lệ cho cột jsonb");
  }

  @Test
  void verdictIdIsStableForSameCandidateAndPrompt() {
    Verdict once = VerdictParser.parse(VALID, "c1", "v1");
    Verdict twice = VerdictParser.parse(VALID, "c1", "v1");
    assertEquals(once.verdictId(), twice.verdictId(), "cùng candidate + prompt -> cùng verdict_id");
    assertNotEquals(
        once.verdictId(),
        VerdictParser.parse(VALID, "c1", "v2").verdictId(),
        "đổi prompt version thì verdict_id mới");
  }
}
