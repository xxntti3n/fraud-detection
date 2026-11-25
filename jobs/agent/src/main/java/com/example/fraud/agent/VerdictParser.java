package com.example.fraud.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Đọc output của LLM thành {@link Verdict}. Hợp đồng: KHÔNG BAO GIỜ ném lỗi — model trả rác thì
 * verdict là {@code needs_review} kèm lý do {@code llm_error:...}, để một câu trả lời hỏng không
 * làm chết job hay mất candidate (Review Focus #4).
 */
public final class VerdictParser {

  public static final String NEEDS_REVIEW = "needs_review";
  private static final Set<String> DECISIONS = Set.of("confirm", "dismiss", NEEDS_REVIEW);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private VerdictParser() {}

  public static Verdict parse(String llmOutput, String candidateId, String promptVersion) {
    try {
      JsonNode node = llmOutput == null ? null : MAPPER.readTree(llmOutput);
      if (node == null || !node.isObject()) {
        return error(candidateId, promptVersion, "response is not a JSON object");
      }
      JsonNode decision = node.get("decision");
      if (decision == null || !decision.isTextual()) {
        return error(candidateId, promptVersion, "missing field 'decision'");
      }
      String name = decision.asText().trim().toLowerCase(Locale.ROOT);
      if (!DECISIONS.contains(name)) {
        return error(candidateId, promptVersion, "unknown decision '" + name + "'");
      }
      JsonNode reasons = node.get("reasons");
      if (reasons == null || !reasons.isArray()) {
        return error(candidateId, promptVersion, "missing field 'reasons'");
      }
      List<String> list = new ArrayList<>();
      reasons.forEach(reason -> list.add(reason.asText()));
      return new Verdict(
          verdictId(candidateId, promptVersion),
          candidateId,
          promptVersion,
          name,
          list,
          node.path("confidence").asDouble(0.0));
    } catch (IOException | RuntimeException e) {
      return error(candidateId, promptVersion, e.getClass().getSimpleName() + ": " + e.getMessage());
    }
  }

  /**
   * reasons cho cột {@code alerts.reasons} (JSONB): một mảng JSON, không phải chuỗi nối "; " —
   * Postgres không cast được text thường sang jsonb qua {@code stringtype=unspecified}.
   */
  public static String reasonsJson(List<String> reasons) {
    try {
      return MAPPER.writeValueAsString(reasons);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Cùng candidate + cùng prompt version -> cùng verdict_id, nên sink upsert không sinh trùng. */
  public static String verdictId(String candidateId, String promptVersion) {
    String key = "verdict|" + candidateId + "|" + promptVersion;
    return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
  }

  private static Verdict error(String candidateId, String promptVersion, String reason) {
    return new Verdict(
        verdictId(candidateId, promptVersion),
        candidateId,
        promptVersion,
        NEEDS_REVIEW,
        List.of("llm_error: " + reason),
        0.0);
  }
}
