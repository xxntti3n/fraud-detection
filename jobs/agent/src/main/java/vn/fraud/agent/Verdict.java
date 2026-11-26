package vn.fraud.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Kết luận của LLM cho một candidate. Lời LLM là đầu vào không tin cậy: mọi thứ không hợp lệ
 * (không phải JSON, thiếu confidence, decision lạ, confidence ngoài [0,1]) cho ra
 * {@code decision=error, confidence=0} thay vì làm chết job. Quyết định cảnh báo thật nằm ở Task 7
 * (ngưỡng cấu hình), không ở đây.
 */
public final class Verdict {
  public static final String ERROR = "error";
  private static final Set<String> DECISIONS = Set.of("fraud", "legit");
  /** Số ký tự tối đa của lời gốc giữ lại trong reasons khi parse lỗi (đủ để debug, không phình bảng). */
  static final int RAW_KEEP_CHARS = 300;
  /** Giới hạn reasons của LLM: số mục và số ký tự mỗi mục (LLM có thể trả dài bất kỳ). */
  static final int MAX_REASONS = 10;
  static final int MAX_REASON_CHARS = 300;

  private static final ObjectMapper MAPPER = new ObjectMapper();

  public final String decision;
  public final double confidence;
  /** Mảng JSON dạng chuỗi, vd {@code ["a","b"]}. */
  public final String reasons;

  Verdict(String decision, double confidence, String reasons) {
    this.decision = decision;
    this.confidence = confidence;
    this.reasons = reasons;
  }

  public static Verdict parse(String text) {
    if (text == null || text.isBlank()) {
      return error("empty model response");
    }
    try {
      JsonNode root = MAPPER.readTree(jsonObjectOf(text));
      JsonNode decision = root.get("decision");
      JsonNode confidence = root.get("confidence");
      if (decision == null || !decision.isTextual() || !DECISIONS.contains(decision.asText())) {
        return error("invalid or missing decision: " + truncate(text));
      }
      if (confidence == null || !confidence.isNumber()) {
        return error("invalid or missing confidence: " + truncate(text));
      }
      double c = confidence.asDouble();
      if (c < 0.0 || c > 1.0) {
        return error("confidence out of [0,1]: " + truncate(text));
      }
      return new Verdict(decision.asText(), c, reasonsOf(root.get("reasons")));
    } catch (Exception e) {
      return error("unparseable model response: " + truncate(text));
    }
  }

  /** Mô hình hay bọc JSON trong ```json ... ```; lấy từ '{' đầu đến '}' cuối nếu có. */
  private static String jsonObjectOf(String text) {
    int start = text.indexOf('{');
    int end = text.lastIndexOf('}');
    return start >= 0 && end > start ? text.substring(start, end + 1) : text;
  }

  private static String reasonsOf(JsonNode node) throws Exception {
    List<String> out = new ArrayList<>();
    if (node != null && node.isArray()) {
      for (JsonNode n : node) {
        if (out.size() >= MAX_REASONS) {
          break;
        }
        out.add(cap(n.asText()));
      }
    } else if (node != null && node.isTextual()) {
      out.add(cap(node.asText()));
    }
    return MAPPER.writeValueAsString(out);
  }

  static Verdict error(String why) {
    try {
      return new Verdict(ERROR, 0.0, MAPPER.writeValueAsString(List.of(why)));
    } catch (Exception e) {
      return new Verdict(ERROR, 0.0, "[]");
    }
  }

  private static String cap(String s) {
    return s.length() <= MAX_REASON_CHARS ? s : s.substring(0, MAX_REASON_CHARS);
  }

  private static String truncate(String s) {
    return s.length() <= RAW_KEEP_CHARS ? s : s.substring(0, RAW_KEEP_CHARS);
  }
}
