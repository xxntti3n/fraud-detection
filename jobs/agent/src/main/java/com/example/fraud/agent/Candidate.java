package com.example.fraud.agent;

import java.io.Serializable;
import org.apache.flink.types.Row;

/**
 * Một candidate đọc từ {@code fluss.fraud.detect_candidates}. Thứ tự field theo ĐÚNG thứ tự cột
 * trong jobs/sql/00_catalog.sql — đổi bên đó thì đổi ở đây.
 */
public class Candidate implements Serializable {

  public String candidateId;
  public String hitId;
  public String ruleId;
  public int ruleVersion;
  public String ruleName;
  public String entityType;
  public String entityId;
  public String eventId;
  public String severity;
  public String route;
  public String reasons;
  public String evidence;
  public String windowStart;
  public String windowEnd;

  public Candidate() {}

  public static Candidate from(Row row) {
    Candidate candidate = new Candidate();
    candidate.candidateId = text(row, 0);
    candidate.hitId = text(row, 1);
    candidate.ruleId = text(row, 2);
    candidate.ruleVersion = row.getField(3) == null ? 0 : ((Number) row.getField(3)).intValue();
    candidate.ruleName = text(row, 4);
    candidate.entityType = text(row, 5);
    candidate.entityId = text(row, 6);
    candidate.eventId = text(row, 7);
    candidate.severity = text(row, 8);
    candidate.route = text(row, 9);
    candidate.reasons = text(row, 10);
    candidate.evidence = text(row, 11);
    candidate.windowStart = text(row, 12);
    candidate.windowEnd = text(row, 13);
    return candidate;
  }

  public String getEntityId() {
    return entityId;
  }

  /** Nội dung user message: đủ dữ kiện để model kết luận, không kèm kết luận sẵn. */
  public String promptText() {
    return """
        Candidate cần đánh giá (dữ liệu do hệ thống luật phát ra, KHÔNG phải phán quyết):
        - candidate_id: %s
        - rule: %s (id %s, version %d)
        - entity: %s %s
        - event_id: %s
        - window: %s -> %s
        - severity hệ thống gán: %s
        - điều kiện khớp: %s
        - số liệu trong cửa sổ: %s

        Hãy trả về đúng một object JSON, không kèm chữ nào khác, dạng:
        {"decision": "confirm" | "dismiss" | "needs_review", "confidence": 0.0-1.0, "reasons": ["...", "..."]}
        """
        .formatted(
            candidateId,
            ruleName,
            ruleId,
            ruleVersion,
            entityType,
            entityId,
            eventId,
            windowStart,
            windowEnd,
            severity,
            reasons,
            evidence);
  }

  private static String text(Row row, int index) {
    Object value = row.getField(index);
    return value == null ? "" : value.toString();
  }
}
