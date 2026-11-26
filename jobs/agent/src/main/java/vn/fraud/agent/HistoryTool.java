package vn.fraud.agent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.concurrent.Callable;
import org.apache.flink.agents.api.annotation.Tool;
import org.apache.flink.agents.api.annotation.ToolParam;

/**
 * Công cụ cho LLM: giao dịch gần nhất của một account. CHỈ ĐỌC, giới hạn số dòng bằng {@link
 * #MAX_HISTORY}. Nguồn mặc định là Postgres (nguồn sự thật) qua JDBC với kết nối {@code
 * setReadOnly(true)}, cấu hình bằng biến môi trường {@code POSTGRES_JDBC_URL}, {@code
 * POSTGRES_USER}, {@code POSTGRES_PASSWORD} trên TaskManager. Tool Flink Agents là phương thức
 * static nên nguồn là trạng thái static, thay được trong test.
 */
public final class HistoryTool {
  /** Số giao dịch tối đa trả về cho LLM, bất kể LLM xin bao nhiêu. */
  public static final int MAX_HISTORY = 20;

  static final String SQL =
      "SELECT transaction_id, amount, merchant, country, created_at FROM shop.transactions"
          + " WHERE account_id = ? ORDER BY created_at DESC LIMIT ?";

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static volatile Source source;

  /** Một lần đọc lịch sử; trả JSON dạng chuỗi. */
  public interface Source {
    String recent(String accountId, int limit) throws Exception;
  }

  /** Đọc Postgres bằng câu SELECT cố định, tham số hoá, trên kết nối read-only. */
  public static final class JdbcSource implements Source {
    private final Callable<Connection> connections;

    public JdbcSource(Callable<Connection> connections) {
      this.connections = connections;
    }

    @Override
    public String recent(String accountId, int limit) throws Exception {
      try (Connection conn = connections.call()) {
        conn.setReadOnly(true);
        try (PreparedStatement ps = conn.prepareStatement(SQL)) {
          ps.setString(1, accountId);
          ps.setInt(2, limit);
          try (ResultSet rs = ps.executeQuery()) {
            ArrayNode rows = MAPPER.createArrayNode();
            while (rs.next()) {
              ObjectNode row = rows.addObject();
              row.put("transaction_id", rs.getString("transaction_id"));
              row.put("amount", rs.getBigDecimal("amount"));
              row.put("merchant", rs.getString("merchant"));
              row.put("country", rs.getString("country"));
              row.put("created_at", rs.getString("created_at"));
            }
            return MAPPER.writeValueAsString(rows);
          }
        }
      }
    }
  }

  private HistoryTool() {}

  // WORKAROUND(Flink Agents 0.3.0: FunctionToolJsonDeserializer dùng Class.forName("int") nên tham số tool kiểu
  // nguyên thuỷ làm ClassNotFoundException lúc chạy; dùng Integer, bỏ khi nâng Flink Agents có sửa lỗi này).
  @Tool(
      description =
          "Returns the most recent transactions of an account as a JSON array, newest first"
              + " (transaction_id, amount, merchant, country, created_at). Read-only.")
  public static String recentTransactions(
      @ToolParam(name = "accountId", description = "Account id from the candidate") String accountId,
      @ToolParam(name = "limit", description = "How many recent transactions (capped)") Integer limit) {
    int bounded = Math.max(1, Math.min(limit == null ? MAX_HISTORY : limit, MAX_HISTORY));
    try {
      return source().recent(accountId, bounded);
    } catch (Exception e) {
      // Trả lỗi dạng chữ để LLM biết thiếu lịch sử, không làm chết job.
      ObjectNode err = MAPPER.createObjectNode();
      err.put("error", "history unavailable: " + e.getMessage());
      return err.toString();
    }
  }

  private static Source source() {
    Source s = source;
    if (s == null) {
      synchronized (HistoryTool.class) {
        if (source == null) {
          source = new JdbcSource(HistoryTool::connectFromEnv);
        }
        s = source;
      }
    }
    return s;
  }

  private static Connection connectFromEnv() throws Exception {
    return DriverManager.getConnection(
        requireEnv("POSTGRES_JDBC_URL"), requireEnv("POSTGRES_USER"), requireEnv("POSTGRES_PASSWORD"));
  }

  static String requireEnv(String key) {
    String v = System.getenv(key);
    if (v == null || v.isBlank()) {
      throw new IllegalStateException("missing env " + key);
    }
    return v;
  }

  static void setSource(Source s) {
    source = s;
  }

  static void resetSource() {
    source = null;
  }
}
