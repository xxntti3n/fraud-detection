package vn.fraud.agent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Properties;
import java.util.concurrent.Callable;
import org.apache.flink.agents.api.annotation.Tool;
import org.apache.flink.agents.api.annotation.ToolParam;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Công cụ cho LLM: giao dịch gần nhất của MỘT account, chính là account của candidate đang xét. Giới hạn số
 * dòng bằng {@link #MAX_HISTORY}. Nguồn mặc định là Postgres (nguồn sự thật) qua JDBC, cấu hình bằng biến môi
 * trường {@code POSTGRES_JDBC_URL}, {@code POSTGRES_USER}, {@code POSTGRES_PASSWORD} (và {@code
 * HISTORY_DB_TIMEOUT_S}) trên TaskManager. Tool Flink Agents là phương thức static nên nguồn là trạng thái
 * static, thay được trong test.
 *
 * <p>Chỉ đọc: kết nối được đặt {@code autoCommit=false} + {@code readOnly=true}, khi đó pgjdbc mở giao dịch
 * bằng {@code BEGIN READ ONLY} nên Postgres từ chối mọi ghi (với autoCommit bật, {@code setReadOnly} của
 * pgjdbc mặc định không có tác dụng). Tài khoản DB hiện vẫn là tài khoản chủ chung; role chỉ-đọc riêng chưa có.
 */
public final class HistoryTool {
  /** Số giao dịch tối đa trả về cho LLM, bất kể LLM xin bao nhiêu. */
  public static final int MAX_HISTORY = 20;

  /** Giây cho login/connect/socket/query của JDBC (đổi bằng env {@code HISTORY_DB_TIMEOUT_S}). */
  static final String TIMEOUT_ENV = "HISTORY_DB_TIMEOUT_S";

  static final String DEFAULT_TIMEOUT_S = "5";

  static final String SQL =
      "SELECT transaction_id, amount, merchant, country, created_at FROM shop.transactions"
          + " WHERE account_id = ? ORDER BY created_at DESC LIMIT ?";

  private static final Logger LOG = LoggerFactory.getLogger(HistoryTool.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static volatile Source source;

  /** Một lần đọc lịch sử; trả JSON dạng chuỗi. */
  public interface Source {
    String recent(String accountId, int limit) throws Exception;
  }

  /** Đọc Postgres bằng câu SELECT cố định, tham số hoá, trên kết nối chỉ đọc. */
  public static final class JdbcSource implements Source {
    private final Callable<Connection> connections;
    private final int queryTimeoutSeconds;

    public JdbcSource(Callable<Connection> connections, int queryTimeoutSeconds) {
      this.connections = connections;
      this.queryTimeoutSeconds = queryTimeoutSeconds;
    }

    @Override
    public String recent(String accountId, int limit) throws Exception {
      try (Connection conn = connections.call()) {
        // Thứ tự quan trọng: tắt autoCommit để setReadOnly có hiệu lực (BEGIN READ ONLY).
        conn.setAutoCommit(false);
        conn.setReadOnly(true);
        try (PreparedStatement ps = conn.prepareStatement(SQL)) {
          ps.setQueryTimeout(queryTimeoutSeconds);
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
        } finally {
          conn.rollback();
        }
      }
    }
  }

  private HistoryTool() {}

  // WORKAROUND(Flink Agents 0.3.0: FunctionToolJsonDeserializer dùng Class.forName("int") nên tham số tool kiểu
  // nguyên thuỷ làm ClassNotFoundException lúc chạy; dùng Integer, bỏ khi nâng Flink Agents có sửa lỗi này).
  @Tool(
      description =
          "Returns the most recent transactions of the account under review as a JSON array, newest first"
              + " (transaction_id, amount, merchant, country, created_at). Read-only. Only the candidate's own"
              + " account can be queried.")
  public static String recentTransactions(
      @ToolParam(name = "accountId", description = "The candidate's account_id") String accountId,
      @ToolParam(name = "limit", description = "How many recent transactions (capped)") Integer limit,
      @ToolParam(
              name = "pinnedAccountId",
              description = "Filled in by the system with the candidate's account_id; do not set it",
              required = false)
          String pinnedAccountId) {
    if (pinnedAccountId == null || pinnedAccountId.isBlank()) {
      return error("no candidate account is bound to this call");
    }
    String account = accountId == null || accountId.isBlank() ? pinnedAccountId : accountId;
    if (!account.equals(pinnedAccountId)) {
      return error(
          "accountId does not match the candidate under review; only the candidate's own account can be queried");
    }
    int bounded = Math.max(1, Math.min(limit == null ? MAX_HISTORY : limit, MAX_HISTORY));
    try {
      return source().recent(account, bounded);
    } catch (Exception e) {
      // Chi tiết lỗi (host, tên bảng...) chỉ vào log TaskManager, không vào prompt hay bảng verdicts.
      LOG.warn("history lookup failed", e);
      return error("history unavailable");
    }
  }

  private static String error(String message) {
    ObjectNode err = MAPPER.createObjectNode();
    err.put("error", message);
    return err.toString();
  }

  private static Source source() {
    Source s = source;
    if (s == null) {
      synchronized (HistoryTool.class) {
        if (source == null) {
          source = new JdbcSource(HistoryTool::connectFromEnv, timeoutSeconds());
        }
        s = source;
      }
    }
    return s;
  }

  private static int timeoutSeconds() {
    return Integer.parseInt(Env.get(TIMEOUT_ENV, DEFAULT_TIMEOUT_S));
  }

  private static Connection connectFromEnv() throws Exception {
    String t = String.valueOf(timeoutSeconds());
    Properties props = new Properties();
    props.setProperty("user", Env.require("POSTGRES_USER"));
    props.setProperty("password", Env.require("POSTGRES_PASSWORD"));
    props.setProperty("loginTimeout", t);
    props.setProperty("connectTimeout", t);
    props.setProperty("socketTimeout", t);
    return DriverManager.getConnection(Env.require("POSTGRES_JDBC_URL"), props);
  }

  static void setSource(Source s) {
    source = s;
  }

  static void resetSource() {
    source = null;
  }
}
