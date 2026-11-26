package vn.fraud.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class HistoryToolTest {

  @AfterEach
  void reset() {
    HistoryTool.resetSource();
  }

  @Test
  void limitIsClampedToMaxHistoryAndFloorOfOne() {
    AtomicInteger seen = new AtomicInteger();
    HistoryTool.setSource(
        (account, limit) -> {
          seen.set(limit);
          return "[]";
        });
    HistoryTool.recentTransactions("a1", 100_000, "a1");
    assertEquals(HistoryTool.MAX_HISTORY, seen.get());
    HistoryTool.recentTransactions("a1", -5, "a1");
    assertEquals(1, seen.get());
    HistoryTool.recentTransactions("a1", 3, "a1");
    assertEquals(3, seen.get());
  }

  @Test
  void sourceFailureIsReturnedAsTextNotThrown() {
    HistoryTool.setSource(
        (account, limit) -> {
          throw new IllegalStateException("db down");
        });
    String out = HistoryTool.recentTransactions("a1", 5, "a1");
    assertTrue(out.contains("history unavailable"), out);
    assertFalse(out.contains("db down"), "chi tiết lỗi không được vào prompt: " + out);
  }

  @Test
  void toolIsPinnedToTheCandidateAccountAndMismatchIsAnExplicitMessage() {
    List<String> asked = new ArrayList<>();
    HistoryTool.setSource(
        (account, limit) -> {
          asked.add(account);
          return "[]";
        });
    String other = HistoryTool.recentTransactions("victim-acct", 5, "cand-acct");
    assertTrue(other.contains("does not match"), other);
    assertTrue(asked.isEmpty(), "không được tra account khác: " + asked);
    assertTrue(HistoryTool.recentTransactions("cand-acct", 5, "cand-acct").equals("[]"));
    assertEquals(List.of("cand-acct"), asked);
    assertTrue(HistoryTool.recentTransactions(null, 5, "cand-acct").equals("[]"), "thiếu accountId thì dùng account ghim");
    // Không có ghim (không đi qua kết nối chat của job): từ chối, không tra gì.
    assertTrue(HistoryTool.recentTransactions("cand-acct", 5, null).contains("no candidate account"));
    assertEquals(2, asked.size());
  }

  @Test
  void jdbcSourceMakesTheTransactionReadOnlyBeforeQueryingAndRollsBack() throws Exception {
    List<String> calls = new ArrayList<>();
    PreparedStatement ps =
        (PreparedStatement)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (p, m, a) -> {
                  calls.add(m.getName() + (a == null ? "" : java.util.Arrays.toString(a)));
                  if (m.getName().equals("executeQuery")) {
                    throw new java.sql.SQLException("stop here");
                  }
                  return m.getReturnType() == boolean.class ? false : null;
                });
    Connection conn =
        (Connection)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Connection.class},
                (p, m, a) -> {
                  calls.add(m.getName() + (a == null ? "" : java.util.Arrays.toString(a)));
                  if (m.getName().equals("prepareStatement")) return ps;
                  return m.getReturnType() == boolean.class ? false : null;
                });
    try {
      new HistoryTool.JdbcSource(() -> conn, 7).recent("acc-1", 7);
    } catch (java.sql.SQLException expected) {
      assertEquals("stop here", expected.getMessage());
    }
    // pgjdbc chỉ gửi BEGIN READ ONLY khi autoCommit=false VÀ readOnly=true; thứ tự này là điều kiện để
    // Postgres từ chối ghi. (Không chạy được Postgres thật trong unit test: xem spike doc.)
    int autoCommitOff = calls.indexOf("setAutoCommit[false]");
    int readOnlyOn = calls.indexOf("setReadOnly[true]");
    int prepare = calls.indexOf(calls.stream().filter(c -> c.startsWith("prepareStatement")).findFirst().get());
    assertTrue(autoCommitOff >= 0 && readOnlyOn > autoCommitOff && prepare > readOnlyOn, calls.toString());
    assertTrue(calls.contains("rollback"), "kết thúc giao dịch đọc: " + calls);
    assertTrue(calls.contains("setQueryTimeout[7]"), calls.toString());
    String sql = calls.get(prepare);
    assertTrue(sql.toUpperCase().contains("SELECT"), sql);
    assertFalse(sql.toUpperCase().matches(".*(INSERT|UPDATE|DELETE|DROP|;).*"), sql);
    assertTrue(calls.contains("setString[1, acc-1]") && calls.contains("setInt[2, 7]"), calls.toString());
  }
}
