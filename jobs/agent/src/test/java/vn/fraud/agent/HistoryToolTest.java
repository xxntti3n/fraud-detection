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
    HistoryTool.recentTransactions("a1", 100_000);
    assertEquals(HistoryTool.MAX_HISTORY, seen.get());
    HistoryTool.recentTransactions("a1", -5);
    assertEquals(1, seen.get());
    HistoryTool.recentTransactions("a1", 3);
    assertEquals(3, seen.get());
  }

  @Test
  void sourceFailureIsReturnedAsTextNotThrown() {
    HistoryTool.setSource(
        (account, limit) -> {
          throw new IllegalStateException("db down");
        });
    String out = HistoryTool.recentTransactions("a1", 5);
    assertTrue(out.contains("db down"), out);
  }

  @Test
  void jdbcSourceOpensReadOnlyConnectionAndRunsOnlyASelectWithBoundParams() throws Exception {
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
      new HistoryTool.JdbcSource(() -> conn).recent("acc-1", 7);
    } catch (java.sql.SQLException expected) {
      assertEquals("stop here", expected.getMessage());
    }
    assertTrue(calls.contains("setReadOnly[true]"), calls.toString());
    String sql = calls.stream().filter(c -> c.startsWith("prepareStatement")).findFirst().get();
    assertTrue(sql.toUpperCase().contains("SELECT"), sql);
    assertFalse(sql.toUpperCase().matches(".*(INSERT|UPDATE|DELETE|DROP|;).*"), sql);
    assertTrue(calls.contains("setString[1, acc-1]") && calls.contains("setInt[2, 7]"), calls.toString());
  }
}
