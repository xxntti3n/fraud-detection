package vn.fraud.agent;

/** Đọc biến môi trường: một chỗ cho cả {@link AgentJob} và {@link HistoryTool}. */
final class Env {
  private Env() {}

  static String get(String key, String fallback) {
    String v = System.getenv(key);
    return v == null || v.isBlank() ? fallback : v;
  }

  static String require(String key) {
    String v = System.getenv(key);
    if (v == null || v.isBlank()) {
      throw new IllegalStateException("missing env " + key);
    }
    return v;
  }
}
