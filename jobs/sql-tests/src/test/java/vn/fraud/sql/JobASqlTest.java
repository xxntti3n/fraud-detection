package vn.fraud.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/**
 * Chạy khối logic của {@code jobs/sql/10_job_a.sql} trên dữ liệu bounded: nguồn `inbound` được
 * thay bằng VALUES, nên test không cần Fluss, Lakekeeper hay Postgres.
 */
class JobASqlTest {

  private static final Path JOB_A_SQL = Path.of("..", "sql", "10_job_a.sql");
  private static final String LOGIC_BEGIN = "-- >>> logic begin";
  private static final String LOGIC_END = "-- <<< logic end";

  @Test
  void validRowsAreNormalizedAndBrokenRowsGoToDeadLetter() throws Exception {
    StreamTableEnvironment tEnv = tableEnv();
    tEnv.executeSql(
        "CREATE TEMPORARY VIEW inbound AS SELECT * FROM (VALUES "
            + "('r1','s1','e1','{\"entity_id\":\"d1\",\"entity_type\":\"driver\","
            + "\"event_type\":\"payment\",\"amount\":100,\"ts_event\":1764151200000}',"
            + " TO_TIMESTAMP_LTZ(CAST(0 AS BIGINT), 3)),"
            + "('r2','s1','e2','{\"entity_id\":\"d1\",\"entity_type\":\"driver\","
            + "\"event_type\":\"payment\"}', TO_TIMESTAMP_LTZ(CAST(0 AS BIGINT), 3)),"
            + "('r3','s1','e3','{\"entity_id\":\"d2\",\"entity_type\":\"driver\","
            + "\"event_type\":\"refund\"}', TO_TIMESTAMP_LTZ(CAST(0 AS BIGINT), 3)),"
            + "('r4','s1','e4','{\"entity_type\":\"driver\",\"event_type\":\"payment\"}',"
            + " TO_TIMESTAMP_LTZ(CAST(0 AS BIGINT), 3))"
            + ") AS t(id, source_id, event_id, payload, received_at)");

    for (String statement : logicStatements()) {
      tEnv.executeSql(statement);
    }

    // Streaming không sắp xếp theo cột thường được: ORDER BY làm ở Java.
    List<Row> valid = collect(tEnv, "SELECT event_id, amount, ts_event FROM valid_events");
    valid.sort(Comparator.comparing(row -> row.<String>getFieldAs(0)));
    assertEquals(3, valid.size(), "ba dòng hợp lệ, dòng thiếu entity_id bị loại");
    assertEquals("e1", valid.get(0).getFieldAs(0));
    assertEquals(new BigDecimal("100.00"), valid.get(0).getFieldAs(1));
    assertEquals(Instant.ofEpochMilli(1764151200000L), valid.get(0).getFieldAs(2));
    assertEquals(
        Instant.ofEpochMilli(0L),
        valid.get(1).getFieldAs(2),
        "thiếu ts_event thì lấy received_at");
    assertNull(valid.get(2).getFieldAs(1), "thiếu amount thì amount NULL, không phải 0");

    List<Row> rejected = collect(tEnv, "SELECT event_id, reason FROM rejected_events");
    assertEquals(1, rejected.size());
    assertEquals("e4", rejected.get(0).getFieldAs(0));
    assertEquals("missing entity_id", rejected.get(0).getFieldAs(1));
  }

  private static StreamTableEnvironment tableEnv() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    return StreamTableEnvironment.create(env);
  }

  private static List<Row> collect(StreamTableEnvironment tEnv, String sql) throws Exception {
    List<Row> rows = new ArrayList<>();
    TableResult result = tEnv.executeSql(sql);
    try (CloseableIterator<Row> iterator = result.collect()) {
      iterator.forEachRemaining(rows::add);
    }
    return rows;
  }

  private static List<String> logicStatements() throws IOException {
    String sql = Files.readString(JOB_A_SQL);
    int begin = sql.indexOf(LOGIC_BEGIN);
    int end = sql.indexOf(LOGIC_END);
    assertTrue(begin >= 0 && end > begin, "10_job_a.sql phải có marker logic");

    List<String> statements = new ArrayList<>();
    for (String chunk : sql.substring(begin + LOGIC_BEGIN.length(), end).split(";")) {
      String statement = chunk.replaceAll("(?m)^--.*$", "").trim();
      if (!statement.isEmpty()) {
        statements.add(statement);
      }
    }
    return statements;
  }
}
