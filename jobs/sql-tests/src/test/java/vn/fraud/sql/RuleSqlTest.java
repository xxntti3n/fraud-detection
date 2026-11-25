package vn.fraud.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/**
 * Chạy khung job B ({@code jobs/sql/20_job_b_template.sql}) cùng SQL rule do Task 3 sinh
 * ({@code jobs/sql/fixtures/*.sql}) trên dữ liệu bounded: nguồn {@code events_normalized} được
 * thay bằng temp view, mỗi {@code INSERT INTO <sink>} được chạy bằng chính {@code SELECT} của nó
 * (Flink 2.3 test classpath không có sink thu thập được; blackhole/print thì không đếm được dòng).
 */
class RuleSqlTest {

  private static final Path TEMPLATE = Path.of("..", "sql", "20_job_b_template.sql");
  private static final Path FIXTURES = Path.of("..", "sql", "fixtures");
  private static final String SESSION_BEGIN = "-- >>> session begin";
  private static final String SESSION_END = "-- >>> session end";
  private static final String LOGIC_BEGIN = "-- >>> logic begin";
  private static final String LOGIC_END = "-- >>> logic end";
  private static final long T0 = 1764151200000L;

  @Test
  void matchesThreeLargePaymentsInWindow() throws Exception {
    Outcome out = run(payments(3), "rule_enforce.sql");
    // HOP size 10' slide 1' phát một hit cho MỖI cửa sổ chồng lấn chứa đủ 3 event
    // (spec §8) — nên đếm theo cửa sổ, không đếm tổng số dòng.
    assertFalse(out.hits.isEmpty(), "3 lần 25tr trong 10' phải có hit");
    assertEquals(out.hits.size(), out.candidates.size(), "enforce: mỗi hit một candidate");
    assertEquals(out.hits.size(), windowEnds(out.hits), "mỗi cửa sổ đúng một hit");
    for (Row hit : out.hits) {
      assertEquals("d1", hit.<String>getFieldAs(3), "entity_id");
      assertEquals("r-1024", hit.<String>getFieldAs(1), "rule_id");
      assertEquals("enforce", hit.<String>getFieldAs(6), "mode");
      assertTrue(
          hit.<String>getFieldAs(9).startsWith("n=3;total=75000000"),
          "mỗi cửa sổ đếm đủ 3 giao dịch: " + hit.<String>getFieldAs(9));
    }
  }

  @Test
  void emptyInputProducesNoHit() throws Exception {
    // Review Focus #1: nguồn rỗng -> 0 row, job vẫn chạy xong.
    Outcome out = run(List.of(), "rule_enforce.sql");
    assertTrue(out.hits.isEmpty(), "nguồn rỗng thì không có hit");
    assertTrue(out.candidates.isEmpty(), "nguồn rỗng thì không có candidate");
  }

  @Test
  void duplicateEventIdCountsOnce() throws Exception {
    // Review Focus #2: cùng event_id 3 lần -> dedupe còn 1 -> 0 hit.
    String payload = "25000000";
    List<Row> events =
        List.of(
            event("e1", "d1", "payment", payload, T0),
            event("e1", "d1", "payment", payload, T0 + 60_000L),
            event("e1", "d1", "payment", payload, T0 + 120_000L));
    Outcome out = run(events, "rule_enforce.sql");
    assertTrue(out.hits.isEmpty(), "ba bản ghi trùng event_id chỉ tính một");
  }

  @Test
  void shadowRuleWritesHitButNoCandidate() throws Exception {
    // Review Focus #5: rule shadow ghi hit để đo, không đẩy candidate cho agent.
    Outcome out = run(payments(3), "rule_shadow.sql");
    assertFalse(out.hits.isEmpty(), "shadow vẫn ghi hit");
    assertEquals(out.hits.size(), windowEnds(out.hits), "mỗi cửa sổ đúng một hit");
    assertEquals(List.of("lake.gold.rule_hits"), out.targets, "chỉ có INSERT vào rule_hits");
    assertTrue(out.candidates.isEmpty(), "shadow không đẩy candidate");
  }

  private static long windowEnds(List<Row> hits) {
    return hits.stream().map(hit -> hit.getFieldAs(10)).distinct().count();
  }

  private static List<Row> payments(int count) {
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      rows.add(event("e" + (i + 1), "d1", "payment", "25000000", T0 + i * 60_000L));
    }
    return rows;
  }

  private static Row event(
      String eventId, String entityId, String type, String amount, long millis) {
    return Row.of(
        eventId,
        "s1",
        entityId,
        "driver",
        type,
        new BigDecimal(amount),
        Instant.ofEpochMilli(millis),
        Instant.ofEpochMilli(millis));
  }

  private record Outcome(List<Row> hits, List<Row> candidates, List<String> targets) {}

  private static Outcome run(List<Row> events, String fixture) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

    TypeInformation<Row> typeInfo =
        Types.ROW_NAMED(
            new String[] {
              "event_id", "source_id", "entity_id", "entity_type", "event_type", "amount",
              "ts_event", "received_at"
            },
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.BIG_DEC,
            Types.INSTANT,
            Types.INSTANT);
    // Khung job chạy trong session đã nạp 00_catalog.sql; ở test chỉ cần catalog `fluss` rỗng
    // để các câu USE CATALOG/USE DATABASE của khung chạy được.
    tEnv.executeSql("CREATE CATALOG fluss WITH ('type' = 'generic_in_memory')");
    tEnv.executeSql("CREATE DATABASE fluss.fraud");
    for (String statement : block(SESSION_BEGIN, SESSION_END, ";")) {
      tEnv.executeSql(statement);
    }

    // Temp view phải tạo SAU khi đổi catalog hiện hành: Flink giữ temp object trong namespace
    // của catalog đang dùng lúc tạo.
    DataStream<Row> stream = env.fromCollection(events, typeInfo);
    tEnv.createTemporaryView(
        "events_normalized",
        stream,
        Schema.newBuilder()
            .column("event_id", DataTypes.STRING())
            .column("source_id", DataTypes.STRING())
            .column("entity_id", DataTypes.STRING())
            .column("entity_type", DataTypes.STRING())
            .column("event_type", DataTypes.STRING())
            .column("amount", DataTypes.DECIMAL(18, 2))
            .column("ts_event", DataTypes.TIMESTAMP_LTZ(3))
            .column("received_at", DataTypes.TIMESTAMP_LTZ(3))
            .watermark("ts_event", "ts_event - INTERVAL '1' SECOND")
            .build());

    for (String statement : block(LOGIC_BEGIN, LOGIC_END, ";")) {
      tEnv.executeSql(statement);
    }

    List<Row> hits = new ArrayList<>();
    List<Row> candidates = new ArrayList<>();
    List<String> targets = new ArrayList<>();
    for (String statement : fixtureStatements(fixture)) {
      if (statement.regionMatches(true, 0, "INSERT INTO", 0, "INSERT INTO".length())) {
        String target = statement.split("\\s+")[2];
        String query = statement.replaceFirst("(?is)^INSERT\\s+INTO\\s+\\S+\\s+", "");
        targets.add(target);
        if (target.endsWith("detect_candidates")) {
          candidates.addAll(collect(tEnv, query));
        } else {
          hits.addAll(collect(tEnv, query));
        }
      } else {
        tEnv.executeSql(statement);
      }
    }
    return new Outcome(hits, candidates, targets);
  }

  private static List<Row> collect(StreamTableEnvironment tEnv, String sql) throws Exception {
    List<Row> rows = new ArrayList<>();
    TableResult result = tEnv.executeSql(sql);
    try (CloseableIterator<Row> iterator = result.collect()) {
      iterator.forEachRemaining(rows::add);
    }
    return rows;
  }

  /** Các câu giữa hai marker của template, cắt theo {@code separator} sau khi bỏ comment. */
  private static List<String> block(String begin, String end, String separator) throws Exception {
    String sql = Files.readString(TEMPLATE);
    int from = sql.indexOf(begin);
    int to = sql.indexOf(end);
    assertTrue(from >= 0 && to > from, "20_job_b_template.sql thiếu marker " + begin);
    // Bỏ comment trước khi cắt: comment có thể chứa dấu ';'.
    String body = sql.substring(from + begin.length(), to).replaceAll("(?m)^\\s*--.*$", "");
    List<String> statements = new ArrayList<>();
    for (String chunk : body.split(separator)) {
      String statement = chunk.trim();
      if (!statement.isEmpty()) {
        statements.add(statement);
      }
    }
    return statements;
  }

  /** Fixture của Task 3: các câu cách nhau bằng dòng trống. */
  private static List<String> fixtureStatements(String fixture) throws Exception {
    Path path = FIXTURES.resolve(fixture);
    assertTrue(Files.exists(path), "thiếu fixture " + path);
    return Arrays.stream(Files.readString(path).split("\n\\s*\n"))
        .map(String::trim)
        .filter(statement -> !statement.isEmpty())
        .toList();
  }
}
