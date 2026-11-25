# Spike stack (Task 0)

Dựng Flink 2.3.0 + Fluss 1.0.0 + SQL Gateway để trả lời 3 câu hỏi của Task 0.
Kết quả và cú pháp đã xác nhận: `docs/spikes/2026-11-26-flink-sql-stack.md`.

## Chuẩn bị jar

```bash
mkdir -p jars
curl -sSL -o jars/fluss-flink-2.3-1.0.0.jar \
  https://repo1.maven.org/maven2/org/apache/fluss/fluss-flink-2.3/1.0.0/fluss-flink-2.3-1.0.0.jar
```

## Chạy

```bash
docker compose build
docker compose up -d
```

Gateway nhận request đầu tiên sau ~2 phút (nạp jar Fluss vào classpath).
