# Fraud Detection (flow streaming v2)

Phát hiện gian lận giao dịch gần thời gian thực. Mỗi thành phần có một việc:

```
Postgres (shop.*) -> Flink CDC -> Fluss -> tiering -> Iceberg (Lakekeeper + Silo, đọc bằng Trino)
                                   |
   DETECT (Flink SQL: luật + lookup join) -> fluss.fraud.candidates
   AGENT  (Flink Agents, Java, LLM qua litellm -> 9router) -> fluss.fraud.verdicts
   SINK   (Flink SQL, ngưỡng cố định) -> Postgres shop.alerts
```

- Dữ liệu vào bằng CDC từ Postgres; Job của mình không ghi Iceberg; Iceberg do tiering của Fluss cập nhật.
- Agent chỉ nhận ca đã qua luật (DETECT), không nhận mọi giao dịch.
- **Quyết định alert là ngưỡng cố định, không do LLM:** verdict `fraud` có `confidence >= ALERT_MIN_CONFIDENCE` (mặc định 0.8, `jobs/sql/params.env`) -> `alert`; còn lại xem `jobs/sql/30_alerts.sql`. `shop.alerts` không bao giờ hạ bậc (alert > review > dismiss).
- UI làm lại là spec riêng, không thuộc phần này.

Thiết kế và kết quả đo: [`docs/superpowers/specs/2026-11-26-streaming-fraud-flow-v2-design.md`](docs/superpowers/specs/2026-11-26-streaming-fraud-flow-v2-design.md) (mục 8 liệt kê cái đã kiểm chứng và cái chưa). Spike: `docs/spikes/`.

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `jobs/sql/` | SQL của ingest, DETECT (`rules/`), SINK, tham số `params.env` |
| `jobs/agent/` | Job AGENT (Java, Maven, package `vn.fraud.agent`) |
| `deploy/` | docker-compose, image Flink/Fluss, init Postgres, cấu hình Trino/litellm/Lakekeeper |
| `scripts/` | `generator.py` (dữ liệu giả), `run_sql.py` (nộp SQL qua SQL Gateway), `smoke.py` |
| `tests/` | pytest: test đơn vị (không cần stack) và test e2e (cần stack) |
| `docs/` | spec, plan, spike, `ops/runbook.md` |

## Khởi động

Cần Docker (Colima 6GiB) và `deploy/.env` (từ `deploy/.env.example`; có `NINEROUTER_API_KEY`, `LITELLM_MASTER_KEY`; không commit). Thứ tự dựng stack và nộp từng job: [`docs/ops/runbook.md`](docs/ops/runbook.md) mục 1. 9router: [`docs/ops/9router.md`](docs/ops/9router.md).

## Test

| Lệnh | Làm gì | Cần stack |
|---|---|---|
| `make test` | pytest `tests/test_generator.py test_run_sql.py test_smoke.py` + `mvn -o -q test` của job AGENT | không |
| `make test-e2e` | `tests/test_detect_e2e.py`, `tests/test_alerts_e2e.py`; ghi dữ liệu thật | có (job DETECT/SINK RUNNING, 1 slot rảnh) |
| `make smoke` | đầu-cuối thật với LLM thật: sinh dữ liệu -> alerts, Iceberg khớp Postgres | có |

Trên máy 6GiB, Trino và litellm không chạy cùng lúc được, nên smoke chạy hai nửa (`make smoke ARGS="--phase alerts"` rồi `--phase lake --run-id <id>`); chi tiết và số đo: runbook mục 3, 4, 7.

CI (`.github/workflows/ci.yml`) chỉ chạy hai job không cần stack: `agent` (`mvn -B test` trong `jobs/`) và `generator` (`make test-py`). E2E và smoke không chạy trong CI.

## Phiên bản (pin)

| Thành phần | Phiên bản | Nơi pin |
|---|---|---|
| Flink | 2.2.1 | `deploy/flink/Dockerfile`, `jobs/pom.xml` |
| Fluss | 1.0.0 | `deploy/fluss/Dockerfile` |
| Flink CDC (postgres) | 3.7.0-2.2 | `deploy/flink/Dockerfile` |
| Flink JDBC connector | 4.1.0-2.2 | `deploy/flink/Dockerfile` |
| Flink Agents | 0.3.0 (0.x, API còn thử nghiệm) | `jobs/pom.xml` |
| Iceberg | 1.12.0 (Flink runtime), 1.10.1 (tiering Fluss) | `deploy/flink/Dockerfile` |
| Lakekeeper | v0.15.1 | `deploy/docker-compose.yml` |
| Trino | 484 | `deploy/docker-compose.yml` |
| Silo (S3 cho lake) | `pgsty/silo:RELEASE.2026-11-12T00-00-00Z` | `deploy/docker-compose.yml` |
| litellm | `ghcr.io/berriai/litellm:main-stable` (tag trôi, không pin cố định) | `deploy/docker-compose.yml` |
| Postgres | 17 | `deploy/docker-compose.yml` |
| Java | 17 (`maven.compiler.release`) | `jobs/pom.xml` |

## Chưa kiểm chứng

Freshness tiering 30s, khôi phục AGENT/SINK sau crash, tải thật, 5xx/quá hạn từ LLM, chất lượng quyết định: xem spec mục 8 và `docs/ops/runbook.md` mục 6.
