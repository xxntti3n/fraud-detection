# Fraud Detection

Phát hiện bất thường/gian lận trên luồng sự kiện, dựng trên Flink + Fluss + Iceberg + LLM agent.

- **Rule engine**: mỗi rule của analyst là một Flink SQL job, submit qua Flink SQL Gateway.
- **Agent tier**: Flink Agents gọi model qua LiteLLM (nối tới 9router).
- **Audit**: Iceberg (bronze/silver/gold) qua Lakekeeper + SeaweedFS, đọc bằng Trino.
- **Control plane**: Postgres + FastAPI (`control/`), UI Next.js (`web/`).

Thiết kế: [`docs/superpowers/specs/2026-11-25-fraud-detection-design.md`](docs/superpowers/specs/2026-11-25-fraud-detection-design.md)
Kế hoạch: [`docs/superpowers/plans/2026-11-25-fraud-detection-v1.md`](docs/superpowers/plans/2026-11-25-fraud-detection-v1.md)

## Cấu trúc

| Thư mục | Nội dung |
|---|---|
| `control/` | FastAPI control plane (rules, sources, entities, alerts, backtests) + Alembic |
| `jobs/` | SQL của Flink job A/B, Flink Agents job C (Java, Maven) |
| `web/` | UI Next.js |
| `deploy/` | docker-compose của stack, cấu hình Fluss + LiteLLM |
| `scripts/` | sinh dữ liệu, smoke test, e2e check |
| `spike/` | stack spike Task 0 (dùng lại để thử SQL) |
| `docs/` | spec, plan, spike, ops |

## Bắt đầu

```bash
cp .env.example .env      # điền NINEROUTER_BASE_URL / NINEROUTER_API_KEY
make up                   # dựng stack
make test                 # test mọi thành phần có mặt
```

Cổng đã xác nhận trong spike: SQL Gateway `8083`, Flink UI `8081`, Fluss coordinator `9123`.
9router: xem [`docs/ops/9router.md`](docs/ops/9router.md).
