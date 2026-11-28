COMPOSE = docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test test-py test-java test-e2e lint smoke db-init

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

# WORKAROUND(compose requires NINEROUTER_API_KEY even for psql/config-only calls, remove when the variable is only required by the litellm service via a profile)
# Volume pgdata đã tồn tại thì /docker-entrypoint-initdb.d không chạy lại;
# target này nạp schema nguồn + bảng alerts vào container đang chạy (idempotent nhờ IF NOT EXISTS).
db-init:
	@set -a && . ./deploy/.env && set +a && \
		for f in 02-source.sql 03-alerts.sql; do \
			NINEROUTER_API_KEY=dummy $(COMPOSE) exec -T postgres psql \
				-U "$${POSTGRES_USER:-fraud}" -d "$${POSTGRES_DB:-fraud}" \
				-v ON_ERROR_STOP=1 -f - < deploy/postgres/init/$$f || exit 1; \
			echo "đã nạp deploy/postgres/init/$$f"; \
		done

# Test không cần stack: generator, run_sql, logic thuần của smoke (pytest) + test đơn vị của job AGENT (Maven).
# CI chạy test-py và `mvn -B test` ở hai job riêng (.github/workflows/ci.yml).
test: test-py test-java

test-py:
	uv run --no-project --with pytest pytest tests/test_generator.py tests/test_run_sql.py tests/test_smoke.py -q

test-java:
	cd jobs/agent && mvn -o -q test

# E2E: cần stack chạy + job DETECT/SINK RUNNING + 1 slot rảnh (docs/ops/runbook.md). Ghi dữ liệu thật vào stack.
test-e2e:
	uv run --no-project --with pytest pytest tests/test_detect_e2e.py tests/test_alerts_e2e.py -q

lint:
	@echo "chưa có lint cho repo này (chưa cấu hình ruff/checkstyle)"

# Smoke đầu-cuối thật (LLM thật, mất vài phút): `make smoke` hoặc `make smoke ARGS="--phase alerts"`.
smoke:
	scripts/smoke.sh $(ARGS)
