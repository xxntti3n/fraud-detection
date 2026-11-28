COMPOSE = docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test lint smoke db-init

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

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

test:
	@echo "chưa có test (plan v2 Task 2+)"

lint:
	@echo "chưa có lint (plan v2 Task 9)"

smoke:
	@echo "chưa có smoke (plan v2 Task 8)"
