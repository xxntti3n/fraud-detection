COMPOSE = docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test lint smoke

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

test:
	@echo "chưa có test (plan v2 Task 2+)"

lint:
	@echo "chưa có lint (plan v2 Task 9)"

smoke:
	@echo "chưa có smoke (plan v2 Task 8)"
