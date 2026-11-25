COMPOSE = docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test lint seed smoke

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

# Mỗi thành phần tự bỏ qua nếu chưa có manifest (repo dựng dần theo plan).
test:
	@if [ -f control/pyproject.toml ]; then cd control && python -m pytest -q; else echo "skip control (chưa có pyproject.toml)"; fi
	@if [ -f jobs/agent/pom.xml ]; then cd jobs && mvn -q test; else echo "skip jobs (chưa có pom.xml)"; fi
	@if [ -f web/package.json ]; then cd web && npm run build && npm test; else echo "skip web (chưa có package.json)"; fi

lint:
	@if [ -f control/pyproject.toml ]; then cd control && python -m ruff check .; else echo "skip control (chưa có pyproject.toml)"; fi
	@if [ -f web/package.json ]; then cd web && npm run lint; else echo "skip web (chưa có package.json)"; fi

seed:
	python scripts/generator.py

smoke:
	bash scripts/smoke.sh
