COMPOSE = docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test lint seed smoke

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

# Mỗi thành phần tự bỏ qua nếu chưa có manifest (repo dựng dần theo plan).
# TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE: cần cho Docker chạy trong VM (Colima) khi
# testcontainers dựng container Postgres; trên Linux giá trị này trùng mặc định.
test:
	@if [ -f control/pyproject.toml ]; then cd control && TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock uv run pytest -q; else echo "skip control (chưa có pyproject.toml)"; fi
	@if [ -d tests/e2e ]; then uv run --no-project --with pytest pytest -q tests/e2e; else echo "skip e2e (chưa có tests/e2e)"; fi
	@if [ -f jobs/pom.xml ]; then cd jobs && mvn -q test; else echo "skip jobs (chưa có pom.xml)"; fi
	@if [ -f web/package.json ]; then cd web && npm run build && npm test; else echo "skip web (chưa có package.json)"; fi

lint:
	@if [ -f control/pyproject.toml ]; then cd control && uv run ruff check .; else echo "skip control (chưa có pyproject.toml)"; fi
	@if [ -f web/package.json ]; then cd web && npm run lint; else echo "skip web (chưa có package.json)"; fi

seed:
	python scripts/generator.py

smoke:
	bash scripts/smoke.sh
