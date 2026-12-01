# Absolute, because most recipes run from backend/
VENV := $(CURDIR)/backend/.venv
PYTHON := $(VENV)/bin/python
PIP := $(VENV)/bin/pip
UVICORN := $(VENV)/bin/uvicorn
NODE_PATH := /opt/homebrew/opt/node@22/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin
NPM := PATH="$(NODE_PATH):$$PATH" npm

# Host port of the docker-compose Postgres. Override when 5432 is taken:
#   make test-pg FLEET_DB_PORT=55432
FLEET_DB_PORT ?= 5432
export FLEET_DB_PORT

# Database used by the Postgres test tier. Its name must end in _test: the
# fixtures truncate tables and refuse any other database.
PG_TEST_DB ?= fleet_test
TEST_DATABASE_URL := postgresql+asyncpg://fleet:fleet@localhost:$(FLEET_DB_PORT)/$(PG_TEST_DB)

# The unit tier. Stated here as well as in pytest.ini so that `make test`
# never selects the real-Fly tests, whatever the environment holds.
UNIT_MARKERS := not integration and not postgres

.PHONY: test test-pg test-integration pg-test-db migrate lint dev dev-frontend build-frontend db-up db-down db-logs install install-frontend

install:
	python3 -m venv $(VENV)
	$(PIP) install -r backend/requirements.txt -q

install-frontend:
	$(NPM) install --prefix frontend

# Unit tier: in-memory SQLite and mocks. No credentials, no network.
test:
	cd backend && $(PYTHON) -m pytest tests/ -v -m "$(UNIT_MARKERS)"

# Postgres tier against the docker-compose database ($(PG_TEST_DB)).
test-pg: pg-test-db
	cd backend && TEST_DATABASE_URL="$(TEST_DATABASE_URL)" $(PYTHON) -m pytest tests/ -v -m postgres

# Real Fly.io machines: needs FLY_API_TOKEN and costs money.
test-integration:
	cd backend && $(PYTHON) -m pytest tests/ -v -m integration

# Start the compose database and create $(PG_TEST_DB) in it if missing.
# Retries because the server can still be finishing its first start.
pg-test-db:
	docker compose up -d --wait db
	@for i in $$(seq 1 30); do \
		if docker compose exec -T db psql -U fleet -d postgres -tAc \
			"SELECT 1 FROM pg_database WHERE datname = '$(PG_TEST_DB)'" 2>/dev/null | grep -q 1; then \
			exit 0; \
		fi; \
		docker compose exec -T db createdb -U fleet "$(PG_TEST_DB)" 2>/dev/null && exit 0; \
		sleep 1; \
	done; \
	echo "could not create database $(PG_TEST_DB)" >&2; exit 1

# Create or upgrade the schema of the database at DATABASE_URL (backend/.env
# or the environment). The same runner is Fly's release command.
migrate:
	cd backend && $(PYTHON) -m app.db.migrate

lint:
	cd backend && $(PYTHON) -m py_compile app/main.py

dev:
	cd backend && $(UVICORN) app.main:app --host 0.0.0.0 --port 8080 --reload

dev-frontend:
	$(NPM) run --prefix frontend dev

build-frontend:
	$(NPM) run --prefix frontend build

db-up:
	docker compose up -d db

db-down:
	docker compose down

db-logs:
	docker compose logs -f db
