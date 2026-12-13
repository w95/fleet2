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

# The backend runs on Python 3.11, as in the image. `python3` may be older.
PYTHON_311 ?= python3.11

# Locks are compiled with uv (https://docs.astral.sh/uv/): one resolution for
# every platform, on Python 3.11, with hashes.
UV ?= uv
LOCK_FLAGS := --universal --python-version 3.11 --generate-hashes --custom-compile-command "make lock" --quiet

.PHONY: test test-pg test-integration pg-test-db migrate lint dev dev-frontend build-frontend db-up db-down db-logs install install-frontend lock e2e e2e-lock

# Runtime and test locks, with hash checking. An existing venv on another
# Python version is refused rather than half-upgraded.
install:
	$(PYTHON_311) -m venv $(VENV)
	@$(PYTHON) -c 'import sys; sys.exit(sys.version_info[:2] != (3, 11))' || { \
		echo "backend/.venv is not Python 3.11: remove it and run make install again" >&2; exit 1; }
	$(PIP) install --require-hashes -r backend/requirements.txt -r backend/requirements-test.txt -q

# Regenerate both locks after editing backend/requirements*.in. uv keeps the
# versions already locked; `make lock LOCK_ARGS=--upgrade` moves every package
# to the newest version its range allows. The test lock is resolved first
# because it holds every package; the runtime lock is then constrained to it,
# so the image runs the versions the tests ran.
lock:
	cd backend && $(UV) pip compile $(LOCK_FLAGS) $(LOCK_ARGS) requirements-test.in -o requirements-test.txt
	cd backend && $(UV) pip compile $(LOCK_FLAGS) requirements.in -c requirements-test.txt -o requirements.txt

# End-to-end: the real control-plane and proxy images with Postgres, a fake
# Fly Machines API and a fake browser, in Docker Compose (project fleet-e2e).
# Builds, runs the tests in a container on the compose network, keeps the
# logs in e2e/.logs on failure, and always tears the stack down. Takes about
# 35 minutes. Pass pytest arguments with E2E_ARGS, e.g. E2E_ARGS="-k lease".
e2e:
	e2e/run.sh $(E2E_ARGS)

# Lock the harness image's requirements after editing e2e/requirements.in.
e2e-lock:
	cd e2e && $(UV) pip compile --universal --python-version 3.11 --generate-hashes --custom-compile-command "make e2e-lock" --quiet requirements.in -o requirements.txt

install-frontend:
	$(NPM) install --prefix frontend

# Unit tier: in-memory SQLite and mocks. No credentials, no network, no
# DATABASE_URL: tests/conftest.py sets one that never resolves.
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
# or the environment). The same runner is Fly's release command. There is no
# default: without DATABASE_URL, this and `make dev` stop with one line
# naming it. For the Compose database:
#   DATABASE_URL=postgresql+asyncpg://fleet:fleet@localhost:$(FLEET_DB_PORT)/fleet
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
