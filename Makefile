VENV := backend/.venv
PYTHON := $(VENV)/bin/python
PIP := $(VENV)/bin/pip
UVICORN := $(VENV)/bin/uvicorn
NODE_PATH := /opt/homebrew/opt/node@22/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin
NPM := PATH="$(NODE_PATH):$$PATH" npm

.PHONY: test lint dev dev-frontend build-frontend db-up db-down db-logs install install-frontend

install:
	python3 -m venv $(VENV)
	$(PIP) install -r backend/requirements.txt -q

install-frontend:
	$(NPM) install --prefix frontend

test:
	cd backend && $(PYTHON) -m pytest tests/ -v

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
