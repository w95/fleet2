.PHONY: test lint dev dev-frontend build-frontend

test:
	cd backend && python -m pytest tests/ -v

lint:
	cd backend && python -m py_compile app/main.py

dev:
	cd backend && uvicorn app.main:app --host 0.0.0.0 --port 8080 --reload

dev-frontend:
	cd frontend && npm run dev

build-frontend:
	cd frontend && npm run build
