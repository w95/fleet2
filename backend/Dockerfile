# Control-plane image. Build from the repository root:
#   docker build -f backend/Dockerfile .
# The dashboard is built in the first stage, so a clean checkout builds
# without any local frontend build step.

# --- Dashboard bundle ---
FROM node:22-slim AS frontend

WORKDIR /frontend

# Install dependencies first so they are cached until the lock file changes
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/ ./
RUN npm run build

# --- Control plane ---
FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY backend/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY backend/app/ app/

# Migrations, run by the release command: python -m app.db.migrate
COPY backend/alembic.ini alembic.ini
COPY backend/alembic/ alembic/

# Copy the dashboard bundle built above
COPY --from=frontend /frontend/dist/ ./static/

EXPOSE 8080

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
