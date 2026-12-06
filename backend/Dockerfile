# Control-plane image. Build from the repository root:
#   docker build -f backend/Dockerfile .
# The dashboard is built in the first stage, so a clean checkout builds
# without any local frontend build step.
#
# Base images are pinned by digest (the multi-platform index), so two builds
# of one commit start from the same layers. To move to a newer patch release,
# replace the digest with the one `docker buildx imagetools inspect <tag>`
# prints.

# --- Dashboard bundle ---
FROM node:22-slim@sha256:be979e5523c76fa4d5ca4ebd3099078f220aa47ec39c48ad5b5df9314debd6eb AS frontend

WORKDIR /frontend

# Install dependencies first so they are cached until the lock file changes
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/ ./
RUN npm run build

# --- Control plane ---
FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

# The app runs as this unprivileged user. It owns nothing in the image:
# everything it reads is root-owned and world-readable, and it writes
# nothing at runtime. Python skips writing bytecode it cannot store.
RUN groupadd --system --gid 10001 fleet \
    && useradd --system --uid 10001 --gid fleet --no-create-home \
        --home-dir /nonexistent --shell /usr/sbin/nologin fleet

WORKDIR /app

# The runtime lock only: exact versions, every file checked against its
# hash, wheels only (nothing is compiled during the build). Test packages
# are in requirements-test.txt, which the image never installs.
COPY backend/requirements.txt requirements.txt
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r requirements.txt

# Copy application code
COPY backend/app/ app/

# Migrations, run by the release command: python -m app.db.migrate
COPY backend/alembic.ini alembic.ini
COPY backend/alembic/ alembic/

# Copy the dashboard bundle built above
COPY --from=frontend /frontend/dist/ ./static/

USER 10001:10001

EXPOSE 8080

# One dual-stack socket on port 8080, IPv6 and IPv4 (app/serve.py). Fly's
# private network (<app>.internal, used by the proxy) is IPv6 only, and
# uvicorn's own --host binds a single address family.
CMD ["python", "-m", "app.serve"]
