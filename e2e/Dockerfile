# The end-to-end harness's own image: the fake Fly (fakefly/), the fake
# browser (fakebrowser/) and the test runner (tests/). Build from the
# repository root:
#   docker build -f e2e/Dockerfile .
# The control plane and the proxy are not in it: the harness runs their
# real images, built from backend/Dockerfile and proxy/Dockerfile.

# The same base, pinned by digest, as the control-plane image.
FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

RUN groupadd --system --gid 10002 e2e \
    && useradd --system --uid 10002 --gid e2e --no-create-home \
        --home-dir /nonexistent --shell /usr/sbin/nologin e2e

WORKDIR /e2e

COPY e2e/requirements.txt requirements.txt
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r requirements.txt

COPY e2e/fakefly/ fakefly/
COPY e2e/fakebrowser/ fakebrowser/
COPY e2e/tests/ tests/
COPY e2e/pytest.ini pytest.ini

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

# The fakes run as this user; the runner is started as root (docker-compose.yml)
# because it drives containers of the project through the Docker socket.
USER 10002:10002
