"""Run the control plane: ``python -m app.serve``.

Listens on one dual-stack socket, IPv6 and IPv4 on the same port. Fly's
private network (``<app>.internal``, which the proxy uses to reach this app)
is IPv6 only, and ``uvicorn --host ::`` binds IPv6 only, refusing IPv4. If
the host has no IPv6 at all, it falls back to IPv4 alone.
"""

import logging
import os
import socket

import uvicorn

logger = logging.getLogger("app.serve")

DEFAULT_PORT = 8080

# On a deploy or restart Fly sends SIGINT and, after ``kill_timeout`` in
# fly.toml, kills the process. uvicorn stops accepting connections on the
# signal and waits for requests in flight, for at most this long; requests
# still running then are cancelled. It covers a synchronous release
# (DELETE /sessions/{id}): up to operations.LOCK_TIMEOUT waiting for its first
# lock, then at most machine_flows.RELEASE_LIMIT_SECONDS, with a margin.
# After it, the lifespan shutdown still joins the workers, releases the
# worker lease and disposes the database engine, each bounded; fly.toml's
# kill_timeout covers the total (tests/test_shutdown.py checks the sum).
GRACEFUL_SHUTDOWN_SECONDS = 60


def dual_stack_socket(port: int) -> socket.socket:
    """A listening-ready TCP socket on ``port`` for IPv6 and IPv4, or IPv4
    alone when IPv6 is not available."""
    try:
        sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    except OSError as e:
        logger.warning(f"No IPv6 on this host ({e!r}); listening on IPv4 only")
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", port))
        return sock
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # 0: accept IPv4 too, as IPv4-mapped addresses.
    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    sock.bind(("::", port))
    return sock


def build_config(app: str = "app.main:app") -> uvicorn.Config:
    """uvicorn's defaults, as the previous command line used them, plus a
    bounded graceful shutdown."""
    return uvicorn.Config(app, timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_SECONDS)


def main() -> None:
    port = int(os.environ.get("PORT", DEFAULT_PORT))
    sock = dual_stack_socket(port)
    uvicorn.Server(build_config()).run(sockets=[sock])


if __name__ == "__main__":
    main()
