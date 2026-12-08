"""Process entry point. ``python -m agent_service.server --mode protected``.

Listens on one or more ports with a fixed kernel send buffer. A fixed
``SO_SNDBUF`` turns off send-buffer auto-tuning, so a client that stops reading
is noticed after a bounded amount of data instead of after megabytes.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket

import uvicorn

from .app import create_app


def listen(host: str, port: int, sndbuf: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if sndbuf > 0:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
    sock.bind((host, port))
    sock.listen(2048)
    sock.setblocking(False)
    return sock


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("protected", "baseline"), default=os.getenv("SERVICE_MODE", "protected"))
    parser.add_argument("--host", default=os.getenv("HOST", "127.0.0.1"))
    parser.add_argument("--ports", default=os.getenv("PORTS", "8000"), help="comma-separated listen ports")
    parser.add_argument("--sndbuf", type=int, default=int(os.getenv("SO_SNDBUF", "32768")))
    parser.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "warning"))
    args = parser.parse_args()

    app = create_app(mode=args.mode)
    config = uvicorn.Config(app, log_level=args.log_level, access_log=False, loop="uvloop", http="httptools")
    server = uvicorn.Server(config)
    sockets = [listen(args.host, int(port), args.sndbuf) for port in args.ports.split(",")]
    asyncio.run(server.serve(sockets=sockets), loop_factory=_loop_factory())


def _loop_factory():  # type: ignore[no-untyped-def]
    try:
        import uvloop

        return uvloop.new_event_loop
    except ImportError:  # pragma: no cover
        return asyncio.new_event_loop


if __name__ == "__main__":
    main()
