from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from collections.abc import AsyncIterator

import httpx
import uvicorn

from agent_service.app import create_app
from agent_service.baseline import NaiveService
from agent_service.breaker import BreakerConfig
from agent_service.config import ServiceConfig, TenantConfig
from agent_service.metrics import Metrics
from agent_service.scripted import LatencyProfile, ScriptedClient
from agent_service.service import AgentService


def tenants() -> list[TenantConfig]:
    return [
        TenantConfig("acme", rate_limit_rps=500, burst=500, max_concurrency=50),
        TenantConfig("tiny", rate_limit_rps=2, burst=2, max_concurrency=1, max_queued=1),
    ]


def clients(time_scale: float = 0.01) -> list[ScriptedClient]:
    return [
        ScriptedClient("provider-a", profile=LatencyProfile(0.45, 0.35, 0.22, 0.45), capacity=100, time_scale=time_scale),
        ScriptedClient("provider-b", profile=LatencyProfile(0.70, 0.35, 0.28, 0.45), capacity=100, time_scale=time_scale),
    ]


def config(**overrides: object) -> ServiceConfig:
    cfg = ServiceConfig(
        max_queue=20, max_queue_wait_s=0.5, ttft_timeout_s=0.5, slow_ttft_s=0.25, chunk_timeout_s=0.5,
        retry_base_s=0.001, retry_cap_s=0.01, provider_wait_s=0.1, backpressure_grace_s=0.3,
        breaker=BreakerConfig(min_calls=5, open_s=0.3, max_open_s=0.6, half_open_probes=2, close_after=2),
    )
    for key, value in overrides.items():
        setattr(cfg, key, value)
    return cfg


def protected(time_scale: float = 0.01, limits: dict[str, int] | None = None, **cfg: object) -> AgentService:
    return AgentService(
        clients(time_scale), tenants(), config(**cfg),
        limits=limits or {"provider-a": 20, "provider-b": 20}, failover_headroom=5, metrics=Metrics(),
    )


def naive(time_scale: float = 0.01, **cfg: object) -> NaiveService:
    return NaiveService(clients(time_scale), config(**cfg), metrics=Metrics())


def parse_sse(text: str) -> list[tuple[str, dict]]:
    events = []
    for block in text.strip().split("\n\n"):
        if not block:
            continue
        name, _, data = block.partition("\ndata: ")
        events.append((name.removeprefix("event: "), json.loads(data)))
    return events


@contextlib.asynccontextmanager
async def in_process(service: AgentService | NaiveService) -> AsyncIterator[httpx.AsyncClient]:
    """The app behind httpx's ASGI transport (responses are buffered, not streamed)."""
    app = create_app(service, enable_admin=True, ui_dir=None)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


@contextlib.asynccontextmanager
async def live_server(service: AgentService | NaiveService, sndbuf: int = 0) -> AsyncIterator[int]:
    """A real uvicorn server on an ephemeral port, in the test's event loop."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if sndbuf:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    sock.setblocking(False)
    port = sock.getsockname()[1]
    app = create_app(service, enable_admin=True, ui_dir=None)
    server = uvicorn.Server(uvicorn.Config(app, log_level="critical", access_log=False, loop="asyncio"))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        await asyncio.sleep(0.01)
    try:
        yield port
    finally:
        server.should_exit = True
        server.force_exit = True
        await asyncio.wait_for(task, timeout=10)


async def eventually(predicate, timeout: float = 3.0) -> bool:  # type: ignore[no-untyped-def]
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.01)
    return predicate()


def post(tenant: str = "acme", max_tokens: int = 40, **extra: object) -> dict:
    return {
        "url": "/v1/sessions",
        "headers": {"X-Tenant-Id": tenant},
        "json": {"prompt": "check the order", "max_tokens": max_tokens, **extra},
    }
