"""HTTP layer: FastAPI application shared by the main service and the baseline."""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .baseline import NaiveService
from .bedrock import DEFAULT_BEDROCK_FALLBACK_MODEL_ID, BedrockClient
from .config import ServiceConfig, TenantConfig, load_tenants
from .llm import LLMClient
from .metrics import Metrics
from .router import Session
from .scheduler import Rejected
from .scripted import LatencyProfile, ScriptedClient
from .service import AgentService

UI_DIR = Path(__file__).resolve().parents[2] / "ui"


class SimHints(BaseModel):
    chunk_bytes: int | None = Field(default=None, ge=16, le=65536)


class SessionRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=20000)
    max_tokens: int = Field(default=256, ge=1, le=8192)
    session_id: str | None = Field(default=None, max_length=64)
    sim: SimHints | None = None


def error_body(code: str, message: str, **extra: Any) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, **extra}}


def build_clients(providers: str | None = None) -> list[LLMClient]:
    """Provider set from ``$PROVIDERS``: ``scripted`` (default) or ``bedrock``."""
    providers = (providers or os.getenv("PROVIDERS", "scripted")).lower()
    if providers == "bedrock":
        return [
            BedrockClient("bedrock-primary"),
            BedrockClient(
                "bedrock-fallback",
                model_id=os.getenv("BEDROCK_FALLBACK_MODEL_ID", DEFAULT_BEDROCK_FALLBACK_MODEL_ID),
            ),
        ]
    return [
        ScriptedClient(
            "provider-a",
            profile=LatencyProfile(0.45, 0.35, 0.22, 0.45),
            capacity=int(os.getenv("PROVIDER_A_CAPACITY", "1500")),
        ),
        ScriptedClient(
            "provider-b",
            profile=LatencyProfile(0.70, 0.35, 0.28, 0.45),
            capacity=int(os.getenv("PROVIDER_B_CAPACITY", "1150")),
        ),
    ]


def build_service(
    mode: str,
    clients: list[LLMClient],
    tenants: list[TenantConfig] | None = None,
    cfg: ServiceConfig | None = None,
) -> AgentService | NaiveService:
    cfg = cfg or ServiceConfig()
    if mode == "baseline":
        return NaiveService(clients, cfg, metrics=Metrics())
    scripted = all(isinstance(c, ScriptedClient) for c in clients)
    limits = {
        clients[0].name: int(os.getenv("PROVIDER_A_LIMIT", "1400" if scripted else "16")),
        clients[-1].name: int(os.getenv("PROVIDER_B_LIMIT", "1100" if scripted else "16")),
    }
    return AgentService(
        clients,
        tenants if tenants is not None else load_tenants(),
        cfg,
        limits=limits,
        failover_headroom=50 if scripted else 4,
        metrics=Metrics(),
        keep_text=not scripted,
    )


def create_app(
    service: AgentService | NaiveService | None = None,
    *,
    mode: str | None = None,
    enable_admin: bool | None = None,
    ui_dir: Path | None = UI_DIR,
) -> FastAPI:
    mode = mode or os.getenv("SERVICE_MODE", "protected")
    if service is None:
        service = build_service(mode, build_clients())
    if enable_admin is None:
        enable_admin = os.getenv("ENABLE_FAULT_ADMIN", "0") == "1"
    metrics = service.m
    clients = service.clients
    scripted = {c.name: c for c in clients if isinstance(c, ScriptedClient)}
    metrics.sim_chunks.collect(lambda: {(n,): float(c.chunks_generated) for n, c in scripted.items()})
    metrics.sim_calls.collect(lambda: {(n,): float(c.calls) for n, c in scripted.items()})

    async def loop_lag_monitor() -> None:
        loop = asyncio.get_running_loop()
        interval, worst, window_start = 0.05, 0.0, loop.time()
        while True:
            before = loop.time()
            await asyncio.sleep(interval)
            now = loop.time()
            worst = max(worst, now - before - interval)
            if now - window_start >= 1.0:
                metrics.loop_lag.set(worst)
                worst, window_start = 0.0, now

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await service.start()
        monitor = asyncio.create_task(loop_lag_monitor())
        try:
            yield
        finally:
            monitor.cancel()
            await service.stop()

    app = FastAPI(
        title="Agent session service",
        version="0.1.0",
        description="Multi-tenant streaming agent sessions with admission control and provider failover.",
        lifespan=lifespan,
    )
    app.state.service = service

    @app.post("/v1/sessions")
    async def open_session(body: SessionRequest, x_tenant_id: str | None = Header(default=None)):  # type: ignore[no-untyped-def]
        if not x_tenant_id:
            return JSONResponse(error_body("missing_tenant", "X-Tenant-Id header is required"), status_code=400)
        if isinstance(service, AgentService) and not service.scheduler.knows(x_tenant_id):
            return JSONResponse(error_body("unknown_tenant", f"tenant {x_tenant_id} is not configured"), status_code=404)
        sess = Session(
            session_id=body.session_id or uuid.uuid4().hex,
            tenant=x_tenant_id,
            prompt=body.prompt,
            max_tokens=body.max_tokens,
            sim_chunk_bytes=body.sim.chunk_bytes if body.sim else None,
        )
        try:
            return service.open_session(sess)
        except Rejected as rejected:
            retry_after = max(1, round(rejected.retry_after_s + 0.5))
            return JSONResponse(
                error_body(rejected.reason, rejected.message, retry_after_s=round(rejected.retry_after_s, 2)),
                status_code=rejected.status,
                headers={"Retry-After": str(retry_after)},
            )

    @app.get("/v1/status")
    async def status() -> dict[str, object]:
        return service.status()

    @app.get("/v1/tenants")
    async def tenants() -> dict[str, object]:
        if not isinstance(service, AgentService):
            return {"tenants": []}
        return {
            "tenants": [
                {
                    "tenant_id": t.cfg.tenant_id,
                    "rate_limit_rps": t.cfg.rate_limit_rps,
                    "burst": t.cfg.burst,
                    "max_concurrency": t.cfg.max_concurrency,
                    "max_queued": t.cfg.max_queued,
                    "weight": t.cfg.weight,
                    "running": t.running,
                    "queued": len(t.queue),
                }
                for t in service.scheduler._tenants.values()
            ]
        }

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz():  # type: ignore[no-untyped-def]
        if service.ready():
            return {"status": "ready"}
        return JSONResponse(error_body("providers_unavailable", "no provider is available"), status_code=503)

    @app.get("/metrics")
    async def metrics_endpoint() -> PlainTextResponse:
        return PlainTextResponse(metrics.render(), media_type="text/plain; version=0.0.4; charset=utf-8")

    if enable_admin:

        @app.get("/admin/faults")
        async def get_faults() -> dict[str, object]:
            return {name: client.faults.as_dict() for name, client in scripted.items()}

        @app.post("/admin/faults")
        async def set_faults(body: dict[str, dict[str, Any]]):  # type: ignore[no-untyped-def]
            for name, values in body.items():
                if name not in scripted:
                    return JSONResponse(error_body("unknown_provider", f"no simulated provider {name}"), status_code=404)
                try:
                    scripted[name].faults.update(values)
                except (KeyError, TypeError, ValueError) as exc:
                    return JSONResponse(error_body("invalid_fault", f"bad fault setting: {exc}"), status_code=400)
            return {name: client.faults.as_dict() for name, client in scripted.items()}

    if ui_dir is not None and ui_dir.is_dir():
        app.mount("/", StaticFiles(directory=ui_dir, html=True), name="ui")
    return app
