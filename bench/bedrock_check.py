"""Small end-to-end check of the real provider path (Amazon Bedrock).

    AWS_PROFILE=<profile> AWS_REGION=us-west-2 uv run python bench/bedrock_check.py

This is not a load test. It sends about 20 streaming requests through the
service's HTTP API with ``BedrockClient`` as the provider and records time to
first token as seen by the HTTP client. Three cases:

* ``configured``: primary ``$BEDROCK_MODEL_ID``, fallback
  ``$BEDROCK_FALLBACK_MODEL_ID``. Whatever Bedrock does is recorded as it
  happens; if the primary model throttles, the router fails over for real.
* ``fallback_as_primary``: the fallback model serving as primary, so there is
  a measurement of the plain path on a model that is not being throttled.
* ``forced_mid_stream_failover``: the primary stream is cut after a few chunks
  by a test wrapper, so the router must resume the answer on another model.
  The cut is injected; the model calls on both sides are real.

Results are grouped by the model that actually served each request. Writes
``bench/results/bedrock_check.json``. Cost is a few cents.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
import time
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import uvicorn

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "bench"))

from analyze import pct  # noqa: E402

from agent_service.app import create_app  # noqa: E402
from agent_service.bedrock import DEFAULT_BEDROCK_FALLBACK_MODEL_ID, DEFAULT_BEDROCK_MODEL_ID, BedrockClient  # noqa: E402
from agent_service.config import ServiceConfig, TenantConfig  # noqa: E402
from agent_service.llm import LLMRequest, ProviderError  # noqa: E402
from agent_service.metrics import Metrics  # noqa: E402
from agent_service.service import AgentService  # noqa: E402

PROMPTS = [
    "List three checks an on-call engineer should run when an API's p95 latency doubles.",
    "Explain in four sentences what a circuit breaker does in a service client.",
    "Give a short checklist for rolling back a bad deployment.",
    "Describe the difference between rate limiting and concurrency limiting in three sentences.",
    "What is a retry budget and why does it prevent retry storms? Answer briefly.",
]


class CutAfter:
    """Test wrapper: forwards a real stream, then fails it after ``chunks`` chunks."""

    def __init__(self, inner: BedrockClient, chunks: int) -> None:
        self.inner, self.chunks = inner, chunks
        self.name, self.kind = inner.name, inner.kind

    async def stream(self, req: LLMRequest) -> AsyncIterator[bytes]:
        sent = 0
        async for frame in self.inner.stream(req):
            if sent >= self.chunks:
                raise ProviderError("reset", "injected: stream cut by bench/bedrock_check.py")
            sent += 1
            yield frame


async def serve(service: AgentService):  # type: ignore[no-untyped-def]
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(64)
    sock.setblocking(False)
    app = create_app(service, enable_admin=False, ui_dir=None)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        await asyncio.sleep(0.01)
    return server, task, sock.getsockname()[1]


async def one(client: httpx.AsyncClient, index: int, max_tokens: int) -> dict:
    started = time.perf_counter()
    row: dict = {"request": index, "prompt": PROMPTS[index % len(PROMPTS)], "status": None, "ttft_s": None, "events": []}
    text: list[str] = []
    async with client.stream(
        "POST", "/v1/sessions", headers={"X-Tenant-Id": "check"},
        json={"prompt": row["prompt"], "max_tokens": max_tokens, "session_id": f"bedrock-check-{index}"},
    ) as resp:
        row["status"] = resp.status_code
        name = ""
        async for line in resp.aiter_lines():
            if line.startswith("event: "):
                name = line[7:]
            elif line.startswith("data: "):
                data = json.loads(line[6:])
                if name == "token":
                    if row["ttft_s"] is None:
                        row["ttft_s"] = round(time.perf_counter() - started, 3)
                    text.append(data["text"])
                else:
                    row["events"].append({name: data})
    row["total_s"] = round(time.perf_counter() - started, 3)
    row["chunks"] = len(text)
    row["text"] = "".join(text)
    done = next((e["done"] for e in row["events"] if "done" in e), None)
    row["completed"] = done is not None and done["chunks"] == len(text)
    row["providers"] = done["providers"] if done else []
    row["failovers"] = [e["failover"] for e in row["events"] if "failover" in e]
    return row


async def batch(service: AgentService, count: int, first_index: int, concurrency: int, max_tokens: int) -> list[dict]:
    server, task, port = await serve(service)
    gate = asyncio.Semaphore(concurrency)
    models = {c.name: c.inner.model_id if isinstance(c, CutAfter) else c.model_id for c in service.clients}  # type: ignore[attr-defined]
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=120) as client:
            async def guarded(i: int) -> dict:
                async with gate:
                    row = await one(client, i, max_tokens)
                    row["served_by_models"] = [models[p] for p in row["providers"]]
                    return row

            return await asyncio.gather(*[guarded(first_index + i) for i in range(count)])
    finally:
        server.should_exit = True
        await task


def stats(rows: list[dict]) -> dict:
    ttft = [r["ttft_s"] for r in rows if r["ttft_s"] is not None]
    total = [r["total_s"] for r in rows if r["completed"]]
    return {
        "requests": len(rows),
        "completed": sum(1 for r in rows if r["completed"]),
        "ttft_min_s": min(ttft) if ttft else None,
        "ttft_p50_s": pct(ttft, 50), "ttft_p95_s": pct(ttft, 95), "ttft_max_s": max(ttft) if ttft else None,
        "total_p50_s": pct(total, 50), "total_max_s": max(total) if total else None,
        "chunks_mean": round(sum(r["chunks"] for r in rows) / len(rows), 1) if rows else None,
    }


def case(name: str, description: str, primary: str, fallback: str, service: AgentService, rows: list[dict]) -> dict:
    """Summarise one case, grouped by the model(s) that actually served each request."""
    groups: dict[str, list[dict]] = {}
    for row in rows:
        key = " then ".join(row["served_by_models"]) if row["served_by_models"] else "not served"
        groups.setdefault(key, []).append(row)
    attempts = {f"{provider}:{result}": int(v) for (provider, result), v in sorted(service.m.attempts.values.items())}
    return {
        "case": name,
        "description": description,
        "primary_model_id": primary,
        "fallback_model_id": fallback,
        **stats(rows),
        "served_by": [{"models": key, **stats(group)} for key, group in sorted(groups.items())],
        "failovers": sum(len(r["failovers"]) for r in rows),
        "provider_attempts_by_result": attempts,
        "requests_detail": rows,
    }


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--configured", type=int, default=10)
    ap.add_argument("--fallback-as-primary", type=int, default=6)
    ap.add_argument("--forced", type=int, default=4)
    ap.add_argument("--concurrency", type=int, default=2)
    ap.add_argument("--max-tokens", type=int, default=160)
    args = ap.parse_args()

    primary_id = os.getenv("BEDROCK_MODEL_ID", DEFAULT_BEDROCK_MODEL_ID)
    fallback_id = os.getenv("BEDROCK_FALLBACK_MODEL_ID", DEFAULT_BEDROCK_FALLBACK_MODEL_ID)
    third_id = os.getenv("BEDROCK_THIRD_MODEL_ID", "us.amazon.nova-lite-v1:0")
    tenants = [TenantConfig("check", rate_limit_rps=20, burst=40, max_concurrency=8)]
    cfg = ServiceConfig(ttft_timeout_s=30.0, slow_ttft_s=10.0, chunk_timeout_s=30.0)
    limits = {"bedrock-primary": 8, "bedrock-fallback": 8}

    def build(first_model: str, second_model: str, cut: int | None = None) -> AgentService:
        primary = BedrockClient("bedrock-primary", model_id=first_model)
        fallback = BedrockClient("bedrock-fallback", model_id=second_model)
        first = CutAfter(primary, cut) if cut is not None else primary
        return AgentService([first, fallback], tenants, cfg, limits=limits, failover_headroom=4,  # type: ignore[list-item]
                            metrics=Metrics(), keep_text=True)

    cases = []
    svc = build(primary_id, fallback_id)
    rows = await batch(svc, args.configured, 0, args.concurrency, args.max_tokens)
    cases.append(case("configured", "Primary and fallback as configured; nothing injected.", primary_id, fallback_id, svc, rows))

    svc = build(fallback_id, third_id)
    rows = await batch(svc, args.fallback_as_primary, 100, args.concurrency, args.max_tokens)
    cases.append(case("fallback_as_primary", "The fallback model serving as primary; nothing injected.", fallback_id, third_id, svc, rows))

    svc = build(fallback_id, third_id, cut=4)
    rows = await batch(svc, args.forced, 200, 1, args.max_tokens)
    cases.append(case(
        "forced_mid_stream_failover",
        "Primary stream cut after 4 chunks by a test wrapper; the router resumes on the second model. Both model calls are real.",
        fallback_id, third_id, svc, rows,
    ))

    result = {
        "label": "real model calls: Amazon Bedrock Converse stream (not a load test)",
        "run_unix": round(time.time()),
        "region": os.getenv("AWS_REGION", "us-west-2"),
        "max_tokens": args.max_tokens,
        "concurrency": args.concurrency,
        "total_requests": sum(c["requests"] for c in cases),
        "ttft_definition": "HTTP request sent to first token event received, measured at the HTTP client through the full service path",
        "cases": cases,
    }
    out = ROOT / "bench" / "results" / "bedrock_check.json"
    out.write_text(json.dumps(result, indent=1) + "\n")
    slim = {**result, "cases": [{k: v for k, v in c.items() if k != "requests_detail"} for c in cases]}
    (ROOT / "ui" / "data").mkdir(parents=True, exist_ok=True)
    (ROOT / "ui" / "data" / "bedrock_check.json").write_text(json.dumps(slim, indent=1) + "\n")
    print(json.dumps(slim, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
