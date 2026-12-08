"""Naive baseline: the same endpoint with none of the protections.

What it does not have, compared with ``AgentService``:

* no admission control: no queue bound, no per-tenant rate or concurrency limit;
* no circuit breaker: every session tries the primary provider first;
* unbounded retries: before the first chunk it retries forever, alternating
  providers, with a fixed 50 ms pause and no retry budget or jitter;
* no frame validation and no resume: a stream that fails after its first chunk
  ends truncated, and frames are forwarded as they arrive;
* no backpressure: a detached task copies the provider stream into an
  unbounded queue, and keeps running if the client disconnects.

It does share the first-chunk timeout with the main service, so the comparison
isolates the items above rather than an absent timeout.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

from starlette.responses import StreamingResponse

from ..config import ServiceConfig
from ..llm import LLMClient, LLMRequest, ProviderError
from ..metrics import Metrics
from ..router import Session, sse
from ..sse import SSE_HEADERS

RETRY_PAUSE_S = 0.05


class NaiveService:
    mode = "baseline"

    def __init__(self, clients: list[LLMClient], cfg: ServiceConfig | None = None, *, metrics: Metrics | None = None) -> None:
        self.clients = clients
        self.cfg = cfg or ServiceConfig()
        self.m = metrics or Metrics()
        self.open_streams = 0
        self.running = 0
        self._inflight = {client.name: 0 for client in clients}
        self._tasks: set[asyncio.Task[None]] = set()
        self.m.inflight.collect(lambda: {(): float(self.running)})
        self.m.open_streams.collect(lambda: {(): float(self.open_streams)})
        self.m.queue_depth.collect(lambda: {(): 0.0})
        self.m.provider_inflight.collect(lambda: {(k,): float(v) for k, v in self._inflight.items()})
        self.m.breaker_state.collect(lambda: {(c.name,): 0.0 for c in self.clients})

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        for task in list(self._tasks):
            task.cancel()

    def status(self) -> dict[str, object]:
        return {
            "mode": self.mode,
            "running": self.running,
            "queued": 0,
            "degraded": False,
            "providers": [
                {"name": c.name, "kind": c.kind, "breaker": "none", "inflight": self._inflight[c.name]}
                for c in self.clients
            ],
        }

    def ready(self) -> bool:
        return True

    def open_session(self, sess: Session) -> StreamingResponse:
        sess.arrived_at = asyncio.get_running_loop().time()
        return StreamingResponse(self._deliver(sess), headers={k.decode(): v.decode() for k, v in SSE_HEADERS})

    async def _deliver(self, sess: Session) -> AsyncIterator[bytes]:
        queue: asyncio.Queue[bytes | None] = asyncio.Queue()  # unbounded
        held = [0, True]  # bytes queued for this client, client still attached
        task = asyncio.create_task(self._pump(sess, queue, held))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        self.open_streams += 1
        try:
            while True:
                item = await queue.get()
                if item is None:
                    return
                held[0] -= len(item)
                self.m.track_buffer(-len(item))
                yield item
        finally:
            held[1] = False
            self.m.track_buffer(-held[0])
            self.open_streams -= 1

    async def _pump(self, sess: Session, queue: asyncio.Queue[bytes | None], held: list) -> None:  # type: ignore[type-arg]
        m = self.m
        loop = asyncio.get_running_loop()
        self.running += 1
        m.started.inc()

        def put(item: bytes) -> None:
            if held[1]:
                held[0] += len(item)
                m.track_buffer(len(item))
            queue.put_nowait(item)

        try:
            while True:  # unbounded retries
                client = self.clients[sess.attempts % len(self.clients)]
                request = LLMRequest(
                    session_id=sess.session_id,
                    tenant=sess.tenant,
                    prompt=sess.prompt,
                    max_tokens=sess.max_tokens,
                    attempt=sess.attempts,
                    sim_chunk_bytes=sess.sim_chunk_bytes,
                )
                sess.attempts += 1
                m.calls.inc(client.name)
                self._inflight[client.name] += 1
                frames = client.stream(request)
                try:
                    async with asyncio.timeout(self.cfg.ttft_timeout_s):
                        raw = await anext(frames)
                    put(sse("meta", {"session_id": sess.session_id, "provider": client.name, "queue_wait_ms": 0}))
                    sess.first_chunk_at = loop.time()
                    while True:
                        frame = json.loads(raw)  # no validation beyond "is it JSON"
                        if frame.get("done"):
                            put(sse("done", {"chunks": sess.chunks, "providers": [client.name], "attempts": sess.attempts}))
                            sess.outcome = "completed"
                            m.attempts.inc(client.name, "ok")
                            return
                        put(b"event: token\ndata: " + raw + b"\n\n")
                        sess.chunks += 1
                        raw = await anext(frames)
                except (ProviderError, TimeoutError) as exc:
                    m.attempts.inc(client.name, getattr(exc, "kind", "timeout"))
                    if sess.chunks:
                        sess.outcome = "truncated"
                        put(sse("error", {
                            "code": "provider_error", "message": str(exc),
                            "truncated": True, "chunks_sent": sess.chunks,
                        }))
                        return
                    m.retries.inc("unbounded")
                    await asyncio.sleep(RETRY_PAUSE_S)
                finally:
                    self._inflight[client.name] -= 1
                    await frames.aclose()  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001 - e.g. a frame that is not JSON kills the stream
            sess.outcome = "truncated" if sess.chunks else "failed"
            m.attempts.inc("unknown", "crash")
        finally:
            self.running -= 1
            queue.put_nowait(None)
            m.sessions.inc(sess.tenant, sess.outcome or "failed")
            m.chunks_sent.inc(by=sess.chunks)
            if sess.first_chunk_at:
                m.ttft.observe(sess.first_chunk_at - sess.arrived_at)
            if sess.outcome == "completed":
                m.duration.observe(loop.time() - sess.arrived_at)
