"""The main session service: admission, scheduling, routing and stream delivery."""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import AsyncIterator

from .breaker import STATE_CODE, CircuitBreaker
from .config import ServiceConfig, TenantConfig
from .limits import RetryBudget
from .llm import LLMClient
from .metrics import Metrics
from .router import Provider, ProviderRouter, Session, sse
from .scheduler import FairScheduler, QueueTimeout, Rejected, Ticket
from .sse import SSEResponse


class SessionBuffer:
    """Bounded byte buffer between the provider stream and the HTTP writer.

    ``put`` blocks when the buffer is full, which stops reads from the provider
    (backpressure). Time spent blocked is accumulated; the session is aborted
    once it exceeds ``grace_s``.
    """

    __slots__ = ("max_bytes", "grace_s", "_items", "_bytes", "_blocked_s", "_metrics", "_space", "_data", "closed")

    def __init__(self, max_bytes: int, grace_s: float, metrics: Metrics) -> None:
        self.max_bytes = max_bytes
        self.grace_s = grace_s
        self._items: deque[bytes] = deque()
        self._bytes = 0
        self._blocked_s = 0.0
        self._metrics = metrics
        self._space: asyncio.Future[None] | None = None
        self._data: asyncio.Future[None] | None = None
        self.closed = False

    async def put(self, item: bytes) -> bool:
        """Add ``item``. Returns False if the client exhausted its grace time."""
        if self._bytes >= self.max_bytes:
            loop = asyncio.get_running_loop()
            started = loop.time()
            self._space = loop.create_future()
            try:
                async with asyncio.timeout(max(0.0, self.grace_s - self._blocked_s)):
                    await self._space
            except TimeoutError:
                return False
            finally:
                self._space = None
                self._blocked_s += loop.time() - started
        self._items.append(item)
        self._bytes += len(item)
        self._metrics.track_buffer(len(item))
        if self._data is not None and not self._data.done():
            self._data.set_result(None)
        return True

    def close(self) -> None:
        self.closed = True
        if self._data is not None and not self._data.done():
            self._data.set_result(None)

    async def get(self) -> bytes | None:
        """Next item, or None once the buffer is closed and empty."""
        while not self._items:
            if self.closed:
                return None
            self._data = asyncio.get_running_loop().create_future()
            try:
                await self._data
            finally:
                self._data = None
        item = self._items.popleft()
        self._bytes -= len(item)
        self._metrics.track_buffer(-len(item))
        if self._space is not None and not self._space.done() and self._bytes < self.max_bytes:
            self._space.set_result(None)
        return item

    def discard(self) -> None:
        self._metrics.track_buffer(-self._bytes)
        self._items.clear()
        self._bytes = 0


class AgentService:
    mode = "protected"

    def __init__(
        self,
        clients: list[LLMClient],
        tenants: list[TenantConfig],
        cfg: ServiceConfig | None = None,
        *,
        limits: dict[str, int] | None = None,
        failover_headroom: int = 50,
        metrics: Metrics | None = None,
        keep_text: bool = False,
    ) -> None:
        self.cfg = cfg or ServiceConfig()
        self.m = metrics or Metrics()
        self.clients = clients
        limits = limits or {}
        self.providers = [
            Provider(
                client,
                CircuitBreaker(client.name, self.cfg.breaker, on_transition=self._on_breaker),
                limit=limits.get(client.name, 64),
                failover_headroom=failover_headroom,
                retry_budget=RetryBudget(self.cfg.retry_budget_ratio),
            )
            for client in clients
        ]
        self.router = ProviderRouter(self.providers, self.cfg, self.m, keep_text=keep_text)
        self.scheduler = FairScheduler(
            tenants,
            capacity=self.router.capacity,
            max_queue=self.cfg.max_queue,
            max_queue_wait_s=self.cfg.max_queue_wait_s,
            unavailable_retry_after=self.router.retry_after,
        )
        self.open_streams = 0
        self._ticker: asyncio.Task[None] | None = None
        m = self.m
        m.inflight.collect(lambda: {(): float(self.scheduler.running)})
        m.queue_depth.collect(lambda: {(): float(self.scheduler.queued)})
        m.open_streams.collect(lambda: {(): float(self.open_streams)})
        m.tenant_inflight.collect(
            lambda: {(t,): float(self.scheduler.tenant_running(t)) for t in self.scheduler.tenant_ids()}
        )
        m.provider_inflight.collect(lambda: {(p.name,): float(p.inflight) for p in self.providers})
        m.breaker_state.collect(lambda: {(p.name,): float(STATE_CODE[p.breaker.state]) for p in self.providers})

    def _on_breaker(self, name: str, old: str, new: str) -> None:
        self.m.breaker_transitions.inc(name, new)

    async def start(self) -> None:
        self._ticker = asyncio.create_task(self._tick())

    async def stop(self) -> None:
        if self._ticker:
            self._ticker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._ticker

    async def _tick(self) -> None:
        """Re-run dispatch periodically: breaker timers change capacity silently."""
        while True:
            await asyncio.sleep(0.1)
            self.scheduler.dispatch()

    def status(self) -> dict[str, object]:
        return {
            "mode": self.mode,
            "running": self.scheduler.running,
            "queued": self.scheduler.queued,
            "capacity": self.router.capacity(),
            "degraded": any(p.breaker.state != "closed" for p in self.providers),
            "providers": [
                {
                    "name": p.name,
                    "kind": p.client.kind,
                    "breaker": p.breaker.state,
                    "inflight": p.inflight,
                    "limit": p.limit,
                }
                for p in self.providers
            ],
        }

    def ready(self) -> bool:
        return self.router.capacity() > 0

    # -- request entry ---------------------------------------------------------
    def open_session(self, sess: Session) -> SSEResponse:
        """Admit ``sess`` or raise ``Rejected``. Returns the streaming response."""
        try:
            ticket = self.scheduler.admit(sess.tenant)
        except Rejected as rejected:
            self.m.rejections.inc(sess.tenant, rejected.reason)
            raise
        sess.arrived_at = asyncio.get_running_loop().time()
        abort = asyncio.Event()
        # Safety net: the slot is returned even if the response never starts.
        return SSEResponse(self._deliver(sess, ticket, abort), abort=abort, on_close=lambda _: ticket.release())

    async def _deliver(self, sess: Session, ticket: Ticket, abort: asyncio.Event) -> AsyncIterator[bytes]:
        """HTTP writer side: drain the session buffer into the response."""
        self.open_streams += 1
        buffer = SessionBuffer(self.cfg.session_buffer_bytes, self.cfg.backpressure_grace_s, self.m)
        pump = asyncio.create_task(self._pump(sess, ticket, buffer, abort))
        finished = False
        try:
            while True:
                item = await buffer.get()
                if item is None:
                    break
                yield item
            finished = True
        finally:
            if not pump.done():
                pump.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pump
            buffer.discard()
            self.open_streams -= 1
            self._account(sess, finished)

    def _account(self, sess: Session, finished: bool) -> None:
        m = self.m
        loop_now = asyncio.get_running_loop().time()
        if sess.outcome == "slow_consumer":
            m.slow_consumer.inc()
        elif not finished:
            sess.outcome = "cancelled"
            m.cancelled.inc()
        m.sessions.inc(sess.tenant, sess.outcome or "failed")
        m.chunks_sent.inc(by=sess.chunks)
        if sess.first_chunk_at:
            m.ttft.observe(sess.first_chunk_at - sess.arrived_at)
        if sess.outcome == "completed":
            m.duration.observe(loop_now - sess.arrived_at)

    async def _pump(self, sess: Session, ticket: Ticket, buffer: SessionBuffer, abort: asyncio.Event) -> None:
        """Provider side: wait for a slot, run the session, fill the buffer."""
        cfg = self.cfg
        loop = asyncio.get_running_loop()
        try:
            if not ticket.granted:
                await buffer.put(sse("queued", {"position_hint": self.scheduler.queued}))
                try:
                    await ticket.wait()
                except QueueTimeout:
                    sess.outcome = "shed"
                    sess.error_code = "queue_timeout"
                    self.m.rejections.inc(sess.tenant, "queue_timeout")
                    await buffer.put(sse("error", {
                        "code": "queue_timeout",
                        "message": f"no run slot within {cfg.max_queue_wait_s:g}s",
                        "truncated": False,
                        "chunks_sent": 0,
                        "retry_after_s": 1.0,
                    }))
                    return
            sess.queue_wait_s = ticket.queue_wait_s
            self.m.queue_wait.observe(sess.queue_wait_s)
            deadline = sess.arrived_at + cfg.max_session_s
            async with contextlib.aclosing(self.router.run(sess)) as events:
                async for event in events:
                    if not await buffer.put(event):
                        sess.outcome = "slow_consumer"
                        sess.error_code = "slow_consumer"
                        abort.set()
                        return
                    if loop.time() > deadline:
                        sess.outcome = "truncated"
                        sess.error_code = "session_deadline"
                        await buffer.put(sse("error", {
                            "code": "session_deadline",
                            "message": f"session exceeded {cfg.max_session_s:g}s",
                            "truncated": True,
                            "chunks_sent": sess.chunks,
                        }))
                        return
        finally:
            ticket.release()
            buffer.close()
