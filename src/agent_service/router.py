"""Provider routing: bulkheads, circuit breakers, retries and mid-stream failover.

``ProviderRouter.run`` drives one session to completion and yields the
server-sent events for it. It validates every provider frame, and when a
stream fails it resumes from the first chunk the client has not yet received:
on the other provider if one is available, otherwise on the same provider if
the retry budget allows.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from .breaker import OPEN, CircuitBreaker, Permit
from .config import ServiceConfig
from .limits import RetryBudget, backoff_delay
from .llm import LLMClient, LLMRequest, ProviderError, parse_frame
from .metrics import Metrics


def sse(event: str, data: dict[str, object]) -> bytes:
    return b"event: " + event.encode() + b"\ndata: " + json.dumps(data, separators=(",", ":")).encode() + b"\n\n"


@dataclass(slots=True)
class Session:
    session_id: str
    tenant: str
    prompt: str
    max_tokens: int
    sim_chunk_bytes: int | None = None
    arrived_at: float = 0.0
    queue_wait_s: float = 0.0
    # filled in while the session runs
    chunks: int = 0
    attempts: int = 0
    providers: list[str] = field(default_factory=list)
    first_chunk_at: float = 0.0
    outcome: str = ""
    error_code: str = ""


class Provider:
    """A provider client with its breaker, bulkhead and retry budget."""

    def __init__(
        self,
        client: LLMClient,
        breaker: CircuitBreaker,
        *,
        limit: int,
        failover_headroom: int = 0,
        retry_budget: RetryBudget | None = None,
    ) -> None:
        self.client = client
        self.name = client.name
        self.breaker = breaker
        #: Bulkhead: streams this provider may carry for newly dispatched sessions.
        self.limit = limit
        #: Extra streams allowed only for sessions resuming after a failure.
        self.failover_headroom = failover_headroom
        self.budget = retry_budget or RetryBudget()
        self.inflight = 0


class ProviderRouter:
    def __init__(
        self,
        providers: list[Provider],
        cfg: ServiceConfig,
        metrics: Metrics,
        *,
        seed: int = 0,
        keep_text: bool = False,
    ) -> None:
        self.providers = providers
        self.cfg = cfg
        self.m = metrics
        self._rng = random.Random(seed)
        #: Keep delivered text so a real model can be asked to continue it.
        self.keep_text = keep_text

    # -- capacity --------------------------------------------------------------
    def capacity(self) -> int:
        """Sessions the scheduler may run: bulkheads of providers not open."""
        return sum(p.breaker.available_slots(p.limit) for p in self.providers)

    def retry_after(self) -> float:
        return max(1.0, min(p.breaker.retry_after() for p in self.providers))

    def _acquire(self, *, exclude: Provider | None, resuming: bool) -> tuple[Provider, Permit] | None:
        for prov in self.providers:
            if prov is exclude:
                continue
            limit = prov.limit + (prov.failover_headroom if resuming else 0)
            if prov.inflight >= limit:
                continue
            permit = prov.breaker.allow()
            if permit is not None:
                return prov, permit
        return None

    async def _wait_for_provider(self, exclude: Provider | None, resuming: bool) -> tuple[Provider, Permit] | None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.cfg.failover_wait_s
        while loop.time() < deadline:
            await asyncio.sleep(min(self._rng.uniform(0.05, 0.15), max(0.001, deadline - loop.time())))
            got = self._acquire(exclude=exclude, resuming=resuming)
            if got is not None:
                return got
        return None

    async def _first_frame(self, frames: AsyncIterator[bytes], prov: Provider, permit: Permit) -> bytes:
        """Wait for the first frame; mark the call slow as soon as it is late."""
        cfg = self.cfg
        task = asyncio.ensure_future(anext(frames))
        try:
            done, _ = await asyncio.wait({task}, timeout=cfg.slow_ttft_s)
            if not done:
                prov.breaker.record(permit, "slow")
                self.m.slow_calls.inc(prov.name)
                done, _ = await asyncio.wait({task}, timeout=max(0.0, cfg.ttft_timeout_s - cfg.slow_ttft_s))
                if not done:
                    raise ProviderError("timeout", f"{prov.name}: no first chunk in {cfg.ttft_timeout_s:g}s")
            try:
                return task.result()
            except StopAsyncIteration:
                raise ProviderError("reset", f"{prov.name}: stream closed before any frame") from None
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task

    # -- one session -----------------------------------------------------------
    async def run(self, sess: Session) -> AsyncIterator[bytes]:
        cfg, m = self.cfg, self.m
        loop = asyncio.get_running_loop()
        next_index = 0
        texts: list[str] | None = [] if self.keep_text else None
        previous: Provider | None = None

        got = self._acquire(exclude=None, resuming=False) or await self._wait_for_provider(None, False)
        while True:
            if got is None:
                sess.outcome = "truncated" if next_index else "failed"
                sess.error_code = "providers_unavailable"
                yield sse("error", {
                    "code": "providers_unavailable",
                    "message": "no model provider could serve this session",
                    "truncated": next_index > 0,
                    "chunks_sent": next_index,
                    "retry_after_s": round(self.retry_after(), 1),
                })
                return
            prov, permit = got
            if sess.attempts == 0:
                prov.budget.deposit()
                m.started.inc()
            request = LLMRequest(
                session_id=sess.session_id,
                tenant=sess.tenant,
                prompt=sess.prompt,
                max_tokens=sess.max_tokens,
                start_index=next_index,
                attempt=sess.attempts,
                prior_text="".join(texts) if texts else "",
                sim_chunk_bytes=sess.sim_chunk_bytes,
            )
            sess.attempts += 1
            prov.inflight += 1
            m.calls.inc(prov.name)
            frames = prov.client.stream(request)
            error: ProviderError | None = None
            first = True
            try:
                raw = await self._first_frame(frames, prov, permit)
                while True:
                    is_done, _ = parse_frame(raw, next_index)
                    if first:
                        first = False
                        if not permit.settled:
                            prov.breaker.record(permit, "ok")
                        if not sess.providers:
                            yield sse("meta", {
                                "session_id": sess.session_id,
                                "provider": prov.name,
                                "queue_wait_ms": round(sess.queue_wait_s * 1000, 1),
                            })
                        sess.providers.append(prov.name)
                        if previous is not None:
                            m.failovers.inc(previous.name, prov.name, "mid_stream" if next_index else "before_first_chunk")
                            yield sse("failover", {"from": previous.name, "to": prov.name, "resumed_at": next_index})
                    if is_done:
                        m.attempts.inc(prov.name, "ok")
                        sess.outcome = "completed"
                        yield sse("done", {"chunks": next_index, "providers": sess.providers, "attempts": sess.attempts})
                        return
                    if next_index == 0:
                        sess.first_chunk_at = loop.time()
                    if texts is not None:
                        texts.append(json.loads(raw)["text"])
                    next_index += 1
                    sess.chunks = next_index
                    yield b"event: token\ndata: " + raw + b"\n\n"
                    try:
                        async with asyncio.timeout(cfg.chunk_timeout_s):
                            raw = await anext(frames)
                    except TimeoutError:
                        raise ProviderError("timeout", f"{prov.name}: no chunk in {cfg.chunk_timeout_s:g}s") from None
                    except StopAsyncIteration:
                        raise ProviderError("reset", f"{prov.name}: stream ended without a terminal frame") from None
            except ProviderError as exc:
                error = exc
                m.attempts.inc(prov.name, exc.kind)
                if exc.kind == "malformed":
                    m.malformed.inc(prov.name)
                if permit.settled:
                    prov.breaker.record_late_error()
                else:
                    prov.breaker.record(permit, "error")
            finally:
                prov.inflight -= 1
                if not permit.settled:
                    prov.breaker.release(permit)
                with contextlib.suppress(BaseException):
                    await frames.aclose()  # type: ignore[attr-defined]

            # -- the attempt failed: decide whether and where to continue ----------
            assert error is not None
            previous = prov
            got = None
            if not error.retryable or sess.attempts >= cfg.max_attempts:
                sess.outcome = "truncated" if next_index else "failed"
                sess.error_code = "provider_error"
                yield sse("error", {
                    "code": "provider_error",
                    "message": f"gave up after {sess.attempts} attempts: {error}",
                    "truncated": next_index > 0,
                    "chunks_sent": next_index,
                })
                return
            # 1. Another provider. This adds no load to the one that just failed.
            got = self._acquire(exclude=prov, resuming=True)
            if got is not None:
                m.retries.inc("failover")
                await asyncio.sleep(self._rng.uniform(0.0, 0.05))
                continue
            # 2. The same provider, only if its retry budget has a token.
            if prov.breaker.state != OPEN:
                if prov.budget.try_withdraw():
                    await asyncio.sleep(backoff_delay(
                        sess.attempts - 1, base_s=cfg.retry_base_s, cap_s=cfg.retry_cap_s, rng=self._rng,
                    ))
                    got = self._acquire(exclude=None, resuming=True)
                    if got is not None:
                        m.retries.inc("failover" if got[0] is not prov else "same_provider")
                        continue
                else:
                    m.retry_budget_exhausted.inc()
            # 3. Wait briefly for the other provider to free a slot.
            got = await self._wait_for_provider(prov, True)
            if got is not None:
                m.retries.inc("failover")
