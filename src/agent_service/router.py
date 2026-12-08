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

from .breaker import DEGRADED, OPEN, CircuitBreaker, Permit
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
    #: Attempts that were half-open probes and failed; not counted against max_attempts.
    probe_failures: int = 0
    #: Total time this session has been held waiting for a provider.
    held_s: float = 0.0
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
        """Pick a provider with room. Degraded (slow) providers are tried last."""
        spill: list[Provider] = []
        for prov in self.providers:
            if prov is exclude:
                continue
            if prov.breaker.state == DEGRADED:
                spill.append(prov)
                continue
            got = self._take(prov, resuming)
            if got is not None:
                return got
        for prov in spill:
            got = self._take(prov, resuming)
            if got is not None:
                return got
        return None

    @staticmethod
    def _take(prov: Provider, resuming: bool) -> tuple[Provider, Permit] | None:
        limit = prov.limit + (prov.failover_headroom if resuming else 0)
        if prov.inflight >= limit:
            return None
        permit = prov.breaker.allow()
        return None if permit is None else (prov, permit)

    def _take_with_budget(self, prov: Provider, resuming: bool) -> tuple[Provider, Permit] | None:
        """Return to the provider that just failed: allowed only with a retry-budget token."""
        got = self._take(prov, resuming)
        if got is None:
            return None
        if prov.budget.try_withdraw():
            return got
        prov.breaker.release(got[1])
        return None

    async def _hold(
        self, sess: Session, exclude: Provider | None, resuming: bool, found: list[tuple[Provider, Permit]],
    ) -> AsyncIterator[bytes]:
        """Hold a session until a provider can take it.

        The time a session may spend held is ``provider_wait_s`` in total, over
        all the times it is held. A session that has not sent a token yet is
        held only for what is left of the queue deadline.

        Yields a ``waiting`` event every ``heartbeat_s`` so the client knows the
        stream is alive. Other providers are taken as soon as they admit the
        call; the provider that just failed is used again only after
        ``retry_cap_s`` and only with a retry-budget token. On success the result
        is appended to ``found``.
        """
        cfg = self.cfg
        loop = asyncio.get_running_loop()
        started = loop.time()
        # Before the first token the session is still inside the queue deadline;
        # once tokens have been sent it may be held for provider_wait_s in total.
        budget = cfg.provider_wait_s if sess.chunks else min(cfg.provider_wait_s, cfg.max_queue_wait_s - sess.queue_wait_s)
        deadline = started + max(0.0, budget - sess.held_s)
        next_beat = started + cfg.heartbeat_s
        try:
            while True:
                now = loop.time()
                if now >= deadline:
                    return
                await asyncio.sleep(min(self._rng.uniform(0.05, 0.15), max(0.001, deadline - now)))
                now = loop.time()
                got = self._acquire(exclude=exclude, resuming=resuming)
                if got is None and exclude is not None and now - started >= cfg.retry_cap_s:
                    got = self._take_with_budget(exclude, resuming)
                if got is not None:
                    found.append(got)
                    return
                if now >= next_beat:
                    next_beat = now + cfg.heartbeat_s
                    self.m.held.inc()
                    yield sse("waiting", {
                        "reason": "no_provider_available",
                        "chunks_sent": sess.chunks,
                        "waited_s": round(sess.held_s + now - started, 1),
                    })
        finally:
            sess.held_s += loop.time() - started

    async def _first_frame(self, frames: AsyncIterator[bytes], prov: Provider, permit: Permit, factor: float) -> bytes:
        """Wait for the first frame; mark the call slow as soon as it is late.

        A half-open probe is not marked early: its outcome decides the next
        breaker state, so it is recorded as slow only if a frame does arrive
        (provider answering slowly) and as an error if none does.
        """
        cfg = self.cfg
        timeout = cfg.ttft_timeout_s * factor
        task = asyncio.ensure_future(anext(frames))
        try:
            done, _ = await asyncio.wait({task}, timeout=cfg.slow_ttft_s)
            if not done:
                self.m.slow_calls.inc(prov.name)
                if not permit.probe:
                    prov.breaker.record(permit, "slow")
                done, _ = await asyncio.wait({task}, timeout=max(0.0, timeout - cfg.slow_ttft_s))
                if not done:
                    raise ProviderError("timeout", f"{prov.name}: no first chunk in {timeout:g}s")
                if permit.probe and task.exception() is None:
                    prov.breaker.record(permit, "slow")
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

        found: list[tuple[Provider, Permit]] = []
        got = self._acquire(exclude=None, resuming=False)
        if got is None:
            async for beat in self._hold(sess, None, False, found):
                yield beat
            got = found.pop() if found else None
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
            # A degraded provider is slow but answering: wait longer for it.
            factor = cfg.degraded_timeout_factor if prov.breaker.state == DEGRADED else 1.0
            chunk_timeout = cfg.chunk_timeout_s * factor
            try:
                raw = await self._first_frame(frames, prov, permit, factor)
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
                        async with asyncio.timeout(chunk_timeout):
                            raw = await anext(frames)
                    except TimeoutError:
                        raise ProviderError("timeout", f"{prov.name}: no chunk in {chunk_timeout:g}s") from None
                    except StopAsyncIteration:
                        raise ProviderError("reset", f"{prov.name}: stream ended without a terminal frame") from None
            except ProviderError as exc:
                error = exc
                m.attempts.inc(prov.name, exc.kind)
                if exc.kind == "malformed":
                    m.malformed.inc(prov.name)
                if permit.probe:
                    sess.probe_failures += 1
                if permit.settled:
                    prov.breaker.record_late_error(permit)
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
            if not error.retryable or sess.attempts - sess.probe_failures >= cfg.max_attempts:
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
            # 3. Hold the session until a provider can take it (bounded).
            async for beat in self._hold(sess, prov, True, found):
                yield beat
            got = found.pop() if found else None
            if got is not None:
                m.retries.inc("failover" if got[0] is not prov else "same_provider")
