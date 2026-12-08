from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

from agent_service.breaker import OPEN, BreakerConfig, CircuitBreaker
from agent_service.config import ServiceConfig
from agent_service.limits import RetryBudget
from agent_service.llm import LLMRequest, ProviderError, encode_chunk, encode_done
from agent_service.metrics import Metrics
from agent_service.router import Provider, ProviderRouter, Session


class Fake:
    """Provider whose behaviour per call is given by a list of scripts."""

    kind = "fake"

    def __init__(self, name: str, scripts: list[list[object]]) -> None:
        self.name = name
        self.scripts = scripts
        self.requests: list[LLMRequest] = []

    async def stream(self, req: LLMRequest) -> AsyncIterator[bytes]:
        self.requests.append(req)
        script = self.scripts[min(len(self.requests), len(self.scripts)) - 1]
        index = req.start_index
        for step in script:
            if isinstance(step, Exception):
                raise step
            if isinstance(step, float):
                await asyncio.sleep(step)
            elif isinstance(step, bytes):
                yield step
            elif step == "chunk":
                yield encode_chunk(index, f"c{index} ")
                index += 1
            elif step == "done":
                yield encode_done(index)


GOOD = ["chunk", "chunk", "chunk", "done"]


def build(a: list[list[object]], b: list[list[object]], **cfg_kw: object) -> tuple[ProviderRouter, Fake, Fake, Metrics]:
    cfg = ServiceConfig(
        ttft_timeout_s=0.2, slow_ttft_s=0.1, chunk_timeout_s=0.1, retry_base_s=0.001, retry_cap_s=0.002,
        failover_wait_s=0.05, breaker=BreakerConfig(min_calls=3),
    )
    for key, value in cfg_kw.items():
        setattr(cfg, key, value)
    metrics = Metrics()
    fa, fb = Fake("a", a), Fake("b", b)
    providers = [
        Provider(f, CircuitBreaker(f.name, cfg.breaker), limit=10, failover_headroom=2, retry_budget=RetryBudget(0.2, min_per_s=0.0))
        for f in (fa, fb)
    ]
    return ProviderRouter(providers, cfg, metrics), fa, fb, metrics


async def run(router: ProviderRouter, sess: Session | None = None) -> tuple[Session, list[tuple[str, dict]]]:
    sess = sess or Session("s1", "t", "p", 24)
    events = []
    async for raw in router.run(sess):
        name, _, data = raw.decode().strip().partition("\ndata: ")
        events.append((name.removeprefix("event: "), json.loads(data)))
    return sess, events


def indices(events: list[tuple[str, dict]]) -> list[int]:
    return [d["i"] for n, d in events if n == "token"]


async def test_happy_path_uses_primary() -> None:
    router, fa, fb, _ = build([GOOD], [GOOD])
    sess, events = await run(router)
    assert [n for n, _ in events] == ["meta", "token", "token", "token", "done"]
    assert events[0][1]["provider"] == "a" and events[-1][1] == {"chunks": 3, "providers": ["a"], "attempts": 1}
    assert sess.outcome == "completed" and not fb.requests
    assert router.providers[0].inflight == 0


async def test_error_before_first_chunk_fails_over() -> None:
    router, fa, fb, metrics = build([[ProviderError("unavailable")]], [GOOD])
    sess, events = await run(router)
    assert indices(events) == [0, 1, 2] and sess.providers == ["b"] and sess.attempts == 2
    assert ("failover", {"from": "a", "to": "b", "resumed_at": 0}) in events
    assert metrics.failovers.values[("a", "b", "before_first_chunk")] == 1


async def test_mid_stream_reset_resumes_on_other_provider_without_gap_or_duplicate() -> None:
    router, fa, fb, metrics = build([["chunk", "chunk", ProviderError("reset")]], [["chunk", "done"]])
    sess, events = await run(router)
    assert indices(events) == [0, 1, 2]
    assert fb.requests[0].start_index == 2
    assert [n for n, _ in events] == ["meta", "token", "token", "failover", "token", "done"]
    assert sess.outcome == "completed"
    assert metrics.failovers.values[("a", "b", "mid_stream")] == 1


async def test_malformed_chunk_is_not_forwarded_and_stream_resumes() -> None:
    router, fa, fb, metrics = build([["chunk", b'{"i":1,"te', "chunk"]], [["chunk", "chunk", "done"]])
    sess, events = await run(router)
    assert indices(events) == [0, 1, 2] and sess.outcome == "completed"
    assert fb.requests[0].start_index == 1
    assert metrics.malformed.values[("a",)] == 1
    assert all("te" != d.get("text") for _, d in events)


async def test_wrong_index_is_treated_as_malformed() -> None:
    router, fa, fb, _ = build([["chunk", encode_chunk(5, "skip")]], [["chunk", "chunk", "done"]])
    _, events = await run(router)
    assert indices(events) == [0, 1, 2]


async def test_stalled_stream_times_out_and_fails_over() -> None:
    router, fa, fb, _ = build([["chunk", 5.0, "chunk"]], [["chunk", "chunk", "done"]])
    sess, events = await run(router)
    assert indices(events) == [0, 1, 2] and sess.providers == ["a", "b"]


async def test_first_chunk_timeout_records_slow_and_error() -> None:
    router, fa, fb, metrics = build([[5.0, "chunk"]], [GOOD])
    sess, _ = await run(router)
    assert sess.providers == ["b"]
    assert metrics.slow_calls.values[("a",)] == 1 and metrics.attempts.values[("a", "timeout")] == 1


async def test_slow_first_chunks_open_the_breaker() -> None:
    router, fa, fb, _ = build([[0.15, "chunk", "done"]], [GOOD])
    for n in range(3):
        sess, _ = await run(router, Session(f"s{n}", "t", "p", 8))
        assert sess.providers == ["a"]  # slow but served
    assert router.providers[0].breaker.state == OPEN
    sess, _ = await run(router, Session("next", "t", "p", 8))
    assert sess.providers == ["b"] and len(fa.requests) == 3


async def test_errors_open_the_breaker_and_primary_is_skipped() -> None:
    router, fa, fb, _ = build([[ProviderError("unavailable")]], [GOOD])
    for n in range(3):
        await run(router, Session(f"s{n}", "t", "p", 8))
    assert router.providers[0].breaker.state == OPEN
    await run(router, Session("later", "t", "p", 8))
    assert len(fa.requests) == 3  # no call reached the failing provider once open


async def test_both_down_fails_cleanly_before_first_chunk() -> None:
    down = [[ProviderError("unavailable")]]
    router, fa, fb, _ = build(down, down)
    sess, events = await run(router)
    assert sess.outcome == "failed" and events[-1][0] == "error"
    assert events[-1][1]["truncated"] is False and events[-1][1]["chunks_sent"] == 0
    assert sess.attempts <= router.cfg.max_attempts


async def test_both_down_mid_stream_reports_truncation() -> None:
    router, fa, fb, _ = build([["chunk", ProviderError("reset")], [ProviderError("unavailable")]], [[ProviderError("unavailable")]])
    sess, events = await run(router)
    assert sess.outcome == "truncated"
    assert events[-1][0] == "error" and events[-1][1]["truncated"] is True and events[-1][1]["chunks_sent"] == 1


async def test_attempts_are_bounded() -> None:
    down = [[ProviderError("unavailable")]]
    router, fa, fb, _ = build(down, down, max_attempts=4)
    for p in router.providers:
        p.breaker.cfg.min_calls = 10_000  # keep breakers closed so only the attempt cap applies
        p.budget = RetryBudget(1.0, min_per_s=1000.0)
    sess, _ = await run(router)
    assert sess.attempts == 4 and len(fa.requests) + len(fb.requests) == 4


async def test_retry_budget_limits_same_provider_retries() -> None:
    """With the other provider out of the picture, retries are capped by the budget."""
    router, fa, fb, metrics = build([[ProviderError("unavailable")]], [GOOD])
    router.providers[1].limit = 0
    router.providers[1].failover_headroom = 0
    primary = router.providers[0]
    primary.breaker.cfg.min_calls = 10_000
    primary.budget = RetryBudget(0.2, min_per_s=0.0)
    while primary.budget.try_withdraw():
        pass
    primary.budget.exhausted = 0
    sessions = 200
    for n in range(sessions):
        await run(router, Session(f"s{n}", "t", "p", 8))
    calls = len(fa.requests)
    assert calls <= sessions * 1.2 + 1  # at most ~1.2x amplification instead of max_attempts x
    assert metrics.retry_budget_exhausted.total() > 0


async def test_non_retryable_error_is_not_retried() -> None:
    router, fa, fb, _ = build([[ProviderError("invalid")]], [GOOD])
    sess, events = await run(router)
    assert sess.outcome == "failed" and not fb.requests and events[-1][1]["code"] == "provider_error"


async def test_cancellation_releases_provider_slot_and_probe() -> None:
    router, fa, fb, _ = build([["chunk", 5.0, "chunk"]], [GOOD], chunk_timeout_s=10.0)
    gen = router.run(Session("s", "t", "p", 16))
    await anext(gen)  # meta
    await anext(gen)  # first token
    task = asyncio.ensure_future(anext(gen))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await gen.aclose()
    assert router.providers[0].inflight == 0


async def test_bulkhead_full_spills_to_secondary() -> None:
    router, fa, fb, _ = build([GOOD], [GOOD])
    router.providers[0].inflight = 10  # at its limit
    sess, _ = await run(router)
    assert sess.providers == ["b"]
    router.providers[0].inflight = 0


async def test_capacity_reflects_breaker_state() -> None:
    router, fa, fb, _ = build([[ProviderError("unavailable")]], [[ProviderError("unavailable")]])
    assert router.capacity() == 20
    for n in range(3):
        await run(router, Session(f"s{n}", "t", "p", 8))
    assert router.capacity() == 0
