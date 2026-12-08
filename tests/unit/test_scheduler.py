from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from agent_service.config import TenantConfig
from agent_service.scheduler import FairScheduler, QueueTimeout, Rejected
from tests.conftest import FakeClock


def tenants() -> list[TenantConfig]:
    return [
        TenantConfig("big", rate_limit_rps=1000, burst=1000, max_concurrency=1000, weight=3, max_queued=500),
        TenantConfig("small", rate_limit_rps=1000, burst=1000, max_concurrency=1000, weight=1, max_queued=500),
    ]


def make(capacity: int, **kw: object) -> FairScheduler:
    box = {"capacity": capacity}
    sched = FairScheduler(kw.pop("tenants", tenants()), capacity=lambda: box["capacity"], clock=kw.pop("clock", FakeClock()), **kw)  # type: ignore[arg-type]
    sched.box = box  # type: ignore[attr-defined]
    return sched


def test_grants_immediately_when_capacity_is_free() -> None:
    sched = make(2)
    assert sched.admit("big").granted and sched.admit("small").granted
    assert sched.running == 2 and sched.queued == 0


def test_queues_when_full_and_dispatches_on_release() -> None:
    sched = make(1)
    first = sched.admit("big")
    second = sched.admit("small")
    assert first.granted and not second.granted and sched.queued == 1
    first.release()
    assert second.granted and sched.queued == 0 and sched.running == 1


def test_rate_limit_rejects_with_429_and_retry_after() -> None:
    clock = FakeClock()
    cfg = [TenantConfig("t", rate_limit_rps=2, burst=2, max_concurrency=10)]
    sched = make(10, tenants=cfg, clock=clock)
    sched.admit("t")
    sched.admit("t")
    with pytest.raises(Rejected) as info:
        sched.admit("t")
    assert (info.value.reason, info.value.status) == ("rate_limited", 429)
    assert info.value.retry_after_s == pytest.approx(0.5)
    clock.advance(0.5)
    assert sched.admit("t").granted


def test_tenant_concurrency_limit_queues_then_rejects() -> None:
    cfg = [TenantConfig("t", rate_limit_rps=100, burst=100, max_concurrency=2, max_queued=1)]
    sched = make(10, tenants=cfg, max_queue_wait_s=0.01)
    a, b, c = sched.admit("t"), sched.admit("t"), sched.admit("t")
    assert a.granted and b.granted and not c.granted  # capacity is free but the tenant is at its limit
    with pytest.raises(Rejected) as info:
        sched.admit("t")
    assert (info.value.reason, info.value.status) == ("tenant_queue_full", 429)
    a.release()
    assert c.granted and sched.tenant_running("t") == 2


def test_global_queue_bound_rejects_with_503() -> None:
    sched = make(1, max_queue=2)
    for _ in range(3):
        sched.admit("big")
    with pytest.raises(Rejected) as info:
        sched.admit("small")
    assert (info.value.reason, info.value.status) == ("queue_full", 503)


def test_no_capacity_queues_then_serves_when_capacity_returns() -> None:
    sched = make(0, max_queue=3, unavailable_retry_after=lambda: 7.0)
    held = [sched.admit("big"), sched.admit("small"), sched.admit("big")]
    assert not any(t.granted for t in held) and sched.queued == 3
    with pytest.raises(Rejected) as info:  # the queue bound still applies
        sched.admit("big")
    assert (info.value.reason, info.value.status, info.value.retry_after_s) == ("providers_unavailable", 503, 7.0)
    sched.box["capacity"] = 5  # type: ignore[attr-defined]
    sched.dispatch()
    assert all(t.granted for t in held) and sched.queued == 0


def test_tenant_queue_allowance_covers_one_queue_deadline_at_its_rate() -> None:
    cfg = [TenantConfig("t", rate_limit_rps=10, burst=100, max_concurrency=1, max_queued=1)]
    sched = make(10, tenants=cfg, max_queue_wait_s=0.5)
    assert sched.tenant_max_queued("t") == 5  # 10 sessions/s x 0.5 s, larger than the configured 1


def test_backlogged_tenants_are_served_in_proportion_to_weight() -> None:
    sched = make(1, max_queue=1000)
    holder = sched.admit("big")
    queued = [sched.admit("big") for _ in range(300)] + [sched.admit("small") for _ in range(300)]
    order: list[str] = []
    current = holder
    for _ in range(200):
        current.release()
        current = next(t for t in queued if t.granted and not t.released and t is not current)
        order.append(current.tenant_id)
    counts = Counter(order)
    assert counts["big"] == pytest.approx(150, abs=2) and counts["small"] == pytest.approx(50, abs=2)


def test_flooding_tenant_cannot_starve_a_light_one() -> None:
    cfg = [
        TenantConfig("noisy", rate_limit_rps=10000, burst=10000, max_concurrency=10000, weight=1, max_queued=10000),
        TenantConfig("quiet", rate_limit_rps=10000, burst=10000, max_concurrency=10000, weight=1, max_queued=10000),
    ]
    sched = make(1, tenants=cfg, max_queue=20000)
    holder = sched.admit("noisy")
    flood = [sched.admit("noisy") for _ in range(2000)]
    quiet = sched.admit("quiet")  # arrives behind 2000 queued sessions
    holder.release()
    granted = [t for t in flood if t.granted]
    assert len(granted) <= 1
    for t in granted:
        t.release()
    assert quiet.granted  # served within two dispatches, not after 2000


def test_idle_tenant_does_not_bank_credit() -> None:
    sched = make(1, max_queue=1000)
    for _ in range(50):  # "big" runs alone for a while
        sched.admit("big").release()
    holder = sched.admit("big")
    queued = [sched.admit("small") for _ in range(20)] + [sched.admit("big") for _ in range(20)]
    order = []
    current = holder
    for _ in range(8):
        current.release()
        current = next(t for t in queued if t.granted and not t.released)
        order.append(current.tenant_id)
    assert order.count("small") <= 3  # weight 1 of 4: no catch-up burst for having been idle


def test_capacity_drop_stops_dispatch_until_drained() -> None:
    sched = make(3)
    running = [sched.admit("big") for _ in range(3)]
    waiting = sched.admit("small")
    sched.box["capacity"] = 1  # type: ignore[attr-defined]
    running[0].release()
    running[1].release()
    assert not waiting.granted
    running[2].release()
    assert waiting.granted


async def test_wait_times_out_and_leaves_the_queue() -> None:
    sched = make(1, max_queue_wait_s=0.05, clock=asyncio.get_running_loop().time)
    holder = sched.admit("big")
    waiter = sched.admit("small")
    with pytest.raises(QueueTimeout):
        await waiter.wait()
    assert sched.queued == 0
    holder.release()
    assert sched.running == 0


async def test_cancelled_waiter_releases_cleanly() -> None:
    sched = make(1, clock=asyncio.get_running_loop().time)
    holder = sched.admit("big")
    waiter = sched.admit("small")
    task = asyncio.create_task(waiter.wait())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    waiter.release()
    assert sched.queued == 0
    holder.release()
    holder.release()  # idempotent
    assert sched.running == 0
