"""Admission control and weighted fair scheduling across tenants.

``admit`` runs synchronously when a request arrives and either raises
``Rejected`` (the HTTP layer answers 429 or 503 at once) or returns a
``Ticket``. A ticket is granted immediately when there is capacity, otherwise
it waits in its tenant's queue, also when no provider is available at all:
queued sessions are held up to the queue deadline and served if a provider
comes back in time. New arrivals are refused once the queue bound is reached.

Dispatch order is start-time fair queueing over tenants: each tenant carries a
virtual time that advances by ``1 / weight`` per granted session, and the
backlogged tenant with the smallest virtual time goes next. A tenant that
floods the queue therefore advances its own virtual time and cannot push other
tenants back; it also cannot hold more than ``max_concurrency`` running
sessions or ``max_queued`` waiting ones.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from collections.abc import Callable

from .config import TenantConfig
from .limits import TokenBucket


class Rejected(Exception):
    def __init__(self, reason: str, status: int, retry_after_s: float, message: str) -> None:
        super().__init__(message)
        self.reason = reason
        self.status = status
        self.retry_after_s = retry_after_s
        self.message = message


class QueueTimeout(Exception):
    pass


class _Tenant:
    __slots__ = ("cfg", "bucket", "running", "queue", "vtime", "max_queued")

    def __init__(self, cfg: TenantConfig, clock: Callable[[], float], max_queue_wait_s: float) -> None:
        self.cfg = cfg
        #: Queue allowance: the configured value, or what the tenant's rate
        #: entitles it to send during one queue deadline, whichever is larger.
        self.max_queued = max(cfg.max_queued, math.ceil(cfg.rate_limit_rps * max_queue_wait_s))
        self.bucket = TokenBucket(cfg.rate_limit_rps, cfg.burst, clock=clock)
        self.running = 0
        self.queue: deque[Ticket] = deque()
        self.vtime = 0.0


class Ticket:
    __slots__ = ("_sched", "_tenant", "tenant_id", "granted", "released", "enqueued_at", "granted_at", "_future")

    def __init__(self, sched: FairScheduler, tenant: _Tenant, now: float) -> None:
        self._sched = sched
        self._tenant = tenant
        self.tenant_id = tenant.cfg.tenant_id
        self.granted = False
        self.released = False
        self.enqueued_at = now
        self.granted_at = 0.0
        self._future: asyncio.Future[None] | None = None

    @property
    def queue_wait_s(self) -> float:
        return (self.granted_at - self.enqueued_at) if self.granted else 0.0

    async def wait(self) -> None:
        """Return once granted. Raises ``QueueTimeout`` after the queue deadline."""
        if self.granted:
            return
        self._future = asyncio.get_running_loop().create_future()
        remaining = self._sched.max_queue_wait_s - (self._sched._clock() - self.enqueued_at)
        try:
            async with asyncio.timeout(max(0.0, remaining)):
                await self._future
        except TimeoutError:
            if self.granted:
                return
            self.release()
            raise QueueTimeout from None

    def release(self) -> None:
        """Give the slot back, or leave the queue if never granted. Idempotent."""
        if self.released:
            return
        self.released = True
        self._sched._release(self)


class FairScheduler:
    def __init__(
        self,
        tenants: list[TenantConfig],
        *,
        capacity: Callable[[], int],
        max_queue: int = 200,
        max_queue_wait_s: float = 2.0,
        unavailable_retry_after: Callable[[], float] = lambda: 1.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = clock
        self._capacity = capacity
        self._unavailable_retry_after = unavailable_retry_after
        self.max_queue = max_queue
        self.max_queue_wait_s = max_queue_wait_s
        self._tenants = {t.tenant_id: _Tenant(t, clock, max_queue_wait_s) for t in tenants}
        self._vnow = 0.0
        self.running = 0
        self.queued = 0

    def knows(self, tenant_id: str) -> bool:
        return tenant_id in self._tenants

    def tenant_running(self, tenant_id: str) -> int:
        return self._tenants[tenant_id].running

    def tenant_max_queued(self, tenant_id: str) -> int:
        return self._tenants[tenant_id].max_queued

    def tenant_ids(self) -> list[str]:
        return list(self._tenants)

    # -- admission -------------------------------------------------------------
    def admit(self, tenant_id: str) -> Ticket:
        tenant = self._tenants[tenant_id]
        if not tenant.bucket.try_take():
            raise Rejected(
                "rate_limited", 429, tenant.bucket.seconds_until(),
                f"tenant {tenant_id} is over its rate limit of {tenant.cfg.rate_limit_rps:g} sessions/s",
            )
        if len(tenant.queue) >= tenant.max_queued:
            raise Rejected(
                "tenant_queue_full", 429, 1.0,
                f"tenant {tenant_id} is at its concurrency limit and its queue is full",
            )
        if self.queued >= self.max_queue:
            # The queue is bounded. With no provider available the client is
            # told when the next probe is due; otherwise it is plain overload.
            if self._capacity() <= 0:
                raise Rejected(
                    "providers_unavailable", 503, self._unavailable_retry_after(),
                    "all model providers are unavailable and the queue is full",
                )
            raise Rejected("queue_full", 503, 1.0, "the service queue is full")
        ticket = Ticket(self, tenant, self._clock())
        tenant.queue.append(ticket)
        self.queued += 1
        self.dispatch()
        return ticket

    # -- dispatch --------------------------------------------------------------
    def dispatch(self) -> None:
        """Grant queued tickets while capacity allows. Safe to call at any time."""
        if not self.queued:
            return
        free = self._capacity() - self.running
        while free > 0 and self.queued:
            best: _Tenant | None = None
            best_start = 0.0
            for tenant in self._tenants.values():
                if tenant.queue and tenant.running < tenant.cfg.max_concurrency:
                    start = tenant.vtime if tenant.vtime > self._vnow else self._vnow
                    if best is None or start < best_start:
                        best, best_start = tenant, start
            if best is None:
                return
            ticket = best.queue.popleft()
            self.queued -= 1
            self._vnow = best_start
            best.vtime = best_start + 1.0 / best.cfg.weight
            best.running += 1
            self.running += 1
            ticket.granted = True
            ticket.granted_at = self._clock()
            if ticket._future is not None and not ticket._future.done():
                ticket._future.set_result(None)
            free -= 1

    def _release(self, ticket: Ticket) -> None:
        tenant = ticket._tenant
        if ticket.granted:
            tenant.running -= 1
            self.running -= 1
            self.dispatch()
        else:
            try:
                tenant.queue.remove(ticket)
            except ValueError:
                return
            self.queued -= 1
