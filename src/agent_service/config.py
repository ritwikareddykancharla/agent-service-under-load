"""Configuration: tenants and service limits. Plain dataclasses, JSON on disk."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .breaker import BreakerConfig


@dataclass(slots=True)
class TenantConfig:
    tenant_id: str
    #: Provisioned request rate (sessions per second) and burst allowance.
    rate_limit_rps: float
    burst: float
    #: Maximum sessions this tenant may have running at once.
    max_concurrency: int
    #: Weight for fair scheduling when sessions queue. Defaults to the rate.
    weight: float = 0.0
    #: Sessions this tenant may have waiting in the queue.
    max_queued: int = 0

    def __post_init__(self) -> None:
        if self.weight <= 0:
            self.weight = self.rate_limit_rps
        if self.max_queued <= 0:
            self.max_queued = max(4, self.max_concurrency // 2)


@dataclass(slots=True)
class ServiceConfig:
    #: Time-to-first-token objective. The queue deadline and the hold time for
    #: sessions waiting on a provider are multiples of it (see below).
    ttft_objective_s: float = 5.0
    # admission and queueing
    max_queue: int = 2000
    #: A queued session is shed after this long: 2 x the TTFT objective.
    max_queue_wait_s: float = 10.0
    # provider attempts
    ttft_timeout_s: float = 4.0
    chunk_timeout_s: float = 10.0
    slow_ttft_s: float = 2.0
    #: Timeouts are multiplied by this for a provider whose breaker is degraded
    #: (slow but answering), so slow calls are waited for instead of retried.
    degraded_timeout_factor: float = 3.0
    max_attempts: int = 6
    retry_base_s: float = 0.1
    retry_cap_s: float = 2.0
    retry_budget_ratio: float = 0.2
    #: A session that holds a run slot but finds no provider (all open or full)
    #: is held this long before it is failed: 4 x the TTFT objective.
    provider_wait_s: float = 20.0
    #: While a session is held, a ``waiting`` event is sent this often.
    heartbeat_s: float = 5.0
    # slow clients
    session_buffer_bytes: int = 64 * 1024
    backpressure_grace_s: float = 5.0
    max_session_s: float = 120.0
    breaker: BreakerConfig = field(default_factory=lambda: BreakerConfig(open_s=2.0, max_open_s=5.0))

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


DEFAULT_TENANTS = [
    TenantConfig("demo-a", rate_limit_rps=20, burst=40, max_concurrency=160),
    TenantConfig("demo-b", rate_limit_rps=10, burst=20, max_concurrency=80),
    TenantConfig("demo-c", rate_limit_rps=5, burst=10, max_concurrency=40),
]


def load_tenants(path: str | os.PathLike[str] | None = None) -> list[TenantConfig]:
    """Load tenants from ``path`` or ``$TENANTS_FILE``; fall back to demo tenants."""
    path = path or os.getenv("TENANTS_FILE")
    if not path:
        return [TenantConfig(**asdict(t)) for t in DEFAULT_TENANTS]
    rows = json.loads(Path(path).read_text())
    return [TenantConfig(**row) for row in rows["tenants"]]
