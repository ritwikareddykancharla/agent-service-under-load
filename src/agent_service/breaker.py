"""Circuit breaker driven by rolling error rate and rolling slow-call rate.

States: ``closed`` -> ``open`` -> ``half_open`` -> ``closed``.

* closed: calls pass. Outcomes go into a time-bucketed rolling window. The
  breaker opens when the window holds at least ``min_calls`` outcomes and
  either the error fraction or the slow fraction reaches its threshold.
* open: calls are refused for ``open_s`` seconds. Each consecutive re-open
  doubles the wait, up to ``max_open_s``.
* half_open: at most ``half_open_probes`` calls run concurrently. After
  ``close_after`` successful probes the breaker closes; one failed or slow
  probe re-opens it.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

CLOSED, HALF_OPEN, OPEN = "closed", "half_open", "open"
STATE_CODE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}


@dataclass(slots=True)
class BreakerConfig:
    window_s: float = 10.0
    bucket_s: float = 1.0
    min_calls: int = 20
    error_threshold: float = 0.5
    slow_threshold: float = 0.5
    open_s: float = 5.0
    max_open_s: float = 15.0
    half_open_probes: int = 5
    close_after: int = 3


class Permit:
    """Handed out by ``allow``; must be settled once with ``record`` or ``release``."""

    __slots__ = ("probe", "settled")

    def __init__(self, probe: bool) -> None:
        self.probe = probe
        self.settled = False


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        config: BreakerConfig | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        on_transition: Callable[[str, str, str], None] | None = None,
    ) -> None:
        self.name = name
        self.cfg = config or BreakerConfig()
        self._clock = clock
        self._on_transition = on_transition
        self._state = CLOSED
        self._buckets: dict[int, list[int]] = {}  # bucket -> [total, errors, slow]
        self._opened_at = 0.0
        self._open_for = self.cfg.open_s
        self._probes_inflight = 0
        self._probe_successes = 0

    # -- state ---------------------------------------------------------------
    @property
    def state(self) -> str:
        if self._state == OPEN and self._clock() - self._opened_at >= self._open_for:
            self._transition(HALF_OPEN)
        return self._state

    def retry_after(self) -> float:
        """Seconds until an open breaker will admit a probe (0 if not open)."""
        if self.state != OPEN:
            return 0.0
        return max(0.0, self._open_for - (self._clock() - self._opened_at))

    def available_slots(self, limit: int) -> int:
        """How many calls this breaker lets through, given a bulkhead ``limit``."""
        state = self.state
        if state == CLOSED:
            return limit
        if state == HALF_OPEN:
            return min(limit, self.cfg.half_open_probes)
        return 0

    def _transition(self, new: str) -> None:
        old = self._state
        if old == new:
            return
        self._state = new
        if new == OPEN:
            self._opened_at = self._clock()
        elif new == HALF_OPEN:
            self._probes_inflight = 0
            self._probe_successes = 0
        elif new == CLOSED:
            self._buckets.clear()
            self._open_for = self.cfg.open_s
        if self._on_transition:
            self._on_transition(self.name, old, new)

    # -- call gate -------------------------------------------------------------
    def allow(self) -> Permit | None:
        state = self.state
        if state == CLOSED:
            return Permit(probe=False)
        if state == HALF_OPEN and self._probes_inflight < self.cfg.half_open_probes:
            self._probes_inflight += 1
            return Permit(probe=True)
        return None

    def release(self, permit: Permit) -> None:
        """Settle a permit without an outcome (call cancelled before a result)."""
        if permit.settled:
            return
        permit.settled = True
        if permit.probe and self._state == HALF_OPEN:
            self._probes_inflight = max(0, self._probes_inflight - 1)

    def record(self, permit: Permit, outcome: str) -> None:
        """Settle a permit with ``"ok"``, ``"slow"`` or ``"error"``."""
        if permit.settled:
            return
        permit.settled = True
        if permit.probe:
            if self._state != HALF_OPEN:
                return
            self._probes_inflight = max(0, self._probes_inflight - 1)
            if outcome == "ok":
                self._probe_successes += 1
                if self._probe_successes >= self.cfg.close_after:
                    self._transition(CLOSED)
            else:
                self._open_for = min(self.cfg.max_open_s, self._open_for * 2)
                self._transition(OPEN)
            return
        self._add(outcome)

    def record_late_error(self) -> None:
        """A stream failed after its first chunk had already been counted."""
        if self._state == CLOSED:
            self._add("error")

    def _add(self, outcome: str) -> None:
        if self._state != CLOSED:
            return
        now = self._clock()
        cfg = self.cfg
        key = int(now / cfg.bucket_s)
        bucket = self._buckets.get(key)
        if bucket is None:
            oldest = key - int(cfg.window_s / cfg.bucket_s)
            for stale in [k for k in self._buckets if k <= oldest]:
                del self._buckets[stale]
            bucket = self._buckets[key] = [0, 0, 0]
        bucket[0] += 1
        if outcome == "error":
            bucket[1] += 1
        elif outcome == "slow":
            bucket[2] += 1
        if outcome == "ok":
            return
        total, errors, slow = self.window_counts()
        if total >= cfg.min_calls and (
            errors / total >= cfg.error_threshold or slow / total >= cfg.slow_threshold
        ):
            self._transition(OPEN)

    def window_counts(self) -> tuple[int, int, int]:
        oldest = int(self._clock() / self.cfg.bucket_s) - int(self.cfg.window_s / self.cfg.bucket_s)
        total = errors = slow = 0
        for key, (t, e, s) in self._buckets.items():
            if key > oldest:
                total += t
                errors += e
                slow += s
        return total, errors, slow
