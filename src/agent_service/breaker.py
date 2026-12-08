"""Circuit breaker driven by rolling error rate and rolling slow-call rate.

States: ``closed``, ``degraded``, ``open``, ``half_open``.

* closed: calls pass. Outcomes go into a time-bucketed rolling window.
* degraded: entered when the window holds at least ``min_calls`` outcomes and
  the slow fraction reaches ``slow_threshold``. The provider is answering, only
  slowly, so calls still pass; the router sends traffic elsewhere first and
  uses this provider when the others are full. After one full window the
  breaker returns to closed once the slow fraction is below half the threshold
  or the window has too few calls to judge.
* open: entered from closed or degraded when the error fraction reaches
  ``error_threshold``. Calls are refused for ``open_s`` seconds; each
  consecutive re-open doubles the wait, up to ``max_open_s``.
* half_open: at most ``half_open_probes`` calls run concurrently. After
  ``close_after`` successful probes the breaker closes; a failed probe re-opens
  it; a probe that answers slowly moves it to degraded.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

CLOSED, HALF_OPEN, OPEN, DEGRADED = "closed", "half_open", "open", "degraded"
STATE_CODE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2, DEGRADED: 3}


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

    __slots__ = ("probe", "settled", "outcome", "bucket", "epoch")

    def __init__(self, probe: bool) -> None:
        self.probe = probe
        self.settled = False
        #: What was recorded for this call and where, so a later failure of the
        #: same call replaces that record instead of being counted twice.
        self.outcome = ""
        self.bucket = 0
        self.epoch = -1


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
        self._degraded_at = 0.0
        self._open_for = self.cfg.open_s
        self._probes_inflight = 0
        self._probe_successes = 0
        self._epoch = 0  # bumped on every transition; the window is judged per epoch

    # -- state ---------------------------------------------------------------
    @property
    def state(self) -> str:
        if self._state == OPEN and self._clock() - self._opened_at >= self._open_for:
            self._transition(HALF_OPEN)
        elif self._state == DEGRADED and self._clock() - self._degraded_at >= self.cfg.window_s:
            total, _, slow = self.window_counts()
            if total < self.cfg.min_calls or slow / total < self.cfg.slow_threshold / 2:
                self._transition(CLOSED)
        return self._state

    def retry_after(self) -> float:
        """Seconds until an open breaker will admit a probe (0 if not open)."""
        if self.state != OPEN:
            return 0.0
        return max(0.0, self._open_for - (self._clock() - self._opened_at))

    def available_slots(self, limit: int) -> int:
        """How many calls this breaker lets through, given a bulkhead ``limit``."""
        state = self.state
        if state in (CLOSED, DEGRADED):
            return limit
        if state == HALF_OPEN:
            return min(limit, self.cfg.half_open_probes)
        return 0

    def _transition(self, new: str) -> None:
        old = self._state
        if old == new:
            return
        self._state = new
        self._epoch += 1
        if new == OPEN:
            self._opened_at = self._clock()
        elif new == HALF_OPEN:
            self._probes_inflight = 0
            self._probe_successes = 0
        elif new == DEGRADED:
            # Start a fresh window: from here on the provider is judged with the
            # longer timeouts that apply to a degraded provider.
            self._buckets.clear()
            self._degraded_at = self._clock()
            self._open_for = self.cfg.open_s
        elif new == CLOSED:
            self._buckets.clear()
            self._open_for = self.cfg.open_s
        if self._on_transition:
            self._on_transition(self.name, old, new)

    # -- call gate -------------------------------------------------------------
    def allow(self) -> Permit | None:
        state = self.state
        if state in (CLOSED, DEGRADED):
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
            elif outcome == "slow":
                self._transition(DEGRADED)
            else:
                self._open_for = min(self.cfg.max_open_s, self._open_for * 2)
                self._transition(OPEN)
            return
        permit.outcome = outcome
        permit.epoch = self._epoch
        permit.bucket = int(self._clock() / self.cfg.bucket_s)
        self._add(outcome)

    def record_late_error(self, permit: Permit | None = None) -> None:
        """A call failed after an outcome had already been recorded for it.

        * recorded ``ok`` (the stream broke after its first chunk): a new error.
        * recorded ``slow`` (late first chunk, then no chunk at all): the same
          call, so its record is changed from slow to error. If the breaker
          has changed state since, that call was already judged and is ignored.
        """
        if self._state not in (CLOSED, DEGRADED):
            return
        if permit is not None and permit.outcome == "slow":
            if permit.epoch != self._epoch:
                return
            bucket = self._buckets.get(permit.bucket)
            if bucket is None or bucket[2] <= 0:
                return
            bucket[2] -= 1
            bucket[1] += 1
            permit.outcome = "error"
            self._evaluate()
            return
        self._add("error")

    def _add(self, outcome: str) -> None:
        if self._state not in (CLOSED, DEGRADED):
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
        if outcome != "ok":
            self._evaluate()

    def _evaluate(self) -> None:
        cfg = self.cfg
        total, errors, slow = self.window_counts()
        if total < cfg.min_calls:
            return
        if errors / total >= cfg.error_threshold:
            self._transition(OPEN)
        elif self._state == CLOSED and slow / total >= cfg.slow_threshold:
            self._transition(DEGRADED)

    def window_counts(self) -> tuple[int, int, int]:
        oldest = int(self._clock() / self.cfg.bucket_s) - int(self.cfg.window_s / self.cfg.bucket_s)
        total = errors = slow = 0
        for key, (t, e, s) in self._buckets.items():
            if key > oldest:
                total += t
                errors += e
                slow += s
        return total, errors, slow
