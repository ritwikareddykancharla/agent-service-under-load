"""Token bucket and retry budget."""

from __future__ import annotations

import random
import time
from collections.abc import Callable


class TokenBucket:
    """Classic token bucket: ``rate`` tokens per second, at most ``burst`` stored."""

    __slots__ = ("rate", "burst", "_tokens", "_stamp", "_clock")

    def __init__(self, rate: float, burst: float, *, clock: Callable[[], float] = time.monotonic) -> None:
        self.rate = rate
        self.burst = burst
        self._tokens = burst
        self._clock = clock
        self._stamp = clock()

    def _refill(self) -> None:
        now = self._clock()
        self._tokens = min(self.burst, self._tokens + (now - self._stamp) * self.rate)
        self._stamp = now

    def try_take(self, cost: float = 1.0) -> bool:
        self._refill()
        if self._tokens >= cost:
            self._tokens -= cost
            return True
        return False

    def seconds_until(self, cost: float = 1.0) -> float:
        self._refill()
        if self._tokens >= cost or self.rate <= 0:
            return 0.0
        return (cost - self._tokens) / self.rate


class RetryBudget:
    """Caps retries as a fraction of first attempts, so retries cannot storm.

    Every first attempt deposits ``ratio`` tokens; a retry withdraws one. A
    small ``min_per_s`` trickle keeps low-traffic providers retryable. With
    ``ratio=0.2`` the provider sees at most about 1.2x the offered load from
    same-provider retries, however many calls fail.
    """

    def __init__(
        self,
        ratio: float = 0.2,
        *,
        min_per_s: float = 5.0,
        max_tokens: float = 100.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.ratio = ratio
        self.min_per_s = min_per_s
        self.max_tokens = max_tokens
        self._clock = clock
        self._tokens = min(max_tokens, 10.0)
        self._stamp = clock()
        self.exhausted = 0

    def _trickle(self) -> None:
        now = self._clock()
        self._tokens = min(self.max_tokens, self._tokens + (now - self._stamp) * self.min_per_s)
        self._stamp = now

    def deposit(self) -> None:
        self._tokens = min(self.max_tokens, self._tokens + self.ratio)

    def try_withdraw(self) -> bool:
        self._trickle()
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        self.exhausted += 1
        return False


def backoff_delay(retry_number: int, *, base_s: float, cap_s: float, rng: random.Random) -> float:
    """Exponential backoff with full jitter: uniform in ``[0, min(cap, base * 2^n)]``."""
    return rng.uniform(0.0, min(cap_s, base_s * (2 ** retry_number)))
