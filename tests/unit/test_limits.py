from __future__ import annotations

import random

from agent_service.limits import RetryBudget, TokenBucket, backoff_delay
from tests.conftest import FakeClock


def test_token_bucket_burst_then_refill() -> None:
    clock = FakeClock()
    bucket = TokenBucket(rate=2.0, burst=4.0, clock=clock)
    assert [bucket.try_take() for _ in range(5)] == [True, True, True, True, False]
    assert bucket.seconds_until() == 0.5
    clock.advance(1.0)
    assert [bucket.try_take() for _ in range(3)] == [True, True, False]


def test_token_bucket_never_exceeds_burst() -> None:
    clock = FakeClock()
    bucket = TokenBucket(rate=10.0, burst=3.0, clock=clock)
    clock.advance(100.0)
    assert sum(bucket.try_take() for _ in range(10)) == 3


def test_retry_budget_caps_retries_to_ratio_of_requests() -> None:
    clock = FakeClock()
    budget = RetryBudget(0.2, min_per_s=0.0, max_tokens=1000.0, clock=clock)
    while budget.try_withdraw():  # drain the initial allowance
        pass
    for _ in range(1000):
        budget.deposit()
    granted = sum(budget.try_withdraw() for _ in range(1000))
    assert 199 <= granted <= 200
    assert budget.exhausted >= 800


def test_retry_budget_trickle_allows_some_retries_at_low_traffic() -> None:
    clock = FakeClock()
    budget = RetryBudget(0.2, min_per_s=5.0, clock=clock)
    while budget.try_withdraw():
        pass
    clock.advance(1.0)
    assert sum(budget.try_withdraw() for _ in range(10)) == 5


def test_backoff_is_jittered_bounded_and_grows() -> None:
    rng = random.Random(1)
    first = [backoff_delay(0, base_s=0.1, cap_s=2.0, rng=rng) for _ in range(500)]
    late = [backoff_delay(10, base_s=0.1, cap_s=2.0, rng=rng) for _ in range(500)]
    assert max(first) <= 0.1 and max(late) <= 2.0
    assert len({round(d, 6) for d in first}) > 400  # full jitter, not a fixed schedule
    assert sum(late) / len(late) > 5 * sum(first) / len(first)
