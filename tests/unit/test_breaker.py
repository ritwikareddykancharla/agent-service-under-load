from __future__ import annotations

from agent_service.breaker import CLOSED, DEGRADED, HALF_OPEN, OPEN, BreakerConfig, CircuitBreaker
from tests.conftest import FakeClock


def make(clock: FakeClock, **overrides: object) -> CircuitBreaker:
    cfg = BreakerConfig(min_calls=10, open_s=5.0, max_open_s=20.0, half_open_probes=3, close_after=2)
    for key, value in overrides.items():
        setattr(cfg, key, value)
    return CircuitBreaker("p", cfg, clock=clock)


def feed(breaker: CircuitBreaker, outcome: str, n: int) -> None:
    for _ in range(n):
        permit = breaker.allow()
        assert permit is not None
        breaker.record(permit, outcome)


def test_stays_closed_below_min_calls() -> None:
    breaker = make(FakeClock())
    feed(breaker, "error", 9)
    assert breaker.state == CLOSED


def test_opens_on_error_rate() -> None:
    breaker = make(FakeClock())
    feed(breaker, "ok", 5)
    feed(breaker, "error", 5)
    assert breaker.state == OPEN
    assert breaker.allow() is None


def test_stays_closed_when_error_rate_below_threshold() -> None:
    breaker = make(FakeClock())
    feed(breaker, "ok", 30)
    feed(breaker, "error", 10)
    assert breaker.state == CLOSED


def test_slow_call_rate_degrades_instead_of_opening() -> None:
    breaker = make(FakeClock())
    feed(breaker, "ok", 4)
    feed(breaker, "slow", 6)
    assert breaker.state == DEGRADED
    assert breaker.allow() is not None  # a slow provider still takes calls
    assert breaker.available_slots(7) == 7 and breaker.retry_after() == 0.0


def test_degraded_opens_when_errors_reach_the_threshold() -> None:
    breaker = make(FakeClock())
    feed(breaker, "slow", 10)
    assert breaker.state == DEGRADED
    feed(breaker, "error", 10)
    assert breaker.state == OPEN


def test_degraded_returns_to_closed_when_calls_are_fast_again() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "slow", 10)
    clock.advance(5.0)
    feed(breaker, "slow", 2)
    feed(breaker, "ok", 40)
    assert breaker.state == DEGRADED  # held for at least one window
    clock.advance(5.0)
    assert breaker.state == CLOSED  # slow fraction 2/42 is below half the threshold


def test_degraded_stays_while_calls_remain_slow() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "slow", 10)
    clock.advance(9.5)
    feed(breaker, "slow", 10)
    clock.advance(1.0)
    assert breaker.state == DEGRADED


def test_degraded_returns_to_closed_when_the_window_empties() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "slow", 10)
    clock.advance(11.0)  # no traffic reached it: nothing left to judge by
    assert breaker.state == CLOSED


def test_slow_probe_moves_half_open_to_degraded() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 10)
    clock.advance(5.0)
    probe = breaker.allow()
    assert probe is not None and probe.probe
    breaker.record(probe, "slow")
    assert breaker.state == DEGRADED


def test_old_outcomes_leave_the_window() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 9)
    clock.advance(11.0)  # window is 10 s
    feed(breaker, "error", 5)
    assert breaker.window_counts() == (5, 5, 0)
    assert breaker.state == CLOSED


def test_half_open_limits_probes_then_closes() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 10)
    assert breaker.retry_after() == 5.0
    clock.advance(5.0)
    assert breaker.state == HALF_OPEN
    probes = [breaker.allow() for _ in range(4)]
    assert [p is not None for p in probes] == [True, True, True, False]
    breaker.record(probes[0], "ok")
    assert breaker.state == HALF_OPEN
    breaker.record(probes[1], "ok")
    assert breaker.state == CLOSED
    assert breaker.window_counts() == (0, 0, 0)


def test_failed_probe_reopens_with_longer_wait() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 10)
    clock.advance(5.0)
    probe = breaker.allow()
    assert probe is not None and probe.probe
    breaker.record(probe, "error")
    assert breaker.state == OPEN
    clock.advance(5.0)
    assert breaker.state == OPEN  # wait doubled to 10 s
    clock.advance(5.0)
    assert breaker.state == HALF_OPEN


def test_open_wait_is_capped_and_reset_on_close() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 10)
    for _ in range(4):  # 5 -> 10 -> 20 -> 20 (cap)
        clock.advance(100.0)
        breaker.record(breaker.allow(), "error")
    assert breaker.retry_after() == 20.0
    clock.advance(20.0)
    for _ in range(2):
        breaker.record(breaker.allow(), "ok")
    assert breaker.state == CLOSED
    feed(breaker, "error", 10)
    assert breaker.retry_after() == 5.0


def test_released_probe_frees_its_slot() -> None:
    clock = FakeClock()
    breaker = make(clock)
    feed(breaker, "error", 10)
    clock.advance(5.0)
    probes = [breaker.allow() for _ in range(3)]
    assert breaker.allow() is None
    breaker.release(probes[0])
    assert breaker.allow() is not None


def test_available_slots_by_state() -> None:
    clock = FakeClock()
    breaker = make(clock)
    assert breaker.available_slots(100) == 100
    feed(breaker, "error", 10)
    assert breaker.available_slots(100) == 0
    clock.advance(5.0)
    assert breaker.available_slots(100) == 3


def test_transition_callback() -> None:
    clock = FakeClock()
    seen: list[tuple[str, str, str]] = []
    breaker = CircuitBreaker("p", BreakerConfig(min_calls=2), clock=clock, on_transition=lambda *a: seen.append(a))
    feed(breaker, "error", 2)
    assert seen == [("p", CLOSED, OPEN)]


def test_late_error_of_a_slow_call_replaces_its_record() -> None:
    breaker = make(FakeClock())
    feed(breaker, "ok", 8)
    permit = breaker.allow()
    breaker.record(permit, "slow")
    breaker.record_late_error(permit)
    assert breaker.window_counts() == (9, 1, 0)  # one call, counted once, as an error


def test_late_errors_from_before_a_state_change_are_ignored() -> None:
    breaker = make(FakeClock())
    permits = [breaker.allow() for _ in range(10)]
    for permit in permits:
        breaker.record(permit, "slow")
    assert breaker.state == DEGRADED
    for permit in permits:  # the same calls then time out: already judged
        breaker.record_late_error(permit)
    assert breaker.state == DEGRADED and breaker.window_counts() == (0, 0, 0)


def test_mid_stream_failure_after_ok_counts_as_a_new_error() -> None:
    breaker = make(FakeClock())
    permits = [breaker.allow() for _ in range(6)]
    for permit in permits:
        breaker.record(permit, "ok")
    for permit in permits:
        breaker.record_late_error(permit)
    assert breaker.state == OPEN
