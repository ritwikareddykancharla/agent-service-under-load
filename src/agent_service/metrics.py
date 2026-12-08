"""Minimal Prometheus text-format metrics (counters, gauges, histograms).

Written by hand to avoid a dependency; the output follows the text exposition
format version 0.0.4, which Prometheus scrapes directly.
"""

from __future__ import annotations

import bisect
import resource
import sys
from collections.abc import Callable

LATENCY_BUCKETS = (0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 8.0, 13.0, 21.0, 34.0, 60.0)


def _labels(names: tuple[str, ...], values: tuple[str, ...], extra: str = "") -> str:
    parts = [f'{n}="{v}"' for n, v in zip(names, values, strict=True)]
    if extra:
        parts.append(extra)
    return "{" + ",".join(parts) + "}" if parts else ""


class Counter:
    kind = "counter"

    def __init__(self, name: str, help_: str, labels: tuple[str, ...] = ()) -> None:
        self.name, self.help, self.labels = name, help_, labels
        self.values: dict[tuple[str, ...], float] = {}

    def inc(self, *label_values: str, by: float = 1.0) -> None:
        self.values[label_values] = self.values.get(label_values, 0.0) + by

    def total(self) -> float:
        return sum(self.values.values())

    def render(self) -> list[str]:
        if not self.values and not self.labels:
            return [f"{self.name} 0"]
        return [f"{self.name}{_labels(self.labels, k)} {v:g}" for k, v in sorted(self.values.items())]


class Gauge:
    kind = "gauge"

    def __init__(self, name: str, help_: str, labels: tuple[str, ...] = ()) -> None:
        self.name, self.help, self.labels = name, help_, labels
        self.values: dict[tuple[str, ...], float] = {}
        self._callbacks: list[Callable[[], dict[tuple[str, ...], float]]] = []

    def set(self, value: float, *label_values: str) -> None:
        self.values[label_values] = value

    def add(self, value: float, *label_values: str) -> None:
        self.values[label_values] = self.values.get(label_values, 0.0) + value

    def collect(self, callback: Callable[[], dict[tuple[str, ...], float]]) -> None:
        """Register a function evaluated at scrape time."""
        self._callbacks.append(callback)

    def render(self) -> list[str]:
        values = dict(self.values)
        for callback in self._callbacks:
            values.update(callback())
        return [f"{self.name}{_labels(self.labels, k)} {v:g}" for k, v in sorted(values.items())]


class Histogram:
    kind = "histogram"

    def __init__(self, name: str, help_: str, buckets: tuple[float, ...] = LATENCY_BUCKETS) -> None:
        self.name, self.help, self.buckets = name, help_, buckets
        self.counts = [0] * (len(buckets) + 1)
        self.sum = 0.0
        self.count = 0

    def observe(self, value: float) -> None:
        self.counts[bisect.bisect_left(self.buckets, value)] += 1
        self.sum += value
        self.count += 1

    def render(self) -> list[str]:
        lines, running = [], 0
        for bound, count in zip(self.buckets, self.counts, strict=False):
            running += count
            lines.append(f'{self.name}_bucket{{le="{bound:g}"}} {running}')
        lines.append(f'{self.name}_bucket{{le="+Inf"}} {self.count}')
        lines.append(f"{self.name}_sum {self.sum:g}")
        lines.append(f"{self.name}_count {self.count}")
        return lines


def max_rss_bytes() -> int:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


class Metrics:
    """All metrics exported by the service (both the main and baseline modes)."""

    def __init__(self) -> None:
        self._all: list[Counter | Gauge | Histogram] = []
        c, g, h = self._counter, self._gauge, self._histogram
        self.sessions = c("agent_sessions_total", "Sessions finished, by tenant and outcome.", ("tenant", "outcome"))
        self.rejections = c("agent_admission_rejections_total", "Requests refused at admission.", ("tenant", "reason"))
        self.attempts = c("agent_provider_attempts_total", "Provider calls finished, by provider and result.", ("provider", "result"))
        self.slow_calls = c("agent_provider_slow_calls_total", "Provider calls whose first chunk was late.", ("provider",))
        self.started = c("agent_sessions_started_total", "Sessions that made at least one provider call.")
        self.calls = c("agent_provider_calls_total", "Provider calls started, by provider.", ("provider",))
        self.held = c("agent_waiting_events_total", "Waiting events sent to sessions held for a provider.")
        self.retries = c("agent_retries_total", "Extra provider calls, by kind (failover, same_provider).", ("kind",))
        self.retry_budget_exhausted = c("agent_retry_budget_exhausted_total", "Retries denied by the retry budget.")
        self.failovers = c("agent_failovers_total", "Streams moved to another provider.", ("from", "to", "phase"))
        self.malformed = c("agent_malformed_chunks_total", "Provider frames that failed validation.", ("provider",))
        self.breaker_transitions = c("agent_breaker_transitions_total", "Breaker state changes.", ("provider", "to"))
        self.chunks_sent = c("agent_chunks_sent_total", "Content chunks handed to the response writer.")
        self.cancelled = c("agent_client_cancellations_total", "Sessions ended by client disconnect.")
        self.slow_consumer = c("agent_slow_consumer_terminations_total", "Sessions ended because the client did not drain its stream.")
        self.inflight = g("agent_sessions_inflight", "Sessions holding a run slot.")
        self.open_streams = g("agent_open_streams", "HTTP response streams currently open.")
        self.queue_depth = g("agent_queue_depth", "Sessions waiting for a run slot.")
        self.tenant_inflight = g("agent_tenant_inflight", "Running sessions per tenant.", ("tenant",))
        self.provider_inflight = g("agent_provider_inflight", "Open provider streams.", ("provider",))
        self.breaker_state = g("agent_breaker_state", "0 closed, 1 half-open, 2 open.", ("provider",))
        self.buffered_bytes = g("agent_buffered_bytes", "Bytes held in per-session output buffers.")
        self.buffered_bytes_max = g("agent_buffered_bytes_max", "High-water mark of agent_buffered_bytes.")
        self.loop_lag = g("agent_event_loop_lag_seconds", "Largest event-loop wake-up delay in the last second.")
        self.sim_chunks = g("agent_sim_provider_chunks_generated", "Chunks produced by each simulated provider.", ("provider",))
        self.sim_calls = g("agent_sim_provider_calls", "Calls received by each simulated provider.", ("provider",))
        self.rss_max = g("process_max_resident_memory_bytes", "Peak resident set size of the process.")
        self.rss_max.collect(lambda: {(): float(max_rss_bytes())})
        self.ttft = h("agent_ttft_seconds", "Arrival to first chunk sent, seconds.")
        self.duration = h("agent_session_duration_seconds", "Arrival to end of completed sessions, seconds.")
        self.queue_wait = h("agent_queue_wait_seconds", "Time spent waiting for a run slot, seconds.")

    def _counter(self, *args: object) -> Counter:
        metric = Counter(*args)  # type: ignore[arg-type]
        self._all.append(metric)
        return metric

    def _gauge(self, *args: object) -> Gauge:
        metric = Gauge(*args)  # type: ignore[arg-type]
        self._all.append(metric)
        return metric

    def _histogram(self, *args: object) -> Histogram:
        metric = Histogram(*args)  # type: ignore[arg-type]
        self._all.append(metric)
        return metric

    def track_buffer(self, delta: int) -> None:
        values = self.buffered_bytes.values
        now = values.get((), 0.0) + delta
        values[()] = now
        peak = self.buffered_bytes_max.values
        if now > peak.get((), 0.0):
            peak[()] = now

    def render(self) -> str:
        lines: list[str] = []
        for metric in self._all:
            lines.append(f"# HELP {metric.name} {metric.help}")
            lines.append(f"# TYPE {metric.name} {metric.kind}")
            lines.extend(metric.render())
        return "\n".join(lines) + "\n"
