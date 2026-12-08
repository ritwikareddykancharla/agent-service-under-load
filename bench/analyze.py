"""Turn raw load-generator records and metric scrapes into one result document."""

from __future__ import annotations

import math
from collections import defaultdict

FAILED_OUTCOMES = ("failed", "shed", "timeout_ttft", "timeout_idle", "connect_error", "unfinished_at_end")


def pct(values: list[float], q: float) -> float | None:
    """Nearest-rank percentile; None for an empty list."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100.0 * len(ordered)))
    return ordered[rank - 1]


def r3(value: float | None) -> float | None:
    return None if value is None else round(value, 3)


def jain(values: list[float]) -> float | None:
    if not values or not any(values):
        return None
    return sum(values) ** 2 / (len(values) * sum(v * v for v in values))


def latency_block(rows: list[dict]) -> dict:
    ttft = [r["ttft"] for r in rows if r["ttft"] is not None]
    done = [r["dur"] for r in rows if r["outcome"] == "ok"]
    return {
        "ttft_p50_s": r3(pct(ttft, 50)), "ttft_p95_s": r3(pct(ttft, 95)), "ttft_p99_s": r3(pct(ttft, 99)),
        "completion_p50_s": r3(pct(done, 50)), "completion_p95_s": r3(pct(done, 95)),
        "completion_p99_s": r3(pct(done, 99)),
        "ttft_samples": len(ttft), "completion_samples": len(done),
    }


#: Time-to-first-token objective used for the goodput figure, applied to both systems.
TTFT_OBJECTIVE_S = 5.0


def outcome_block(rows: list[dict]) -> dict:
    counts: dict[str, int] = defaultdict(int)
    for r in rows:
        counts[r["outcome"]] += 1
    total = len(rows)
    ok = counts.get("ok", 0)
    rejected = sum(v for k, v in counts.items() if k.startswith("rejected_"))
    return {
        "offered": total,
        "ok": ok,
        "success_rate": r3(ok / total) if total else None,
        "goodput_rate": r3(sum(1 for r in rows if r["outcome"] == "ok" and r["ttft"] is not None
                               and r["ttft"] <= TTFT_OBJECTIVE_S) / total) if total else None,
        "rejected_at_admission": rejected,
        "truncated": counts.get("truncated", 0),
        "corrupted": counts.get("corrupted", 0),
        "failed_before_first_chunk": sum(counts.get(k, 0) for k in FAILED_OUTCOMES),
        "outcomes": dict(sorted(counts.items())),
    }


def analyze(
    scenario: dict,
    system: str,
    records: list[dict],
    scrapes: list[dict],
    tenants: list[dict],
    noisy_tenant: str,
    loadgen: list[dict],
) -> dict:
    duration = scenario["duration_s"]
    warmup = scenario["warmup_s"]
    windows = scenario["windows"]
    has_noisy = bool(scenario.get("noisy"))
    limits = {t["tenant_id"]: t["rate_limit_rps"] for t in tenants}

    measured = [r for r in records if r["t"] >= warmup]
    eligible = [r for r in measured if r["kind"] == "normal"]
    compliant = [r for r in eligible if not (has_noisy and r["tenant"] == noisy_tenant)]

    # -- per tenant ------------------------------------------------------------
    per_tenant = []
    served_ratios = []
    for tenant in tenants:
        tid = tenant["tenant_id"]
        rows = [r for r in eligible if r["tenant"] == tid]
        per_second: dict[int, int] = defaultdict(int)
        for r in rows:
            per_second[int(r["t"])] += 1
        entitled = sum(min(n, limits[tid]) for n in per_second.values())
        ok = sum(1 for r in rows if r["outcome"] == "ok")
        ratio = ok / entitled if entitled else None
        if ratio is not None:
            served_ratios.append(ratio)
        ttft = [r["ttft"] for r in rows if r["ttft"] is not None]
        per_tenant.append({
            "tenant": tid, "offered": len(rows), "entitled": round(entitled, 1), "ok": ok,
            "served_ratio": r3(ratio),
            "success_rate": r3(ok / len(rows)) if rows else None,
            "ttft_p50_s": r3(pct(ttft, 50)), "ttft_p95_s": r3(pct(ttft, 95)),
            "noisy": has_noisy and tid == noisy_tenant,
            "rate_limit_rps": limits[tid],
        })
    victim_p95 = [t["ttft_p95_s"] for t in per_tenant if not t["noisy"] and t["ttft_p95_s"] is not None]
    victim_success = [t["success_rate"] for t in per_tenant if not t["noisy"] and t["success_rate"] is not None]

    # -- per-second timeline -----------------------------------------------------
    horizon = int(max([duration] + [r["t_send"] + (r["dur"] or 0) for r in records if r["t_send"] is not None])) + 1
    seconds = list(range(horizon))
    arrivals = [0] * horizon
    by_arrival: dict[int, list[dict]] = defaultdict(list)
    ended = {k: [0] * horizon for k in ("ok", "rejected", "failed", "truncated", "corrupted")}
    delta = [0] * (horizon + 1)
    for r in records:
        sec = min(horizon - 1, int(r["t"]))
        arrivals[sec] += 1
        if r["kind"] == "normal" and not (has_noisy and r["tenant"] == noisy_tenant):
            by_arrival[sec].append(r)
        if r["t_send"] is None:
            continue
        end = min(horizon - 1, int(r["t_send"] + (r["dur"] or 0)))
        delta[min(horizon, max(0, int(r["t_send"])))] += 1
        delta[min(horizon, end + 1)] -= 1
        outcome = r["outcome"]
        if outcome == "ok":
            ended["ok"][end] += 1
        elif outcome.startswith("rejected_"):
            ended["rejected"][end] += 1
        elif outcome in ("truncated", "corrupted"):
            ended[outcome][end] += 1
        elif outcome in FAILED_OUTCOMES:
            ended["failed"][end] += 1
    concurrency, level = [], 0
    for sec in seconds:
        level += delta[sec]
        concurrency.append(level)
    ttft_series = {"p50": [], "p95": [], "p99": []}
    success_series: list[float | None] = []
    for sec in seconds:
        rows = by_arrival.get(sec, [])
        ttft = [r["ttft"] for r in rows if r["ttft"] is not None]
        for key, q in (("p50", 50), ("p95", 95), ("p99", 99)):
            ttft_series[key].append(r3(pct(ttft, q)))
        success_series.append(r3(sum(1 for r in rows if r["outcome"] == "ok") / len(rows)) if rows else None)

    scrape_by_sec = {int(round(s["t"])): s for s in scrapes if s.get("ok")}

    def series(key: str) -> list[float | None]:
        return [scrape_by_sec.get(sec, {}).get(key) for sec in seconds]

    calls = series("provider_calls")
    call_rate: list[float | None] = [None]
    for prev, cur in zip(calls, calls[1:], strict=False):
        call_rate.append(None if prev is None or cur is None else cur - prev)

    timeline = {
        "t": seconds,
        "arrivals": arrivals,
        "completed_ok": ended["ok"],
        "rejected": ended["rejected"],
        "failed": ended["failed"],
        "truncated": ended["truncated"],
        "corrupted": ended["corrupted"],
        "client_open_streams": concurrency,
        "ttft_p50_s": ttft_series["p50"], "ttft_p95_s": ttft_series["p95"], "ttft_p99_s": ttft_series["p99"],
        "success_rate": success_series,
        "breaker_a": series("breaker_a"), "breaker_b": series("breaker_b"),
        "queue_depth": series("queue_depth"),
        "server_running": series("running"),
        "provider_a_inflight": series("inflight_a"), "provider_b_inflight": series("inflight_b"),
        "provider_calls_per_s": call_rate,
        "rss_mb": series("rss_mb"),
        "loop_lag_s": series("loop_lag"),
        "buffered_mb": series("buffered_mb"),
    }

    # -- recovery after the last server-side fault window -----------------------------
    recovery = None
    fault_windows = [w for w in windows if w["kind"] in ("outage", "latency", "malformed", "noisy")]
    if fault_windows and scenario["name"] != "combined_timeline":
        start = min(w["start"] for w in fault_windows)
        end = max(w["end"] for w in fault_windows)
        reference = [r["ttft"] for sec in range(warmup, start) for r in by_arrival.get(sec, []) if r["ttft"] is not None]
        ref_p95 = pct(reference, 95)
        recovered_at = None
        if ref_p95 is not None:
            limit = 1.5 * ref_p95
            good = [
                success_series[sec] is not None and success_series[sec] >= 0.99
                and ttft_series["p95"][sec] is not None and ttft_series["p95"][sec] <= limit
                for sec in range(duration)
            ]
            for sec in range(end, duration - 4):
                if all(good[sec:sec + 5]):
                    recovered_at = sec
                    break
        breaker_closed_at = None
        states = timeline["breaker_a"]
        for sec in range(end, horizon):
            if states[sec] is not None and all(v == 0 for v in states[sec:sec + 3] if v is not None):
                breaker_closed_at = sec
                break
        recovery = {
            "fault_start_s": start, "fault_end_s": end,
            "reference_ttft_p95_s": r3(ref_p95),
            "criterion": "first second after the fault ends from which, for 5 consecutive seconds of arrivals, "
                         "success rate is at least 99% and TTFT p95 is at most 1.5x the pre-fault p95",
            "recovery_time_s": None if recovered_at is None else recovered_at - end,
            "recovered_within_run": recovered_at is not None,
            "observed_after_fault_s": duration - end,
        }
        if system == "protected":
            recovery["breaker_closed_after_s"] = None if breaker_closed_at is None else breaker_closed_at - end

    # -- phases ------------------------------------------------------------------
    phases = {}
    if fault_windows and scenario["name"] != "combined_timeline":
        start = min(w["start"] for w in fault_windows)
        end = max(w["end"] for w in fault_windows)
        for name, lo, hi in (("before", warmup, start), ("during", start, end), ("after", end, duration)):
            rows = [r for r in compliant if lo <= r["t"] < hi]
            phases[name] = {"from_s": lo, "to_s": hi, **outcome_block(rows), **latency_block(rows)}

    # -- server-side counters ------------------------------------------------------
    final = next((s for s in reversed(scrapes) if s.get("ok")), {})
    started = final.get("sessions_started") or 0
    total_calls = final.get("provider_calls") or 0
    rss = [s["rss_mb"] for s in scrapes if s.get("rss_mb") is not None]
    lag = [s["loop_lag"] for s in scrapes if s.get("loop_lag") is not None]
    slow_rows = [r for r in measured if r["kind"] in ("slow", "stalled")]
    slow_counts: dict[str, int] = defaultdict(int)
    for r in slow_rows:
        slow_counts[r["outcome"]] += 1
    cancels = [r for r in measured if r["kind"] == "cancel"]

    overall = outcome_block(eligible)
    comp = outcome_block(compliant)
    window_s = duration - warmup
    return {
        "scenario": scenario["name"],
        "title": scenario["title"],
        "description": scenario["description"],
        "system": system,
        "model": "scripted model (deterministic simulation)",
        "duration_s": duration,
        "measured_from_s": warmup,
        "windows": windows,
        "summary": {
            "sessions_offered": overall["offered"],
            "success_rate_all": overall["success_rate"],
            "success_rate_compliant": comp["success_rate"],
            "goodput_rate": comp["goodput_rate"],
            "ttft_objective_s": TTFT_OBJECTIVE_S,
            "ok_per_s": r3(comp["ok"] / window_s),
            "rejected_at_admission": comp["rejected_at_admission"],
            "failed_before_first_chunk": comp["failed_before_first_chunk"],
            "truncated_streams": comp["truncated"],
            "corrupted_streams": comp["corrupted"],
            **latency_block(compliant),
            "jain_index": r3(jain(served_ratios)),
            "tenant_ttft_p95_worst_s": r3(max(victim_p95)) if victim_p95 else None,
            "tenant_ttft_p95_median_s": r3(pct(victim_p95, 50)),
            "tenant_success_rate_worst": r3(min(victim_success)) if victim_success else None,
            "retry_amplification": r3(total_calls / started) if started else None,
            "provider_calls": total_calls,
            "sessions_reaching_provider": started,
            "recovery_time_s": recovery["recovery_time_s"] if recovery else None,
            "recovered_within_run": recovery["recovered_within_run"] if recovery else None,
            "peak_rss_mb": r3(max(rss)) if rss else None,
            "peak_buffered_mb": r3(final.get("buffered_max_mb")),
            "peak_client_open_streams": max(concurrency) if concurrency else 0,
            "peak_server_open_streams": max((s.get("open_streams") or 0) for s in scrapes) if scrapes else None,
            "loop_lag_max_s": r3(max(lag)) if lag else None,
            "loop_lag_p99_s": r3(pct(lag, 99)),
            "metric_scrapes_failed": sum(1 for s in scrapes if not s.get("ok")),
        },
        "outcomes_all": overall,
        "outcomes_compliant": comp,
        "recovery": recovery,
        "phases": phases,
        "per_tenant": per_tenant,
        "slow_clients": {"sessions": len(slow_rows), "outcomes": dict(sorted(slow_counts.items()))},
        "cancelling_clients": {
            "sessions": len(cancels),
            "server_cancellations_counted": final.get("cancellations"),
        },
        "server_counters": {k: v for k, v in final.items() if k not in ("t", "ok")},
        "loadgen": loadgen,
        "timeline": timeline,
    }
