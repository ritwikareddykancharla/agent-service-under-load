"""Render the README results sections from bench/results/*.json.

    uv run python bench/report.py

Rewrites the text between ``<!-- results:start -->`` / ``<!-- results:end -->``
and ``<!-- bedrock:start -->`` / ``<!-- bedrock:end -->`` in README.md. The
README contains no measured number outside those blocks.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "bench" / "results"


def f(value: float | None, digits: int = 2) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value * 100:.1f}%"


def recovery(run: dict) -> str:
    rec = run.get("recovery")
    if not rec:
        return "n/a"
    if rec["recovered_within_run"]:
        return f"{rec['recovery_time_s']} s"
    return f"not within {rec['observed_after_fault_s']} s"


def name(system: str) -> str:
    return "service" if system == "protected" else "baseline"


def results_block(doc: dict) -> str:
    runs = doc["runs"]
    m = doc["machine"]
    w = doc["workload"]
    day = time.strftime("%Y-%m-%d", time.gmtime(doc["generated_unix"]))
    steady = next((r for r in runs if r["scenario"] == "steady" and r["system"] == "protected"), None)
    peak = max(r["summary"]["peak_client_open_streams"] for r in runs if r["system"] == "protected")
    out = [
        f"**Model: {doc['model']}.** {doc['note']}",
        "",
        f"Recorded {day} on one machine: {m['cpu']}, {m['logical_cpus']} logical CPUs, {m['memory_gb']} GB, {m['platform']}, "
        f"Python {m['python']}. One server process (single event loop) and {doc['load_generator_shards']} load-generator "
        f"processes on localhost. Workload: {w['base_sessions']} seeded sessions over {w['args']['duration']:.0f} s at "
        f"{w['args']['rate']:.0f} sessions/s across {w['args']['tenants']} tenants (Zipf exponent {w['args']['zipf']}, seed {w['args']['seed']}); "
        f"each scenario replays the first {runs[0]['duration_s']} s unless noted.",
        "",
    ]
    if steady:
        s = steady["summary"]
        out += [
            f"**Concurrency reached.** In the no-fault run the service held a peak of {s['peak_client_open_streams']} concurrently open "
            f"client streams ({int(s['peak_server_open_streams'])} counted by the server at a scrape) and completed {pct(s['success_rate_compliant'])} of "
            f"{s['sessions_offered']} measured sessions, with event-loop lag p99 {f(s['loop_lag_p99_s'], 3)} s and max {f(s['loop_lag_max_s'], 3)} s. "
            f"The highest peak of open client streams the service carried in any scenario was {peak}.",
            "",
        ]
    out += [
        f"| Fault | System | Completed in full | Completed, first token within {doc['ttft_objective_s']:g} s | Completed /s | TTFT p50 / p95 / p99 (s) | Completion p50 / p95 / p99 (s) | Truncated or corrupt streams | Refused or failed before first token | Jain's index | Worst tenant TTFT p95 (s) | Provider calls per session | Recovery time | Peak RSS (MB) | Peak open streams |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in runs:
        s = r["summary"]
        out.append(
            f"| {r['title']} | {name(r['system'])} | {pct(s['success_rate_compliant'])} | {pct(s['goodput_rate'])} | {f(s['ok_per_s'], 1)} | "
            f"{f(s['ttft_p50_s'])} / {f(s['ttft_p95_s'])} / {f(s['ttft_p99_s'])} | "
            f"{f(s['completion_p50_s'], 1)} / {f(s['completion_p95_s'], 1)} / {f(s['completion_p99_s'], 1)} | "
            f"{s['truncated_streams'] + s['corrupted_streams']} | {s['rejected_at_admission'] + s['failed_before_first_chunk']} | "
            f"{f(s['jain_index'], 3)} | {f(s['tenant_ttft_p95_worst_s'])} | {f(s['retry_amplification'])} | {recovery(r)} | "
            f"{f(s['peak_rss_mb'], 0)} | {s['peak_client_open_streams']} |"
        )
    out += [
        "",
        "How to read the table:",
        "",
        f"- Rows cover sessions arriving after a {runs[0]['measured_from_s']} s warm-up, from tenants that stayed within their limits. In the 20x scenario the flooding tenant is excluded from the latency and completion columns (it is included in Jain's index). Clients that the scenario makes slow, and the 3% that cancel on purpose, are counted separately.",
        f"- \"Completed, first token within {doc['ttft_objective_s']:g} s\" is the share of offered sessions that completed in full and got their first token within {doc['ttft_objective_s']:g} s of sending the request (queueing included). The objective is the same for both systems.",
        "- TTFT covers sessions that received a first token; completion latency covers sessions that completed. Both must be read next to the completion rate: a system that drops slow sessions shows better percentiles.",
        "- \"Refused or failed before first token\" adds 429/503 responses, queue timeouts, provider failures before any output, and client-side timeouts (15 s without a first token).",
        "- Jain's index is over per-tenant (completed sessions / entitled sessions), where entitled sessions are the tenant's arrivals capped each second at its provisioned rate.",
        "- Provider calls per session is the retry amplification factor: provider calls started / sessions that reached a provider.",
        "- Recovery time: first second after the fault ends from which, for 5 consecutive seconds of arrivals, at least 99% complete and TTFT p95 is at most 1.5x its pre-fault value.",
        "- Peak RSS is the server process, sampled once a second with `ps`.",
        "",
        "During and after each fault (sessions arriving in that phase):",
        "",
        f"| Fault | System | Phase | Completed in full | Completed, first token within {doc['ttft_objective_s']:g} s | TTFT p50 / p95 (s) | Refused at admission | Failed before first token | Truncated or corrupt |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in runs:
        for phase in ("during", "after"):
            p = (r.get("phases") or {}).get(phase)
            if not p:
                continue
            out.append(
                f"| {r['title']} | {name(r['system'])} | {phase} ({p['from_s']}-{p['to_s']} s) | {pct(p['success_rate'])} | {pct(p['goodput_rate'])} | "
                f"{f(p['ttft_p50_s'])} / {f(p['ttft_p95_s'])} | {p['rejected_at_admission']} | {p['failed_before_first_chunk']} | "
                f"{p['truncated'] + p['corrupted']} |"
            )
    slow = [r for r in runs if r["scenario"] == "slow_consumer"]
    if slow:
        out += ["", "Slow-consumer scenario, the slow and stalled clients themselves:", "",
                "| System | Slow or stalled sessions | Outcome seen by the client | Sessions the server ended for not reading | Peak bytes buffered for clients (MB) | Peak RSS (MB) |",
                "| --- | ---: | --- | ---: | ---: | ---: |"]
        for r in slow:
            outcomes = ", ".join(f"{k} {v}" for k, v in r["slow_clients"]["outcomes"].items())
            full = json.loads((RESULTS / "runs" / f"slow_consumer__{r['system']}.json").read_text())
            ended = int(full["server_counters"]["slow_consumer_terminations"])
            out.append(f"| {name(r['system'])} | {r['slow_clients']['sessions']} | {outcomes} | {ended} | {f(r['summary']['peak_buffered_mb'], 1)} | {f(r['summary']['peak_rss_mb'], 0)} |")
        out += ["", "`slow_ok`: the slow reader received the whole stream. `client_gave_up`: the client closed after its 45 s hold time with the stream unfinished; "
                    "a client that has stopped reading cannot observe that the server already ended its session, so the server-side count is listed separately. "
                    "The combined-timeline scenario uses smaller slow-client streams (400 KB), which the socket buffers absorb without triggering termination."]
    cancel = [r for r in runs if r["scenario"] == "steady"]
    if cancel:
        out += ["", "Client cancellation, no-fault run: chunks the simulated providers generated for the same workload "
                    "(the baseline keeps generating for clients that have disconnected):", "",
                "| System | Cancelling clients | Provider chunks generated |", "| --- | ---: | ---: |"]
        for r in cancel:
            full = json.loads((RESULTS / "runs" / f"steady__{r['system']}.json").read_text())
            c = full["server_counters"]
            out.append(f"| {name(r['system'])} | {r['cancelling_clients']['sessions']} | {int(c['sim_chunks_generated'])} |")
    lag = max((r["summary"]["loop_lag_max_s"] or 0) for r in runs if r["system"] == "protected")
    lag_b = max((r["summary"]["loop_lag_max_s"] or 0) for r in runs if r["system"] == "baseline")
    late = max(g["late_p99_ms"] for r in runs for g in json.loads((RESULTS / "runs" / f"{r['scenario']}__{r['system']}.json").read_text())["loadgen"])
    failed_scrapes = sum(r["summary"]["metric_scrapes_failed"] for r in runs)
    out += [
        "",
        f"Measurement health: worst event-loop lag observed in the server was {f(lag, 3)} s (service) and {f(lag_b, 3)} s (baseline); "
        f"the worst load-generator shard launched its p99 session {f(late, 1)} ms late; {failed_scrapes} of the once-a-second metric scrapes timed out across all runs.",
    ]
    return "\n".join(out)


def bedrock_block() -> str:
    path = RESULTS / "bedrock_check.json"
    if not path.exists():
        return "**Bedrock results: not yet run.** Run `AWS_PROFILE=<profile> ./bench/run_bedrock.sh` to produce `bench/results/bedrock_check.json`."
    doc = json.loads(path.read_text())
    day = time.strftime("%Y-%m-%d", time.gmtime(doc["run_unix"]))
    out = [
        f"**Real model calls: Amazon Bedrock Converse stream, {doc['region']}, {day}. {doc['total_requests']} requests, not a load test.** "
        f"Each request went through the full service path (HTTP, admission, scheduler, router, `BedrockClient`) at concurrency {doc['concurrency']} "
        f"with `max_tokens={doc['max_tokens']}`. TTFT is measured at the HTTP client.",
        "",
        "| Case | Primary > fallback | Served by | Requests | Completed | TTFT min (s) | TTFT p50 (s) | TTFT max (s) |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for case in doc["cases"]:
        for group in case["served_by"]:
            out.append(
                f"| {case['case']} | `{case['primary_model_id']}` > `{case['fallback_model_id']}` | `{group['models']}` | {group['requests']} | "
                f"{group['completed']} | {f(group['ttft_min_s'])} | {f(group['ttft_p50_s'])} | {f(group['ttft_max_s'])} |"
            )
    out.append("")
    for case in doc["cases"]:
        attempts = ", ".join(f"{k} {v}" for k, v in case["provider_attempts_by_result"].items()) or "none"
        out.append(f"- `{case['case']}`: {case['description']} {case['completed']} of {case['requests']} completed, {case['failovers']} failovers. Provider attempts by result: {attempts}.")
    out += ["", "\"Served by\" is the model that actually produced the stream; `x then y` means it started on x and was resumed on y."]
    return "\n".join(out)


def findings_block(doc: dict) -> str:
    """One line of measured values per scenario, service first, then baseline."""
    by = {(r["scenario"], r["system"]): r for r in doc["runs"]}
    out = []
    for scenario in dict.fromkeys(r["scenario"] for r in doc["runs"]):
        a, b = by.get((scenario, "protected")), by.get((scenario, "baseline"))
        if not a or not b:
            continue
        x, y = a["summary"], b["summary"]
        out.append(
            f"- **{a['title']}.** Completed in full: service {pct(x['success_rate_compliant'])}, baseline {pct(y['success_rate_compliant'])}. "
            f"Completed with first token within the objective: {pct(x['goodput_rate'])} against {pct(y['goodput_rate'])}. "
            f"TTFT p95: {f(x['ttft_p95_s'])} s against {f(y['ttft_p95_s'])} s. "
            f"Truncated or corrupt streams: {x['truncated_streams'] + x['corrupted_streams']} against {y['truncated_streams'] + y['corrupted_streams']}. "
            f"Refused or failed before first token: {x['rejected_at_admission'] + x['failed_before_first_chunk']} against {y['rejected_at_admission'] + y['failed_before_first_chunk']}. "
            f"Provider calls per session: {f(x['retry_amplification'])} against {f(y['retry_amplification'])}. "
            f"Jain's index: {f(x['jain_index'], 3)} against {f(y['jain_index'], 3)}. "
            f"Peak open streams: {x['peak_client_open_streams']} against {y['peak_client_open_streams']}; peak RSS {f(x['peak_rss_mb'], 0)} MB against {f(y['peak_rss_mb'], 0)} MB. "
            f"Recovery: {recovery(a)} against {recovery(b)}."
        )
    return "\n".join(out)


def replace(text: str, tag: str, block: str) -> str:
    start, end = f"<!-- {tag}:start -->", f"<!-- {tag}:end -->"
    a, b = text.index(start) + len(start), text.index(end)
    return text[:a] + "\n" + block + "\n" + text[b:]


def main() -> None:
    readme = ROOT / "README.md"
    text = readme.read_text()
    text = replace(text, "results", results_block(json.loads((RESULTS / "results.json").read_text())))
    text = replace(text, "findings", findings_block(json.loads((RESULTS / "results.json").read_text())))
    text = replace(text, "bedrock", bedrock_block())
    readme.write_text(text)
    print("README.md updated")


if __name__ == "__main__":
    main()
