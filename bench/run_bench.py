"""Benchmark orchestrator.

    uv run python bench/run_bench.py                      # every scenario, both systems
    uv run python bench/run_bench.py --scenarios steady   # a subset

For each scenario and each system (``protected`` = the main service,
``baseline`` = the naive one) it starts the server as a subprocess, replays the
seeded workload from load-generator subprocesses, switches faults on and off
through ``/admin/faults`` at the scheduled times, scrapes ``/metrics`` once a
second, and writes ``bench/results/runs/<scenario>__<system>.json`` plus the
combined ``bench/results/results.json``. Nothing in the results is typed by hand.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

BENCH = Path(__file__).resolve().parent
ROOT = BENCH.parent
sys.path.insert(0, str(BENCH))
sys.path.insert(0, str(ROOT / "src"))

from analyze import TTFT_OBJECTIVE_S, analyze  # noqa: E402

from agent_service.config import ServiceConfig  # noqa: E402

RESULTS = BENCH / "results"
PORTS = [8101, 8102, 8103, 8104]
METRIC_LINE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)$")


def http(method: str, path: str, body: dict | None = None, timeout: float = 5.0) -> str:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"http://127.0.0.1:{PORTS[0]}{path}", data=data, method=method,
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode()


def parse_metrics(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        match = METRIC_LINE.match(line)
        if match:
            out[match.group(1) + (match.group(2) or "")] = float(match.group(3))
    return out


def scrape(t: float, pid: int) -> dict:
    sample: dict = {"t": round(t, 2), "ok": False}
    try:
        rss_kb = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, timeout=2)
        sample["rss_mb"] = round(int(rss_kb.stdout.strip()) / 1024, 1)
    except (ValueError, subprocess.SubprocessError):
        sample["rss_mb"] = None
    try:
        m = parse_metrics(http("GET", "/metrics", timeout=0.8))
    except Exception:  # noqa: BLE001 - a saturated server may not answer in time
        return sample

    def total(prefix: str) -> float:
        return sum(v for k, v in m.items() if k.startswith(prefix))

    sample.update({
        "ok": True,
        "running": m.get("agent_sessions_inflight"),
        "open_streams": m.get("agent_open_streams"),
        "queue_depth": m.get("agent_queue_depth"),
        "breaker_a": m.get('agent_breaker_state{provider="provider-a"}'),
        "breaker_b": m.get('agent_breaker_state{provider="provider-b"}'),
        "inflight_a": m.get('agent_provider_inflight{provider="provider-a"}'),
        "inflight_b": m.get('agent_provider_inflight{provider="provider-b"}'),
        "provider_calls": total("agent_provider_calls_total"),
        "sessions_started": m.get("agent_sessions_started_total", 0.0),
        "retries": total("agent_retries_total"),
        "retry_budget_exhausted": m.get("agent_retry_budget_exhausted_total", 0.0),
        "failovers": total("agent_failovers_total"),
        "failovers_mid_stream": sum(v for k, v in m.items() if k.startswith("agent_failovers_total") and 'phase="mid_stream"' in k),
        "malformed_chunks": total("agent_malformed_chunks_total"),
        "breaker_transitions": total("agent_breaker_transitions_total"),
        "rejections": total("agent_admission_rejections_total"),
        "cancellations": m.get("agent_client_cancellations_total", 0.0),
        "slow_consumer_terminations": m.get("agent_slow_consumer_terminations_total", 0.0),
        "chunks_sent": m.get("agent_chunks_sent_total", 0.0),
        "sim_chunks_generated": total("agent_sim_provider_chunks_generated"),
        "loop_lag": m.get("agent_event_loop_lag_seconds"),
        "buffered_mb": round(m.get("agent_buffered_bytes", 0.0) / 1e6, 3),
        "buffered_max_mb": round(m.get("agent_buffered_bytes_max", 0.0) / 1e6, 3),
        "max_rss_mb": round(m.get("process_max_resident_memory_bytes", 0.0) / 1e6, 1),
    })
    return sample


def run_one(scenario: dict, system: str, shards: int, workdir: Path) -> dict:
    name = scenario["name"]
    env = {
        **os.environ,
        "ENABLE_FAULT_ADMIN": "1",
        "PROVIDERS": "scripted",
        "TENANTS_FILE": str(BENCH / "dataset" / "tenants.json"),
        "PYTHONPATH": str(ROOT / "src"),
    }
    server = subprocess.Popen(
        [sys.executable, "-m", "agent_service.server", "--mode", system,
         "--ports", ",".join(map(str, PORTS)), "--log-level", "critical"],
        env=env, cwd=ROOT,
    )
    try:
        for _ in range(100):
            try:
                http("GET", "/healthz", timeout=0.5)
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.1)
        else:
            raise RuntimeError("server did not start")
        t0 = time.time() + 2.0
        outs = [workdir / f"{name}__{system}__{i}.jsonl" for i in range(shards)]
        gens = [
            subprocess.Popen(
                [sys.executable, str(BENCH / "loadgen.py"), "--scenario", name,
                 "--ports", ",".join(map(str, PORTS)), "--t0", repr(t0),
                 "--shard", str(i), "--shards", str(shards), "--out", str(out)],
                env=env, cwd=ROOT,
            )
            for i, out in enumerate(outs)
        ]
        pending = sorted(scenario["faults"], key=lambda f: f["at"])
        applied: list[dict] = []
        scrapes: list[dict] = []
        tick = 0
        while any(g.poll() is None for g in gens):
            target = t0 + tick
            delay = target - time.time()
            if delay > 0:
                time.sleep(delay)
            now = time.time() - t0
            while pending and pending[0]["at"] <= now + 0.02:
                fault = pending.pop(0)
                try:
                    http("POST", "/admin/faults", fault["set"], timeout=10)
                    applied.append({"scheduled_s": fault["at"], "applied_s": round(time.time() - t0, 3), "set": fault["set"]})
                except Exception as exc:  # noqa: BLE001
                    applied.append({"scheduled_s": fault["at"], "applied_s": None, "error": repr(exc), "set": fault["set"]})
            scrapes.append(scrape(time.time() - t0, server.pid))
            tick += 1
        for g in gens:
            if g.returncode != 0:
                raise RuntimeError(f"load generator exited with {g.returncode}")
        scrapes.append(scrape(time.time() - t0, server.pid))
    finally:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()

    records, loadgen = [], []
    for out in outs:
        with out.open() as fh:
            for line in fh:
                row = json.loads(line)
                (loadgen if row.get("summary") else records).append(row)
    tenants_doc = json.loads((BENCH / "dataset" / "tenants.json").read_text())
    result = analyze(scenario, system, records, scrapes, tenants_doc["tenants"], tenants_doc["meta"]["noisy_tenant"], loadgen)
    result["faults_applied"] = applied
    return result


def machine() -> dict:
    def sysctl(key: str) -> str:
        try:
            return subprocess.run(["sysctl", "-n", key], capture_output=True, text=True, timeout=2).stdout.strip()
        except Exception:  # noqa: BLE001
            return ""

    mem = sysctl("hw.memsize")
    return {
        "platform": platform.platform(),
        "cpu": sysctl("machdep.cpu.brand_string") or platform.processor(),
        "logical_cpus": os.cpu_count(),
        "memory_gb": round(int(mem) / 2**30, 1) if mem.isdigit() else None,
        "python": platform.python_version(),
        "listen_backlog_somaxconn": sysctl("kern.ipc.somaxconn"),
    }


def write_summary(doc: dict, shards: int) -> None:
    """Rebuild results.json from every run file present, so partial reruns merge."""
    runs = []
    for path in sorted((RESULTS / "runs").glob("*.json")):
        run = json.loads(path.read_text())
        runs.append({k: run[k] for k in (
            "scenario", "title", "description", "system", "model", "duration_s", "measured_from_s",
            "windows", "summary", "recovery", "phases", "slow_clients", "cancelling_clients", "run_started_unix",
        )})
    order = [s["name"] for s in doc["scenarios"]]
    runs.sort(key=lambda r: (order.index(r["scenario"]) if r["scenario"] in order else 99, r["system"] != "protected"))
    tenants_doc = json.loads((BENCH / "dataset" / "tenants.json").read_text())
    summary = {
        "model": "scripted model (deterministic simulation)",
        "note": "Every provider call in these runs went to ScriptedClient. No real model was called. "
                "Latency, throughput, memory and recovery figures measure this service's own code on this machine.",
        "machine": machine(),
        "generated_unix": round(time.time()),
        "workload": tenants_doc["meta"],
        "service_config": ServiceConfig().as_dict(),
        "ttft_objective_s": TTFT_OBJECTIVE_S,
        "providers": {
            "provider-a": {"role": "primary", "ttft_median_s": 0.45, "gap_median_s": 0.22, "hard_capacity": 1500, "bulkhead": 1450, "failover_headroom": 25},
            "provider-b": {"role": "secondary", "ttft_median_s": 0.70, "gap_median_s": 0.28, "hard_capacity": 1150, "bulkhead": 1120, "failover_headroom": 25},
        },
        "load_generator_shards": shards,
        "runs": runs,
    }
    (RESULTS / "results.json").write_text(json.dumps(summary, indent=1) + "\n")
    ui_data = ROOT / "ui" / "data"
    (ui_data / "runs").mkdir(parents=True, exist_ok=True)
    shutil.copy(RESULTS / "results.json", ui_data / "results.json")
    for path in (RESULTS / "runs").glob("*.json"):
        shutil.copy(path, ui_data / "runs" / path.name)
    print(f"wrote {RESULTS / 'results.json'} ({len(runs)} runs)")




def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenarios", default="all", help="comma-separated scenario names, or 'all'")
    ap.add_argument("--systems", default="protected,baseline")
    ap.add_argument("--shards", type=int, default=3, help="load-generator processes")
    ap.add_argument("--keep-raw", action="store_true", help="keep per-session records in bench/results/raw/")
    ap.add_argument("--summarize-only", action="store_true", help="rebuild results.json from existing run files")
    args = ap.parse_args()

    doc = json.loads((BENCH / "scenarios.json").read_text())
    if args.summarize_only:
        write_summary(doc, args.shards)
        return
    scenarios = [{**doc["defaults"], **s} for s in doc["scenarios"]]
    if args.scenarios != "all":
        wanted = args.scenarios.split(",")
        scenarios = [s for s in scenarios if s["name"] in wanted]
    (RESULTS / "runs").mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix="agent-bench-"))
    for scenario in scenarios:
        for system in args.systems.split(","):
            started = time.time()
            print(f"[{time.strftime('%H:%M:%S')}] {scenario['name']} / {system} ...", flush=True)
            result = run_one(scenario, system, args.shards, workdir)
            result["run_started_unix"] = round(started)
            (RESULTS / "runs" / f"{scenario['name']}__{system}.json").write_text(json.dumps(result, separators=(",", ":")) + "\n")
            s = result["summary"]
            print(
                f"    success={s['success_rate_compliant']} ttft_p95={s['ttft_p95_s']} "
                f"trunc={s['truncated_streams']} amp={s['retry_amplification']} "
                f"peak_streams={s['peak_client_open_streams']} rss={s['peak_rss_mb']}MB "
                f"lag_max={s['loop_lag_max_s']} ({time.time() - started:.0f}s)",
                flush=True,
            )
            time.sleep(3)  # let sockets in TIME_WAIT clear between runs
    if args.keep_raw:
        shutil.copytree(workdir, RESULTS / "raw", dirs_exist_ok=True)
    shutil.rmtree(workdir, ignore_errors=True)

    write_summary(doc, args.shards)


if __name__ == "__main__":
    main()
