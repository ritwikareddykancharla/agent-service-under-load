"""Asyncio load generator: replays a seeded workload against the service.

Each session is one HTTP/1.1 POST whose response is a server-sent-event stream.
The client is a raw ``asyncio.Protocol`` (no HTTP library) so one process can
hold a few thousand open streams. Every received chunk is checked against the
text the simulated provider must have produced for that session and index, so
truncated, duplicated or corrupt streams are detected at the client.

Run by ``bench/run_bench.py``; one process per shard.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from agent_service.llm import chunk_count  # noqa: E402
from agent_service.scripted import chunk_text  # noqa: E402

BENCH = Path(__file__).parent
TOKEN_PREFIX = b"event: token\ndata: "


def load_scenario(name: str) -> dict:
    doc = json.loads((BENCH / "scenarios.json").read_text())
    for scenario in doc["scenarios"]:
        if scenario["name"] == name:
            return {**doc["defaults"], **scenario}
    raise SystemExit(f"unknown scenario {name}")


def build_plan(scenario: dict) -> list[dict]:
    """Turn the checked-in workload plus the scenario overlay into session plans."""
    duration = scenario["duration_s"]
    cancel_fraction = scenario["cancel_fraction"]
    slow = scenario.get("slow_consumers")
    plans: list[dict] = []
    with (BENCH / "dataset" / "workload_base.jsonl").open() as fh:
        for line in fh:
            row = json.loads(line)
            if row["t"] >= duration:
                break
            row["kind"], row["extra"] = "normal", False
            u = row["u"]
            if slow and slow["start_s"] <= row["t"] < slow["end_s"] and u < slow["fraction"]:
                row["kind"] = "stalled" if u < slow["fraction"] * slow["stalled_share"] else "slow"
                row["max_tokens"] = slow["chunks"] * 8
                row["chunk_bytes"] = slow["chunk_bytes"]
            elif u > 1.0 - cancel_fraction:
                row["kind"] = "cancel"
            plans.append(row)
    noisy = scenario.get("noisy")
    if noisy:
        with (BENCH / "dataset" / "workload_noisy_extra.jsonl").open() as fh:
            for line in fh:
                row = json.loads(line)
                if row["t"] >= noisy["length_s"]:
                    break
                row["t"] = round(row["t"] + noisy["offset_s"], 4)
                row["kind"], row["extra"] = "normal", True
                plans.append(row)
    plans.sort(key=lambda r: r["t"])
    return plans


class SessionClient(asyncio.Protocol):
    __slots__ = (
        "plan", "run", "loop", "transport", "buf", "sse", "need", "headers_done", "status", "ended",
        "t_send", "t_first", "t_last", "t_end", "n", "expected", "outcome", "error_code", "failovers",
        "corrupt", "got_done", "provider", "paused", "finished", "bytes_in", "queue_wait_ms",
    )

    def __init__(self, plan: dict, run: Runner) -> None:
        self.plan = plan
        self.run = run
        self.loop = run.loop
        self.transport: asyncio.Transport | None = None
        self.buf = b""
        self.sse = b""
        self.need = 0
        self.headers_done = False
        self.status = 0
        self.ended = False
        self.t_send = self.t_first = self.t_last = self.t_end = 0.0
        self.n = 0
        self.expected = chunk_count(plan["max_tokens"])
        self.outcome = ""
        self.error_code = ""
        self.failovers = 0
        self.corrupt = False
        self.got_done = False
        self.provider = ""
        self.paused = False
        self.finished = False
        self.bytes_in = 0
        self.queue_wait_ms = 0.0

    # -- connection ------------------------------------------------------------
    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        plan = self.plan
        body: dict[str, object] = {
            "session_id": plan["id"],
            "prompt": f"Ticket {plan['id']}: look up the order, check the refund policy and draft a reply.",
            "max_tokens": plan["max_tokens"],
        }
        if "chunk_bytes" in plan:
            body["sim"] = {"chunk_bytes": plan["chunk_bytes"]}
        payload = json.dumps(body, separators=(",", ":")).encode()
        head = (
            f"POST /v1/sessions HTTP/1.1\r\nHost: bench\r\nX-Tenant-Id: {plan['tenant']}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
        ).encode()
        self.t_last = self.loop.time()
        transport.write(head + payload)  # type: ignore[attr-defined]

    def data_received(self, data: bytes) -> None:
        self.t_last = self.loop.time()
        self.bytes_in += len(data)
        kind = self.plan["kind"]
        if kind in ("slow", "stalled") and not self.paused:
            self.paused = True
            self.transport.pause_reading()  # type: ignore[union-attr]
            if kind == "slow":
                self.loop.call_later(self.run.slow["read_interval_s"], self._resume)
        buf = self.buf + data if self.buf else data
        if not self.headers_done:
            end = buf.find(b"\r\n\r\n")
            if end < 0:
                self.buf = buf
                return
            self.status = int(buf[9:12])
            self.headers_done = True
            buf = buf[end + 4:]
        if self.status != 200:
            self.buf = buf
            return
        # chunked transfer decoding
        pos, size = 0, len(buf)
        while True:
            if self.need == 0:
                eol = buf.find(b"\r\n", pos)
                if eol < 0:
                    break
                length = int(buf[pos:eol], 16)
                pos = eol + 2
                if length == 0:
                    self.ended = True
                    break
                self.need = length + 2
            if size - pos < self.need:
                break
            self.sse += buf[pos:pos + self.need - 2]
            pos += self.need
            self.need = 0
        self.buf = buf[pos:]
        self._events()

    def _resume(self) -> None:
        if not self.finished and self.transport is not None:
            self.paused = False
            self.transport.resume_reading()

    def _events(self) -> None:
        sse, start = self.sse, 0
        while True:
            end = sse.find(b"\n\n", start)
            if end < 0:
                break
            block = sse[start:end]
            start = end + 2
            if block.startswith(TOKEN_PREFIX):
                self._token(block[len(TOKEN_PREFIX):])
            else:
                self._control(block)
            if self.finished:
                return
        self.sse = sse[start:]

    def _token(self, payload: bytes) -> None:
        if self.n == 0:
            self.t_first = self.loop.time()
        plan = self.plan
        try:
            obj = json.loads(payload)
            good = obj["i"] == self.n and obj["text"] == chunk_text(plan["id"], self.n, plan.get("chunk_bytes"))
        except (ValueError, KeyError, TypeError):
            good = False
        if not good:
            self.corrupt = True
        self.n += 1
        if plan["kind"] == "cancel" and self.n >= plan["k"]:
            self.finish("client_cancelled")

    def _control(self, block: bytes) -> None:
        name, _, data = block.partition(b"\ndata: ")
        try:
            obj = json.loads(data) if data else {}
        except ValueError:
            self.corrupt = True
            return
        if name == b"event: done":
            self.got_done = True
            if obj.get("chunks") != self.n or self.n != self.expected:
                self.corrupt = True
        elif name == b"event: error":
            self.error_code = str(obj.get("code", "error"))
        elif name == b"event: failover":
            self.failovers += 1
        elif name == b"event: meta":
            self.provider = str(obj.get("provider", ""))
            self.queue_wait_ms = float(obj.get("queue_wait_ms", 0.0))

    def connection_lost(self, exc: Exception | None) -> None:
        if self.finished:
            return
        if self.status == 0:
            self.finish("connect_error")
        elif self.status != 200:
            try:
                self.error_code = json.loads(self.buf)["error"]["code"]
            except (ValueError, KeyError, TypeError):
                self.error_code = "unparsed"
            self.finish(f"rejected_{self.status}")
        elif self.corrupt:
            self.finish("corrupted")
        elif self.got_done:
            self.finish("ok")
        elif self.n > 0:
            self.finish("truncated")
        elif self.error_code == "queue_timeout":
            self.finish("shed")
        else:
            self.finish("failed")

    def finish(self, outcome: str) -> None:
        if self.finished:
            return
        self.finished = True
        self.outcome = outcome
        self.t_end = self.loop.time()
        if self.transport is not None:
            self.transport.abort()
        self.run.done(self)


class Runner:
    def __init__(self, args: argparse.Namespace, scenario: dict, plans: list[dict]) -> None:
        self.args = args
        self.scenario = scenario
        self.plans = plans
        self.slow = scenario.get("slow_consumers") or {}
        self.ports = [int(p) for p in args.ports.split(",")]
        self.loop: asyncio.AbstractEventLoop = None  # type: ignore[assignment]
        self.active: set[SessionClient] = set()
        self.records: list[dict] = []
        self.late: list[float] = []
        self.origin = 0.0
        self.launched = 0

    def done(self, client: SessionClient) -> None:
        self.active.discard(client)
        plan, origin = client.plan, self.origin
        kind = plan["kind"]
        outcome = client.outcome
        if kind in ("slow", "stalled") and outcome != "client_gave_up":
            outcome = "slow_" + outcome
        self.records.append({
            "id": plan["id"], "tenant": plan["tenant"], "kind": kind, "extra": plan["extra"],
            "t": plan["t"],
            "t_send": round(client.t_send - origin, 4) if client.t_send else None,
            "ttft": round(client.t_first - client.t_send, 4) if client.t_first else None,
            "dur": round(client.t_end - client.t_send, 4) if client.t_send else None,
            "status": client.status, "outcome": outcome, "code": client.error_code,
            "chunks": client.n, "expected": client.expected, "failovers": client.failovers,
            "provider": client.provider, "queue_wait_ms": client.queue_wait_ms, "bytes": client.bytes_in,
        })

    async def launch(self, plan: dict, index: int) -> None:
        client = SessionClient(plan, self)
        client.t_send = client.t_last = self.loop.time()  # latency includes connection setup
        self.active.add(client)
        port = self.ports[index % len(self.ports)]
        try:
            if plan["kind"] in ("slow", "stalled"):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, self.slow["rcvbuf"])
                sock.setblocking(False)
                await self.loop.sock_connect(sock, (self.args.host, port))
                await self.loop.create_connection(lambda: client, sock=sock)
            else:
                await self.loop.create_connection(lambda: client, self.args.host, port)
        except OSError as exc:
            client.error_code = type(exc).__name__
            client.finish("connect_error")

    async def sweep(self) -> None:
        """Enforce client-side timeouts once a second."""
        cfg = self.scenario["client"]
        hold = self.slow.get("hold_s", 0)
        while True:
            await asyncio.sleep(0.5)
            now = self.loop.time()
            for client in list(self.active):
                if client.plan["kind"] in ("slow", "stalled"):
                    if now - client.t_send > hold:
                        client.finish("client_gave_up")
                elif not client.t_first and now - client.t_send > cfg["ttft_timeout_s"]:
                    client.finish("timeout_ttft")
                elif now - client.t_last > cfg["idle_timeout_s"]:
                    client.finish("timeout_idle")

    async def main(self) -> None:
        self.loop = asyncio.get_running_loop()
        # Align this process's clock with the run origin chosen by the orchestrator.
        self.origin = self.loop.time() + (self.args.t0 - time.time())
        sweeper = asyncio.create_task(self.sweep())
        shard, shards = self.args.shard, self.args.shards
        mine = [(i, p) for i, p in enumerate(self.plans) if i % shards == shard]
        tasks: set[asyncio.Task[None]] = set()
        for index, plan in mine:
            delay = self.origin + plan["t"] - self.loop.time()
            if delay > 0.001:
                await asyncio.sleep(delay)
            self.late.append(self.loop.time() - (self.origin + plan["t"]))
            task = asyncio.create_task(self.launch(plan, index))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            self.launched += 1
        drain_until = self.origin + self.scenario["duration_s"] + self.scenario["client"]["drain_s"]
        while self.active and self.loop.time() < drain_until:
            await asyncio.sleep(0.2)
        for client in list(self.active):
            client.finish("unfinished_at_end")
        sweeper.cancel()
        late = sorted(self.late)
        cpu = os.times()
        summary = {
            "summary": True, "shard": shard, "launched": self.launched,
            "late_p50_ms": round(late[len(late) // 2] * 1000, 2) if late else 0,
            "late_p99_ms": round(late[int(len(late) * 0.99)] * 1000, 2) if late else 0,
            "late_max_ms": round(late[-1] * 1000, 2) if late else 0,
            "cpu_s": round(cpu.user + cpu.system, 2),
            "wall_s": round(self.loop.time() - self.origin, 2),
        }
        with open(self.args.out, "w") as fh:
            for record in self.records:
                fh.write(json.dumps(record, separators=(",", ":")) + "\n")
            fh.write(json.dumps(summary) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--ports", required=True)
    ap.add_argument("--t0", type=float, required=True, help="run origin as a Unix timestamp")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    scenario = load_scenario(args.scenario)
    runner = Runner(args, scenario, build_plan(scenario))
    try:
        import uvloop

        asyncio.run(runner.main(), loop_factory=uvloop.new_event_loop)
    except ImportError:
        asyncio.run(runner.main())


if __name__ == "__main__":
    main()
