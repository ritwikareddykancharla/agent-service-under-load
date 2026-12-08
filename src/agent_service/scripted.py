"""Deterministic simulated model provider.

``ScriptedClient`` is the only model used by the load benchmark. It does not
call a model. It reproduces the *shape* of a streaming provider: time to first
token and inter-chunk gaps drawn from log-normal distributions, a hard
concurrency capacity that answers 429 when exceeded, and fault modes that the
benchmark switches on and off at run time (outage, latency spike, malformed
frames, random errors).

All randomness is seeded from ``(provider name, session id, attempt, start
index)``, so a given request always sees the same latencies and the same
corruptions when the same faults are active.
"""

from __future__ import annotations

import asyncio
import random
import zlib
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass

from .llm import LLMRequest, ProviderError, chunk_count, encode_chunk, encode_done

_WORDS = (
    "plan step tool call result check order account invoice refund status ticket "
    "search index query record update policy limit window retry route queue stream "
    "token model agent session tenant region latency error budget breaker fallback"
).split()
_NW = len(_WORDS)


def chunk_text(session_id: str, index: int, chunk_bytes: int | None = None) -> str:
    """Text of chunk ``index`` for ``session_id``. Pure function of its inputs.

    The load generator calls the same function to verify every chunk it receives.
    """
    k = (zlib.crc32(session_id.encode()) + index * 7919) % _NW
    base = " ".join(_WORDS[(k + j * 5) % _NW] for j in range(8)) + " "
    if chunk_bytes is None or chunk_bytes <= len(base):
        return base
    return (base * (chunk_bytes // len(base) + 1))[:chunk_bytes]


@dataclass(slots=True)
class LatencyProfile:
    ttft_median_s: float = 0.45
    ttft_sigma: float = 0.35
    gap_median_s: float = 0.22
    gap_sigma: float = 0.45


@dataclass(slots=True)
class FaultState:
    """Mutable fault switches. Changed at run time through ``POST /admin/faults``."""

    outage: bool = False
    #: During an outage, this fraction of new calls hang for ``hang_s`` before
    #: failing; the rest fail in tens of milliseconds.
    hang_fraction: float = 0.3
    hang_s: float = 30.0
    latency_multiplier: float = 1.0
    #: Per-chunk probability of emitting a corrupt frame.
    malformed_rate: float = 0.0
    #: Per-call probability of an immediate 5xx.
    error_rate: float = 0.0

    def update(self, values: dict[str, object]) -> None:
        for key, value in values.items():
            if key not in self.__slots__:
                raise KeyError(key)
            current = getattr(self, key)
            setattr(self, key, type(current)(value))

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


class ScriptedClient:
    kind = "scripted model (deterministic simulation)"

    def __init__(
        self,
        name: str,
        *,
        profile: LatencyProfile | None = None,
        capacity: int = 1500,
        seed: int = 0,
        time_scale: float = 1.0,
    ) -> None:
        self.name = name
        self.profile = profile or LatencyProfile()
        self.capacity = capacity
        self.seed = seed
        #: Multiplies every simulated delay; tests set it near zero.
        self.time_scale = time_scale
        self.faults = FaultState()
        self.inflight = 0
        self.calls = 0
        self.throttled = 0
        self.chunks_generated = 0

    def _rng(self, req: LLMRequest) -> random.Random:
        key = f"{self.seed}:{self.name}:{req.session_id}:{req.attempt}:{req.start_index}"
        return random.Random(zlib.crc32(key.encode()))

    async def stream(self, req: LLMRequest) -> AsyncIterator[bytes]:
        rng = self._rng(req)
        faults = self.faults
        scale = self.time_scale
        self.calls += 1
        if self.inflight >= self.capacity:
            self.throttled += 1
            await asyncio.sleep(rng.uniform(0.01, 0.03) * scale)
            raise ProviderError("throttled", f"{self.name}: 429 too many concurrent streams")
        self.inflight += 1
        try:
            if faults.outage:
                if rng.random() < faults.hang_fraction:
                    await asyncio.sleep(faults.hang_s * scale)
                    raise ProviderError("timeout", f"{self.name}: connect timed out")
                await asyncio.sleep(rng.uniform(0.02, 0.08) * scale)
                raise ProviderError("unavailable", f"{self.name}: 503 service unavailable")
            if faults.error_rate and rng.random() < faults.error_rate:
                await asyncio.sleep(rng.uniform(0.02, 0.08) * scale)
                raise ProviderError("unavailable", f"{self.name}: 500 internal error")

            p = self.profile
            total = chunk_count(req.max_tokens)
            ttft = p.ttft_median_s * rng.lognormvariate(0.0, p.ttft_sigma)
            await asyncio.sleep(ttft * faults.latency_multiplier * scale)
            for index in range(req.start_index, total):
                if index > req.start_index:
                    gap = p.gap_median_s * rng.lognormvariate(0.0, p.gap_sigma)
                    await asyncio.sleep(gap * faults.latency_multiplier * scale)
                if faults.outage:
                    raise ProviderError("reset", f"{self.name}: connection reset mid-stream")
                frame = encode_chunk(index, chunk_text(req.session_id, index, req.sim_chunk_bytes))
                if faults.malformed_rate and rng.random() < faults.malformed_rate:
                    frame = _corrupt(frame, index, rng)
                self.chunks_generated += 1
                yield frame
            yield encode_done(total)
        finally:
            self.inflight -= 1


def _corrupt(frame: bytes, index: int, rng: random.Random) -> bytes:
    """Return a corrupt version of ``frame``. Four kinds seen in real streams."""
    kind = rng.randrange(4)
    if kind == 0:  # frame cut off mid-JSON
        return frame[: max(1, len(frame) // 2)]
    if kind == 1:  # bytes that are not JSON at all
        return b"\xff\xfe<html>502 Bad Gateway</html>"
    if kind == 2:  # a chunk skipped or repeated: wrong index
        return encode_chunk(index + rng.choice((-1, 1)), "out of order")
    return b'{"i":%d}' % index  # valid JSON, text field missing
