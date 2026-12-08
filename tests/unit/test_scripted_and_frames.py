from __future__ import annotations

import json

import pytest

from agent_service.llm import LLMRequest, MalformedFrame, ProviderError, chunk_count, encode_chunk, encode_done, parse_frame
from agent_service.scripted import ScriptedClient, chunk_text


def req(session_id: str = "s1", max_tokens: int = 40, **kw: object) -> LLMRequest:
    return LLMRequest(session_id=session_id, tenant="t", prompt="p", max_tokens=max_tokens, **kw)  # type: ignore[arg-type]


async def collect(client: ScriptedClient, request: LLMRequest) -> list[bytes]:
    return [frame async for frame in client.stream(request)]


def fast(name: str = "a", **kw: object) -> ScriptedClient:
    return ScriptedClient(name, time_scale=0.001, **kw)  # type: ignore[arg-type]


async def test_stream_is_deterministic_and_well_formed() -> None:
    first = await collect(fast(), req())
    second = await collect(fast(), req())
    assert first == second
    assert len(first) == chunk_count(40) + 1
    for index, frame in enumerate(first[:-1]):
        assert parse_frame(frame, index) == (False, index)
        assert json.loads(frame)["text"] == chunk_text("s1", index)
    assert parse_frame(first[-1], 5) == (True, 5)


async def test_resume_from_index_yields_the_same_remaining_text() -> None:
    full = await collect(fast(), req())
    tail = await collect(fast("b"), req(start_index=3, attempt=1))
    assert tail == full[3:]


async def test_capacity_exceeded_is_throttled() -> None:
    client = fast(capacity=1)
    held = client.stream(req("held"))
    await anext(held)
    with pytest.raises(ProviderError) as info:
        await collect(client, req("other"))
    assert info.value.kind == "throttled" and client.throttled == 1
    await held.aclose()
    assert client.inflight == 0
    assert len(await collect(client, req("other"))) == 6


async def test_outage_fails_new_calls_and_resets_open_streams() -> None:
    client = fast()
    client.faults.hang_fraction = 0.0
    stream = client.stream(req("open", max_tokens=80))
    await anext(stream)
    client.faults.outage = True
    with pytest.raises(ProviderError) as mid:
        await anext(stream)
    assert mid.value.kind == "reset"
    with pytest.raises(ProviderError) as new:
        await collect(client, req("new"))
    assert new.value.kind == "unavailable"
    assert client.inflight == 0


async def test_outage_hang_mode_times_out() -> None:
    client = fast()
    client.faults.update({"outage": True, "hang_fraction": 1.0, "hang_s": 1.0})
    with pytest.raises(ProviderError) as info:
        await collect(client, req())
    assert info.value.kind == "timeout"


async def test_latency_multiplier_slows_the_stream() -> None:
    import time

    client = ScriptedClient("a", time_scale=0.01)
    started = time.perf_counter()
    await collect(client, req(max_tokens=80))
    normal = time.perf_counter() - started
    client.faults.latency_multiplier = 8.0
    started = time.perf_counter()
    await collect(client, req(max_tokens=80))
    assert time.perf_counter() - started > 3 * normal


async def test_malformed_rate_produces_frames_that_fail_validation() -> None:
    client = fast()
    client.faults.malformed_rate = 1.0
    bad = 0
    for n in range(40):
        frames = await collect(client, req(f"s{n}", max_tokens=8))
        try:
            parse_frame(frames[0], 0)
        except MalformedFrame:
            bad += 1
    assert bad == 40


def test_fault_update_rejects_unknown_keys() -> None:
    client = fast()
    with pytest.raises(KeyError):
        client.faults.update({"nonsense": 1})


@pytest.mark.parametrize(
    "raw",
    [b'{"i":0,"te', b"\xff\xfe<html>", b"[1,2]", b'{"i":1,"text":"x"}', b'{"i":0}', b'{"i":"0","text":"x"}',
     b'{"i":true,"text":"x"}', b'{"done":true,"chunks":3}', b'{"done":true}'],
)
def test_parse_frame_rejects_malformed(raw: bytes) -> None:
    with pytest.raises(MalformedFrame):
        parse_frame(raw, 0)


def test_parse_frame_accepts_valid() -> None:
    assert parse_frame(encode_chunk(4, "hello"), 4) == (False, 4)
    assert parse_frame(encode_done(7), 7) == (True, 7)


def test_chunk_text_honours_size_hint() -> None:
    assert len(chunk_text("s", 0, 4000)) == 4000
    assert chunk_text("s", 0) != chunk_text("s", 1)
