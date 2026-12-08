from __future__ import annotations

import asyncio
import json

import pytest

from agent_service.bedrock import BedrockClient, classify_error
from agent_service.llm import LLMRequest, ProviderError, parse_frame
from agent_service.metrics import Metrics
from agent_service.service import SessionBuffer


def test_metrics_render_prometheus_text_format() -> None:
    m = Metrics()
    m.sessions.inc("t1", "completed")
    m.sessions.inc("t1", "completed")
    m.ttft.observe(0.3)
    m.ttft.observe(4.0)
    m.breaker_state.collect(lambda: {("provider-a",): 2.0})
    text = m.render()
    assert "# TYPE agent_sessions_total counter" in text
    assert 'agent_sessions_total{tenant="t1",outcome="completed"} 2' in text
    assert 'agent_breaker_state{provider="provider-a"} 2' in text
    assert 'agent_ttft_seconds_bucket{le="0.5"} 1' in text
    assert 'agent_ttft_seconds_bucket{le="+Inf"} 2' in text
    assert "agent_ttft_seconds_count 2" in text
    for line in text.splitlines():  # every sample line is "name{labels} value"
        if not line.startswith("#"):
            float(line.rsplit(" ", 1)[1])


async def test_buffer_blocks_when_full_and_resumes_when_drained() -> None:
    m = Metrics()
    buf = SessionBuffer(max_bytes=10, grace_s=1.0, metrics=m)
    assert await buf.put(b"x" * 10)
    blocked = asyncio.create_task(buf.put(b"y" * 5))
    await asyncio.sleep(0.02)
    assert not blocked.done()  # producer is held back
    assert await buf.get() == b"x" * 10
    assert await blocked is True
    assert m.buffered_bytes.values[()] == 5 and m.buffered_bytes_max.values[()] == 10


async def test_buffer_gives_up_after_grace_time() -> None:
    buf = SessionBuffer(max_bytes=4, grace_s=0.05, metrics=Metrics())
    assert await buf.put(b"full")
    assert await buf.put(b"more") is False


async def test_buffer_close_ends_reader() -> None:
    buf = SessionBuffer(max_bytes=100, grace_s=1.0, metrics=Metrics())
    await buf.put(b"a")
    buf.close()
    assert await buf.get() == b"a"
    assert await buf.get() is None


class FakeBedrock:
    """Stands in for the boto3 bedrock-runtime client."""

    def __init__(self, events: list[dict] | None = None, error: Exception | None = None) -> None:
        self.events = events or []
        self.error = error
        self.calls: list[dict] = []

    def converse_stream(self, **kwargs: object) -> dict:
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return {"stream": iter(self.events)}


def delta(text: str) -> dict:
    return {"contentBlockDelta": {"delta": {"text": text}, "contentBlockIndex": 0}}


async def test_bedrock_client_maps_deltas_to_frames() -> None:
    fake = FakeBedrock([{"messageStart": {"role": "assistant"}}, delta("Hello"), delta(" world"),
                        {"contentBlockStop": {}}, {"messageStop": {"stopReason": "end_turn"}}, {"metadata": {}}])
    client = BedrockClient("bedrock", model_id="model-x", client=fake)
    frames = [f async for f in client.stream(LLMRequest("s", "t", "Say hello", 64))]
    assert [json.loads(f) for f in frames] == [{"i": 0, "text": "Hello"}, {"i": 1, "text": " world"}, {"done": True, "chunks": 2}]
    assert parse_frame(frames[-1], 2) == (True, 2)
    call = fake.calls[0]
    assert call["modelId"] == "model-x" and call["inferenceConfig"]["maxTokens"] == 64
    assert call["messages"] == [{"role": "user", "content": [{"text": "Say hello"}]}]


async def test_bedrock_client_resume_sends_delivered_text_and_continues_index() -> None:
    fake = FakeBedrock([delta(" rest"), {"messageStop": {}}])
    client = BedrockClient("bedrock", model_id="m", client=fake)
    req = LLMRequest("s", "t", "Explain", 64, start_index=3, attempt=1, prior_text="The first part")
    frames = [json.loads(f) async for f in client.stream(req)]
    assert frames == [{"i": 3, "text": " rest"}, {"done": True, "chunks": 4}]
    assert "<delivered>The first part</delivered>" in fake.calls[0]["messages"][0]["content"][0]["text"]


class FakeClientError(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


@pytest.mark.parametrize(
    ("code", "kind", "retryable"),
    [("ThrottlingException", "throttled", True), ("ServiceUnavailableException", "unavailable", True),
     ("ModelStreamErrorException", "unavailable", True), ("ModelTimeoutException", "timeout", True),
     ("ValidationException", "invalid", False), ("AccessDeniedException", "invalid", False)],
)
async def test_bedrock_errors_are_classified(code: str, kind: str, retryable: bool) -> None:
    client = BedrockClient("bedrock", model_id="m", client=FakeBedrock(error=FakeClientError(code)))
    with pytest.raises(ProviderError) as info:
        async for _ in client.stream(LLMRequest("s", "t", "p", 8)):
            pass
    assert info.value.kind == kind and info.value.retryable is retryable


def test_connection_errors_are_retryable() -> None:
    class EndpointConnectionError(Exception):
        pass

    assert classify_error(EndpointConnectionError("no route")).kind == "unavailable"


def test_bedrock_model_id_comes_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BEDROCK_MODEL_ID", "from-env")
    monkeypatch.setenv("AWS_REGION", "ap-southeast-4")
    client = BedrockClient("bedrock", client=object())
    assert client.model_id == "from-env" and client.region_name == "ap-southeast-4"
