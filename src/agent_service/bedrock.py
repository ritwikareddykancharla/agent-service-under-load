"""Amazon Bedrock provider (Converse streaming API) behind ``LLMClient``.

boto3 is synchronous, so each stream runs in a worker thread and hands text
deltas to the event loop through a bounded queue. Each delta becomes one frame
in the same format the simulated providers use, so the router, breaker and
failover logic are identical for real and simulated models.

Credentials come from the standard AWS chain (``AWS_PROFILE``, environment
keys, instance role). Model IDs come from ``BEDROCK_MODEL_ID`` and
``BEDROCK_FALLBACK_MODEL_ID``.
"""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .llm import LLMRequest, ProviderError, encode_chunk, encode_done

DEFAULT_BEDROCK_MODEL_ID = "us.anthropic.claude-sonnet-4-6"
DEFAULT_BEDROCK_FALLBACK_MODEL_ID = "us.anthropic.claude-haiku-4-5-20251001-v1:0"

SYSTEM_PROMPT = "You are an agent that answers the user's request directly and concisely."

_THROTTLED = {"ThrottlingException", "TooManyRequestsException", "ServiceQuotaExceededException"}
_UNAVAILABLE = {
    "ServiceUnavailableException", "InternalServerException", "ModelStreamErrorException",
    "ModelNotReadyException", "ModelErrorException", "InternalFailure",
}
_TIMEOUT = {"ModelTimeoutException", "RequestTimeout", "RequestTimeoutException"}


def classify_error(exc: BaseException) -> ProviderError:
    """Map a boto3/botocore exception to a ``ProviderError`` kind."""
    code = ""
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        code = str(response.get("Error", {}).get("Code", ""))
    name = type(exc).__name__
    if code in _THROTTLED:
        return ProviderError("throttled", f"bedrock: {code}")
    if code in _TIMEOUT or "Timeout" in name:
        return ProviderError("timeout", f"bedrock: {code or name}")
    if code in _UNAVAILABLE or (not code and ("Connection" in name or "EndpointConnection" in name)):
        return ProviderError("unavailable", f"bedrock: {code or name}")
    if code:
        return ProviderError("invalid", f"bedrock: {code}: {exc}")
    return ProviderError("unavailable", f"bedrock: {name}: {exc}")


class BedrockClient:
    kind = "amazon bedrock (converse stream)"

    def __init__(
        self,
        name: str = "bedrock",
        *,
        model_id: str | None = None,
        region_name: str | None = None,
        client: Any = None,
        max_workers: int = 32,
    ) -> None:
        self.name = name
        self.model_id = model_id or os.getenv("BEDROCK_MODEL_ID", DEFAULT_BEDROCK_MODEL_ID)
        self.region_name = region_name or os.getenv("AWS_REGION", "us-west-2")
        self._client = client
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=f"{name}-stream")

    def _get_client(self) -> Any:
        if self._client is None:
            import boto3
            from botocore.config import Config

            self._client = boto3.client(
                "bedrock-runtime",
                region_name=self.region_name,
                config=Config(
                    retries={"max_attempts": 1, "mode": "standard"},  # retries are the router's job
                    read_timeout=60,
                    connect_timeout=10,
                    max_pool_connections=64,
                ),
            )
        return self._client

    def _messages(self, req: LLMRequest) -> list[dict[str, Any]]:
        if not req.prior_text:
            return [{"role": "user", "content": [{"text": req.prompt}]}]
        text = (
            f"{req.prompt}\n\nA previous answer to this request was cut off. The text delivered so far is "
            f"between the tags.\n<delivered>{req.prior_text}</delivered>\n"
            "Continue from exactly where it stops. Do not repeat any of it and do not add a preamble."
        )
        return [{"role": "user", "content": [{"text": text}]}]

    def _worker(
        self, req: LLMRequest, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue[Any], stop: threading.Event
    ) -> None:
        def emit(item: Any) -> None:
            asyncio.run_coroutine_threadsafe(queue.put(item), loop).result(timeout=120)

        stream = None
        try:
            response = self._get_client().converse_stream(
                modelId=self.model_id,
                system=[{"text": SYSTEM_PROMPT}],
                messages=self._messages(req),
                inferenceConfig={"maxTokens": req.max_tokens, "temperature": 0.0},
            )
            stream = response["stream"]
            for event in stream:
                if stop.is_set():
                    return
                if "contentBlockDelta" in event:
                    text = event["contentBlockDelta"].get("delta", {}).get("text")
                    if text:
                        emit(text)
                elif "messageStop" in event:
                    emit(None)
                    return
                else:
                    for key in event:
                        if key.endswith("Exception"):
                            raise RuntimeError(f"{key}: {event[key]}")
            emit(None)
        except BaseException as exc:  # noqa: BLE001 - forwarded to the event loop
            if not stop.is_set():
                try:
                    emit(exc)
                except Exception:  # noqa: BLE001 - loop is gone; nothing to deliver to
                    pass
        finally:
            close = getattr(stream, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:  # noqa: BLE001
                    pass

    async def stream(self, req: LLMRequest) -> AsyncIterator[bytes]:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=64)
        stop = threading.Event()
        future = loop.run_in_executor(self._pool, self._worker, req, loop, queue, stop)
        index = req.start_index
        try:
            while True:
                item = await queue.get()
                if item is None:
                    yield encode_done(index)
                    return
                if isinstance(item, BaseException):
                    raise classify_error(item) from item
                yield encode_chunk(index, item)
                index += 1
        finally:
            stop.set()
            while not queue.empty():  # unblock a worker waiting on a full queue
                queue.get_nowait()
            future.add_done_callback(lambda f: f.exception())
