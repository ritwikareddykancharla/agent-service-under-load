"""Provider interface shared by the simulated providers and the Bedrock client.

Every provider yields *frames*: UTF-8 JSON objects, one per streamed chunk.

    {"i": 0, "text": "..."}        a content chunk; ``i`` is its zero-based index
    {"done": true, "chunks": 24}   terminal frame; ``chunks`` is the total count

Frames are treated as untrusted input. ``parse_frame`` validates each one and
raises ``MalformedFrame`` so the router can resume the stream elsewhere instead
of forwarding corrupt data to the client.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol

TOKENS_PER_CHUNK = 8


@dataclass(frozen=True, slots=True)
class LLMRequest:
    session_id: str
    tenant: str
    prompt: str
    max_tokens: int
    #: First chunk index to produce. Non-zero when a stream is resumed after a
    #: mid-stream failure on another attempt or provider.
    start_index: int = 0
    #: Attempt number for this session (0 for the first provider call).
    attempt: int = 0
    #: Text already delivered to the client; used by real models to continue.
    prior_text: str = ""
    #: Simulation-only hint: bytes of text per chunk. Ignored by Bedrock.
    sim_chunk_bytes: int | None = None


class ProviderError(Exception):
    """A provider call failed. ``kind`` is one of the values in ``KINDS``."""

    KINDS = ("unavailable", "throttled", "timeout", "reset", "malformed", "invalid")

    def __init__(self, kind: str, message: str = "") -> None:
        super().__init__(message or kind)
        self.kind = kind

    @property
    def retryable(self) -> bool:
        return self.kind != "invalid"


class MalformedFrame(ProviderError):
    def __init__(self, message: str) -> None:
        super().__init__("malformed", message)


class LLMClient(Protocol):
    """One model provider. Implementations: ScriptedClient, BedrockClient."""

    name: str
    #: Label recorded in results so scripted runs are never mistaken for real ones.
    kind: str

    def stream(self, req: LLMRequest) -> AsyncIterator[bytes]:
        """Yield frames for ``req``; raise ``ProviderError`` on failure."""
        ...


def encode_chunk(index: int, text: str) -> bytes:
    return json.dumps({"i": index, "text": text}, separators=(",", ":")).encode()


def encode_done(chunks: int) -> bytes:
    return b'{"done":true,"chunks":%d}' % chunks


def parse_frame(raw: bytes, expected_index: int) -> tuple[bool, int]:
    """Validate one frame.

    Returns ``(is_done, value)`` where ``value`` is the chunk index for content
    frames and the declared chunk count for the terminal frame.
    """
    try:
        obj = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise MalformedFrame(f"frame is not valid JSON: {exc}") from None
    if not isinstance(obj, dict):
        raise MalformedFrame("frame is not a JSON object")
    if obj.get("done") is True:
        chunks = obj.get("chunks")
        if not isinstance(chunks, int) or chunks != expected_index:
            raise MalformedFrame(f"terminal frame declares {chunks!r} chunks, saw {expected_index}")
        return True, chunks
    index = obj.get("i")
    if not isinstance(index, int) or isinstance(index, bool) or index != expected_index:
        raise MalformedFrame(f"expected chunk index {expected_index}, got {index!r}")
    if not isinstance(obj.get("text"), str):
        raise MalformedFrame("chunk has no text field")
    return False, index


def chunk_count(max_tokens: int) -> int:
    return max(1, -(-max_tokens // TOKENS_PER_CHUNK))
