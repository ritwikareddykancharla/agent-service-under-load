"""Server-sent-events response with client-disconnect and abort handling.

Starlette's ``StreamingResponse`` only notices a closed connection when a write
fails. A session that is waiting in the queue, or waiting on a slow provider,
writes nothing, so its slot would stay held after the client has gone. This
response watches the ASGI ``receive`` channel for ``http.disconnect`` and
cancels the stream immediately. It also stops when ``abort`` is set, which the
service uses to drop clients that do not drain their stream.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable

from starlette.responses import Response

SSE_HEADERS = [
    (b"content-type", b"text/event-stream; charset=utf-8"),
    (b"cache-control", b"no-cache"),
    (b"x-accel-buffering", b"no"),
]


class SSEResponse(Response):
    def __init__(
        self,
        body: AsyncIterator[bytes],
        *,
        abort: asyncio.Event | None = None,
        on_close: Callable[[str], None] | None = None,
    ) -> None:
        self.body_iterator = body
        self.status_code = 200
        self.background = None
        self.abort = abort
        self.on_close = on_close

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[no-untyped-def]
        reason = "not_started"
        tasks: list[asyncio.Task[object]] = []
        try:
            await send({"type": "http.response.start", "status": 200, "headers": SSE_HEADERS})
            stream = asyncio.create_task(self._stream(send))
            tasks.append(stream)
            tasks.append(asyncio.create_task(self._watch_disconnect(receive)))
            if self.abort is not None:
                tasks.append(asyncio.create_task(self.abort.wait()))
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if stream in done:
                reason = "completed"
            else:
                reason = "client_disconnected" if tasks[1] in done else "aborted"
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            if self.on_close is not None:
                self.on_close(reason)

    async def _stream(self, send) -> None:  # type: ignore[no-untyped-def]
        async with contextlib.aclosing(self.body_iterator) as body:  # type: ignore[type-var]
            async for chunk in body:
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    @staticmethod
    async def _watch_disconnect(receive) -> None:  # type: ignore[no-untyped-def]
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
