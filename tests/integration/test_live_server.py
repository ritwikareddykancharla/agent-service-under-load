"""Behaviour that needs a real socket: disconnects, slow readers, backpressure."""

from __future__ import annotations

import asyncio
import json
import socket

import httpx

from .helpers import eventually, live_server, naive, post, protected


async def open_stream(port: int, **kw: object):  # type: ignore[no-untyped-def]
    client = httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10)
    request = post(**kw)  # type: ignore[arg-type]
    stream = client.stream("POST", request["url"], headers=request["headers"], json=request["json"])
    response = await stream.__aenter__()
    return client, stream, response


async def test_client_disconnect_mid_stream_frees_slot_and_provider() -> None:
    service = protected(time_scale=0.2)
    async with live_server(service) as port:
        client, stream, response = await open_stream(port, max_tokens=800)
        lines = response.aiter_lines()
        while "event: token" not in await anext(lines):
            pass
        assert service.scheduler.running == 1 and service.providers[0].inflight == 1
        await stream.__aexit__(None, None, None)
        await client.aclose()
        assert await eventually(lambda: service.scheduler.running == 0 and service.providers[0].inflight == 0)
        assert service.clients[0].inflight == 0  # the provider stream itself was closed
        assert service.m.cancelled.total() == 1
        generated = service.clients[0].chunks_generated
        await asyncio.sleep(0.3)
        assert service.clients[0].chunks_generated == generated  # no work continues for a client that left


async def test_client_disconnect_while_queued_leaves_the_queue() -> None:
    service = protected(time_scale=0.3, limits={"provider-a": 1, "provider-b": 0}, max_queue_wait_s=5.0)
    service.providers[1].failover_headroom = 0
    async with live_server(service) as port:
        first = await open_stream(port, max_tokens=400)
        assert await eventually(lambda: service.scheduler.running == 1)
        second = await open_stream(port, max_tokens=8)
        assert await eventually(lambda: service.scheduler.queued == 1)
        await second[1].__aexit__(None, None, None)
        await second[0].aclose()
        assert await eventually(lambda: service.scheduler.queued == 0)
        assert service.scheduler.running == 1
        await first[1].__aexit__(None, None, None)
        await first[0].aclose()
        assert await eventually(lambda: service.scheduler.running == 0)


async def raw_request(port: int, body: dict, rcvbuf: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    sock.setblocking(False)
    await asyncio.get_running_loop().sock_connect(sock, ("127.0.0.1", port))
    payload = json.dumps(body).encode()
    head = (
        f"POST /v1/sessions HTTP/1.1\r\nHost: t\r\nX-Tenant-Id: acme\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
    ).encode()
    await asyncio.get_running_loop().sock_sendall(sock, head + payload)
    return sock


async def test_stalled_reader_is_terminated_and_buffer_stays_bounded() -> None:
    service = protected(time_scale=0.005, session_buffer_bytes=16 * 1024, backpressure_grace_s=0.3)
    async with live_server(service, sndbuf=8 * 1024) as port:
        body = {"prompt": "long report", "max_tokens": 1600, "sim": {"chunk_bytes": 4000}}  # 200 x 4 KB = 800 KB
        sock = await raw_request(port, body, rcvbuf=2048)  # never read from
        try:
            assert await eventually(lambda: service.m.slow_consumer.total() == 1, timeout=5.0)
            assert await eventually(lambda: service.scheduler.running == 0 and service.providers[0].inflight == 0)
            assert service.clients[0].chunks_generated < 200  # provider reads were paused, then stopped
            assert service.m.buffered_bytes_max.values[()] <= 16 * 1024 + 4200
            assert service.m.buffered_bytes.values[()] == 0
            assert service.m.sessions.values[("acme", "slow_consumer")] == 1
        finally:
            sock.close()


async def test_slow_but_draining_reader_gets_backpressure_not_termination() -> None:
    service = protected(time_scale=0.001, session_buffer_bytes=8 * 1024, backpressure_grace_s=5.0)
    async with live_server(service, sndbuf=8 * 1024) as port:
        body = {"prompt": "report", "max_tokens": 800, "sim": {"chunk_bytes": 4000}, "session_id": "slow"}  # 400 KB
        sock = await raw_request(port, body, rcvbuf=4096)
        loop = asyncio.get_running_loop()
        received = b""
        try:
            while True:
                await asyncio.sleep(0.002)  # read far slower than the provider produces
                data = await loop.sock_recv(sock, 8192)
                if not data:
                    break
                received += data
        finally:
            sock.close()
        assert b"event: done" in received
        assert received.count(b"event: token") == 100
        assert service.m.slow_consumer.total() == 0
        assert service.m.buffered_bytes_max.values[()] <= 8 * 1024 + 4200


async def test_baseline_buffers_without_bound_and_keeps_working_after_disconnect() -> None:
    service = naive(time_scale=0.005)
    async with live_server(service, sndbuf=8 * 1024) as port:
        body = {"prompt": "long report", "max_tokens": 1600, "sim": {"chunk_bytes": 4000}}
        sock = await raw_request(port, body, rcvbuf=2048)
        try:
            assert await eventually(lambda: service.clients[0].chunks_generated == 200, timeout=5.0)
            # Whatever the socket buffers did not absorb sits in process memory: more than ten
            # times the 16 KB bound the main service holds in the same situation.
            assert service.m.buffered_bytes_max.values[()] > 200_000
        finally:
            sock.close()
        # A client that disconnects early does not stop the provider call.
        client, stream, response = await open_stream(port, max_tokens=400)
        lines = response.aiter_lines()
        while "event: token" not in await anext(lines):
            pass
        before = service.clients[0].chunks_generated
        await stream.__aexit__(None, None, None)
        await client.aclose()
        assert await eventually(lambda: service.clients[0].chunks_generated >= before + 40, timeout=5.0)
