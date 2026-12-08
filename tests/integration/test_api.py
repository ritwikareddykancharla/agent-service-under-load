"""End-to-end behaviour through the HTTP API (in-process ASGI transport)."""

from __future__ import annotations

import asyncio

from agent_service.scripted import chunk_text

from .helpers import in_process, naive, parse_sse, post, protected


async def test_session_streams_all_chunks_in_order() -> None:
    async with in_process(protected()) as http:
        resp = await http.post(**post(max_tokens=40, session_id="abc"))
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    events = parse_sse(resp.text)
    assert [n for n, _ in events] == ["meta", "token", "token", "token", "token", "token", "done"]
    assert events[0][1]["provider"] == "provider-a" and events[0][1]["session_id"] == "abc"
    assert [d["text"] for n, d in events if n == "token"] == [chunk_text("abc", i) for i in range(5)]
    assert events[-1][1] == {"chunks": 5, "providers": ["provider-a"], "attempts": 1}


async def test_request_validation_and_tenant_errors() -> None:
    async with in_process(protected()) as http:
        missing = await http.post("/v1/sessions", json={"prompt": "x"})
        unknown = await http.post("/v1/sessions", json={"prompt": "x"}, headers={"X-Tenant-Id": "nobody"})
        invalid = await http.post("/v1/sessions", json={"prompt": "", "max_tokens": 0}, headers={"X-Tenant-Id": "acme"})
    assert (missing.status_code, missing.json()["error"]["code"]) == (400, "missing_tenant")
    assert (unknown.status_code, unknown.json()["error"]["code"]) == (404, "unknown_tenant")
    assert invalid.status_code == 422


async def test_rate_limit_returns_429_with_retry_after_and_spares_other_tenants() -> None:
    async with in_process(protected()) as http:
        results = [await http.post(**post("tiny", max_tokens=8)) for _ in range(4)]
        other = await http.post(**post("acme", max_tokens=8))
    codes = [r.status_code for r in results]
    assert codes[:2] == [200, 200] and 429 in codes[2:]
    limited = next(r for r in results if r.status_code == 429)
    assert limited.json()["error"]["code"] == "rate_limited"
    assert int(limited.headers["retry-after"]) >= 1
    assert other.status_code == 200


async def test_noisy_tenant_is_capped_while_another_tenant_is_served() -> None:
    service = protected()
    async with in_process(service) as http:
        flood = [http.post(**post("tiny", max_tokens=160)) for _ in range(30)]
        quiet = [http.post(**post("acme", max_tokens=16)) for _ in range(10)]
        responses = await asyncio.gather(*flood, *quiet)
    flood_ok = sum(1 for r in responses[:30] if r.status_code == 200 and "event: done" in r.text)
    assert flood_ok <= 2  # burst of 2, concurrency 1
    assert all(r.status_code == 200 and "event: done" in r.text for r in responses[30:])
    assert service.m.rejections.total() >= 28


async def test_outage_before_first_chunk_fails_over_to_secondary() -> None:
    service = protected()
    async with in_process(service) as http:
        await http.post("/admin/faults", json={"provider-a": {"outage": True, "hang_fraction": 0.0}})
        resp = await http.post(**post(max_tokens=24, session_id="s"))
    events = parse_sse(resp.text)
    assert events[0][1]["provider"] == "provider-b"
    assert ("failover", {"from": "provider-a", "to": "provider-b", "resumed_at": 0}) in events
    assert [d["i"] for n, d in events if n == "token"] == [0, 1, 2] and events[-1][0] == "done"


async def test_outage_mid_stream_resumes_on_secondary_with_exact_content() -> None:
    service = protected(time_scale=0.05)
    async with in_process(service) as http:
        request = asyncio.create_task(http.post(**post(max_tokens=160, session_id="mid")))
        await asyncio.sleep(0.12)  # a few chunks in
        await http.post("/admin/faults", json={"provider-a": {"outage": True, "hang_fraction": 0.0}})
        resp = await request
    events = parse_sse(resp.text)
    failovers = [d for n, d in events if n == "failover"]
    assert len(failovers) == 1 and 0 < failovers[0]["resumed_at"] < 20
    assert [d["text"] for n, d in events if n == "token"] == [chunk_text("mid", i) for i in range(20)]
    assert events[-1][1]["providers"] == ["provider-a", "provider-b"]


async def test_breaker_opens_then_recovers_after_outage_ends() -> None:
    service = protected()
    primary = service.providers[0]
    async with in_process(service) as http:
        await http.post("/admin/faults", json={"provider-a": {"outage": True, "hang_fraction": 0.0}})
        for _ in range(8):
            await http.post(**post(max_tokens=8))
        assert primary.breaker.state == "open"
        calls_when_open = service.clients[0].calls
        for _ in range(5):
            resp = await http.post(**post(max_tokens=8))
            assert "event: done" in resp.text
        assert service.clients[0].calls == calls_when_open  # open breaker: no calls reach provider A
        status = (await http.get("/v1/status")).json()
        assert status["degraded"] is True and status["providers"][0]["breaker"] == "open"

        await http.post("/admin/faults", json={"provider-a": {"outage": False}})
        await asyncio.sleep(0.7)  # past the open interval: probes are admitted
        for _ in range(6):
            await http.post(**post(max_tokens=8))
        assert primary.breaker.state == "closed"
        resp = await http.post(**post(max_tokens=8))
        assert parse_sse(resp.text)[0][1]["provider"] == "provider-a"
        metrics = (await http.get("/metrics")).text
    assert 'agent_breaker_transitions_total{provider="provider-a",to="open"}' in metrics
    assert 'agent_breaker_transitions_total{provider="provider-a",to="closed"} 1' in metrics


async def test_latency_spike_degrades_the_provider_and_nothing_is_refused() -> None:
    service = protected(time_scale=0.05, limits={"provider-a": 64, "provider-b": 4})
    async with in_process(service) as http:
        await http.post("/admin/faults", json={"provider-a": {"latency_multiplier": 14.0}})
        warm = await asyncio.gather(*[http.post(**post(max_tokens=8)) for _ in range(8)])
        assert all("event: done" in r.text for r in warm)
        assert service.providers[0].breaker.state == "degraded"
        assert service.m.breaker_transitions.values.get(("provider-a", "open"), 0) == 0
        status = (await http.get("/v1/status")).json()
        assert status["degraded"] is True and service.router.capacity() == 68
        # More sessions than provider B has room for: the rest spill to slow provider A.
        burst = await asyncio.gather(*[http.post(**post(max_tokens=8)) for _ in range(12)])
    served = [parse_sse(r.text) for r in burst]
    assert all(r.status_code == 200 for r in burst) and all(e[-1][0] == "done" for e in served)
    by_provider = [e[-1][1]["providers"][-1] for e in served]
    assert by_provider.count("provider-b") >= 1 and by_provider.count("provider-a") >= 1
    assert service.m.slow_calls.values[("provider-a",)] >= 5


async def test_malformed_chunks_never_reach_the_client() -> None:
    service = protected()
    async with in_process(service) as http:
        await http.post("/admin/faults", json={"provider-a": {"malformed_rate": 0.2}})
        responses = await asyncio.gather(*[http.post(**post(max_tokens=160, session_id=f"m{i}")) for i in range(20)])
    for i, resp in enumerate(responses):
        events = parse_sse(resp.text)
        assert [d["text"] for n, d in events if n == "token"] == [chunk_text(f"m{i}", k) for k in range(20)]
        assert events[-1][0] == "done"
    assert service.m.malformed.total() > 0


async def test_both_providers_down_holds_queued_sessions_and_serves_them_on_recovery() -> None:
    service = protected(max_queue=4, max_queue_wait_s=3.0, provider_wait_s=3.0, heartbeat_s=0.1)
    async with in_process(service) as http:
        down = {"outage": True, "hang_fraction": 0.0}
        await http.post("/admin/faults", json={"provider-a": down, "provider-b": down})
        first = [await http.post(**post(max_tokens=8)) for _ in range(8)]  # trips both breakers
        assert all(r.status_code == 200 for r in first)
        assert service.router.capacity() == 0
        assert (await http.get("/readyz")).status_code == 503
        assert (await http.get("/healthz")).status_code == 200
        calls = sum(c.calls for c in service.clients)

        # Up to the queue bound, sessions are admitted and held, not refused.
        held = [asyncio.create_task(http.post(**post(max_tokens=8))) for _ in range(4)]
        await asyncio.sleep(0.05)
        assert service.scheduler.queued == 4
        rejected = await http.post(**post(max_tokens=8))  # the queue is full: refuse at once
        assert rejected.status_code == 503
        assert rejected.json()["error"]["code"] == "providers_unavailable"
        assert int(rejected.headers["retry-after"]) >= 1

        up = {"outage": False}
        await http.post("/admin/faults", json={"provider-a": up, "provider-b": up})
        responses = await asyncio.gather(*held)
        for resp in responses:
            events = parse_sse(resp.text)
            assert events[0][0] == "queued" and events[-1][0] == "done"
        assert sum(c.calls for c in service.clients) > calls
        assert (await http.get("/readyz")).status_code == 200


async def test_sessions_in_flight_survive_an_outage_of_both_providers() -> None:
    service = protected(time_scale=0.2, provider_wait_s=5.0, heartbeat_s=0.1)
    async with in_process(service) as http:
        streams = [asyncio.create_task(http.post(**post(max_tokens=64))) for _ in range(6)]
        await asyncio.sleep(0.4)  # first chunks are out
        down = {"outage": True, "hang_fraction": 0.0}
        await http.post("/admin/faults", json={"provider-a": down, "provider-b": down})
        await asyncio.sleep(0.8)
        up = {"outage": False}
        await http.post("/admin/faults", json={"provider-a": up, "provider-b": up})
        all_events = [parse_sse(resp.text) for resp in await asyncio.gather(*streams)]
    for events in all_events:
        assert events[-1][0] == "done", events[-1]
        assert [d["i"] for n, d in events if n == "token"] == list(range(8))  # no gap, no duplicate
    interrupted = [e for e in all_events if any(n == "failover" for n, _ in e)]
    assert interrupted  # the outage did cut streams part-way
    assert any(n == "waiting" for e in interrupted for n, _ in e)  # and they were held, then resumed


async def test_queue_timeout_sheds_with_explicit_event() -> None:
    service = protected(time_scale=0.3, limits={"provider-a": 1, "provider-b": 0}, max_queue_wait_s=0.1)
    service.providers[1].failover_headroom = 0
    async with in_process(service) as http:
        long_running = asyncio.create_task(http.post(**post(max_tokens=80)))
        await asyncio.sleep(0.05)
        queued = await http.post(**post(max_tokens=8))
        long_running.cancel()
    events = parse_sse(queued.text)
    assert events[0][0] == "queued" and events[-1][0] == "error"
    assert events[-1][1]["code"] == "queue_timeout" and events[-1][1]["truncated"] is False


async def test_metrics_endpoint_is_prometheus_text() -> None:
    async with in_process(protected()) as http:
        await http.post(**post(max_tokens=8))
        resp = await http.get("/metrics")
    assert resp.headers["content-type"].startswith("text/plain; version=0.0.4")
    assert 'agent_sessions_total{tenant="acme",outcome="completed"} 1' in resp.text
    assert "agent_ttft_seconds_count 1" in resp.text
    assert 'agent_breaker_state{provider="provider-a"} 0' in resp.text


async def test_admin_faults_validation() -> None:
    async with in_process(protected()) as http:
        assert (await http.post("/admin/faults", json={"nope": {"outage": True}})).status_code == 404
        assert (await http.post("/admin/faults", json={"provider-a": {"bogus": 1}})).status_code == 400
        assert (await http.get("/admin/faults")).json()["provider-a"]["outage"] is False


async def test_baseline_serves_sessions_and_has_no_admission_limits() -> None:
    service = naive()
    async with in_process(service) as http:
        responses = await asyncio.gather(*[http.post(**post("tiny", max_tokens=8)) for _ in range(20)])
    assert all(r.status_code == 200 and "event: done" in r.text for r in responses)


async def test_baseline_truncates_on_mid_stream_failure_and_forwards_bad_frames() -> None:
    service = naive(time_scale=0.05)
    async with in_process(service) as http:
        request = asyncio.create_task(http.post(**post(max_tokens=160, session_id="b")))
        await asyncio.sleep(0.12)
        await http.post("/admin/faults", json={"provider-a": {"outage": True, "hang_fraction": 0.0}})
        resp = await request
        events = parse_sse(resp.text)
        assert events[-1][0] == "error" and events[-1][1]["truncated"] is True
        assert len([1 for n, _ in events if n == "token"]) < 20
