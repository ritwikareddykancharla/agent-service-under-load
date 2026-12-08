# API specification

Base URL: `http://<host>:8000`. All request and response bodies are JSON unless stated. The same API is served by the main service (`SERVICE_MODE=protected`) and by the naive baseline (`SERVICE_MODE=baseline`); differences are noted per endpoint.

FastAPI also serves a generated OpenAPI document at `/openapi.json` and an interactive view at `/docs`.

## Error format

Every non-2xx JSON response has this shape:

```json
{"error": {"code": "rate_limited", "message": "tenant tenant-03 is over its rate limit of 25.43 sessions/s", "retry_after_s": 0.04}}
```

`retry_after_s` is present on 429 and 503 responses, which also carry a `Retry-After` header (whole seconds, rounded up, minimum 1). Request validation errors (422) use FastAPI's standard `{"detail": [...]}` body.

## POST /v1/sessions

Open one agent session and stream its output as server-sent events.

Request headers

| Header | Required | Meaning |
| --- | --- | --- |
| `X-Tenant-Id` | yes | Tenant the session is charged to. Must be a configured tenant (main service only). |
| `Content-Type: application/json` | yes | |

Request body

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `prompt` | string, 1 to 20000 chars | required | The request given to the model. |
| `max_tokens` | integer, 1 to 8192 | 256 | Output token limit. The simulated providers always produce exactly this many tokens, 8 per chunk. |
| `session_id` | string, up to 64 chars | random | Identifier echoed in the `meta` event and used to seed the simulated providers. |
| `sim.chunk_bytes` | integer, 16 to 65536 | none | Simulation only: bytes of text per chunk. Ignored by Bedrock. |

```bash
curl -N -X POST http://localhost:8000/v1/sessions \
  -H 'X-Tenant-Id: demo-a' -H 'Content-Type: application/json' \
  -d '{"prompt": "Look up order 1182 and draft a reply", "max_tokens": 64}'
```

### Responses decided before the stream starts

| Status | `error.code` | When | Headers |
| --- | --- | --- | --- |
| 200 | | Admitted (possibly queued, also when no provider is available at the moment). Body is `text/event-stream`. | |
| 400 | `missing_tenant` | No `X-Tenant-Id` header. | |
| 404 | `unknown_tenant` | Tenant is not configured. Main service only. | |
| 422 | | Body failed validation. | |
| 429 | `rate_limited` | Tenant exceeded its token-bucket rate. | `Retry-After` |
| 429 | `tenant_queue_full` | Tenant is at its concurrency limit and its queue allowance is used up. | `Retry-After` |
| 503 | `queue_full` | The global queue is full. | `Retry-After` |
| 503 | `providers_unavailable` | Every provider's circuit breaker is open and the queue is full. No provider call is made. | `Retry-After` (time until the next probe) |

The baseline never returns 404, 429 or 503: it admits everything.

### Event stream (200)

Each event is `event: <name>\ndata: <json>\n\n`.

| Event | Data | Meaning |
| --- | --- | --- |
| `queued` | `{"position_hint": 12}` | Sent at once if the session has to wait for a run slot. Main service only. |
| `meta` | `{"session_id": "...", "provider": "provider-a", "queue_wait_ms": 0.0}` | Sent once, just before the first `token`. |
| `token` | `{"i": 0, "text": "..."}` | One chunk of output. `i` starts at 0 and increases by exactly 1; the service never emits a gap or a duplicate, also across a failover. |
| `waiting` | `{"reason": "no_provider_available", "chunks_sent": 7, "waited_s": 5.0}` | Sent every 5 s while the session is held because no provider can take it (all breakers open, or all bulkheads full). The stream is alive; tokens follow if a provider returns in time. Main service only. |
| `failover` | `{"from": "provider-a", "to": "provider-b", "resumed_at": 7}` | The stream continues on another attempt. The next `token` has `i == resumed_at`. `from` and `to` are equal for a same-provider retry. Main service only. |
| `done` | `{"chunks": 24, "providers": ["provider-a"], "attempts": 1}` | Terminal: the stream is complete and `chunks` tokens were sent. |
| `error` | `{"code": "...", "message": "...", "truncated": true, "chunks_sent": 7, "retry_after_s": 5.0}` | Terminal: the stream ends without `done`. `truncated` is true if any `token` was sent. |

`error.code` values inside a stream:

| Code | Meaning |
| --- | --- |
| `queue_timeout` | No run slot within `max_queue_wait_s` (10 s by default, twice the 5 s time-to-first-token objective). No provider call was made; retry later. |
| `providers_unavailable` | No provider could take or continue the session within the hold time: what is left of the queue deadline before the first token, `provider_wait_s` (20 s by default) in total once tokens have been sent. |
| `provider_error` | Attempts were exhausted (`max_attempts`, 6 by default; failed half-open probes are not counted) or the provider returned a non-retryable error. |
| `session_deadline` | The session exceeded `max_session_s` (120 s by default). |

A stream always ends with exactly one of `done` or `error`, except when the service terminates a client that is not reading (`slow_consumer`): that connection is closed without a terminal event, because the client would not receive it.

A client that disconnects is detected immediately, also while queued; its run slot and provider stream are released.

## GET /v1/status

Current state. Main service example:

```json
{
  "mode": "protected", "running": 1042, "queued": 0, "capacity": 2570, "degraded": false,
  "providers": [
    {"name": "provider-a", "kind": "scripted model (deterministic simulation)", "breaker": "closed", "inflight": 1042, "limit": 1450},
    {"name": "provider-b", "kind": "scripted model (deterministic simulation)", "breaker": "closed", "inflight": 0, "limit": 1120}
  ]
}
```

`breaker` is `closed`, `degraded` (slow but answering: used after the other providers), `half_open` or `open` (`none` in the baseline). `degraded` is true when any breaker is not closed. `capacity` is the number of sessions the scheduler may run now.

## GET /v1/tenants

Configured limits and live counts per tenant (empty list in the baseline).

```json
{"tenants": [{"tenant_id": "tenant-01", "rate_limit_rps": 68.36, "burst": 136.72, "max_concurrency": 547,
              "max_queued": 684, "weight": 68.36, "running": 250, "queued": 0}]}
```

## GET /healthz

Liveness. Always `200 {"status": "ok"}` while the process runs.

## GET /readyz

Readiness. `200 {"status": "ready"}` when at least one provider can take traffic; `503` with `error.code = "providers_unavailable"` when every breaker is open (sessions already admitted or queued are still held and served if a provider returns in time). The baseline always answers 200.

## GET /metrics

Prometheus text exposition format 0.0.4 (`Content-Type: text/plain; version=0.0.4`).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `agent_sessions_total` | counter | `tenant`, `outcome` | Finished sessions. Outcomes: `completed`, `truncated`, `failed`, `shed`, `cancelled`, `slow_consumer`. |
| `agent_admission_rejections_total` | counter | `tenant`, `reason` | Refusals: `rate_limited`, `tenant_queue_full`, `queue_full`, `providers_unavailable`, `queue_timeout`. |
| `agent_sessions_started_total` | counter | | Sessions that made at least one provider call. |
| `agent_provider_calls_total` | counter | `provider` | Provider calls started. Divided by `agent_sessions_started_total` this is the retry amplification factor. |
| `agent_provider_attempts_total` | counter | `provider`, `result` | Provider calls finished: `ok`, `unavailable`, `throttled`, `timeout`, `reset`, `malformed`, `invalid`. |
| `agent_provider_slow_calls_total` | counter | `provider` | Calls whose first chunk took longer than `slow_ttft_s`. |
| `agent_retries_total` | counter | `kind` | Extra calls: `failover` (other provider), `same_provider`; `unbounded` in the baseline. |
| `agent_retry_budget_exhausted_total` | counter | | Same-provider retries denied by the retry budget. |
| `agent_failovers_total` | counter | `from`, `to`, `phase` | Streams continued on a new attempt; `phase` is `before_first_chunk` or `mid_stream`. |
| `agent_malformed_chunks_total` | counter | `provider` | Provider frames that failed validation. |
| `agent_breaker_transitions_total` | counter | `provider`, `to` | Breaker state changes. |
| `agent_breaker_state` | gauge | `provider` | 0 closed, 1 half-open, 2 open, 3 degraded. |
| `agent_waiting_events_total` | counter | | `waiting` events sent to sessions held for a provider. |
| `agent_sessions_inflight` | gauge | | Sessions holding a run slot. |
| `agent_open_streams` | gauge | | HTTP response streams open. |
| `agent_queue_depth` | gauge | | Sessions waiting for a run slot. |
| `agent_tenant_inflight` | gauge | `tenant` | Running sessions per tenant. |
| `agent_provider_inflight` | gauge | `provider` | Open provider streams. |
| `agent_buffered_bytes`, `agent_buffered_bytes_max` | gauge | | Bytes held in per-session output buffers, and the high-water mark. |
| `agent_client_cancellations_total` | counter | | Sessions ended by client disconnect. |
| `agent_slow_consumer_terminations_total` | counter | | Sessions ended because the client did not drain its stream. |
| `agent_chunks_sent_total` | counter | | Content chunks handed to response writers. |
| `agent_ttft_seconds` | histogram | | Arrival to first chunk. |
| `agent_session_duration_seconds` | histogram | | Arrival to end, completed sessions. |
| `agent_queue_wait_seconds` | histogram | | Time waiting for a run slot. |
| `agent_event_loop_lag_seconds` | gauge | | Largest event-loop wake-up delay in the last second. |
| `agent_sim_provider_calls`, `agent_sim_provider_chunks_generated` | gauge | `provider` | Counters kept by the simulated providers themselves. |
| `process_max_resident_memory_bytes` | gauge | | Peak RSS of the process. |

## GET /admin/faults and POST /admin/faults

Only registered when `ENABLE_FAULT_ADMIN=1`. Reads or changes the fault switches of the simulated providers; used by the benchmark and the tests. Do not enable it outside test setups: it has no authentication.

`POST` body maps a provider name to the fields to change:

```json
{"provider-a": {"outage": true, "hang_fraction": 0.3}}
```

| Field | Type | Default | Effect |
| --- | --- | --- | --- |
| `outage` | bool | false | Open streams are reset at their next chunk; new calls fail. |
| `hang_fraction` | float | 0.3 | During an outage, the fraction of new calls that hang for `hang_s` instead of failing in tens of milliseconds. |
| `hang_s` | float | 30 | How long a hanging call hangs. |
| `latency_multiplier` | float | 1.0 | Multiplies time to first chunk and inter-chunk gaps. |
| `malformed_rate` | float | 0.0 | Per-chunk probability of a corrupt frame. |
| `error_rate` | float | 0.0 | Per-call probability of an immediate 5xx. |

Both methods return the full fault state of every simulated provider. Errors: `404 unknown_provider`, `400 invalid_fault`.

## GET /

The static report UI (`ui/`), when the directory is present.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `SERVICE_MODE` | `protected` | `protected` (main service) or `baseline`. |
| `PROVIDERS` | `scripted` | `scripted` (two simulated providers) or `bedrock` (two Bedrock models). |
| `TENANTS_FILE` | unset | JSON file with a `tenants` list; three demo tenants if unset. |
| `PROVIDER_A_LIMIT`, `PROVIDER_B_LIMIT` | 1450, 1120 (scripted); 16, 16 (bedrock) | Bulkhead: streams per provider for newly dispatched sessions. |
| `PROVIDER_A_CAPACITY`, `PROVIDER_B_CAPACITY` | 1500, 1150 | Simulated providers only: concurrent streams before they answer 429. |
| `BEDROCK_MODEL_ID` | `us.anthropic.claude-sonnet-4-6` | Primary Bedrock model. |
| `BEDROCK_FALLBACK_MODEL_ID` | `us.anthropic.claude-haiku-4-5-20251001-v1:0` | Secondary Bedrock model. |
| `AWS_REGION` | `us-west-2` | Bedrock region. Credentials come from the standard AWS chain (`AWS_PROFILE` and so on). |
| `ENABLE_FAULT_ADMIN` | `0` | Set to `1` to register `/admin/faults`. |
| `HOST`, `PORTS` | `127.0.0.1`, `8000` | Listen address and comma-separated ports. |
| `SO_SNDBUF` | `32768` | Kernel send buffer per connection; fixed so stalled clients are noticed after a bounded amount of data. |
