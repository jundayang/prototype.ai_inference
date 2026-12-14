# LLM Inference Router (Rust) — Design Document

> **Status:** Draft<br>
> **Language:** Rust  

---

## 1. Overview & Goals

### 1.1 Purpose
This document describes the design for a prototype **LLM Inference Router** implemented in Rust. The router acts as a single smart gateway and scheduler in front of a pool of LLM inference workers. It continuously tracks each worker's operational status (such as GPU utilization, VRAM/KV-cache pressure, queue depth, and estimated queue time) and combines that state with caller-supplied task priority/urgency to route each request to the best-suited worker.

### 1.2 Goals
- **Status-Aware Routing:** Make placement decisions using live worker health and load signals rather than blind round-robin or random balancing.
- **Priority / Urgency Differentiation:** Honor caller-provided priority/urgency so urgent requests land on workers with the lowest expected wait time and are protected from low-priority saturation.
- **Low-Overhead Async Proxying:** Accept buffered JSON requests and stream responses exclusively via Server-Sent Events (SSE) with minimal routing overhead and safe client disconnect propagation.
- **Deterministic Prototyping:** Use configurable `mock_worker` instances throughout the prototype to test routing and priority policies under controlled load and failure scenarios.

### 1.3 Scope & Non-Goals
- **In Scope:**
  - Single router instance serving one logical LLM model across a worker pool.
  - Live worker status awareness (GPU usage, KV-cache/VRAM pressure, queue time, queue depth, health).
  - Priority/urgency extraction from API requests and priority-aware routing/admission policies.
  - HTTP/REST + SSE response streaming.
- **Out of Scope (for Prototype):**
  - Local model execution inside the router process.
  - Multi-model routing and model lifecycle management (deferred to Future Plans).
  - Multi-router clustering and distributed state synchronization (deferred to Future Plans).

## 2. Requirements

### 2.1 Functional Requirements
- **OpenAI-Compatible LLM API (Buffered Request → SSE Response):**
  - Expose `POST /v1/chat/completions` accepting a buffered HTTP/REST JSON request and returning **Server-Sent Events (SSE)** token-streaming responses (`text/event-stream`) only for the prototype.
- **Required Priority Header:**
  - Require the `X-Priority` HTTP header on every inference request with one of four discrete tiers: `critical`, `high`, `normal`, or `low`.
  - Do not read priority from the JSON request body; return `400 Bad Request` if `X-Priority` is missing or invalid.
- **Worker Status Ingestion (Centralized Monitor → Blob Storage / File):**
  - Periodically read and parse a worker status snapshot published by an external centralized monitor to blob storage (mocked as a single local JSON file in the prototype).
  - Track per-worker resource and contention signals (`gpu_utilization`, `vram_used_ratio` / `kv_cache_usage`, `queue_depth`, `estimated_queue_time_ms`, `health`, `updated_at`), avoiding raw request counts as an overload signal since LLM request costs vary widely.
- **Priority- & Anti-Herding Routing:**
  - Score eligible workers dynamically and apply an **anti-herding selection mechanism** so concurrent requests arriving between periodic status file updates spread evenly across healthy workers rather than piling onto a single top-scoring worker.
  - Enforce priority-based admission control under saturation: reject `low` at moderate saturation and `normal` at heavy saturation with `429 Too Many Requests`, while queuing (briefly, bounded) or best-effort routing `high` and `critical` requests.
- **Secure Router-to-Worker Communication:**
  - Encrypt and mutually authenticate all traffic between the router and LLM workers (see Section 7).

### 2.2 Non-Functional Requirements
- **Low Routing Overhead:** Sub-millisecond (`< 1 ms` p99) routing decision latency on the hot path via lock-free or read-optimized state access.
- **High-Concurrency Streaming:** Non-blocking async I/O supporting hundreds of concurrent SSE streams without head-of-line blocking.
- **Staleness & Failure Resilience:** Detect stale status snapshots (via file `updated_at` / TTL), handle atomic file reads safely, and support pre-token retries on worker connection/dispatch failures.
- **Cancellation Propagation:** Propagate client disconnects immediately to the upstream worker request so the worker can abort generation and reclaim GPU/KV-cache resources.

## 3. High-Level Architecture

### 3.1 System Context & Component Flow
```mermaid
flowchart LR
    C[Client] -->|"POST /v1/chat/completions + X-Priority"| API
    subgraph Router
        API[API Ingress] --> PR[Priority Extractor]
        PR --> RE[Routing and Anti-Herding Engine]
        RE <--> WS[Worker State Store]
        RE -->|"Reject 429 / 503"| API
        RE -->|"Selected Worker"| PX[Worker Proxy]
    end
    Mon[Centralized Monitor] -.->|"Periodic Publish"| Blob[Blob Storage]
    WS -->|"Periodic Read & Parse"| Blob
    PX -->|"mTLS / SSE"| W1[LLM Worker 1]
    PX -->|"mTLS / SSE"| W2[LLM Worker 2]
    PX -->|"mTLS / SSE"| WN[LLM Worker N]
```

### 3.2 Request Lifecycle
1. **Ingress & Validation:** Receive the inference request, assign a request ID, and validate the payload and priority header (see Section 4 for the full API contract).
2. **State Snapshot & Admission Control:** Acquire the latest in-memory snapshot from the Worker State Store. Reject low-priority requests immediately if the pool exceeds resource/queue saturation thresholds.
3. **Anti-Herding Worker Selection:** Score healthy workers from resource and queue signals, filter to eligible candidates, and select a worker via priority-tuned Power-of-$K$ Choices. Queue or best-effort route high-priority requests if all workers are busy.
4. **Secure Dispatch:** Forward the request to the chosen worker over a pooled mTLS connection.
5. **SSE Streaming & Cancellation:** Stream SSE chunks back to the client; propagate client disconnects to cancel the upstream request.
6. **Telemetry:** Record routing latency, priority, selected worker, observed TTFT, and outcome.

## 4. API Contract

### 4.1 Endpoint
- **`POST /v1/chat/completions`** — OpenAI-compatible chat completions endpoint (buffered JSON request, SSE streaming response).

### 4.2 Request
- **Required Headers:**
  - `Content-Type: application/json`
  - `X-Priority: critical | high | normal | low` (required on every request; missing or unrecognized values fail with `400 Bad Request`)
- **Optional Headers:**
  - `Authorization: Bearer <token>` (when client authentication is enabled)
  - `X-Request-Id: <uuid>` (generated by the router if omitted)
- **Request Body (Buffered JSON):**
  - Standard OpenAI-compatible fields (`model`, `messages`, `max_tokens`, `temperature`, `top_p`, `stop`, etc.).
  - `stream`: SSE is the only supported response mode for the prototype (`stream: true` or omitted; `stream: false` is rejected with `400 Bad Request`).

### 4.3 Response (Success)
- **Status:** `200 OK`
- **Headers:**
  - `Content-Type: text/event-stream`
  - `Cache-Control: no-cache`
  - `X-Request-Id: <uuid>`
- **Body (SSE Stream):**
  - OpenAI-compatible `data: <json_chunk>\n\n` events forwarded from the selected worker, terminated by `data: [DONE]\n\n`.

### 4.4 Error Responses
| Status Code | Condition |
| :--- | :--- |
| `400 Bad Request` | Missing/invalid `X-Priority` header, malformed JSON, or `stream: false`. |
| `401 Unauthorized` | Missing or invalid client credentials (when AuthN is enabled). |
| `403 Forbidden` | Caller is not entitled to the requested `X-Priority` tier. |
| `429 Too Many Requests` | Admission rejected due to saturation, a full queue, or an expired queue wait. |
| `502 Bad Gateway` | Upstream connection, dispatch, or response failed before streaming started. |
| `503 Service Unavailable` | No usable worker state, no healthy workers, or router shutting down. |
| `504 Gateway Timeout` | Upstream worker timed out before sending the first SSE chunk. |

## 5. Core Components

### 5.1 API & Transport Layer
- **HTTP/SSE Ingress:** Accepts buffered JSON `POST /v1/chat/completions` requests and streams `text/event-stream` responses with minimal framing overhead.
- **Header & Payload Validation:** Enforces required `X-Priority` extraction, assigns/propagates `X-Request-Id`, validates JSON structure and `stream` constraints, and enforces max request body size.
- **Timeouts & Cancellation:** Applies configurable ingress and upstream first-chunk timeouts and monitors client connection state so disconnects immediately cancel downstream work.

### 5.2 Priority & Routing Engine
- **Priority Tiers:** Supports four discrete tiers (`critical` > `high` > `normal` > `low`), each associated with an admission threshold, candidate sample size $K$, and queue/timeout policy.
- **Admission Control & Capacity Reservation:**
  - Evaluates pool-wide resource and queue saturation (using `kv_cache_usage`, `gpu_utilization`, and `estimated_queue_time_ms` — never raw request count) before worker selection:
    - `low`: shed immediately (`429`) when pool utilization exceeds a moderate threshold (e.g., `70%`), preserving headroom for higher-priority traffic.
    - `normal`: shed immediately (`429`) under heavy saturation (e.g., `90%`).
    - `high` / `critical`: bypass moderate/heavy shedding; if all workers are at hard capacity, wait briefly in a bounded priority queue (`critical` ordered ahead of `high`) or dispatch best-effort to the lowest-score worker.
- **Worker Scoring Function:**
  - Computes a normalized load score $S(w) \in [0, 1^+]$ (lower is better) for each healthy, non-stale worker $w$:
    $$S(w) = w_{\text{gpu}} \cdot u_{\text{gpu}} + w_{\text{kv}} \cdot u_{\text{kv}} + w_{\text{qt}} \cdot \text{norm}(t_{\text{queue}})$$
  - Raw `in_flight` request count is intentionally excluded from scoring and overload detection because a worker with many small prompts may still have ample headroom, whereas a worker with a few long-context requests can be near saturation.
- **Anti-Herding Selection (Eligibility-Filtered Power-of-$K$ Choices):**
  - Because the centralized status file is refreshed periodically, pure `argmin` selection causes herding onto a single worker between updates. Two simple refinements prevent herding while keeping urgent routing accurate:
    1. **Headroom / Eligibility Filtering:** First filter healthy workers to those meeting the priority tier's headroom thresholds (and for `critical`/`high`, optionally restrict candidates to the top-$M$ lowest-score workers in larger pools).
    2. **Priority-Tuned Power-of-$K$ Choices:** Sample up to $K$ distinct workers uniformly from the eligible set and pick the one with the lowest score $S(w)$ — using $K = 2$ for `normal`/`low` to spread load broadly between file refreshes, and a larger $K$ (e.g., $K = 3\text{–}4$) for `critical`/`high` so urgent requests are unlikely to miss lightly loaded workers.

### 5.3 Worker Status & State Management
- **Centralized Status Snapshot Schema:**
  ```json
  {
    "updated_at": "2026-12-08T20:00:00Z",
    "workers": [
      {
        "worker_id": "worker-1",
        "endpoint": "https://10.0.1.11:8443",
        "health": "healthy",
        "gpu_utilization": 0.42,
        "vram_used_ratio": 0.55,
        "kv_cache_usage": 0.48,
        "queue_depth": 2,
        "estimated_queue_time_ms": 85
      }
    ]
  }
  ```
- **Periodic File Ingestion:** Background reader polls the status file on a configurable interval, skips redundant parsing when `updated_at` / mtime is unchanged, and handles transient read/parse errors safely (retaining the last valid snapshot until TTL expiry; assumes atomic write/rename by the centralized monitor).
- **Freshness & Health Rules:**
  - **Snapshot Staleness:** If `now - updated_at > max_staleness_ttl`, the snapshot is flagged stale (either returning `503` or falling back to uniform random P2C across last-known healthy workers, configurable).
  - **Worker Eligibility:** Excludes workers whose `health` is `unhealthy`/`draining` or whose local circuit breaker is open.

### 5.4 Worker Client & Proxy Layer
- **Pooled mTLS Client:** Maintains persistent, mutually authenticated TLS connections to each worker endpoint to avoid per-request handshake overhead.
- **SSE Pass-Through & Cancellation:** Streams SSE byte chunks from the selected worker to the client without full-response buffering; dropping the stream on client disconnect aborts the upstream request.
- **Pre-Stream Retries:** Retry connection or dispatch failures on another eligible worker only when the original attempt is known to have failed before worker acceptance (Section 8.2).
- **Worker Interface:** The proxy communicates with `mock_worker` over OpenAI-compatible HTTP/SSE. Simulation controls stay outside the router.

## 6. Concurrency & Execution Model

### 6.1 Async Task Topology
- **Per-Request Async Tasks:** Each incoming `POST /v1/chat/completions` request runs as a lightweight asynchronous task covering validation, snapshot lookup, worker selection, upstream dispatch, and incremental SSE forwarding—allowing hundreds of concurrent streams without thread-per-connection overhead.
- **Background Status-File Reader:** A dedicated background loop periodically reads and parses the centralized monitor's status file (isolating filesystem I/O and deserialization from the request hot path).
- **Priority Queue Wakeup:** When `high`/`critical` requests wait in the router-side priority queue during saturation, a notification signal wakes waiting tasks in priority order (`critical` before `high`) as soon as a new status snapshot indicates available capacity or a queue timeout expires.

### 6.2 Shared State & Lock-Free Hot Path
- **Atomic Snapshot Swapping:** The background reader constructs a new immutable worker-pool snapshot (including precomputed base worker scores) and atomically swaps it into shared state. Request tasks acquire an immutable snapshot reference with zero lock contention against writers or other readers.
- **Independent Worker Health State:** Per-worker circuit breaker state uses lightweight atomic state transitions so transient dispatch errors do not contend across the whole worker pool.

### 6.3 Backpressure, Bounded Queues & Cancellation
- **Bounded Ingress & Priority Queuing:** Enforce an upper bound on total concurrent active streams and on the `high`/`critical` wait queue (with max queue depth and max wait timeout) so router memory remains bounded under extreme spikes.
- **Stream-Level Isolation:** SSE chunks are streamed incrementally per request without buffering entire generations; a slow client only stalls its own stream and does not cause head-of-line blocking for other callers.
- **Immediate Cancellation Propagation:** When a client disconnects mid-stream (or while waiting in the priority queue), canceling the request task immediately removes it from any wait queue or aborts the upstream worker request so GPU/KV-cache resources are reclaimed promptly.

## 7. Security

### 7.1 Authorization (AuthZ) Model
- **Priority Tier Entitlement:** Define which callers/identities are allowed to request elevated priority tiers (e.g., `critical` or `high`) to prevent priority abuse where every client self-assigns `critical`.
- **Prototype vs. Production:**
  - *Prototype:* Trust caller-supplied `X-Priority` (or optionally map static API keys / client identities to maximum allowed priority tiers, clamping or rejecting unauthorized tiers).
  - *Production:* Enforce policy-based AuthZ from verified client identity claims (tenant/role → max allowed priority tier, rate/concurrency quotas per tier).
- **Router-to-Worker AuthZ:** Workers only accept inference requests from authenticated router identities (e.g., verified router client certificate SAN/SPIFFE ID) and reject direct unauthenticated client traffic.

### 7.2 Client-to-Router Security
- **Transport Encryption:** Terminate TLS (HTTPS) at the router edge (or upstream API gateway/load balancer in production) to protect prompts, responses, and `X-Priority` headers in transit.
- **Client Authentication (AuthN):**
  - *Prototype:* Optional static bearer token / API key validation at the API ingress middleware.
  - *Production:* Integration with an external identity provider (OIDC/JWT or API key gateway) before request admission.
- **Input & Abuse Protection:** Request size limits, header validation, and per-tier rate/concurrency limits to prevent resource exhaustion.

### 7.3 Router-to-Worker Security
Because the router forwards every inference request and streams tokens back, transport security should minimize per-request CPU overhead while authenticating both sides:

| Approach | How It Works | Pros for LLM Router | Cons / Trade-offs |
| :--- | :--- | :--- | :--- |
| **mTLS** *(Recommended)* | Both router and worker verify X.509 certs during TLS 1.3 handshake. | **Zero per-request auth CPU/header overhead** once HTTP/2 connections are pooled; transport-layer rejection of unauthorized traffic. | Requires CA / cert provisioning & rotation (simple self-signed CA in prototype; SPIFFE/cert-manager in prod). |
| **TLS + Short-Lived JWT** | 1-way TLS + signed bearer token in `Authorization` header per request. | Simpler cert setup (workers don't verify client certs); can embed metadata claims. | Per-request JWT parsing/signature verification CPU + extra header bytes on every request. |
| **WireGuard (L3 Tunnel)** | Kernel-space encrypted VPN tunnel between router host and worker hosts. | Very fast kernel encryption; hides worker ports from untrusted networks. | Proves host identity only, not process/service identity; requires host-level network setup. |

**Decision:** Use **mTLS** as the primary router-to-worker security mechanism, amortized over persistent pooled connections. In cross-cloud deployments, mTLS can optionally sit inside a WireGuard tunnel.

## 8. Error Handling, Resilience & Shutdown

### 8.1 Client-Visible Failures
The router waits for the first upstream SSE data chunk before sending `200 OK` to the client. This preserves the HTTP error contract in Section 4.4 even if a worker sends response headers and then stalls.

- **Before streaming**, return the appropriate HTTP status, `X-Request-Id`, and a JSON error with a stable error code and a short, client-safe message. Keep worker addresses and internal failure details out of the response.
- **At admission**, distinguish capacity from availability. Return `429` when the tier policy sheds a request or the bounded wait queue is full or times out. Return `503` when no healthy worker is available or the router has no usable snapshot.
- **During streaming**, an upstream failure or premature close ends the client stream without a synthetic `[DONE]`. The client can detect an incomplete generation by the missing terminator. Never splice a second generation into the stream.
- **On client disconnect**, cancel queued or upstream work immediately and record cancellation separately from worker failure.

### 8.2 Timeouts & Retry Boundaries
- Bound queue wait separately from the upstream first-chunk deadline. All connection and dispatch attempts share that deadline. A retry cannot reset it.
- Retry a failed connection or dispatch only if the worker could not have accepted the request and no SSE data has arrived. A lost response after dispatch can leave generation running, so an ambiguous outcome ends the attempt without replay.
- Recheck eligibility against the latest snapshot, exclude previously attempted workers, and stop at `max_retries`. Return `502` if dispatch fails with no retry left or the worker returns an error. Return `504` if the first-chunk deadline expires.

### 8.3 Worker & Monitor Recovery
- **Worker isolation.** Repeated connection failures, upstream timeouts, or interrupted worker streams open a per-worker circuit breaker. Client cancellations, invalid requests, and router admission decisions do not count against workers.
- **Recovery.** After a cooldown, allow a limited trial request if the monitor still reports the worker as healthy. Success closes the circuit. Failure restarts the cooldown. A snapshot refresh alone cannot clear an open circuit.
- **Monitor outages.** Retain the last valid snapshot after a failed refresh without extending its age. At startup, return `503` until a valid snapshot arrives. On TTL expiry, apply the configured stale-state policy in Section 5.3 and record any fallback use. Resume normal routing on the next fresh snapshot.

### 8.4 Graceful Shutdown
1. Stop admission and return `503` for queued requests and new requests on existing connections.
2. Allow dispatched requests to finish within a configurable drain deadline. Disable retries during draining.
3. At the deadline, cancel remaining upstream work. Return `503` where headers are still pending and close incomplete streams as described in Section 8.1. Stop background tasks, close pooled connections, and flush telemetry within the shutdown budget.

## 9. Observability

### 9.1 Request & Worker Events
Emit one structured completion record per request, including rejected and canceled requests. Include the request ID, validated priority, snapshot age, selected worker and score when applicable, attempt count, timing breakdown, and final outcome. Record stream completion separately from HTTP status so an interrupted `200` response remains visible.

Correlate retry events by request ID. Log snapshot refresh failures, transitions into and out of stale state, circuit changes, and shutdown drain results. Omit prompts, generated content, credentials, and raw headers.

### 9.2 Internal Metrics
| Measurement | Definition |
| :--- | :--- |
| Traffic and outcomes | Count requests by tier and outcome, including shedding, queue expiry, cancellation, upstream failure, and successful completion. Count retry attempts separately. |
| Routing decision latency | Time each snapshot lookup, admission check, and selection as one decision, excluding queue wait and network I/O. |
| Router queue | Track queue depth and elapsed wait by tier, including waits ending in timeout or cancellation. |
| Time to first token (TTFT) | Measure from request arrival to forwarding the first nonempty content delta as a proxy for the first token. Track first SSE data separately because an initial event may contain only metadata. |
| End-to-end latency | Measure from arrival to completion, rejection, failure, or cancellation. Separate distributions by outcome. |
| Worker and monitor state | Track snapshot age, refresh failures, eligible worker count, circuit state, GPU utilization, KV-cache or VRAM pressure, queue depth, and estimated queue time. |

Use counters for outcomes, gauges for current state, and histograms for latency. Keep request IDs in logs and limit metric dimensions to bounded values such as tier, outcome, and configured worker identity.

## 10. Testing & Benchmarking

### 10.1 Simulated Worker Pool
Run configurable `mock_worker` instances behind the same mTLS and SSE interface used by the router. A simulated monitor publishes their status through the local JSON file. Control resource pressure, queue delay, first-token delay, and token rate independently. Use repeatable workloads and seeded sampling to reproduce routing decisions and failure scenarios.

### 10.2 Automated Coverage
| Area | Checks |
| :--- | :--- |
| API and transport | Exercise all priority tiers, missing or invalid headers, body-only priority, malformed JSON, omitted `stream`, and `stream: false`. Verify optional authentication and tier enforcement, mTLS rejection of untrusted peers, request IDs, and SSE termination. |
| Selection and admission | Verify score ordering, headroom filtering, distinct sampling when fewer than $K$ workers qualify, and exclusion of unhealthy or draining workers. Vary raw request counts alone and confirm decisions remain unchanged. Test both shedding thresholds, urgent queue ordering, overflow, and expiry. |
| Snapshot and circuit recovery | Exercise startup without a file, atomic replacement under load, malformed updates, TTL expiry, configured fallback, circuit cooldown, and recovery. Verify readers see only complete snapshots. |
| Streaming and shutdown | Inject connection failures, ambiguous dispatch, delayed first data, and mid-stream disconnects. Verify retry limits, status codes, and absence of replay. Check slow-client isolation, cancellation while queued or streaming, and drain deadline enforcement. |

### 10.3 Load Benchmarks
- **Routing cost.** Vary pool size and concurrency while refreshing snapshots. Report p50, p95, and p99 decision latency against the Section 2.2 target of **p99 below 1 ms**.
- **Anti-herding.** Hold a snapshot fixed across a burst with several eligible workers and one clear score leader. Compare per-worker dispatch shares and peak concentration against always choosing the lowest score. Repeat across refresh intervals and sample sizes.
- **Priority under saturation.** Replay the same mix of short and long generations at light, moderate, and heavy load. Report per-tier queue wait, TTFT, and end-to-end percentiles alongside offered load, completion rate, and rejection rate so shedding cannot mask latency regressions.
- **Streaming concurrency.** Sustain hundreds of streams with a mix of fast and slow readers. Track memory, throughput, and cancellation latency, then verify queues and active streams return to baseline after the burst.

## 11. Phased Implementation Plan

### Phase 1 — End-to-End Streaming
Build the single-model proxy, required header and body validation, client TLS, pooled worker mTLS, mock workers, and periodic snapshot ingestion. Route to a healthy worker and propagate cancellation.

**Exit criteria.** A valid request streams through `[DONE]`, invalid requests fail before dispatch, and a disconnected client releases upstream work. Snapshot replacement changes routing without restarting the router.

### Phase 2 — Priority & Load Distribution
Add resource and queue scoring, tier-specific eligibility, Power-of-$K$ selection, priority shedding, and bounded urgent queuing. Instrument routing decisions and queue waits for the saturation tests.

**Exit criteria.** Controlled bursts demonstrate lower dispatch concentration than lowest-score selection when alternatives are available. Saturation tests verify both shedding thresholds, urgent ordering, and queue bounds.

### Phase 3 — Resilience & Performance Validation
Add bounded retries, circuit recovery, graceful shutdown, and the remaining telemetry. Run the fault scenarios and mixed-priority benchmarks from Section 10.

**Exit criteria.** Failure tests demonstrate bounded recovery and no replay after streaming begins. Record benchmark conditions and results, verify the routing latency target and concurrent streaming behavior, and document any remaining gaps.

## 12. Key Decisions

| Area | Decision |
| :--- | :--- |
| API | One logical model behind `POST /v1/chat/completions`. Buffer JSON requests and stream successful responses via SSE only. Require `X-Priority` in the header. |
| Worker state | Read monitor-published snapshots periodically from one local JSON file and atomically replace immutable state. |
| Placement | Use GPU utilization, KV-cache or VRAM pressure, and estimated queue time. Exclude raw `in_flight` counts. Filter by headroom before sampling with $K=2$ for `normal` and `low`, and $K=3$–$4$ for `critical` and `high`. |
| Saturation | Shed `low` at moderate saturation and `normal` at heavy saturation with `429`. Use bounded priority waiting or best-effort dispatch for urgent tiers. |
| Transport | Use TLS at ingress and pooled mTLS to workers. Client authentication and tier entitlement checks are optional in the prototype. |
| Worker backend | Use only `mock_worker` for development, automated tests, benchmarks, and acceptance across all three prototype phases. |

## 13. Future Plans
- **Real Inference Server Validation**
  - Run the same HTTP/SSE contract tests against a real inference server such as vLLM, SGLang, or llama.cpp. Verify request compatibility, SSE framing, and whether client disconnects stop generation and release worker resources.
  - Compare TTFT and throughput under mixed-priority workloads with measured GPU utilization and KV-cache pressure.
- **Multi-Model Support:**
  - Model-aware routing: tracking which models are loaded per worker, model affinity/locality, and dynamic model loading/unloading awareness.
  - Per-model priority/SLA policies and isolated routing pools.
- **Multi-Router Architecture:**
  - Running multiple router instances behind an L4/L7 load balancer for high availability and horizontal scaling.
  - Distributed worker state synchronization across routers (shared state store, gossip, or hybrid local-tracking + centralized telemetry) to prevent stale routing and thundering-herd effects.
- **Advanced LLM-Specific Routing:**
  - Prefix-cache / KV-cache-aware routing for shared system prompts.
  - Disaggregated prefill/decode worker pool routing.
