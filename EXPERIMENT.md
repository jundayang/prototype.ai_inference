# Implementation experiment

Starting commit: `0064e32c9cbe690b577bfcda400cf4d2a5277c20`.

## Assumptions and milestones

- The five PR stages subdivide DESIGN.md §11's three conceptual phases.
- A single Rust workspace package exposes library components and separate binaries.
- The simulated monitor rereads a configurable scenario file each tick; resource pressure is independent of mock generation timing. It uses atomic rename, not real GPU telemetry.
- Development mTLS trusts a dedicated CA whose only client issuance is the router certificate. Production SAN policy and certificate rotation are out of scope.
- Foundation: configuration validation, snapshot schema, atomic publisher, mTLS mock SSE worker, cancellation guard, and local certificate generator implemented.

## Verification

Certificate generator executed; `openssl verify -CAfile .dev-certs/ca.pem .dev-certs/server.pem .dev-certs/router.pem`: both OK. Local key material is ignored.

## Failed approaches and corrections

Initial compile required an explicit SocketAddr type for axum-server 0.8. Certificate generation also exposed LibreSSL writing its default serial file at the working directory; the generator now supplies a serial path explicitly.

## Measurements

No benchmarks run yet.

## Remaining gaps

Proxy, scheduler, resilience and final telemetry/validation follow in subsequent stages.

## Pull requests

Pending publication.

Foundation verification: `cargo fmt --all` and `cargo test --workspace` passed (3 tests). Compiler reports rustls API deprecations and dependencies reserved for later stages; these are not test failures.

## Proxy milestone

- TLS ingress, pooled mTLS egress, required priority/content-type/model/messages validation, optional bearer authentication and tier authorization, bounded bodies/active streams, first-chunk gating and direct streaming implemented.
- Atomic snapshot reader retains last valid data on malformed/missing updates and rejects timestamp rollback.
- `cargo fmt --all` and `cargo test --workspace`: 7 tests passed, including real mTLS, unauthenticated rejection, cancellation, complete SSE and 504 before first chunk.
- Test harness initially hung because Tokio rejected a blocking std listener inside the spawned server. Corrected to nonblocking and added a startup timeout. No product behavior was changed for this harness correction.
- Known interim limitation: first-chunk gating currently recognizes nonempty transport bytes; SSE event-aware validation and telemetry follow in resilience/validation.
- PR 1: https://github.com/jundayang/prototype.ai_inference/pull/1 (draft, main ← exp/01-foundation verified).

## Scheduler milestone

- Scores precomputed at snapshot publication: GPU 0.3, max(KV, VRAM) 0.4, normalized estimated queue time 0.3. Queue normalization caps at 1000 ms. These are explicit prototype constants.
- Resource-only pool admission and per-worker headroom at 0.7 / 0.9 / 1.0; seeded distinct sampling K=2/2/3/4 with randomized ties. No raw count influences worker scoring or saturation.
- Urgent queue uses critical-first, FIFO-within-tier tickets, bounded depth/wait, and Drop removal on cancellation. Snapshot notifications wake waiters; a 5 ms fallback covers permit releases and missed notification races.
- `cargo fmt --all`; `cargo test --workspace`: 11 tests passed, including deterministic distribution, threshold/health filtering, count independence, queue overflow/order, expiry and cancellation.
- PR 2: https://github.com/jundayang/prototype.ai_inference/pull/2 (draft, exp/01-foundation ← exp/02-proxy verified).

Corrective change to PR 2 on the scheduler branch: bound simultaneous body buffering with an ingress semaphore sized to active + queued capacity. Previously each body had a size bound but the number of handlers buffering bodies was unbounded. The permit is acquired before reading and released after dispatch/rejection; active streams retain their separate permit.
