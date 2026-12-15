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

Benchmarks were deferred until the final validation stage; see the final measured evidence below.

## Remaining gaps

At the foundation milestone these stages remained outstanding. All five stages are now implemented; final validation limits are listed below.

## Pull requests

- PR 1: https://github.com/jundayang/prototype.ai_inference/pull/1
- PR 2: https://github.com/jundayang/prototype.ai_inference/pull/2
- PR 3: https://github.com/jundayang/prototype.ai_inference/pull/3
- PR 4: https://github.com/jundayang/prototype.ai_inference/pull/4
- PR 5: https://github.com/jundayang/prototype.ai_inference/pull/5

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

## Resilience milestone

- One shared first-data deadline spans dispatch and retries. Only reqwest connection-class errors are replayed; accepted/ambiguous errors, worker error statuses and post-data failures are not replayed. Previously attempted workers are excluded against the latest snapshot.
- Per-worker atomic circuits persist across ordinary snapshot refreshes, allow one cooldown trial, and exclude client cancellation from failure accounting. Concurrent successful normal requests cannot clear a circuit opened by another failure.
- Stale state defaults to 503; optional fallback uniformly samples last-known healthy workers without trusting stale resource values. This is equivalent to uniform P2C with equal fallback scores.
- Bounded SSE event inspection handles split frames, metadata, content and DONE. HTTP 200 waits for a complete data event. Premature close yields an incomplete stream without synthetic DONE.
- Shutdown tokens stop new/queued admission and cancel pending dispatch/streams at the drain deadline. The executable handles Ctrl-C; Unix termination signal coverage follows final validation.
- `cargo fmt --all`; `cargo test --workspace`: 17 tests passed, including retry/no-replay, accepted timeout, stale fallback, retained circuits, trial recovery and shutdown cancellation.
- PR 3: https://github.com/jundayang/prototype.ai_inference/pull/3 (draft, exp/02-proxy ← exp/03-scheduler verified).

## Validation milestone (in progress)

- Added one RAII completion record per inference request, bounded tier/outcome metrics, routing/queue/TTFT/first-data/end-to-end histograms, worker gauges and a Prometheus text endpoint. Queue observations include cancellation and expiry. Default executable logging is structured JSON at info level.
- Added real HTTPS-edge tests for contract validation, metrics, queued/pre-first-data/mid-stream disconnects, and untrusted client certificates. TLS servers now require TLS 1.3. Rustls uses an explicit ring provider; its lack-of-post-quantum deprecation is narrowly acknowledged in source.
- SIGTERM now initiates drain, as does Ctrl-C.
- `cargo test --workspace`: 22 passed, one opt-in benchmark ignored. `cargo clippy --workspace --all-targets -- -D warnings`: passed. Formatting passed.
- Initial benchmark fixture used independent CAs for short/long workers, so long-worker mTLS errors polluted saturation measurements. Discarded that run; corrected the fixture to share a CA, assert only 200/429 outcomes, and assert long-worker dispatch. No measurements from that faulty saturation run are used as final evidence.
- PR 4: https://github.com/jundayang/prototype.ai_inference/pull/4 (draft, exp/03-scheduler ← exp/04-resilience verified).

Corrective resilience commit on PR 5 (no published history rewritten): preserve circuit identities across worker removal/readdition with a bounded 4096-identity lifetime registry; use monotonic cooldown time and generation-aware trial success; validate configuration bounds; cancel at the drain deadline, then allow a configurable 100 ms default response/telemetry flush before forced connection closure. A real router process receives SIGTERM during accepted pre-data work, returns 503, exits successfully and releases the worker. Added no-replay coverage for accepted empty responses and actual critical/FIFO queue wakeup order. Snapshot identities are restricted to safe, bounded metric labels.

Final specification audit: added independent per-tier active limits (128/256/384/512) and optional fixed one-second rate windows (disabled by default), validated sampling/token-limit fields and duplicate priority headers, and added atomic snapshot replacement stress coverage. Queue depth is now atomic so unqueued admission does not lock the queue. Routing histograms include all decision exits and exclude time asleep in the queue. `cargo test --locked --workspace`: 29 passed, one opt-in benchmark ignored. `cargo clippy --locked --workspace --all-targets -- -D warnings`: passed.

## Final measured evidence

- Release benchmark passed: nine routing pool/concurrency combinations, worst observed p99 24.334 µs (< 1 ms target).
- 256 streams (64 slow readers) completed; peak sampled active workers 200; 241.68 streams/s; sampled process RSS 28064 → 45888 KiB; single cancellation observed in 2.658 ms. These are local combined-process measurements, not production estimates.
- Full per-tier completion/rejection counts and p50/p95/p99 admission, TTFT and end-to-end measurements are in `doc/benchmarks.json` and `doc/BENCHMARKS.md`. Raw data distinguishes simulated refresh indices from wall-clock measurements.
- Remaining specification/validation limits: prototype weights/thresholds are fixed; optional top-M filtering is omitted; development CA trust substitutes for production SAN identity policy; monitor pressure is scenario-driven; metadata-only TTFT framing has unit coverage, while network workloads emit content immediately; no long soak, real GPU, cross-host or production large-response benchmark is claimed. Circuit identity count is deliberately bounded to 4096 for one process lifetime. Fixed-window rate limiting is optional, not a multi-tenant quota system.

Final source checks before publication: `cargo fmt --all --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, and `cargo test --locked --workspace` passed (29 normal tests; benchmark explicitly run separately and passed). Tracked-file key/credential scan passed for 34 files. Feature-history scan passed for all implementation commits then present. All five local predecessor ancestry relationships verified; local main remains at the recorded starting commit. No private key/certificate files are tracked. CI workflow added for subsequent GitHub runs; local checks are the evidence reported here, not an assumed remote CI result.

## Final stack publication

All five PRs were created using GitHub CLI as drafts and verified OPEN with the required base/head branches and exact local head commits. Auto-merge is disabled. No merges, approvals, force-pushes, remote branch deletions, repository-setting changes or subagents were used. Remote and local main remain `0064e32c9cbe690b577bfcda400cf4d2a5277c20`. All implementation branches are published; none remain unpublished.

1. https://github.com/jundayang/prototype.ai_inference/pull/1 — `main` ← `exp/01-foundation`
2. https://github.com/jundayang/prototype.ai_inference/pull/2 — `exp/01-foundation` ← `exp/02-proxy`
3. https://github.com/jundayang/prototype.ai_inference/pull/3 — `exp/02-proxy` ← `exp/03-scheduler`
4. https://github.com/jundayang/prototype.ai_inference/pull/4 — `exp/03-scheduler` ← `exp/04-resilience`
5. https://github.com/jundayang/prototype.ai_inference/pull/5 — `exp/04-resilience` ← `exp/05-validation`

GitHub check observation at initial final-stack verification: PRs 1–4 had no check runs; PR 5's new Rust validation jobs were in progress. Local verification is complete; no remote CI success is inferred from that observation. This final documentation update records the published URLs and does not alter implementation behavior.
