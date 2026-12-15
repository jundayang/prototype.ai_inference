# LLM inference router prototype

A Rust HTTPS gateway for one logical model, backed by mTLS mock workers and an atomically published monitor snapshot. It accepts buffered OpenAI-style chat requests and streams SSE responses. See [the design](doc/DESIGN.md), [experiment record](EXPERIMENT.md), and [benchmark report](doc/BENCHMARKS.md).

## Run locally

Prerequisites: current stable Rust, OpenSSL or LibreSSL, and Python 3 for the source scan. Run commands from the repository root.

```sh
cargo build --locked --workspace
./scripts/dev-certs.sh
```

The certificate generator creates a dedicated CA, server certificate for `localhost`/`127.0.0.1`, and router client identity in ignored `.dev-certs/`. Files are private to the current user and valid for seven days. It refuses to overwrite an existing CA. Regenerate in a new directory and update the configuration paths when certificates expire. Never commit the generated directory.

Start these in separate terminals:

```sh
cargo run --bin mock_worker -- 127.0.0.1:9443
cargo run --bin monitor -- config/pool.json run/snapshot.json
RUST_LOG=info cargo run --bin router -- config/router.json
```

```sh
curl --cacert .dev-certs/ca.pem -N https://localhost:8443/v1/chat/completions \
  -H 'Content-Type: application/json' -H 'X-Priority: normal' \
  -d '{"model":"mock-model","messages":[{"role":"user","content":"hello"}],"stream":true}'
curl --cacert .dev-certs/ca.pem https://localhost:8443/metrics
```

Missing/invalid priority, malformed bodies, an incorrect model, invalid sampling limits, and `stream:false` fail before worker dispatch. Omitted `stream` becomes `true`. Unknown JSON fields are forwarded. Valid UUID request IDs are propagated; absent or malformed IDs are replaced with a generated UUID. Request bodies above the configured limit return 413; slow body reads return 408. Other error statuses follow DESIGN.md §4.4. Streams ending without `[DONE]` are incomplete, even if HTTP status was 200.

The default model is `mock-model`. `mock_worker` accepts an optional JSON configuration path as its second argument. For example:

```json
{"first_token_ms":20,"token_ms":5,"tokens":40,"queue_ms":10,"gpu":0.2,"kv":0.3,"fail_after":null,"reject":false}
```

`fail_after:0` closes before a data event; a positive value interrupts after that many tokens; `reject:true` returns 503. `/status` on the worker also requires mTLS and reports active/accepted work and simulated pressure. Mock generation is constant text; it does not run a model. The monitor rereads `config/pool.json` every 100 ms, replaces the timestamp, and atomically renames the output. Its configured signals are independent of generation timing and are not read from real hardware. Add more workers by starting additional ports and adding unique worker IDs/endpoints to the pool file.

## Configuration and policy

`config/router.json` uses defaults for omitted fields and rejects unknown keys. Keep credential-bearing overrides in ignored `run/`, not tracked example configuration.

| Setting | Default | Meaning |
| --- | --- | --- |
| `listen`, `model` | `127.0.0.1:8443`, `mock-model` | Edge address and single supported model |
| `snapshot_path`, `poll_ms`, `stale_ms` | `run/snapshot.json`, 100, 3000 | Monitor input, poll interval and TTL |
| `max_body_bytes`, `ingress_ms` | 1048576, 5000 | Per-request buffered body and read timeout |
| `max_active`, `max_queue`, `queue_ms` | 512, 128, 1000 | Global dispatch bound and urgent queue limits |
| `tier_active` | `[128,256,384,512]` | Independent low/normal/high/critical stream bounds |
| `tier_rps` | `[0,0,0,0]` | Optional fixed one-second admission limits; zero disables |
| `first_chunk_ms`, `max_retries` | 5000, 1 | One deadline for all first-data attempts; retry count |
| `circuit_failures`, `circuit_cooldown_ms` | 3, 1000 | Failure threshold and monotonic recovery cooldown |
| `drain_ms`, `shutdown_flush_ms` | 5000, 100 | Generation drain followed by bounded response/telemetry flush |
| `stale_fallback`, `seed` | false, 42 | Optional uniform stale routing; deterministic selection seed |
| `bearer_token`, `max_priority` | null, `critical` | Optional single client identity and its highest allowed tier |
| `cert`, `key`, `ca`, `client_identity` | `.dev-certs/server.pem`, `.dev-certs/server.key`, `.dev-certs/ca.pem`, `.dev-certs/router-identity.pem` | TLS files |

Only the router reads `bearer_token`; it is never forwarded. With authentication disabled, caller priority is trusted, as allowed by the prototype design. The metrics endpoint is unauthenticated and intended for the default loopback/private deployment. TLS 1.3 is required at the edge and workers. Workers trust the dedicated development CA; production SAN/SPIFFE authorization and certificate rotation are future work.

Scores are precomputed: `0.3*GPU + 0.4*max(KV,VRAM) + 0.3*min(queue_ms/1000,1)`. Pool pressure is the mean of healthy available workers' maximum resource/queue pressure. Low sheds at 0.7 and normal at 0.9. Per-worker headroom uses the same thresholds; urgent tiers require pressure below 1.0. Distinct uniform sampling uses K=2/2/3/4 with randomized ties. Optional top-M restriction is omitted. Worker request counts do not affect these decisions; router concurrency limits protect bounded memory separately.

Critical waiters precede high waiters, FIFO within each tier. Cancellation drops queue tickets and upstream bodies. Snapshot notifications wake waiting tasks; a 5 ms fallback handles permit releases. Stale fallback, when explicitly enabled, uniformly selects last-known healthy workers without trusting stale scores. Open circuits remain excluded. Snapshot parsing failures retain the original timestamp and state. A maximum of 4096 distinct worker identities may be observed during one process lifetime so removed/re-added workers cannot bypass circuit isolation; restart to deliberately reset that identity registry.

Only connection-class errors before acceptance can retry. Worker errors, accepted timeouts, ambiguous response loss, and incomplete streams do not replay. SSE inspection buffers at most 64 KiB per event and before first data. SIGINT/SIGTERM stops admission, drains accepted work, cancels remaining work at `drain_ms`, then permits up to `shutdown_flush_ms` for pending 503 responses and connection teardown.

## Verification and evidence

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
python3 scripts/check-secrets.py
BENCHMARK_OUT=/tmp/inference-benchmarks.json cargo test --release --locked --test benchmarks -- --ignored --nocapture
```

Tests generate temporary certificates automatically. Normal tests exclude the explicitly opt-in benchmark. CI runs formatting, Clippy, tests and the tracked-file credential scan. JSON completion logs include request ID, validated tier, worker, score, snapshot age, attempts, queue/first-data/TTFT/end-to-end timing and outcome. `/metrics` exposes bounded tier/outcome counters and histograms, queue/active gauges, snapshot failures/age, worker resources and circuit state. TTFT uses the first nonempty content delta, distinct from metadata-only first SSE data.

This is a single-router mock experiment, not production model validation. No real GPU behavior, long-running soak, certificate rotation, multi-tenant authorization, distributed coordination, or per-worker token reservations are claimed. The sampled RSS benchmark includes router, clients and mock workers in one process. See the benchmark report for all workload assumptions and measured limits.
