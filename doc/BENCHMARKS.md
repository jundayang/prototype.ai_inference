# Local benchmark evidence

Measured on Darwin arm64, Apple M5, 24 GiB RAM, Rust 1.100.0, optimized release build with eight Tokio runtime threads. Implementation revision: `0095e48`; the benchmark harness is committed with this report. Raw measurements: [benchmarks.json](benchmarks.json).

Command: `cargo test --release --locked --test benchmarks -- --ignored --nocapture`. The measured-workload test passed. These are one-run local observations, not cross-machine guarantees.

## Routing decisions

Each measurement wraps actual `App::admit` with immediate permit release: immutable snapshot lookup, freshness/circuit checks, resource admission, seeded selection, semaphore acquisition and instrumentation. No network or queue sleep is included. A publisher replaces snapshots every 1 ms. Approximately 20,000 observations per row; 128-way rows contain 19,968. Concurrency is logical tasks on eight runtime threads.

| Workers | Concurrent tasks | p50 µs | p95 µs | p99 µs |
| --- | --- | --- | --- | --- |
| 4 | 1 | 0.167 | 0.209 | 0.250 |
| 4 | 16 | 1.458 | 12.959 | 23.708 |
| 4 | 128 | 1.500 | 12.000 | 22.875 |
| 32 | 1 | 0.459 | 0.500 | 0.583 |
| 32 | 16 | 2.250 | 14.208 | 24.334 |
| 32 | 128 | 2.125 | 11.875 | 21.416 |
| 256 | 1 | 1.834 | 1.959 | 2.083 |
| 256 | 16 | 3.958 | 11.834 | 20.458 |
| 256 | 128 | 3.959 | 11.500 | 22.208 |

Worst observed p99: **24.334 µs**, below the design target of 1,000 µs for all measured pool/concurrency combinations.

## Anti-herding

Eight eligible workers, one lower-score leader, seed 42 onward, 10,000 placements per case. The fixed-snapshot case keeps the leader unchanged throughout the burst. Other cases model one arrival/ms and rotate the leader at modeled refresh boundaries; these intervals are simulation indices, not wall-clock sleeps. The raw report contains every worker share and peak concentration for K=2/3/4 at 10/100/1000/10000 modeled ms.

| Policy | Fixed-snapshot peak share | Always-lowest-score reference |
| --- | --- | --- |
| normal | 24.69% | 100% |
| high | 36.99% | 100% |
| critical | 49.33% | 100% |

Small windows remain noisy: critical K=4 reached 100% concentration in at least one 10-request window. Random sampling reduces aggregate concentration; it does not guarantee even distribution in every small burst.

## Priority under saturation

Each scenario offers a simultaneous burst of 128 requests, 32 per tier, with max_active=64 and queue_ms=500. Two workers share one mTLS CA: short generations use five tokens at 2 ms/token, long generations use 40 tokens at 3 ms/token, both with 10 ms initial delay. Resource pressure is independently set to 0.2/0.75/0.95/1.0. In the hard-capacity scenario it is released to 0.2 after 30 ms. These are burst measurements, not an open-loop arrival-rate test.

All responses were asserted to be 200 or 429 and both worker types received work. Completed latency excludes rejections; rejection counts are shown explicitly so shedding is not mistaken for improved generation latency. Queue values include the admission decision and include rejected requests. TTFT comes from router completion telemetry; end-to-end time is observed at the client.

| Scenario | Tier | Offered | Complete | Rejected | Admission p99 ms | TTFT p99 ms | Completed E2E p99 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| light | low | 32 | 16 | 16 | 0.002 | 50.481 | 223.781 |
| light | normal | 32 | 16 | 16 | 0.006 | 51.129 | 225.568 |
| light | high | 32 | 32 | 0 | 90.142 | 102.130 | 262.192 |
| light | critical | 32 | 32 | 0 | 65.805 | 77.909 | 257.805 |
| moderate | low | 32 | 0 | 32 | 0.005 | — | — |
| moderate | normal | 32 | 21 | 11 | 0.004 | 34.160 | 214.973 |
| moderate | high | 32 | 32 | 0 | 49.564 | 68.046 | 252.551 |
| moderate | critical | 32 | 32 | 0 | 48.667 | 61.342 | 243.122 |
| heavy | low | 32 | 0 | 32 | 0.017 | — | — |
| heavy | normal | 32 | 0 | 32 | 0.017 | — | — |
| heavy | high | 32 | 32 | 0 | 0.001 | 31.837 | 214.028 |
| heavy | critical | 32 | 32 | 0 | 0.001 | 26.941 | 216.638 |
| hard_then_release | low | 32 | 0 | 32 | 0.007 | — | — |
| hard_then_release | normal | 32 | 0 | 32 | 0.014 | — | — |
| hard_then_release | high | 32 | 32 | 0 | 34.466 | 46.732 | 226.952 |
| hard_then_release | critical | 32 | 32 | 0 | 31.122 | 45.645 | 227.014 |

Light resource pressure still produces lower-tier rejection because the offered burst exceeds the router concurrency bound. Higher-tier queuing protects urgent traffic; no latency claim is made for requests that were rejected.

| Scenario | Burst completion time (s) | Completed requests/s |
| --- | --- | --- |
| light | 0.2803 | 342.51 |
| moderate | 0.2527 | 336.31 |
| heavy | 0.2218 | 288.60 |
| hard_then_release | 0.2275 | 281.31 |

## Concurrent streaming

256 HTTPS streams, including 64 readers pausing 15 ms after each received chunk; mTLS workers generate 40 tokens at 5 ms/token. All streams completed with DONE. Peak sampled worker activity: **200**. Total client completion time: **1.0592 s**, **241.68 streams/s**, 1,263,104 response bytes.

Sampled process RSS: 28,064 KiB baseline, 45,888 KiB peak. Sampling uses `ps` approximately every 10 ms and includes the router, clients, mock workers, TLS buffers and test harness in one process. It is not isolated router RSS, and transient peaks can be missed.

A separate single response-drop probe observed worker cleanup after **2.658 ms**, with 1 ms polling granularity. This is one cancellation observation, not a percentile. Active worker work and queued requests returned to zero; all global stream permits were restored.

## Scope and remaining gaps

These are short localhost mock workloads, not a long soak or real inference/GPU validation. Small generated responses do not exhaust every transport buffer; mixed reader speeds demonstrate isolation at this payload size, not arbitrary large-response backpressure behavior. Real GPU queue estimation, cross-host latency, fault-heavy performance distributions and production workload sizes remain unmeasured. The default prototype weights and thresholds were not optimized to these results. An initial saturation fixture with mismatched worker CAs was discarded and corrected before collecting this report.
