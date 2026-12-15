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
