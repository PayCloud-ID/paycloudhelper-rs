# Changelog

All notable changes to `paycloudhelper-rs` are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the project uses a
**single workspace-shared version for every crate**, tracking the release tags.

The `### Retracted` heading is the Rust analog of `paycloudhelper`'s Go `retract`
directive — bad releases are yanked from the registry (once one exists) and
recorded here with the reason.

> **Version/tag reconciliation (2026-08-11).** Releases `v1.0.0`–`v1.0.2` were
> tagged while `workspace.package.version` stayed at `0.1.0`, and every change
> sat under `[Unreleased]`. A consumer pinning `v1.0.2` therefore got crates
> self-reporting `0.1.0`, with no record of what separated one tag from the
> next. The sections below reconstruct the three releases from their tagged
> commits; design [02 §4.1]'s "shared pre-1.0 version" is superseded, because
> the tags are load-bearing (services pin them) and retagging would break them.

## [Unreleased]

### Added
- `pc-amqp::AmqpClient::publish_to` (arbitrary routing key + caller properties)
  and `AmqpClient::reply` (answer a delivery on its own `reply_to` queue,
  inheriting the requester's correlation ID). The queue-bound publishers could
  only ever target the client's own queue, so a service *answering* AMQP
  requests had no path through the helper and had to drop to raw `lapin`.
- `pc-redis::RedisPool::ttl` + `KeyTtl` — read a key's remaining lifetime via
  `PTTL`, distinguishing missing (`-2`) from never-expires (`-1`). Needed by any
  caller layering an in-process cache over Redis: without it the shared TTL has
  to be recomputed from the value, which restarts the clock and extends the
  entry beyond what the writer intended. No Go counterpart.
- `pc-grpc::GrpcClientFactory::connect_lazy` and `resolve_target` — build the
  same round-robin pool as `connect` without the prewarm probe, for services
  that must boot degraded rather than refuse to start. Consumers were
  reimplementing endpoint construction to get this.
- Go-captured vectors for the three SNAP-BI algorithms that previously had
  roundtrip tests only: RSA-PKCS1v15-SHA256 (byte-exact), AES-256-GCM (decrypt
  direction — the random nonce makes an encrypt vector impossible), and JWT
  RS256 including an algorithm-confusion rejection case. Captured by calling
  the qoinhub Go helpers directly; provenance and the regeneration procedure
  are documented in `pc-snapbi/tests/go_algorithm_vectors.rs`. The capture
  program stays in the Go repo — a Go module here would fall outside
  `cargo-deny`/`cargo-audit`, go uncompiled by a Rust-only CI, and couple this
  library to one consumer's checkout.

### Fixed
- `pc-grpc::dial_target` no longer trips `clippy::needless_return`, which made
  `cargo clippy -D warnings` — and therefore CI — fail at `v1.0.2`. The lint
  aborted the `pc-grpc` crate, so no crate downstream of it was linted at all.
- `README.md` told consumers to pin `tag = "v0.1.0"`, which has never existed;
  it now names the current release tag.
- Every crate reports the workspace version `1.0.3` instead of `0.1.0` (see the
  reconciliation note above).

### Known divergences
- `pc-snapbi::encrypt_aes`/`decrypt_aes` apply `SHA256(key)` to any key that is
  not exactly 32 bytes. Go's `EncryptAES` only derives that way for the *env
  default* path (`secret == ""`, via `getAESKey`); given an explicit non-empty
  secret it passes the raw bytes to `aes.NewCipher`, which accepts 16/24/32 and
  errors otherwise. So for a 16- or 24-byte secret **both sides succeed and
  produce mutually unreadable ciphertext**, and for other lengths Go errors
  where Rust succeeds. Pinned by
  `pc-snapbi/tests/go_algorithm_vectors.rs::rust_cannot_read_go_ciphertext_written_with_a_non_32_byte_key`
  against captured Go ciphertext. Reachable via
  `helpers.DecryptAES(dmDynamicPrivKey, secretKey)` in
  `services/BiAccessTokenB2b.go`, where the secret is merchant-supplied.
  **Not fixed here:** aligning it changes behaviour for a consumer already
  pinned to `v1.0.2`, so the call is the helper owner's.

## [1.10.0] - 2026-12-16

Tag [`v1.10.0`] · commit `67b9294` — "chore(release): v1.10.0 — drop the pc-db MySQL pool (PA-981), patched lockfile".

### Removed
- `pc-db::PoolConfig::mysql_pool_options` and `PoolConfig::connect_mysql`, and the
  `sqlx` `mysql` feature (PA-981). Every environment runs PostgreSQL and MariaDB
  was switched off on 2026-09-07, so a MySQL pool could only dial a dead host; a
  new Rust consumer can no longer pick it by mistake. No service used it
  (semarinterfacers-manager and qoinhubinterfacers-manager use only Redis and
  RabbitMQ). `Cargo.lock` drops `sqlx-mysql` and its `sha1` dependency. This only
  removes Rust API and changes nothing on the wire, so it is a minor release, as
  1.8.0 was. A consumer calling the removed functions fails to compile when it
  moves to this tag; the Go `phdb` counterpart is unaffected.

### Security
- Lockfile-only updates so `cargo deny check` and `cargo audit` pass again (both
  failed on `main` at `v1.9.0`): `serde_json` 1.0.157 (RUSTSEC-2026-0649,
  RUSTSEC-2026-0650, RUSTSEC-2026-0659), and patched releases replacing yanked
  `ecdsa` 0.17.1, `pin-project-lite` 0.2.19 and `serde`/`serde_core`/`serde_derive`
  1.0.230. No manifest change.

### Changed (docs)
- `README.md` pin examples name `v1.10.0`.

## [1.9.0] - 2026-12-13

Tag [`v1.9.0`] · commit `b491c19` — "Merge pull request #9 from PayCloud-ID/feat/pa839-pc-audit-start-time-token-id".

### Added
- `pc-audit::TransactionTrace` gains `start_time` (`startTime`, span start, RFC3339) and
  `token_id` (`tokenId`, the merchant JWT `jti`, never the token), both omitted when
  empty and `#[serde(default)]` on decode (PA-839). New `TransactionTrace::finish_span(end, elapsed)`
  stamps `event_time` = `end`, `start_time` = `end - elapsed` and, for non-milestones,
  `duration_ms` = elapsed rounded up to whole ms with a 1 ms floor, so a measured sub-ms
  hop (a cached vendor token) is no longer dropped by the zero-skip. `end` comes from the
  caller, so the offset is the caller's. Call it only on hops that measure a duration.

### Known issues (fixed after this tag)
- The tag was cut without the version bump: every crate at `v1.9.0` still reports
  `1.8.0`, and this entry was still under `[Unreleased]`. Fixed in 1.10.0, which
  bumps the version and records this section.

## [1.8.0] - 2026-12-02

### Changed
- `pc-snapbi` moves to `rsa` 0.10.0 and `jsonwebtoken` 12.0.0 (PA-711).
  `jsonwebtoken` 12.0.0 is the first release on `rsa` 0.10, so the two move
  together and `rsa` 0.9 is no longer in the graph. **Wire output is unchanged:**
  golden vectors captured from the previous code (`rsa` 0.9.10, `jsonwebtoken` 11)
  in `pc-snapbi/tests/rsa_jwt_upgrade_compat.rs` prove identical `rsa_sign` bytes
  (PKCS#1 v1.5 is deterministic), verification of the old signature and of a
  pre-upgrade RS256 JWT, and tamper rejection; the Go algorithm vectors pass.
- **Rust API note:** `pc-snapbi` key helpers (`private_key_from_pem`,
  `public_key_from_pem`) now return the `rsa` 0.10 types (`PrivateKey`,
  `PublicKey`; `RsaPrivateKey`/`RsaPublicKey` are deprecated aliases of the same
  types). A consumer that passes them into its own `rsa` 0.9 code must move to
  `rsa` 0.10 with this tag. No wire-visible change, hence a minor release.

### Security
- RUSTSEC-2023-0071 (`rsa` Marvin) resolved by `rsa` 0.10.0; the exception is
  removed from `deny.toml` and `.cargo/audit.toml`. `crypto-bigint` moves to 0.7,
  which also clears RUSTSEC-2026-0385 and RUSTSEC-2026-0387.
- Lockfile-only updates to patched releases: `quinn-proto` 0.11.19, `quinn-udp`
  0.5.16, `rustls` 0.23.46, `rustls-webpki` 0.103.17, `webpki-roots` and
  `webpki-root-certs` 1.0.12, `url` 2.5.9, `curve25519-dalek` 5.1.0
  (RUSTSEC-2026-0620), `tokio` 1.54.1 (RUSTSEC-2026-0386, unsound) and
  `async-executor` 1.14.1 (1.14.0 was yanked). `cargo audit` reports no
  findings and `cargo deny check` passes.

### Changed (docs)
- `README.md` pin examples name `v1.8.0` (they still named `v1.0.2`).

## [1.7.1] - 2026-11-20

### Fixed
- `pc-grpc` test `pooled_channel_never_fails_a_probe_against_a_short_connection_timeout`
  (and the other pooled tests in `testkit.rs`) flaked about 3 in 40 runs under
  machine load, always as `Cancelled: Timeout expired` at the 500 ms probe
  deadline. A pooled probe that finds its connection closed waits for its own
  re-dial (connect, HTTP/2 handshake, RPC), and under CPU contention that
  occasionally exceeded 500 ms. A real reconnect gap would show as
  `Canceled: connection closed`, so this was test slowness, not a library bug.
  Pooled probes now use a 2 s deadline; the ignored stock characterization keeps
  its 500 ms deadline. Test-only change, no library behaviour changes.

## [1.7.0] - 2026-11-05

### Added
- `pc-grpc::PooledChannel`, `GrpcClientFactory::connect_pooled` and
  `connect_pooled_lazy` (PA-513, child of PA-498; additive API). The `Channel`
  every `connect*` method returns is a tower p2c balancer over tonic
  `Reconnect` services, and a service re-dials only while a request polls it.
  When another service is ready, p2c serves the request from it and the re-dial
  is left unpolled: TCP completes, the HTTP/2 preface is never written, a server
  with a short `ConnectionTimeout` (transaction-module 10 s; grpc-go default
  120 s) closes the orphan, and the next probe that lands on it is dropped
  unsent with `hyper::Error(Canceled, "connection closed")`. In production
  that failed 36.4% of qoinhub's transaction probes. `PooledChannel` owns one
  single-service `Channel` per address slot (`pool` per resolved address, or
  `pool` on the plain host name without discovery), picked round-robin. A
  request that finds its connection dead waits for its own re-dial, so the
  failure no longer depends on the server's timer. A transport failure sidelines
  that address (all its slots) for 5 s, so a pod that went away costs one
  failed call; a fully penalised pool still serves rather than refusing.
  Discovery reuses the existing refresher; a driver task drains its change
  queue continuously, so pods are added and removed without traffic.
  `PooledChannel` implements `tower::Service<http::Request<tonic::body::Body>>`,
  so every tonic-generated client accepts it; migrating is a type swap.
  Same env gating, prewarm and no-boot-failure contracts, and `GRPC_*` options
  as `connect` / `connect_lazy`. `tower` moves from a dev-dependency to a
  dependency of `pc-grpc`. No Go counterpart (grpc-go's balancer does not have
  this starvation).

### Known divergences
- `connect`, `connect_lazy`, `connect_discovered` and `connect_discovered_lazy`
  are unchanged and keep the PA-498 starvation. Changing their return type
  would break every consumer pinned to `v1.6.0`; consumers migrate to
  `connect_pooled*` instead. `#[ignore]`d test
  `stock_discovery_channel_fails_probes_against_a_short_connection_timeout`
  characterises it (7, 24 and 27 of 30 probes failed in three local runs).
- `PooledChannel` balances round-robin over healthy slots, not by p2c load.
  Fine for the low-rate unary calls of its first consumer (qoinhub); revisit if
  a high-rate consumer adopts it.

## [1.6.0] - 2026-10-23

### Added
- `pc-grpc` DNS discovery for headless Services (PA-444 W2; additive API). `GrpcClientFactory::connect_discovered`
  / `connect_discovered_lazy` resolve the target host to its A records (IPv4
  preferred), keep `pool` balanced connections per address and re-resolve on an
  interval, inserting new pods and removing gone ones. An empty or failed lookup
  changes nothing, removals never empty the balancer, the refresher never waits
  on the balancer's change queue, and its task ends with the `Channel`. Under
  TLS the Service name stays the SNI domain, and the HTTP/2 `:authority` stays
  the Service host:port. `connect` and `connect_lazy` switch to it when
  `GRPC_DNS_REFRESH_SEC` is a positive number of seconds; unset or `0` is
  exactly the previous behaviour. `GrpcClientFactory::with_dns_refresh` and
  `discovery_refresh` read/override the interval (the explicit `refresh`
  argument of `connect_discovered*` always wins). The lazy variant starts with
  the plain host-name pool and swaps to resolved addresses after the first
  successful lookup (retried at 1s, 2s, 4s... up to the interval), so a call
  can never wait on an empty balancer. Before, every subchannel resolved the
  headless name once at connect time and stayed on that pod, so a pod added
  later (a scale-up) received no traffic from an already-running caller. No
  existing public item changed: the interval lives on the factory, not on
  `GrpcConfig`, so downstream `GrpcConfig { .. }` literals keep compiling.

## [1.5.1] - 2026-10-12

### Fixed
- `pc-resilience::Singleflight` no longer serves a stored result after its owner
  is cancelled (PA-356). A flight whose owning future was dropped, for example by
  a request budget timeout, was left in the map holding whatever the shared work
  had produced, and every later call for that key was served it until the process
  restarted. That was a failed result, or a stale token in qoinhub's case. A
  flight is now removed by whichever caller finishes it, and by the last waiter
  to leave on cancellation or panic, so a later call re-runs the work. The
  trigger was qoinhub's token fetch exceeding its budget timeout (staging
  incident 2026-10-11). No public API changed.

## [1.0.2] - 2026-08-04

Tag [`v1.0.2`] · commit `5f2e0d7` — "feat: rework on log compatible with golang
helpers". The release the qoinhub pilot pins.

### Fixed
- `pc-log` now emits the golog-compatible plain-text transport (`[LEVL]
  YYYY-MM-DD HH:MM:SS.mmm message`) in the process local timezone, honors
  `APP_DEBUG_LOG`, preserves the per-template sampler/suppression suffix, and
  shares one formatted message with `pc-sentry` forwarding.
- The sampler accepts the legacy `APP_ENV=developement` spelling used by the Go
  helper.
- `pc-audit` mirrors the v1.11.1 audit echo policy: per-event payload echoes are
  DEBUG and successful publish acknowledgements are a one-minute INFO heartbeat
  carrying the shared suppressed-count suffix.

### Known issues (fixed after this tag)
- `cargo clippy --workspace --all-targets --all-features -- -D warnings` fails
  on `pc-grpc::dial_target`, so CI is red at the exact commit consumers pin.
- Every crate reports version `0.1.0`.

## [1.0.1] - 2026-07-31

Tag [`v1.0.1`] · commit `7dfd64c` — "fix: adjust not to force helper to
headless".

### Fixed
- `pc-grpc::dial_target` dials the configured `host:port` verbatim instead of
  appending a service-name suffix. Pointing at a headless service, a ClusterIP
  or an external host is now purely a deployment decision.

## [1.0.0] - 2026-07-30

Tag [`v1.0.0`] · commit `48c31a8` — "feat: init helper rust". The initial
18-crate + umbrella release, PC-0 through PC-8.

### Added
- PC-0: Cargo workspace scaffold — `rust-toolchain.toml`, `deny.toml`, CI
  (`fmt` · `clippy -D warnings` · `test` · `cargo-deny` · `cargo-audit`), and
  the 18-crate + umbrella layout.
- PC-1: `pc-core` (byte-exact `json_minify` twin of Go `json.Compact`, `AppEnv`,
  process-global app identity, `AppError` triple-return, log-prefix builder),
  `pc-config`, `pc-validate`, `pc-json`.
- PC-2: `pc-log` sampling, rate-limited logging, request contexts and
  `pc-resilience` circuit breaker, singleflight, and keyed rate limiter.
- PC-3: OpenTelemetry tracing/metrics and AMQP propagation, Sentry forwarding,
  Redis pooling/locks/TTL guards, and bounded SQLx pool configuration.
- PC-4: reconnect-on-demand `pc-amqp` client with durable queues, confirms,
  TTLs, manual-ack consumers and correlated request/reply; `pc-audit` V1/V2/TRX
  payloads, bounded workers, monotonic IDs, and circuit breaker.
- PC-5: SNAP-BI HMAC-SHA512, RSA-PKCS1v15-SHA256, PEM, AES-256-GCM, and
  RS256-JWT helpers.
- PC-6: hardened Axum router/response envelope and tonic client-pool factory.
- PC-7: Axum CSRF, revocation, and idempotency middleware; aggregated resource
  health; transport-neutral S3MinIO SDK with HTTP and generic tonic adapters.
- PC-8: feature-gated `paycloudhelper` umbrella and explicit idempotent
  bootstrap.
- Go-oracle fixtures for byte-exact JSON compaction, SNAP-BI symmetric
  signatures, and transaction-audit serialization.

### Fixed
- Updated `pc-trace` for the OpenTelemetry 0.27 metrics and propagation APIs so
  `--all-features` builds successfully.
- Raised the MSRV from Rust 1.83 to 1.88 and pinned `time` to a patched release;
  Rust 1.83 can only resolve the vulnerable pre-0.3.47 line.

### Security
- Documented three temporary, no-fixed-release RustSec exceptions in
  `SECURITY.md`; `cargo-deny` and `cargo-audit` continue to reject every other
  advisory.

[02 §4.1]: https://github.com/PayCloud-ID/paycloud-docs
[`v1.0.0`]: https://github.com/PayCloud-ID/paycloudhelper-rs/tree/v1.0.0
[`v1.0.1`]: https://github.com/PayCloud-ID/paycloudhelper-rs/tree/v1.0.1
[`v1.0.2`]: https://github.com/PayCloud-ID/paycloudhelper-rs/tree/v1.0.2
[`v1.9.0`]: https://github.com/PayCloud-ID/paycloudhelper-rs/tree/v1.9.0
[`v1.10.0`]: https://github.com/PayCloud-ID/paycloudhelper-rs/tree/v1.10.0
