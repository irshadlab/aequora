# Part 49 supply-chain governance completion

Governing specification is [Part 49](../sys-arch/49-licensing-dependency-policy-supply-chain-security-crate-governance-sbom-reproducible-builds-third-party-risk-architecture.md).

Part 49 is implemented at the reusable repository boundary. The implementation keeps dependency
and release policy independent of Cargo scanners, advisory services, CI vendors, signing systems,
SBOM encoders, storage engines, transports, and operational providers.

## Executable contracts

- aequora-supply-chain owns versioned dependency classifications and risk tiers, license/source
  admission, owned expiring exceptions and risk acceptance, per-artifact SBOM binding, semantic
  dependency-update evidence, offline controlled-build evidence, reproducibility levels, and
  third-party service failure boundaries.
- The checked-in supply-chain RON files record reviewed Tier 2/3 dependencies, approved sources,
  current exceptions, critical native/security risks, replacement plans, and optional provider
  behavior. Unknown license/source data fails closed.
- deny.toml governs the complete transitive graph; Cargo.lock is the release resolution authority.
  CI retains RustSec advisory scanning and adds pinned cargo-deny license, ban, and source checks.
- cargo xtask supply-chain uses `spdx-rs` and `spdx-expression` to emit an SPDX 2.3 document, a
  duplicate/native/build-script/proc-macro/license/source dependency report, and release-specific
  third-party license/notice inventories from locked Cargo metadata. The SPDX document binds the
  artifact, source commit, and lockfile digest. Package references are independent of the absolute
  checkout path. Cargo manifest licenses are declared licenses and supplier and concluded-license
  fields use SPDX's `NOASSERTION` when those facts are unavailable.
- The CLI exposes dependency verification/explanation plus supply-chain summary, SBOM validation,
  and release-evidence verification without accepting secret material.
- Workspace publication is deny-by-default through release/publish.ron; the publisher
  ignores crates not explicitly classified as public and rejects stale unknown allowlist entries.

## Dependency adoption review

The owners, approved registry, licenses, capability boundaries, and replacement points are recorded
in [the dependency policy](../supply-chain/policy.ron). The root lockfile records the resolved
transitive versions.

| Dependency and boundary | Transitive and build impact | Required semantic verification |
|---|---|---|
| Clap, `clap_complete`, and `clap_mangen` in `aequora-cli`. [Upstream](https://github.com/clap-rs/clap) | Clap and its derive macro were already resolved. The generators add ROFF output support with no native compiler or build script. | Check existing command spelling, argument forwarding, help and machine error envelopes, registry verification, and generated shell and manual output. |
| Governor in `aequora-axum`. [Upstream](https://github.com/boinkor-net/governor) | Uses the in-memory limiter with `std` and excludes the default DashMap, jitter, and Quanta features. The new transitive timer, nonzero and atomic support are Rust code. `portable-atomic` has an architecture-selection build script. | Check burst, refill, saturation and idle/oldest eviction with resident active tenants. Preserve the zero burst and zero refill cases and the existing HTTP error contract. |
| `prometheus-client` behind `aequora-server/prometheus`. [Upstream](https://github.com/prometheus/client_rust) | Adds formatting and label-encoding support, including a Rust derive macro. The crate build script is a no-op with protobuf disabled. The server's direct dependency budget includes this optional recorder. | Check stable metric names, finite values, bounded series and latency storage, and payload-free observer output. |
| Secrecy in `aequora-config`. [Upstream](https://github.com/iqlusioninc/crates/tree/main/secrecy) | Reuses Zeroize. Serde integration stays disabled and there is no build script or native dependency. | Check redacted debug output, explicit value access, zeroizing ownership, and the existing configuration precedence and validation. |
| `spdx-rs` and `spdx-expression` in `xtask`. [Upstream SPDX model](https://github.com/doubleopen-project/spdx-rs), [upstream license expression parser](https://github.com/doubleopen-project/spdx-expression) | Adds Rust parser and derive dependencies. Cargo metadata remains the graph source. CycloneDX's `time` dependency requires Rust 1.88 for the patched versions, so the existing SPDX 2.3 format uses a library compatible with the workspace baseline. [RustSec advisory](https://rustsec.org/advisories/RUSTSEC-2026-0009.html) | Round-trip the SPDX document and verify package relationships, format version, artifact checksum, lockfile binding, and release notes generation. |

### December 29, 2026 stable dependency review

The workspace and fuzz locks resolve crates.io packages by checksum. The owners and replacement
interfaces in [policy.ron](../supply-chain/policy.ron) apply to these updates. SmallVec 2 requires
Rust 1.100. The protocol uses its const-generic inline capacity of four operation IDs.

Keep both lockfiles on wasm-bindgen 0.2.128 and js-sys 0.3.105. The root also resolves
web-sys 0.3.105 and wasm-bindgen-futures 0.4.78. Later releases add target-specific Tokio
dependencies that cross the protocol, security, diagnostics and authority boundaries in the
all-platform Guppy graph. Recheck these paths with `cargo run -p aequora-dev --locked -- check`
when refreshing the WebAssembly packages.

| Owner and capability | Registry package licenses and build impact | Required verification |
|---|---|---|
| Storage, local transactions and recovery | Stoolap 0.5.2 (Apache-2.0) retains the parallel engine and host build script and uses lz4rip 0.12.23 (MIT, Rust, no build script). Rusqlite 0.43.0 (MIT) builds bundled SQLite 3.54.1 through libsqlite3-sys 0.40.0 (MIT, native C). SQLx 0.9.1 (MIT OR Apache-2.0) requires libsqlite3-sys below 0.41, excluding rusqlite 0.44.0. The local adapters are interchangeable behind LocalStore. | Reopen old stores, replay pending operations, verify rollback, fencing, backup and restore, and exercise SQLite WAL readers. |
| Storage, PostgreSQL authority | SQLx 0.9.1 retains PostgreSQL, UUID and Tokio support behind AuthoritativeStore. The Rustls transport uses AWS-LC with the HTTP and QUIC adapters. | Migrations, transaction isolation, idempotency, feed cursors, certificate validation and live PostgreSQL recovery. |
| Transport, HTTP and QUIC | Reqwest 0.13.6 and Quinn 0.11.12 (MIT OR Apache-2.0) use Rustls behind SyncTransport. Reqwest introduces the platform certificate verifier and aws-lc-rs. Both aws-lc-rs 1.20.0 and aws-lc-sys 0.48.0 run build scripts. The native build requires a C toolchain and may use CMake. The security team owns the provider replacement in the risk register. | Verify custom roots, rejection of untrusted peers, HTTP retries and QUIC interoperability on each target. |
| Security, key derivation, authenticated encryption and signatures | Argon2 0.6 and ChaCha20Poly1305 0.11 (MIT OR Apache-2.0), Ed25519-Dalek 3 (BSD-3-Clause), and SHA-2 0.11 (MIT OR Apache-2.0) update RustCrypto traits and array types. The direct crates have no build scripts. The existing provider and release digest boundaries own replacement. | Known answers, signature rejection, nonce and AAD handling, encrypted export round trips and release digests. |
| Protocol, serialization and compression | Postcard 1.2 (MIT OR Apache-2.0) and SmallVec 2 (MIT) retain Serde support. Zstd 0.14.6 (BSD-3-Clause) uses zstd-sys 2.2.1 (BSD-3-Clause AND BSD-2-Clause) to build native Zstandard 1.6.0. Replacement goes through the versioned codec. | Golden bytes, bounded decoding, compression limits and locked fuzz builds. |
| Platform and tools, execution and dependency boundaries | Tokio 1.55.1 (MIT) updates the runtime and macro graph. Guppy 0.19.3 and Syn 3 (both MIT OR Apache-2.0) update metadata and compile-time syntax handling in the graph checker and derive macros. The host runtime, graph reader and macro parser isolate these dependencies. | Async operation tests, generated types, database neutrality and workspace boundaries. |

The security team retains BLAKE3 1.8.9's native SIMD build for domain-separated hashes.
The manifest adds an Apache-2.0 WITH LLVM-exception option alongside the approved CC0-1.0
and Apache-2.0 choices. Verify digest fixtures across scalar and accelerated targets. Getrandom
0.4.4 (MIT OR Apache-2.0, platform build script) and Zeroize 1.9.2 (Apache-2.0 OR MIT, derive
macro) stay behind the randomness and secret-provider boundaries. The Ed25519 provider resolves
Curve25519-Dalek 5.1.1 (BSD-3-Clause) and its backend selection build script in both locks.
Exercise platform entropy and secret lifetimes. Serde 1.0.230 (MIT OR Apache-2.0) keeps its build script and derive
macro behind the protocol's versioned format. Verify wire fixtures and bounded decoding.

The crates.io manifests declare `ISC AND (Apache-2.0 OR ISC)` for aws-lc-rs and
`ISC AND (Apache-2.0 OR ISC) AND Apache-2.0 AND MIT AND BSD-3-Clause AND (Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0)`
for aws-lc-sys. The bundled source and assembly belong to the security team's native build review.

## Registered evidence

AEQ-INV-SUPPLY001 through AEQ-INV-SUPPLY010 are registered in aequora_types::invariants and the durable
certification registry. SupplyChainFull maps stable conformance test IDs 174 through 183 to those
invariants. The focused testkit suite covers fail-closed policy, exact SBOM/build identity,
authority-impact update verification, honest reproducibility claims, and non-authoritative
provider behavior.

The structural gate cargo xtask check supply-chain checks required artifacts, invariant
registration, neutral crate dependencies, resolved license/source metadata, immutable Git-source
policy, CLI behavior, generated SPDX/notices, and focused Rust contracts under locked offline
resolution.

## Release and host responsibilities

The repository can prove data-model validation, deterministic generation, dependency boundaries,
and offline locked builds. A distributor still owns legal review, private vulnerability intake,
protected or hardware-backed signing keys, independent rebuild infrastructure, upstream license
file packaging, release approval, artifact repository controls, continuous advisory response, and
profile-specific platform/container/mobile SBOM acceptance. No Level 3 byte-reproducibility or
universal legal-compliance claim is made without that external evidence.

## Verification

The completion gate is:

    cargo xtask check supply-chain

Stoolap 0.5.1 remains a Tier 2 Apache-2.0 dependency from crates.io. The storage team owns
its local-replica use behind `LocalStore` and maintains the interchangeable adapter boundary.
The embedded feature set enables parallel queries and omits the standalone CLI, bundled native
allocator, and semantic downloads. The upgrade adds CRC-32C and CSV support, moves the cache
to `lru 0.18.5`, and removes the previous standalone CLI dependency tree. Stoolap's host build
script can read Git and embed build metadata and supplies macOS cdylib linker version flags.
The dependency record tracks that build script. Acceptance requires local transaction, replay,
migration, reopen, adapter-composition, and MSRV verification.
[Stoolap 0.5.1 source and release](https://github.com/stoolap/stoolap/releases/tag/v0.5.1).

The November 28, 2026 RustSec refresh verified crates.io sources and package licenses for
the following dependency changes. The lockfiles retain the existing Rust 1.88 minimum.

| Boundary and owner | Dependency change and build impact | Required verification |
|---|---|---|
| QUIC transport, owned by transport | `quinn-proto 0.11.19` and `quinn-udp 0.5.16` are MIT OR Apache-2.0. The existing UDP build script remains in the Quinn dependency graph. The typed replacement boundary is `SyncTransport`. [Quinn source](https://github.com/quinn-rs/quinn) | QUIC exchange, trust validation and rejection tests |
| HTTPS and PostgreSQL connectivity, owned by transport and storage | `rustls 0.23.46` (Apache-2.0 OR ISC OR MIT), `rustls-webpki 0.103.16` (ISC), and `webpki-roots 1.0.10` (CDLA-Permissive-2.0). The existing Rustls build script and Ring backend remain. HTTP clients and authoritative stores retain their respective trait boundaries. [Rustls source](https://github.com/rustls/rustls) | HTTP and QUIC tests plus the live PostgreSQL composition |
| Configured endpoint parsing, owned by transport | `url 2.5.9` and `form_urlencoded 1.2.3` are MIT OR Apache-2.0. No new native code or build scripts. Endpoints remain configured through the client and authority connectors. [URL parser source](https://github.com/servo/rust-url) | URL validation and database-neutrality profiles |
| Codec and compression, owned by protocol | Postcard retains `use-std` and omits its default Heapless CAS support. The Postcard package is MIT OR Apache-2.0. `zstd 0.13.4`, `zstd-safe 7.4.0`, and `zstd-sys 2.1.2+zstd.1.5.7` are BSD-3-Clause and retain the existing native Zstandard 1.5.7 build and FFI boundary. The versioned codec remains the replacement boundary. [Postcard source](https://github.com/jamesmunns/postcard) [Zstandard bindings](https://github.com/gyscos/zstd-rs) | Golden wire fixtures, bounded compression tests and locked fuzz compilation |
| Async runtime and host filesystem, owned by platform | `tokio 1.53.3` is MIT and adds no build script. `rustix 1.1.6` is Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT and retains its existing target-selection build script. Runtime and filesystem APIs remain behind the host adapters. [Tokio source](https://github.com/tokio-rs/tokio) [Rustix source](https://github.com/bytecodealliance/rustix) | Async integration tests, file-backed Stoolap tests and MSRV |

The fresh RustSec audit found one root-lockfile vulnerability in bundled SQLite
([`RUSTSEC-2026-0459`](https://rustsec.org/advisories/RUSTSEC-2026-0459.html)), which remains
on hold. The root lockfile also retains the unmaintained Chrono warning through Stoolap 0.5.1 and `spdx-rs`
([`RUSTSEC-2026-0543`](https://rustsec.org/advisories/RUSTSEC-2026-0543.html)). The fuzz lockfile
passed the same audit.

Repository-wide acceptance additionally uses formatting, strict Clippy, Rust 1.100 MSRV, warning-
denied Rustdoc, workspace tests, Guppy workspace policy, database-neutrality profiles, registry
verification, and git diff checks.

Validated on 2026-09-08: the focused Part 49 gate, cargo-deny license/ban/source checks, registry
generation and verification, all workspace tests and doctests, strict Clippy, Rust 1.87 MSRV,
warning-denied Rustdoc, Guppy workspace policy, database-neutrality profiles, formatting, and diff
checks passed. The full workspace test run required permission for its loopback HTTP acceptance
test; the permitted run passed. Legal review, signing infrastructure, and independent rebuild
attestation remain distributor-owned evidence and were not claimed.

## Crate consolidation

The root and archived client lockfiles retain the same third-party package versions,
crates.io sources, and checksums after the CLI, platform, and core moves. The existing
BLAKE3 native build and its versioned-digest replacement plan follow the certification,
registry, and authority modules. Serde and Postcard continue to encode the same
typed contracts under their existing compatibility policy. The software crypto
providers moved into `aequora_security::crypto`. The `crypto` feature activates the
provider dependencies for consumers that previously imported the crypto package.
Security retains ownership and the `CryptoProvider` replacement boundary in the
[supply-chain policy](../supply-chain/policy.ron). Registry lock verification,
crypto and protocol tests, and database-neutrality checks cover the affected boundaries.


The protocol consolidation carries ten previously approved production dependencies
into `aequora-protocol`. BLAKE3 retains its reviewed crates.io source, CC0 or Apache
license terms, optional native acceleration, and versioned digest replacement boundary.
Serde and Postcard retain the existing wire-encoding policies. `cargo xtask check
protocol` verifies the resolved production graph and rejects database, runtime, and
transport-framework packages. The protocol unit and metadata integration tests verify
the consolidated wire contracts.

The xtask uses the locked crates.io versions of SHA-2 for artifact digests and
getrandom for the chaos harness's ephemeral authentication key. Both declare MIT
or Apache-2.0. SHA-2 has no build script. Getrandom retains its platform entropy
backends and build script. These dependencies are confined to developer tooling
and keep the release digest provider and platform entropy provider boundaries
recorded in the supply-chain policy. The local supply-chain gate verifies the
generated artifact evidence, and the chaos configuration test verifies the
loopback endpoint and scenario definitions.

The server enables the existing `aequora-codec/ron` feature for reviewed
incident manifest and hash inventory serialization. The locked RON 0.10.1
crate is MIT OR Apache-2.0, from [ron-rs/ron](https://github.com/ron-rs/ron).
It has no native or build-script boundary; its existing serde, base64,
bitflags, indexmap (optional) and unicode-ident dependencies remain Cargo
lockfile managed. The codec owns formatting and remains the replacement
boundary. The artifact assembly, codec, diagnostics, architecture and
database-neutrality gates cover the capability; there is no new locked
package or direct server dependency.

## December 27 provider custody and recovery

The optional HTTP `custody` feature adds strict Ed25519 verification, standard Base64 for Transit, and the existing provider-neutral crypto contract. The reviewer example hashes the separately authorized input with the existing BLAKE3 implementation. These edges reuse workspace packages already present in `Cargo.lock`. No new package versions were introduced. The transport owner is responsible for protocol support and can replace the adapter behind `KeyProvider` and the governance verifier interfaces.

| Locked crates.io source and reviewed license | Dependency effect and replacement boundary |
| --- | --- |
| [base64 0.22.1](https://github.com/marshallpierce/rust-base64) · MIT OR Apache-2.0 | Standard padded Transit wire values. Pure Rust, no build script or native linkage. Replace behind request encoding and bounded response decoding, rerunning canonical and malformed reply tests. |
| [ed25519-dalek 2.2.0](https://github.com/dalek-cryptography/curve25519-dalek/tree/main/ed25519-dalek) · BSD-3-Clause | Existing strict verifier for independent public-key checks. Existing curve25519-dalek and digest stack, no new system library or direct build script. Crypto owners must preserve strict key/point checks, rotations and cross-domain rejection on replacement. |
| [blake3 1.8.7](https://github.com/BLAKE3-team/BLAKE3) · CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception | Review example only as a direct dev dependency. Retains the existing cc build and target-specific SIMD selection. The host approval wire commits to BLAKE3, so a replacement needs versioned cross-host test vectors. |

The opt-in transport enables the workspace security crate's existing crypto feature. Its already locked algorithm and random-source stack stays inside the existing dependency boundary. The test engine, temporary CA and test HTTP storage services are outside the Cargo deliverable. Protected signing and independent release provenance remain separate release obligations (AEQ-INV-SUPPLY001–010).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The Linux PostgreSQL adapter owns filesystem isolation. The workspace enables the existing locked Rustix 1.1.6 fs and process capabilities for slot locks, owner checks, descriptor-relative opening, no-follow unlink and rename. Tokio already supplies the SQL runtime and the verifier uses its blocking pool. Tests use Tempfile 3.27.0 for automatic private fixture cleanup. Cargo.lock gained dependency edges only. The crates.io manifests grant Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT for Rustix and MIT OR Apache-2.0 for Tempfile. Rustix keeps its existing build-time target selection and Linux raw syscall path. Tempfile declares no build script. Platform owns replacement with an equivalent descriptor-based host API after MSRV, ownership, hardlink, contention, bounded read and interrupted unlink verification. Test directories can be replaced by an equivalent private testkit fixture. See [Part 48](testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-SUPPLY001). [Rustix source](https://github.com/bytecodealliance/rustix) · [Tempfile source](https://github.com/Stebalien/tempfile)

[Verification and outstanding production gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Scope locks and load qualification

The Aequora example maintainers own the two dev-only edges to [tokio-rs/tracing](https://github.com/tokio-rs/tracing), `tracing` 0.1.44 and `tracing-subscriber` 0.3.23. Both locked crates.io packages declare MIT in their registry manifests. The loopback server needs filtered, structured Tx B events on stderr. The subscriber selects `fmt` with defaults disabled. The lockfile adds only direct edges, with zero new packages, native libraries or build scripts. Governor stays in `aequora-axum` and the Postgres adapter supplies a typed callback. An alternate subscriber can consume that callback after repeating SQLSTATE correlation, payload exclusion, admission and [qualification tests](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification). `cargo xtask check supply-chain` covers AEQ-INV-SUPPLY001–010. Release provenance and independent reproduction still require the candidate artifacts.
