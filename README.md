<!--
  Copyright (c) 2026 Databricks, Inc.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Databricks SQL Kernel

Rust client core for Databricks SQL — the shared engine intended to power the
Databricks ODBC, Python, Go, and Node.js drivers.

The kernel exposes a Databricks-native v0 async API (`Session` →
`Statement` → `ExecutedStatement` → `ResultStream`, plus a flat `Metadata`
surface) for direct Rust use, the PyO3 (Python) and napi-rs (Node.js)
wrappers, and a C ABI for ODBC / Go consumers. See
[`docs/spec-v0.md`](docs/spec-v0.md) for the API spec.

The separate [`adbc/`](https://github.com/databricks/databricks-sql-kernel/tree/main/adbc) Cargo workspace implements ADBC 1.1 directly over this
native Rust API. It provides both Rust traits and an optional standard ADBC C
entry point for driver managers and other languages; the kernel boundary does
not use FFI.

## Status

The native Rust API is production-ready. Its public APIs continue to evolve, so
expect breaking changes. The custom C ABI remains under development.

The Rust ADBC implementation under [`adbc/`](adbc/) is experimental,
unsupported, and not currently published or distributed.

## Building

```bash
cargo build
cargo test --workspace

# The following commands require a full repository checkout.
make check    # workspace fmt + clippy + tests and native ABI smoke tests
cargo test --manifest-path adbc/Cargo.toml --features ffi
```

Native consumers that statically link the kernel and publish separate crash
symbols can use the opt-in `release-with-debuginfo` profile. See
[`docs/release-debuginfo.md`](docs/release-debuginfo.md) for build, symbol
splitting, packaging, and binary-identity guidance.

## Configuration

See [CONNECTION_PARAMETERS.md](CONNECTION_PARAMETERS.md) for every connection, auth, and session parameter the kernel accepts — its meaning, default value, and the config struct it lives on.

### All-purpose cluster SEA connections

`ConnectionConfig::from_http_path` and the C ABI's
`kernel_session_config_set_http_path` select the target from the HTTP path.
`/o/<org>/<cluster>` and `/sql/protocolv1/o/<org>/<cluster>` select an all-purpose
cluster, with or without a leading slash. Route keywords are case-insensitive;
org and cluster identities preserve their case.
Both identifiers must be concrete, nonempty path segments; trailing slashes,
extra segments, query strings, fragments, and legacy `cliservice` placeholders
are rejected with `HY009`. Existing warehouse and endpoint paths keep their
warehouse behavior. No enablement setter is required.

APC supports unbound SQL with multiple/compressed inline `ARROW_BATCH` batches,
`ARROW_STREAM` attachments, logical-schema `COLUMN_BASED_SET` vectors, external
complete IPC streams, and genuine resultless commands. Manifest-only results
start with a targeted chunk-zero/row-offset-zero fetch. Continuation uses server
chunk indices and actual per-page row counts, never deprecated manifest totals
or chunk lists. Scalar bindings require the current session's CreateSession
`negotiated_protocol_version` to be at least V8 (42248); missing/older negotiation
and binary or native complex inputs return `HYC00` before dispatch. Existing
string-backed value conversions are preserved. Repeated scalar executions support
driver-managed sequential parameter arrays, including reuse after a failed row.
Explicit native parameter sets require V10 (42250) or later and preflight every
set before dispatch. They use nested `parameter_sets[].parameters`, omit scalar
`parameters`, and preserve aggregate affected-row counts (unknown if unavailable).
Dispatched batches are never replayed sequentially. Driver opt-in, eligible SQL
selection, and ODBC array outcomes remain caller policy. Remote catalogs still
return `HYC00`; unparseable result data or a missing schema needed for bare batches
or columnar vectors return `DataLoss` with `HY000`. Self-contained Arrow streams
use their embedded schema. Informational format labels, logical metadata, counts,
and echoed positions do not override usable Arrow data. Resultless commands need
no manifest or explicit modified-row count, and SQL size limits are left to the
server. Columnar TIMESTAMP strings use the session's configured `TIMEZONE`
(including named zones and fixed offsets), ahead of `spark.sql.session.timeZone`,
while TIMESTAMP_NTZ preserves its wall clock. Each cursor retains its decode zone.
After SQL that may change session configuration (`SET`, `RESET`, scripts, `CALL`,
or dynamic execution), new columnar TIMESTAMP results fail with `HYC00` rather
than guessing the effective zone; use Arrow results or reopen the session.
TIMESTAMP_NTZ, null timestamps, and Arrow results remain readable. Unparseable
timestamps, unknown zone names, and ambiguous/nonexistent local instants fail
with `DataLoss` rather than silently assuming UTC. CreateSession
protocol negotiation remains separate from FAST session versions, which grant no
binding capability. Local metadata remains available.
Client-visible ODBC behavior also requires a matching driver consumer and
server admission for its real identity; local tests do not establish admission.

After a successful `kernel_session_open`, native consumers can call
`kernel_session_is_all_purpose_cluster(session, &is_apc)` to cache the frozen
target kind. This local query performs no I/O and transfers no ownership. It
requires a live session and must not run concurrently with session close.
`kernel_session_supports_native_parameter_sets(session, &supported)` reads the
same current-session capability enforced by execution without I/O; it does not
check caller opt-in, SQL eligibility, or the batch's bindings. Warehouses retain
their existing native parameter-set support without a negotiation requirement.
The existing Arrow C Data result interface and teardown ordering are unchanged.

Open APC async handles retain one shared immutable terminal response so derived
readers can read initially delivered rows even when the server reports `CLOSED`.
Each reader has independent cursor/consumption state and never owns server
cleanup. Closing the owner or reusing its statement invalidates derived readers.
Warehouse response buffering remains take-once. Each APC reader has its own
continuation cursor and bounded payload window. Inline defaults to four chunks;
standalone CloudFetch defaults to 16. ODBC supplies its own `MaxChunksInMemory`
policy (default 32, ceiling 256), not the standalone default. CloudFetch retains
its existing download/concurrency, retry, expiration-refresh, and compression
policies. Disabling downloads rejects unexpected external links before storage
access. CloudFetch retains link metadata for fetched pages. Each page selects its
inline decoder from its payload; changes between inline and external delivery
within one cursor fail explicitly rather than losing rows.

Payload windows count the active chunk, queued chunks, and fetch/decode work in
flight; they do not bound chunk bytes or RSS. The shared async terminal snapshot
can retain initial-response bytes alongside independently decoded reader windows.
Materialization borrows that snapshot without cloning its payload. Continuation
does not retain raw inline pages after decoding. No whole-result or RSS bound is
promised.

The PyO3 `Session(..., http_path=...)` and Node.js
`openSession({ hostName, httpPath })` entry points use the same parser and
inherit these bounded APC behaviors and rejection boundaries. Their existing
parameter conversion, error mapping, client identity, authentication, TLS, and
retry settings remain in place. APC acceptance by the parser does not establish
server admission for either binding's real client identity.

The APC-derived org header is added only to SEA requests, not authentication,
storage, telemetry, or connector-service requests. Required signed-storage
headers are left intact. Existing warehouse `?o=` org-header behavior on those
other request categories is preserved for compatibility.

## Community and support

See [CONTRIBUTING.md](CONTRIBUTING.md) to propose changes. Participation is
governed by the [Databricks Open Source Code of Conduct](CODE_OF_CONDUCT.md),
and security vulnerabilities should be reported according to
[SECURITY.md](SECURITY.md). For other project questions, contact
[eng-oss-sql-driver@databricks.com](mailto:eng-oss-sql-driver@databricks.com).

## License

Apache 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
