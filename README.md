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

`ConnectionConfig::from_http_path` selects the target from the HTTP path.
`/o/<org>/<cluster>` and `/sql/protocolv1/o/<org>/<cluster>` select an all-purpose
cluster, with or without a leading slash. Route keywords are case-insensitive;
org and cluster identities preserve their case.
Both identifiers must be concrete, nonempty path segments; trailing slashes,
extra segments, query strings, fragments, and legacy `cliservice` placeholders
are rejected with `HY009`. Existing warehouse and endpoint paths keep their
warehouse behavior. No enablement setter is required.

K1 supports unbound direct, prepared, and async SQL with complete Arrow delivery:
multiple/compressed inline `ARROW_BATCH` batches, `ARROW_STREAM` attachments,
paging, and external complete IPC streams. It reuses the warehouse SEA reader
classes. A terminal manifest without data starts with a targeted
chunk-zero/row-offset-zero fetch. Inline offsets advance by the page's batch row
counts; external offsets use the final link's `row_offset + row_count` and its
continuation. Deprecated APC manifest totals and chunk lists never establish
emptiness, truncate results, or drive paging. SQL row limits remain independent.

Arrow results require valid, nonempty `manifest.arrow_schema` bytes, including
true zero-row results, which must contain a decoded zero-row batch. Attachments
and external payloads are complete IPC streams; only bare `arrow_batches` need a
schema prefix. Missing/malformed schemas, inconsistent physical value types,
missing result payloads, and unknown formats fail with `DataLoss`/`HY000`.
Genuine resultless commands need no synthetic Arrow schema or explicit
modified-row count. SQL size limits are enforced by the server.

Bound parameters, native arrays, remote catalogs, and `COLUMN_BASED_SET` return
`HYC00` at their unfinished boundary; APC native batching remains ineligible.
Local metadata remains available. Follow-up packages add:

- **K2:** C ABI, napi, and pyo3 exposure of K1.
- **K3:** Remote catalog APIs with Arrow results.
- **K4:** `COLUMN_BASED_SET` vector/null-mask decoding.
- **K5:** Negotiated V8 scalar bindings and eligible V10 native parameter arrays.

Client-visible ODBC behavior requires a matching driver consumer and server
admission for its real identity. No live APC validation has been run for this
change; wire fixtures do not establish deployed support or the R17 polling proof.

After opening a session, Rust consumers can call
`Session::is_all_purpose_cluster` to read the frozen target kind without I/O.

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
access. APC target/org routing stays on SEA requests, not signed storage URLs or
headers. CloudFetch retains link metadata for fetched pages. Supported Arrow
formats choose stream or bare-batch decoding per page. Changes between inline
and external delivery within one cursor fail explicitly rather than losing rows.

Payload windows count the active chunk, queued chunks, and fetch/decode work in
flight; they do not bound chunk bytes or RSS. The shared async terminal snapshot
can retain initial-response bytes alongside independently decoded reader windows.
Materialization borrows that snapshot without cloning its payload. Continuation
does not retain raw inline pages after decoding. No whole-result or RSS bound is
promised.

## Community and support

See [CONTRIBUTING.md](CONTRIBUTING.md) to propose changes. Participation is
governed by the [Databricks Open Source Code of Conduct](CODE_OF_CONDUCT.md),
and security vulnerabilities should be reported according to
[SECURITY.md](SECURITY.md). For other project questions, contact
[eng-oss-sql-driver@databricks.com](mailto:eng-oss-sql-driver@databricks.com).

## License

Apache 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
