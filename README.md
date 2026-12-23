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
classes. A terminal response with columns but no `result`, or a payload-free
continuation, starts with a targeted chunk-zero/row-offset-zero fetch. A `result`
object with no payload and no continuation is complete, including zero-row
SELECTs; no decoded zero-row batch or later fetch is required. Empty pages keep
the manifest's column names and Arrow types. The same empty shape ends fetched
pages. Inline offsets advance by batch row counts; external offsets and
continuation come from the final link. Deprecated APC totals and chunk lists do
not establish emptiness, truncate results, or drive paging.

Results with columns require valid `manifest.arrow_schema` bytes. Attachments
and external payloads are complete IPC streams; only bare `arrow_batches` need a
schema prefix. Missing/malformed schemas, incompatible physical values, and
unknown formats fail with `DataLoss`/`HY000`. Genuine resultless commands need no
synthetic schema or modified-row count. SQL size limits are server-enforced.

Bound parameters, native arrays, remote catalogs, and `COLUMN_BASED_SET` return
`HYC00` at their unfinished boundary; APC native batching remains ineligible.
Local metadata remains available. Follow-up packages add:

- **K2:** C ABI, napi, and pyo3 exposure of K1.
- **K3:** Remote catalog APIs with Arrow results.
- **K4:** `COLUMN_BASED_SET` vector/null-mask decoding.
- **K5:** Negotiated V8 scalar bindings and eligible V10 native parameter arrays.

A live run on `834a2ae` found the zero-row failure and that APC inline results
are forward-only, making independent readers impossible. This head has not been
run live yet. Client-visible ODBC support still requires a matching consumer and
server admission; wire fixtures are not deployed-support or R17 polling proof.

After opening a session, Rust consumers can call
`Session::is_all_purpose_cluster` to read the frozen target kind without I/O.

APC async results are **take-once across the owner and all derived readers**.
`status()` may precede the one result read, including for initially delivered
`CLOSED` rows. The response is moved into that reader, not retained for replay.
A second `fetch_result()` or `await_result()` fails locally via
`Error::invalid_state()` with "APC result was already read"; it never rereads a
forward-only cursor and silently returns zero rows. Readers never own server
cleanup; closing the owner or reusing its statement invalidates them. Warehouse
reader behavior is unchanged.

Inline defaults to four buffered chunks; standalone CloudFetch defaults to 16.
ODBC supplies `MaxChunksInMemory` (default 32, ceiling 256). Payload windows count
the active chunk, queue, and fetch/decode in flight, not bytes or RSS. Raw inline
pages are released after decoding; CloudFetch retains fetched link metadata.
Existing download/concurrency, retry, refresh, and compression policies apply.
Disabling downloads rejects external links before storage access. APC target/org
routing stays on SEA requests, never signed storage URLs or headers. Switching
between inline and external delivery within one cursor fails explicitly.

## Community and support

See [CONTRIBUTING.md](CONTRIBUTING.md) to propose changes. Participation is
governed by the [Databricks Open Source Code of Conduct](CODE_OF_CONDUCT.md),
and security vulnerabilities should be reported according to
[SECURITY.md](SECURITY.md). For other project questions, contact
[eng-oss-sql-driver@databricks.com](mailto:eng-oss-sql-driver@databricks.com).

## License

Apache 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
