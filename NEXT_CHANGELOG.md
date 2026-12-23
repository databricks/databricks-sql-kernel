# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- URL-selected all-purpose cluster SEA sessions with unbound direct/prepared/async
  execution and complete Arrow delivery through the shared SEA readers: multiple
  compressed inline batches, Arrow stream attachments, external IPC streams,
  targeted continuation/first fetch, schema-preserving empty results, and resultless
  commands. Payload-free pages without continuation are EOF, not a reason to fetch
  again. Deprecated APC totals never hide or truncate rows. Results with columns
  require a physical manifest schema; malformed data/unknown formats return `HY000`.
  Bound parameters, native arrays, remote catalogs, and `COLUMN_BASED_SET` remain
  unsupported (`HYC00`). K2 adds binding exposure, K3 Arrow catalogs, K4 columnar
  decoding, and K5 negotiated scalar/native-array support.
- APC async results are take-once across the owner and all derived readers,
  including initially delivered `CLOSED` rows. A second read fails locally through
  `Error::invalid_state()` ("APC result was already read"), rather than returning
  empty rows from a forward-only cursor. Warehouse reader behavior is unchanged.
  Inline windows include the consumer, queue, and fetch/decode in flight; existing
  CloudFetch download, compression, retry, and refresh policies apply.
  A live run on `834a2ae` found the zero-row and second-reader issues; this head
  has not been run live yet.
- `Session::is_all_purpose_cluster` reports the frozen target kind after session
  open without a server request. Existing result interfaces and warehouse routing
  are unchanged.

- Kerberos (`Proxy-Authorization: Negotiate`) authentication to HTTP proxies via `ProxyConfig::auth` and the C ABI setter `kernel_session_config_set_proxy_negotiate`, behind the non-default cargo feature `proxy-negotiate`. Each new proxy connection gets a fresh token.
- **C ABI:** Added `kernel_set_call_context` and the context-aware
  `KernelAuthHeadersContextCallback` and `kernel_session_config_set_auth_external_with_context`
  so external authentication can receive per-call IDs, including on result fetches.
- **C ABI:** Added `kernel_executed_statement_close_wait` to wait for the server
  statement to close while preserving the relevant call context.
- **C ABI:** Pollable metadata operations (`kernel_metadata_submit_*`,
  `kernel_metadata_operation_status`, `kernel_metadata_operation_get_result_stream`,
  `kernel_metadata_operation_cancel`, and `kernel_metadata_operation_close`) for
  asynchronous catalog calls, with best-effort server statement cleanup on
  cancellation or close.

- **C ABI:** External authentication can opt into native token federation with
  `kernel_session_config_set_auth_external_federation`.

### Changed

- **Breaking (Rust wire types):** `ResultData` gains optional `arrow_batches`
  (`NativeArrowBatch` elements); `CreateSessionRequest` and
  `ExecuteStatementRequest` gain optional `backend_compute`. Existing field types
  are unchanged.
- Federation exchange now occurs on the first authenticated request rather than
  during preflight. Synchronous federation returns an error rather than skipping
  exchange when a current-thread runtime cannot drive it; use async headers there.
- **Breaking (Rust API):** Volume `PUT`, `GET` and `REMOVE`: the allowed local
  directories are a session default, `DefaultOpts::volume_allowed_paths`, that
  `StatementSpec::volume_allowed_paths` overrides. A statement read through
  `Session::attach_async_statement` runs its transfer with the session's
  directories. `StatementSpec::volume_input` sets the upload for
  `PUT '__input_stream__'`. `VolumeOptions` and `StatementSpec::volume` are
  removed, and a `REMOVE` of a missing object always succeeds.
- **Breaking (C ABI):** `kernel_statement_set_volume_allowed_paths` replaces
  `kernel_statement_set_volume_options` and takes no `REMOVE` flag.

### Updated

### Fixed

- Metadata calls close their server statements when they fail after the
  statement starts or when they are abandoned, including wildcard fan-out
  siblings, primary-keys namespace lookups, and requests still in flight. This
  cleanup runs in the background under the same per-session limits as
  query-timeout cleanup.


---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
