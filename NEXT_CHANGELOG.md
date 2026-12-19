# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- URL-selected all-purpose cluster SEA sessions with unbound execution, multiple
  compressed inline Arrow batches, Arrow streams, logical-schema columnar results,
  external complete IPC streams, targeted continuation/first fetch, and genuine
  resultless commands. Scalar bindings and driver-managed sequential parameter
  arrays require the current session's negotiated protocol V8 (42248) or later.
  Missing/older negotiation and binary/native complex inputs fail with `HYC00`
  before dispatch. Explicit native parameter sets require V10 (42250) or later,
  with all sets checked before submission, nested bindings, aggregate/unknown
  affected-row counts, and no sequential replay after dispatch. Remote catalogs
  remain unsupported. Existing scalar conversions and per-execution counts are
  preserved.
  Deprecated APC totals never hide or truncate decoded rows.
  Inline payload windows include the consumer, queue, and fetch/decode in flight;
  existing CloudFetch download, compression, retry, and refresh policy is retained.
- **C ABI:** `kernel_session_is_all_purpose_cluster` reports the frozen target
  kind after session open without a server request.
  `kernel_session_supports_native_parameter_sets` exposes the same current-session
  protocol capability enforced at dispatch for the ODBC eligibility caller.
  Existing result interfaces and warehouse routing are unchanged.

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

- APC columnar TIMESTAMP strings use the configured session time zone, including
  named zones and UTC/GMT-prefixed offsets; TIMEZONE deterministically precedes
  the Spark alias. Existing cursors retain their zone; after session-changing SQL,
  new columnar TIMESTAMPs fail explicitly when the effective zone is unknown.
  TIMESTAMP_NTZ keeps its wall clock. Partial page manifests retain omitted codecs
  and schemas; schema-only external streams accept a declared zero row count.
  Inline and external Arrow pages reconcile names and metadata before checking
  value types against the cursor schema.
- APC execution uses the Arrow payload's schema and row count without requiring
  exact informational metadata, a result-format echo, or a modified-row count for
  resultless commands. SQL size limits are enforced by the server.
- Overlapping APC async status polls preserve terminal status and inline results;
  materializing retained results avoids an extra payload copy.
- Feature-flag cache keys retain the APC workspace org ID without adding its
  SEA-only routing header to connector-service requests.
- APC external payloads must match each link's declared row count, which supplies
  subsequent fetch offsets. Only the final link's continuation is needed for a
  page. Out-of-range signed columnar bytes fail instead of wrapping. Warehouse
  look-ahead trimming is unchanged.
- CloudFetch rejects stale scheduler claims when a late link page repopulates an
  already-consumed chunk, preventing duplicate successful storage downloads.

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
