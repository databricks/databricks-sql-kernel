# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- Pluggable OAuth U2M token store: implement `TokenPersistence` and attach it with `SessionBuilder::u2m_token_store` (`SessionConfig::u2m_token_store`) to load and save U2M tokens in your own store (keychain, database) instead of the built-in encrypted disk cache. `token_to_store_json` / `token_from_store_json` define the token JSON bindings exchange with such stores.
- Kerberos (`Proxy-Authorization: Negotiate`) authentication to HTTP proxies via `ProxyConfig::auth` and the C ABI setter `kernel_session_config_set_proxy_negotiate`, behind the non-default cargo feature `proxy-negotiate`. Each new proxy connection gets a fresh token.
- Rust ADBC transaction control through
  `adbc.databricks.ignore_transactions="false"` (default: `"true"`). Disabling
  autocommit under the default policy returns `NotImplemented`; `commit()` and
  `rollback()` with autocommit enabled return `InvalidState` under either policy.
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
- Optional `mimalloc` Cargo feature (off by default) that makes mimalloc the
  Rust global allocator. Enable it only in builds linked into an executable,
  not in a shared library loaded at runtime.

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

- OAuth U2M: when a token expires mid-session and no cached token can be loaded (the disk cache is disabled, misses, or fails), the kernel refreshes with the refresh token it already holds instead of starting a new browser login. A fresh token another process already saved to the shared cache is reused instead of refreshing again.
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
