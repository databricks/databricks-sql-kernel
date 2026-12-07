# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- Retry tuning: `HttpConfig::retry_non_idempotent_codes` adds HTTP codes on which
  statement execution is retried, `retry_require_retry_after` retries only responses
  with `Retry-After`, and `max_redirects` caps the redirects followed per request.

### Changed

- A server `Retry-After` is now honored past `HttpConfig::retry_max_wait`, up to
  `overall_timeout`, and an HTTP 501 on a SQL API request is no longer retried. `RetryConfig` and
  `HttpClientConfig` have new public fields; code that builds them with struct literals must set them.

### Updated

### Fixed


---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
