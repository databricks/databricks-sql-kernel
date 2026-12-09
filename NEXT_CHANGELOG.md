# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- C ABI: `kernel_session_config_set_http_callback` lets a host perform every HTTP request of a session (SQL API, OAuth, CloudFetch, telemetry and feature flags) through its own transport. While it is set, Volume file transfers and Azure tenant discovery are rejected.
- C ABI: `kernel_session_config_set_proxy_resolver` lets a host choose a proxy, a direct connection or a refusal for each destination a session connects to. A refused or unusable answer fails the request without connecting.

### Changed

### Updated

### Fixed


---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
