# NEXT CHANGELOG — Python binding (`databricks-sql-kernel`)

This file stages unreleased changes for the next Python wheel release.
The Rust crate and Node.js binding stage their own unreleased changes
under [`../NEXT_CHANGELOG.md`](../NEXT_CHANGELOG.md) and
[`../napi/NEXT_CHANGELOG.md`](../napi/NEXT_CHANGELOG.md).

Only land entries here that affect the Python wheel — pyo3 glue, the
Python API surface, packaging / wheel-build behaviour. Pure-kernel
changes go in the root `NEXT_CHANGELOG.md`.

## [Unreleased]

### Added

- `Session(..., http_path=...)` accepts concrete `/o/<org>/<cluster>` and
  `/sql/protocolv1/o/<org>/<cluster>` APC paths for SQL with complete inline,
  paged, compressed and external Arrow results, or resultless commands.
  Scalar bindings require negotiated protocol V8 (42248) or later; missing or older
  negotiation, binary or complex bindings, remote catalogs and `COLUMN_BASED_SET`
  fail with `HYC00`. Client identity, authentication, TLS, retry settings and
  warehouse behavior are unchanged; APC still requires server admission.

- `Session` accepts `proxy_url`, `proxy_bypass_hosts` and `proxy_negotiate_token` (a callable returning a Kerberos token as `bytes`) to authenticate to an HTTP proxy with `Proxy-Authorization: Negotiate`. The wheel links no GSSAPI library.

### Changed

- Volume `PUT`, `GET` and `REMOVE`: `Session(volume_allowed_paths=...)` sets the
  allowed local directories, which statements and `attach_async_statement`
  handles use. `Statement.set_volume_input(data)` replaces
  `Statement.set_volume_options`, and a `REMOVE` of a missing object always
  succeeds.

### Updated

### Fixed

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
