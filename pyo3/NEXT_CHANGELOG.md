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

- `Session(..., retry_dangerous_codes=None, retry_require_retry_after=None,
  retry_max_redirects=None)` pass the connector's `_retry_dangerous_codes`,
  `_respect_server_retry_after_header` and `_retry_max_redirects` to the kernel.

### Changed

- `retry_min_wait_secs`, `retry_max_wait_secs` and `retry_overall_timeout_secs`
  accept fractional seconds; a negative or non-finite value raises `ValueError`.

### Updated

### Fixed

- Lower the PyArrow minimum to 14.0.1 on Python 3.10+ so installs can retain compatible versions in NumPy 1.x environments.

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
