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

- `Session(..., port=None)`: an optional connection port. A value outside
  `0..=65535` raises `ValueError`; a host the kernel can't combine with the port
  raises `KernelError` (`InvalidArgument`).
- `Session(..., auth_type="external", header_provider=...)`: a callable that
  returns the request headers, called for every request. Conflicting token or
  OAuth options raise `ValueError`.
- `Statement.set_lz4_compression` overrides Arrow result LZ4 compression per statement.
- `Statement.set_volume_options(allowed_paths, remove_not_found_is_success=False,
  input_bytes=None)`: with it, executing a Volume `PUT`, `GET` or `REMOVE` also
  runs its file transfer; `input_bytes` is the upload for
  `PUT '__input_stream__'`. `ExecutedStatement` and `ResultStream` expose
  `is_volume_operation`. `KernelError` carries `local_os_error` and `local_path` for local
  file failures. A positive `request_timeout_secs` also sets the transfer idle
  limit.
- `Session(..., retry_dangerous_codes=None, retry_require_retry_after=None,
  retry_max_redirects=None)` pass the connector's `_retry_dangerous_codes`,
  `_respect_server_retry_after_header` and `_retry_max_redirects` to the kernel.

### Changed

- `retry_min_wait_secs`, `retry_max_wait_secs` and `retry_overall_timeout_secs`
  accept fractional seconds; a negative or non-finite value raises `ValueError`.
- Allow pyarrow 24.x through 26.x on Python 3.10+ (`pyarrow>=23.0.1,<27`),
  so the wheel installs alongside pyarrow 26, the first release clear of
  CVE-2026-92287. Fresh `[kernel]` installs without their own pyarrow pin now
  resolve pyarrow 26 on Python 3.11+ (25.x on 3.10); pin `pyarrow<24` to stay
  on 23.x. Python 3.9/3.10 have no fixed pyarrow release available;
  upgrade to Python 3.11+ to clear the CVE.

### Updated

- Bundle the kernel's SOCKS proxy support.

### Fixed

- Session runtime threads now block SIGPIPE. A TLS write after a peer reset no longer kills a Python process that restored the default action (`signal.signal(signal.SIGPIPE, signal.SIG_DFL)`); the write fails with `EPIPE` instead.

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
