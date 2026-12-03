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
- `Statement.set_lz4_compression` overrides Arrow result LZ4 compression per statement.

### Changed
- The Python wheel now requires Python 3.10 or newer.
- On Python 3.11 and newer, the kernel now requires PyArrow 26.x, which fixes
  CVE-2026-92287. Because PyArrow 26 requires at least Python 3.11, the kernel
  continues to support PyArrow 23.0.1 through 25.x on Python 3.10.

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
