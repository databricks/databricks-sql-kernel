# NEXT CHANGELOG — Node.js binding (`@databricks/databricks-sql-kernel`)

This file stages unreleased changes for the next Node.js binding
release. The Rust crate and Python binding stage their own unreleased
changes under [`../NEXT_CHANGELOG.md`](../NEXT_CHANGELOG.md) and
[`../pyo3/NEXT_CHANGELOG.md`](../pyo3/NEXT_CHANGELOG.md).

Only land entries here that affect the Node.js binding — napi glue, the
JavaScript / TypeScript API surface, the umbrella + per-platform package
layout, or npm publishing. Pure-kernel changes go in the root
`NEXT_CHANGELOG.md`.

## [Unreleased]

### Added

- `ConnectionOptions.port`: an optional connection port. A value outside
  `0..=65535`, or a host the kernel can't combine with the port, gives
  `InvalidArgument`.
- `authMode: External` with an async `headerProvider` (the second
  `openSession` argument) that returns the request headers, called for every
  request.
- `ExecuteOptions.lz4Compression` overrides Arrow result LZ4 compression per statement.

### Changed

### Updated

- Bundle the kernel's SOCKS proxy support.

### Fixed

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
