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

- `Statement.fetchNextColumnarBatch()` and
  `AsyncResultHandle.fetchNextColumnarBatch()` return the next batch as
  Arrow arrays (`ColumnarBatch`) whose buffers are zero-copy views over
  native memory, instead of Arrow IPC bytes. They share the result
  cursor with `fetchNextBatch()`, which is unchanged.

### Changed

- `ExecuteOptions.volumeAllowedPaths` replaces `ExecuteOptions.volume`, and a
  Volume `REMOVE` of a missing object always succeeds.

### Updated

### Fixed

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
