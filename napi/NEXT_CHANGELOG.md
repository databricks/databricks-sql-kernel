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

- `openSession({ hostName, httpPath })` accepts concrete `/o/<org>/<cluster>`
  and `/sql/protocolv1/o/<org>/<cluster>` APC paths for SQL with complete inline,
  paged, compressed and external Arrow results, or resultless commands.
  Scalar bindings require negotiated protocol V8 (42248) or later; missing or older
  negotiation, binary or complex bindings, remote catalogs and `COLUMN_BASED_SET`
  fail with `HYC00`. Client identity, authentication, TLS, retry settings and
  warehouse behavior are unchanged; APC still requires server admission.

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
