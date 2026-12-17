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
  and `/sql/protocolv1/o/<org>/<cluster>` paths through the shared kernel parser.
  APC supports unbound SQL with one inline Arrow batch or a genuine resultless
  command. Continuation/external results, bindings, and remote catalogs fail
  explicitly; warehouse behavior is unchanged. The existing client identity,
  authentication, TLS, and retry settings are retained, and server admission
  for the real client is still required. No fallback or identity spoofing is added.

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
