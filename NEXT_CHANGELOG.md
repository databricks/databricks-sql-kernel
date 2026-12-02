# NEXT CHANGELOG — Rust crate (`databricks-sql-kernel`)

This file stages unreleased changes for the next Rust crate release.
The Python (pyo3) and Node.js (napi) bindings stage their own
unreleased changes under [`pyo3/NEXT_CHANGELOG.md`](pyo3/NEXT_CHANGELOG.md)
and [`napi/NEXT_CHANGELOG.md`](napi/NEXT_CHANGELOG.md). Only land entries
here that affect the Rust crate's public API or behaviour; binding-only
changes go in their respective binding's NEXT_CHANGELOG.

## [Unreleased]

### Added

- Opt-in TLS certificate revocation checking (off by default) on Windows with
  `tls-rustls`, set with `TlsConfig::check_certificate_revocation` and
  `accept_undetermined_certificate_revocation` or
  `kernel_session_config_set_tls_certificate_revocation`. Requesting it anywhere
  else fails session open with `InvalidArgument`.
- A connection port option: `ConnectionConfig::with_port` and the C ABI
  `kernel_session_config_set_port` connect to `host:port`, so bindings no longer
  build it into the host. A non-default port is rejected with `InvalidArgument`
  if the host has credentials, a path, query or fragment.

### Changed

- Once any result stream of an asynchronous execution reaches successful EOF, closing the execution releases ownership immediately and cleans up the server statement in the background without returning cleanup errors, even if another stream is unread or partly read; otherwise close still waits for server cleanup.
- After a drained close, same-session attach/status and the owner's result reads wait for background CloseStatement before reading server state; independent sessions may still observe SUCCEEDED until cleanup finishes. Drop cleanup remains fire-and-forget and does not delay observers. After Session::close, async statements no longer send CloseStatement on close or Drop; the server reclaims them with the session.

### Updated

### Fixed

- The C ABI and shared telemetry runtime threads now block SIGPIPE. A TLS write after a peer reset no longer kills a host that doesn't ignore SIGPIPE, such as a Go program linking the C ABI; the write fails with `EPIPE` and the request reports the connection error instead.
- The Rust ADBC driver's own runtime threads now block SIGPIPE too, so a Go program loading the driver through a cgo driver manager isn't killed by a write after a peer reset. Caller-injected runtimes are unchanged.

---
*Note: When making changes, please add your change under the appropriate
section with a brief description. At release time, move the entries here
into a new versioned section at the top of `CHANGELOG.md` (heading format
`## [v<version>] - <YYYY-MM-DD>`) and reset this file back to the empty
template above.*
