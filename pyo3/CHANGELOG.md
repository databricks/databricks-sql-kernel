# Version Changelog — Python binding (`databricks-sql-kernel`)

This changelog tracks releases of the Python wheel published to PyPI as
`databricks-sql-kernel` (built from this `pyo3/` directory). The Rust
crate and Node.js binding have their own changelogs under
[`../CHANGELOG.md`](../CHANGELOG.md) and [`../napi/CHANGELOG.md`](../napi/CHANGELOG.md);
they ship on independent cadences.

## [Unreleased]

### Added

### Changed

### Fixed

## [v1.7.0] - 2026-12-09

### Fixed

- `v1.6.0` was yanked from PyPI: its PyArrow floor (`>=23.0.1`) forced
  installs on NumPy 1.x environments (such as DBR 15.4/16.4) to replace
  their PyArrow with 26, which requires NumPy 2 and fails to import.
  This release lowers the PyArrow minimum on Python 3.10+ to `14.0.1`
  (`pyarrow>=14.0.1,<27`), so pip keeps a compatible installed PyArrow.
  The `<27` ceiling and the Python 3.9 range (`>=14,<19`) are unchanged.
  On Python 3.11+ with NumPy 2, `pip install "pyarrow>=26"` picks up the
  CVE-2026-92287 fix.

## [v1.6.0] - 2026-12-07

**Note: this release was yanked from PyPI on 8 December 2026. Its PyArrow
minimum (`>=23.0.1`) made NumPy 1.x environments, such as DBR 15.4/16.4,
replace their PyArrow with 26, which fails to import with NumPy 1.x. Use
`v1.7.0` or newer.**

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

### Changed
- Allow pyarrow 24.x through 26.x on Python 3.10+ (`pyarrow>=23.0.1,<27`),
  so the wheel installs alongside pyarrow 26, the first release clear of
  CVE-2026-92287. Fresh `[kernel]` installs without their own pyarrow pin now
  resolve pyarrow 26 on Python 3.11+ (25.x on 3.10); pin `pyarrow<24` to stay
  on 23.x. Python 3.9/3.10 have no fixed pyarrow release available;
  upgrade to Python 3.11+ to clear the CVE.

### Updated

- Bundle the kernel's SOCKS proxy support.
- Bundle the kernel's post-quantum TLS key exchange (`X25519MLKEM768`).
  `DATABRICKS_KERNEL_DISABLE_PQC=1` turns it off.

### Fixed

- Session runtime threads now block SIGPIPE. A TLS write after a peer reset no longer kills a Python process that restored the default action (`signal.signal(signal.SIGPIPE, signal.SIG_DFL)`); the write fails with `EPIPE` instead.

## [v1.5.0] - 2026-11-23

### Added
- `ExecutedAsyncStatement.num_modified_rows` and
  `AsyncStatementReader.num_modified_rows` expose cached affected-row counts
  without polling or consuming results.

### Changed
- Buffered fetches, EOF reads and closing drained result handles avoid
  unnecessary Tokio runtime entry and GIL release/reacquisition.
- Reuse successful async completion responses to avoid redundant status
  requests, and avoid redundant telemetry flush tasks during event bursts.

### Updated
- Bundle the kernel's Arrow and Quinn dependency security updates.

### Fixed
- Closing sessions releases transport and OAuth resources, fixing a leak of
  four file descriptors per closed Python session.
- A failed OAuth token request fails session creation immediately without a
  duplicate authentication attempt.
- CloudFetch prefetch continues across page boundaries, preserves complete
  ordered results and responds to cancellation. Nonblocking reads yield on
  lock contention.
- Fetch all pages of inline Arrow results when CloudFetch is disabled on a
  warehouse that supports paged inline delivery.
- Directly completed statements expose affected-row counts without consuming
  the fetched counter row.
- TLS certificate verification errors fail immediately with their underlying
  cause; CloudFetch errors and debug logs omit presigned URL query strings.

## [v1.4.0] - 2026-11-03

### Added
- `ExecutedAsyncStatement.reader()` returns an independent
  `AsyncStatementReader` for status and result reads with the source
  handle's session routing.

### Changed
- Sessions open through the warehouse sessions URL and keep Lakehouse
  Real-Time session affinity for statements they own. Asynchronous
  execution on Real-Time works through the original session and statement
  handle; cross-session polling and fetching are not supported.

### Updated
- Bundle the kernel's `ctutils` 0.4.4 security update.

### Fixed
- Telemetry from statements and result streams that outlive their `Session`
  is flushed instead of dropped, and `Session.close()` waits for a telemetry
  flush only when it closes the last open session for its host.

## [v1.3.0] - 2026-10-23

### Updated
- Bundle the kernel's TLS and runtime dependency security updates.

### Fixed
- Preserve manifest column nullability in empty-result PyArrow schemas when
  no Arrow schema is supplied.

## [v1.2.0] - 2026-10-19

### Added
- The default-enabled `Session(..., enable_geospatial_support=...)` argument
  selects native SRID+WKB Arrow results when enabled and WKT / EWKT strings
  when disabled.
- `Session(..., sea_response_compression_enabled=...)` opts back into HTTP
  compression for bandwidth-constrained SEA connections.

### Changed
- An omitted `telemetry_enabled` allows workspace feature-flag enablement;
  an explicit `True` or `False` still takes precedence.

### Fixed
- Fixed an intermittent hang in `Session.close()` or handle cleanup when a
  runtime worker was forwarding a log record to Python `logging` during
  runtime shutdown.

## [v1.1.0] - 2026-09-23

### Added
- `Session(..., max_connections=...)` configures idle HTTP connections per
  host.

## [v1.0.0] - 2026-08-31

### Fixed
- `ExecutedAsyncStatement.close()` now finalizes async statement telemetry in
  partial-fetch flows.

## [v0.3.0] - 2026-08-28

### Added
- `Session(..., token_cache_enabled=..., token_cache_passphrase=...)` controls
  the encrypted U2M disk cache.
- `Session(..., request_timeout_secs=...)` configures the per-request timeout;
  unset or `0` keeps the kernel default.
- `telemetry_circuit_breaker_enabled`, `telemetry_circuit_breaker_threshold`,
  and `telemetry_circuit_breaker_timeout_ms` configure telemetry failure
  isolation.

### Fixed
- Empty catalog filters for `list_schemas()` and `list_columns()` return empty
  results instead of `InvalidArgument`.
- Explicit synchronous statement close finalizes telemetry after partial
  result consumption.

## [v0.2.1] - 2026-08-24

### Added
- `Session(auth_type="oauth-m2m-jwt", ...)` — OAuth 2.0 machine-to-machine auth using
  a JWT private-key client assertion instead of a client secret. New keyword args
  `jwt_key_file` (required), `jwt_kid` (required), `jwt_passphrase` (optional, for
  encrypted PKCS#8 keys), and `jwt_algorithm` (optional, default `RS256`), alongside
  the existing `client_id` / `oauth_scopes` / `token_url`. Forwards to the kernel's
  `AuthConfig::OAuthM2MPrivateKey`.
- `Session(..., identity_federation_client_id=...)` selects SP-wide Workload
  Identity Federation during mandatory token exchange.
- `Statement.set_row_limit(...)` sets the SEA server-side row cap; passing
  `None` clears it.

## [v0.2.0] - 2026-06-08

**Beta release of the Databricks SQL Kernel (Python binding).**
Ships on PyPI as `databricks-sql-kernel==0.2.0`. Picks up the
kernel-side v0.2.0 behaviour changes (see the root
[`../CHANGELOG.md`](../CHANGELOG.md) — `execute_direct`,
`wait_timeout` removal, `CLOSED`-as-success fix) plus the pyo3-side
fix below. Intended for downstream-driver adoption in
`databricks-sql-connector[kernel]`.

### Fixed
- `auth_type="oauth-u2m"` now defaults scopes to `["sql", "offline_access"]`
  when the caller passes neither `client_id` nor `scopes` (#153). The
  Python binding defaults the U2M client to `databricks-sql-python` (vs.
  the kernel's `databricks-cli`), but that client isn't registered for
  the `all-apis` scope the kernel intrinsically defaults to — so an
  out-of-the-box `Session(auth_type="oauth-u2m")` failed the
  authorization request with `access_denied — Scopes 'all-apis' are not
  assigned to the client databricks-sql-python`. Defaults now match
  `PYSQL_OAUTH_SCOPES` in the standalone Thrift connector, restoring
  `use_kernel=True` parity. A caller-supplied `client_id` or `scopes` is
  still honoured verbatim.

## [v0.1.2] - 2026-06-06

Initial public release of the Python binding.

### Added
- Python bindings published to PyPI as `databricks-sql-kernel`.
- abi3 wheels for Linux (manylinux_2_28 x86_64/aarch64), macOS
  (x86_64/arm64), and Windows (x86_64), plus a source distribution.
- pyo3-based bridge over the Rust kernel's async public API with PyArrow
  interop for result batches.
