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
- `ProxyConfig.url`, the Rust ADBC driver's `adbc.databricks.proxy.url`,
  `HTTPS_PROXY` and `ALL_PROXY` accept SOCKS4 and SOCKS5 proxy URLs.
- Custom credentials providers: `AuthConfig::External` and the C ABI
  `kernel_session_config_set_auth_external` call the caller's provider for the
  auth headers of every request, so the host can refresh credentials.
- Kerberos (`Proxy-Authorization: Negotiate`) authentication to HTTP proxies via `ProxyConfig::auth` / `ProxyAuth::Negotiate` and the C ABI setter `kernel_session_config_set_proxy_negotiate`, behind the non-default cargo feature `proxy-negotiate`. On Linux it loads MIT Kerberos (`libgssapi_krb5.so.2`) only when used, so builds with the feature still run without it.
- Volume `PUT`, `GET` and `REMOVE`: with `StatementSpec::volume` set, executing
  a statement the server marks as a Volume operation also runs its file
  transfer. Local paths, with symlinks resolved, must be inside the caller's
  allowed directories. A transfer fails after `HttpConfig::request_timeout`
  without progress. On Unix a GET can also write into an existing pipe or
  character device as the download arrives.
- Configure the Arrow result LZ4 session default with `ResultConfig.lz4_compression_enabled`
  (client config key `lz4_compression_enabled`) and override it with `StatementSpec::lz4_compression`.
  ADBC exposes the default through `adbc.databricks.enable_query_result_lz4_compression`.
- C ABI: `kernel_statement_set_volume_options`, the
  `kernel_*_is_volume_operation` flags, and `kernel_get_last_error_code` /
  `_local_os_error` / `_local_path`.
- ADBC: the `adbc.databricks.statement.staging_allowed_local_paths` statement
  option runs Volume transfers. The driver takes no upload bytes, so a
  `PUT '__input_stream__'` fails with `InvalidArguments`.

### Changed

- Proxy credentials are redacted from proxy URLs in errors, logs and `Debug`
  output.
- `client::ProxyConfig`, the advanced HTTP-client proxy settings, has a new `auth` field and is now `#[non_exhaustive]`. Code that builds it with a struct literal must start from `ProxyConfig::default()` and assign fields.
- `Error` and `ResultManifest` have new public fields (`local_error`,
  `is_volume_operation`). Code that builds them with struct literals must set them.
- `tls-rustls` builds offer the post-quantum key exchange `X25519MLKEM768`
  first, using aws-lc-rs as the rustls crypto provider.
  `DATABRICKS_KERNEL_DISABLE_PQC=1` turns it off.
- The Rust ADBC driver uses the `tls-rustls` backend, so it offers
  `X25519MLKEM768` on every platform and no longer links the system OpenSSL.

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
