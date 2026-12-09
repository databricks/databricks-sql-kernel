// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! HTTP client implementation for Databricks SQL API.
//!
//! This module provides a low-level HTTP client with:
//! - Connection pooling
//! - Idempotency-aware retry with exponential backoff and jitter
//! - `Retry-After` header support
//! - Per-category retry configuration
//! - Bearer token authentication
//! - Configurable timeouts

use crate::auth::AuthProvider;
use crate::client::proxy_negotiate::{is_proxy_auth_required, next_redirect, NegotiateSource};
use crate::client::retry::{
    calculate_backoff, is_certificate_verification_failure, is_socks_authentication_failure,
    RequestCategory, RequestType, RetryConfig, RetryStrategy,
};
use crate::kernel_error::{Error, Result};
use crate::klog::{debug, warn};
use crate::types::sea::ServiceError;
use reqwest::{Client, NoProxy, Proxy, Request, Response};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// Build an `Error` for a transport-level non-2xx HTTP response, parsing
/// the SEA error envelope out of the response body when present.
///
/// The SEA REST API returns a JSON error body — either a bare
/// `{"error_code", "message", "sql_state"}` ([`ServiceError`]) or a
/// `{"error": {...}}` wrapper. Mirrors the statement-level path
/// (`sea.rs terminal_outcome`) so transport-level failures surface the
/// structured `error_code` / `sql_state` instead of only the raw body
/// stuffed into the message. Falls back to `context` (the raw body) as
/// the message when the body isn't a recognised envelope.
///
/// `context` is a caller-supplied prefix (e.g. "HTTP 400" / retry-timeout
/// detail) folded into the message so existing diagnostics are preserved.
fn http_error(status: u16, body: &str, context: impl std::fmt::Display) -> Error {
    #[derive(serde::Deserialize)]
    struct ErrorWrapper {
        error: ServiceError,
    }
    // Parse the body once into a `Value`, then try both envelope shapes
    // off it (bare `ServiceError`, then the `{"error": ...}` wrapper) —
    // avoids re-walking the raw string twice.
    let svc: Option<ServiceError> = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| {
            serde_json::from_value::<ServiceError>(v.clone())
                .ok()
                .filter(|e| e.error_code.is_some() || e.message.is_some() || e.sql_state.is_some())
                .or_else(|| {
                    serde_json::from_value::<ErrorWrapper>(v)
                        .ok()
                        .map(|w| w.error)
                })
        });

    let mut err = Error::from_http_status(status);
    match svc {
        Some(svc) => {
            let error_code = svc.error_code.as_deref().filter(|s| !s.is_empty());
            // Prefer the server's structured message. If it's absent but
            // an error_code is present, synthesize a readable message
            // rather than folding the raw JSON body in. Only fall back to
            // the raw body when neither is available.
            let msg = match (svc.message.as_deref(), error_code) {
                (Some(m), _) => m.to_string(),
                (None, Some(ec)) => format!("server returned error_code {ec}"),
                (None, None) => body.to_string(),
            };
            err = err.message(format!("{context}: {msg}"));
            if let Some(ec) = error_code {
                err = err.with_error_code(ec);
            }
            // SQL state: explicit field (must be the canonical 5-char
            // shape — same predicate as terminal_outcome, so we don't
            // surface junk like "X" or "garbage"), else the
            // "SQLSTATE: XXXXX" pattern in the message.
            let sql_state = svc
                .sql_state
                .filter(|s| s.len() == 5)
                .or_else(|| crate::kernel_error::extract_sqlstate_from_message(&msg));
            if let Some(s) = sql_state {
                err = err.with_sql_state(s);
            }
        }
        None => {
            // Not a recognised envelope — preserve today's behavior
            // (raw body folded into the message).
            err = err.message(format!("{context}: {body}"));
        }
    }
    err
}

/// Proxy URL schemes accepted in [`ProxyConfig::url`]. `socks4` and `socks5`
/// resolve the target host locally; `socks4a` and `socks5h` let the proxy
/// resolve it. Bare `socks://` is rejected because drivers disagree on its
/// DNS mode.
const PROXY_URL_SCHEMES: &[&str] = &["http", "https", "socks4", "socks4a", "socks5", "socks5h"];

/// `url` with any `userinfo@` replaced by `***@`, for logs and errors.
///
/// Everything up to the last `@` is treated as userinfo, so a credential
/// containing an unencoded `/`, `?` or `#` is still hidden. A `scheme://`
/// prefix is kept only when it is a syntactically valid scheme, so a `://`
/// inside unencoded credentials can't expose the part before it.
fn redact_proxy_url(url: &str) -> String {
    let authority = url
        .find("://")
        .filter(|&i| is_uri_scheme(&url[..i]))
        .map_or(0, |i| i + 3);
    match url[authority..].rfind('@') {
        Some(at) => format!("{}***{}", &url[..authority], &url[authority + at..]),
        None => url.to_string(),
    }
}

/// RFC 3986 scheme syntax: a letter, then letters, digits, `+`, `-` or `.`.
fn is_uri_scheme(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

/// Configuration for HTTP proxy.
///
/// When `url` is set, the driver uses the specified proxy for all requests,
/// overriding `HTTP_PROXY`/`HTTPS_PROXY` environment variables. When `url`
/// is `None`, reqwest's default behavior applies (reads env vars automatically).
///
/// `ProxyConfig` is `#[non_exhaustive]`: outside this crate, start from
/// [`ProxyConfig::default`] and assign the fields you need.
#[non_exhaustive]
#[derive(Clone, Default)]
pub struct ProxyConfig {
    /// Proxy URL (e.g., "http://proxy.corp.example.com:8080" or
    /// "socks5h://proxy.corp.example.com:1080"). Accepted schemes are
    /// `http`, `https`, `socks4`, `socks4a`, `socks5` and `socks5h`.
    /// When set, overrides HTTP_PROXY/HTTPS_PROXY environment variables.
    pub url: Option<String>,
    /// Username for proxy authentication.
    pub username: Option<String>,
    /// Password for proxy authentication.
    ///
    /// Note: This is a sensitive value. It is redacted in `Debug` output.
    pub password: Option<String>,
    /// Comma-separated list of hosts/domains to bypass the proxy
    /// (e.g., "localhost,*.internal.corp,.example.com").
    pub bypass_hosts: Option<String>,
    /// Proxy authentication scheme (Basic/none or Negotiate).
    pub auth: crate::config::ProxyAuth,
}

impl std::fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("url", &self.url.as_deref().map(redact_proxy_url))
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("bypass_hosts", &self.bypass_hosts)
            .field("auth", &self.auth)
            .finish()
    }
}

/// Configuration for TLS behavior.
///
/// All fields default to the most secure settings (`None` = use defaults).
/// Relaxing any of these options should only be done in development/testing
/// environments.
#[derive(Clone, Default)]
pub struct TlsConfig {
    /// Enable TLS for connections. When `false`, allows plain HTTP.
    /// Default: true (TLS enabled).
    pub enabled: Option<bool>,
    /// Accept self-signed server certificates.
    ///
    /// Note: reqwest does not distinguish between "self-signed only" and
    /// "fully unvalidated". Setting this to `true` actually disables ALL
    /// certificate validation (CA trust, expiration, etc.) via
    /// `danger_accept_invalid_certs(true)`.
    /// Default: false.
    pub allow_self_signed: Option<bool>,
    /// Don't verify that the certificate hostname matches the server.
    /// Works under both the `tls-native` (delegates to native-tls's
    /// `danger_accept_invalid_hostnames`) and `tls-rustls` (installs
    /// reqwest's `IgnoreHostname` verifier) backends. **Insecure** —
    /// for dev/test only.
    /// Default: false.
    pub allow_hostname_mismatch: Option<bool>,
    /// Path to a PEM-encoded CA certificate file to add to the trust
    /// store. Internal-only — the public [`crate::config::TlsConfig`]
    /// surface does not expose a path-based loader; the only public
    /// path to a custom CA is `custom_ca_cert: Vec<u8>` (mapped to
    /// `trusted_certificate_pem` below). Direct-Rust kernel consumers
    /// that need file-based loading can construct an
    /// [`HttpClientConfig`] manually.
    pub trusted_certificate_path: Option<String>,
    /// PEM-encoded CA certificate bytes to add to the trust store.
    /// Populated from the public [`crate::config::TlsConfig::custom_ca_cert`]
    /// field — foreign-language wrappers (napi-rs `Buffer`, pyo3
    /// `bytes`) pass the cert in-memory without needing a tempfile
    /// shim.
    ///
    /// When BOTH `trusted_certificate_path` AND
    /// `trusted_certificate_pem` are set on an internally-constructed
    /// `HttpClientConfig`, the file is loaded first and then the
    /// in-memory PEM is added as an additional root. From the public
    /// surface only the in-memory variant is reachable (the path
    /// field has no public projection), so the "both set" case is
    /// unreachable for `SessionBuilder` callers today.
    pub trusted_certificate_pem: Option<Vec<u8>>,
    /// PEM-encoded client certificate (leaf + optional intermediates)
    /// for mutual TLS. Populated from
    /// [`crate::config::TlsConfig::client_cert_pem`]. Paired with
    /// [`Self::client_key_pem`]; the builder rejects one-without-the-
    /// other.
    pub client_cert_pem: Option<Vec<u8>>,
    /// PEM-encoded private key for the mTLS client certificate.
    /// Populated from [`crate::config::TlsConfig::client_key_pem`].
    /// Secret material — redacted in `Debug`.
    pub client_key_pem: Option<Vec<u8>>,
}

/// The revocation mode for a client, from the public options: `None` when checking is
/// off, otherwise `Some(accept_undetermined)`.
pub(crate) fn revocation_mode(
    check: Option<bool>,
    accept_undetermined: Option<bool>,
) -> Option<bool> {
    (check == Some(true)).then(|| accept_undetermined == Some(true))
}

/// The reason a revocation request cannot be honoured on this build, or `None` when it can.
/// Revocation is implemented only on Windows with `tls-rustls`. Pure, so every platform and
/// backend combination is testable on any host.
pub(crate) fn revocation_unsupported_message(windows: bool, rustls: bool) -> Option<&'static str> {
    match (windows, rustls) {
        (true, true) => None,
        (true, false) => {
            Some("TLS certificate revocation checking requires the tls-rustls backend")
        }
        (false, _) => Some("TLS certificate revocation checking is supported only on Windows"),
    }
}

/// Rejects a revocation request that this platform or backend cannot honour, with
/// `InvalidArgument`. `allow_self_signed` turns revocation off, so it is not an error.
pub(crate) fn check_revocation_support(tls: &TlsConfig, revocation: Option<bool>) -> Result<()> {
    if revocation.is_none() || tls.allow_self_signed == Some(true) {
        return Ok(());
    }
    match revocation_unsupported_message(cfg!(windows), cfg!(feature = "tls-rustls")) {
        Some(message) => Err(Error::invalid_argument().message(message)),
        None => Ok(()),
    }
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Mirrors the redacting Debug on the public
        // `crate::config::TlsConfig`. The PEM bytes themselves aren't
        // secret, but dumping a multi-kB blob into every `?http_client`
        // tracing span is unhelpful, and a future field that DOES hold
        // secret material (mTLS client_key, etc.) finds the redacting
        // pattern already in place.
        f.debug_struct("TlsConfig")
            .field("enabled", &self.enabled)
            .field("allow_self_signed", &self.allow_self_signed)
            .field("allow_hostname_mismatch", &self.allow_hostname_mismatch)
            .field("trusted_certificate_path", &self.trusted_certificate_path)
            .field(
                "trusted_certificate_pem",
                &self
                    .trusted_certificate_pem
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            .field(
                "client_cert_pem",
                &self
                    .client_cert_pem
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            // Private key is secret material — never render length or
            // contents, only presence.
            .field(
                "client_key_pem",
                &self.client_key_pem.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl TlsConfig {
    /// Project the public [`crate::config::TlsConfig`] onto the internal
    /// HTTP-client TLS struct. Public fields land on their internal
    /// counterparts; internal-only fields (`enabled`,
    /// `trusted_certificate_path`) stay at their defaults.
    ///
    /// `accept_self_signed` / `skip_hostname_verification` map a
    /// `bool` from the public surface to `Some(bool)` — including
    /// `Some(false)` for the strict path. The internal `Option<bool>`
    /// shape preserves the "field unset → use backend default"
    /// semantics for in-tree consumers that don't go through the
    /// public projection, while still letting a public caller
    /// **force-disable** a permissive mode if a future internal
    /// default were ever to flip lenient. Cost: an extra `Some(false)`
    /// in `RUST_LOG=debug` output for default sessions.
    pub fn from_public(cfg: &crate::config::TlsConfig) -> Self {
        Self {
            enabled: None,
            allow_self_signed: Some(cfg.accept_self_signed),
            allow_hostname_mismatch: Some(cfg.skip_hostname_verification),
            trusted_certificate_path: None,
            trusted_certificate_pem: cfg.custom_ca_cert.clone(),
            client_cert_pem: cfg.client_cert_pem.clone(),
            client_key_pem: cfg.client_key_pem.clone(),
        }
    }
}

/// Configuration for the HTTP client.
#[derive(Debug, Clone)]
pub struct HttpClientConfig {
    /// Whether authenticated SEA requests may negotiate HTTP response compression.
    pub sea_response_compression_enabled: bool,
    /// Connection timeout duration.
    pub connect_timeout: Duration,
    /// Total request timeout. Despite the historical field name, this is
    /// passed to [`reqwest::ClientBuilder::timeout`], not `read_timeout`.
    pub read_timeout: Duration,
    /// Maximum number of idle connections per host.
    pub max_connections_per_host: usize,
    /// User agent string.
    pub user_agent: String,
    /// Proxy configuration.
    pub proxy: ProxyConfig,
    /// TLS configuration.
    pub tls: TlsConfig,
    /// Databricks organization ID for multi-tenant workspace routing.
    /// When set, sent as the `x-databricks-org-id` header on all authenticated requests.
    pub org_id: Option<String>,
    /// Extra headers applied to every request, before the kernel's own
    /// `Authorization` / `x-databricks-org-id` (which are added last and
    /// therefore win). A caller `User-Agent` here is folded into the
    /// effective UA at construction (it **replaces** the base UA, then is
    /// removed from this list). Populated from
    /// [`crate::config::HttpConfig::custom_headers`]; see its docs for
    /// the full precedence / reserved-name rules.
    pub custom_headers: Vec<(String, String)>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            sea_response_compression_enabled: false,
            connect_timeout: Duration::from_secs(30),
            read_timeout: Duration::from_secs(60),
            max_connections_per_host: 100,
            // This kernel-specific prefix is allow-listed by
            // databricks.sqlexecapi.known_driver_prefixes, which enables
            // INLINE_OR_EXTERNAL_LINKS while preserving accurate attribution.
            user_agent: format!("DatabricksSQLKernel/{}", env!("CARGO_PKG_VERSION")),
            proxy: ProxyConfig::default(),
            tls: TlsConfig::default(),
            org_id: None,
            custom_headers: Vec::new(),
        }
    }
}

/// Build a reqwest mTLS client [`Identity`](reqwest::Identity) from a
/// PEM client certificate and private key.
///
/// The two TLS backends expose different reqwest constructors (gated
/// opposite to one another in `reqwest::tls`), so this is
/// feature-gated:
///
/// - **`tls-native`**: `Identity::from_pkcs8_pem(cert, key)` takes the
///   certificate chain and a PKCS#8 private key as two separate
///   buffers.
/// - **`tls-rustls`**: `Identity::from_pem(buf)` expects a single PEM
///   blob holding the private key followed by the certificate chain.
///   We concatenate `key || cert` (key first) and hand it over.
///
/// The `compile_error!` guards in `src/lib.rs` guarantee exactly one
/// of the two features is active, so the two arms are mutually
/// exclusive and one always compiles.
#[cfg(feature = "tls-native")]
fn build_mtls_identity(cert_pem: &[u8], key_pem: &[u8]) -> Result<reqwest::Identity> {
    reqwest::Identity::from_pkcs8_pem(cert_pem, key_pem).map_err(|e| {
        Error::invalid_argument().message(format!(
            "Invalid mTLS client certificate/key in TlsConfig.client_cert_pem/client_key_pem: {e}"
        ))
    })
}

#[cfg(feature = "tls-rustls")]
fn build_mtls_identity(cert_pem: &[u8], key_pem: &[u8]) -> Result<reqwest::Identity> {
    use rustls::crypto::CryptoProvider;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::sign::CertifiedKey;

    let invalid = |e: &dyn std::fmt::Display| {
        Error::invalid_argument().message(format!(
            "Invalid mTLS client certificate/key in TlsConfig.client_cert_pem/client_key_pem: {e}"
        ))
    };
    // reqwest checks only the PEM framing here and loads the key when the client
    // is built, where a failure is a bare "builder error". Loading it now with the
    // provider reqwest uses gives the error tls-native reports.
    let certs = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| invalid(&e))?;
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| invalid(&e))?;
    let provider = CryptoProvider::get_default()
        .ok_or_else(|| Error::internal().message("no rustls crypto provider is installed"))?;
    CertifiedKey::from_der(certs, key, provider).map_err(|e| invalid(&e))?;

    // rustls's `from_pem` wants key + cert in one PEM buffer.
    let mut combined = Vec::with_capacity(key_pem.len() + cert_pem.len() + 1);
    combined.extend_from_slice(key_pem);
    // Guard against a missing trailing newline between the two PEM
    // blocks, which would glue `-----END ... KEY----------BEGIN ...`
    // together and break parsing.
    if !key_pem.ends_with(b"\n") {
        combined.push(b'\n');
    }
    combined.extend_from_slice(cert_pem);
    reqwest::Identity::from_pem(&combined).map_err(|e| invalid(&e))
}

/// Test hook: the proxy URL of each client whose [`ReusableTls`] was loaded.
#[cfg(test)]
static TLS_LOADS: std::sync::Mutex<Vec<Option<String>>> = std::sync::Mutex::new(Vec::new());

/// The token-independent, costly part of a Negotiate client's TLS setup. It
/// is loaded once per [`DatabricksHttpClient`] and shared by its first client
/// and every proxy-407 rebuild, so a rebuild only creates a client with the
/// new token instead of reloading the system trust store. It comes from the
/// same [`TlsConfig`] settings as reqwest's own setup, with the same result.
#[derive(Clone)]
struct ReusableTls {
    /// The connector, built with the native-tls calls reqwest 0.12 makes for
    /// these settings: system roots, custom CAs, mTLS identity, verification
    /// flags and SNI. reqwest's `http2` and `native-tls-alpn` are off, so it
    /// sets no ALPN.
    #[cfg(feature = "tls-native")]
    connector: native_tls::TlsConnector,
    /// The OS trust store, which `rustls-tls-native-roots` otherwise reloads
    /// on every build. reqwest still builds the rest of the rustls setup.
    #[cfg(feature = "tls-rustls")]
    system_roots: Vec<reqwest::Certificate>,
    /// With revocation on: the whole rustls config, as
    /// [`super::tls_revocation::client_config`] builds it (session resumption
    /// off, so clients share no session state).
    #[cfg(all(windows, feature = "tls-rustls"))]
    revocation: Option<rustls::ClientConfig>,
}

impl std::fmt::Debug for ReusableTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReusableTls")
    }
}

/// Built at the first Negotiate client build; `None` keeps reqwest's own setup.
type SharedTls = OnceLock<Option<ReusableTls>>;

impl ReusableTls {
    /// `None` for a custom CA bundle that native-tls and reqwest would parse
    /// differently: that client keeps reqwest's own TLS setup.
    /// `revocation` is the effective mode; this backend rejects it at open.
    #[cfg(feature = "tls-native")]
    fn load(config: &TlsConfig, _revocation: Option<bool>) -> Result<Option<Self>> {
        let mut tls = native_tls::TlsConnector::builder();
        tls.danger_accept_invalid_hostnames(config.allow_hostname_mismatch.unwrap_or(false))
            .danger_accept_invalid_certs(config.allow_self_signed.unwrap_or(false))
            .use_sni(true)
            .disable_built_in_roots(false);
        let file = match &config.trusted_certificate_path {
            Some(path) => Some(std::fs::read(path).map_err(|e| {
                Error::invalid_argument()
                    .message(format!("Failed to read TLS certificate '{path}': {e}"))
            })?),
            None => None,
        };
        for pem in file.iter().chain(&config.trusted_certificate_pem) {
            // reqwest reads only `CERTIFICATE` blocks and OpenSSL also reads
            // other labels, so the same count means the same certificates.
            let (Ok(certs), Ok(expected)) = (
                native_tls::Certificate::stack_from_pem(pem),
                reqwest::Certificate::from_pem_bundle(pem),
            ) else {
                return Ok(None);
            };
            if certs.len() != expected.len() {
                return Ok(None);
            }
            for cert in certs {
                tls.add_root_certificate(cert);
            }
        }
        if let (Some(cert), Some(key)) = (&config.client_cert_pem, &config.client_key_pem) {
            tls.identity(native_tls::Identity::from_pkcs8(cert, key).map_err(|e| {
                Error::invalid_argument().message(format!(
                    "Invalid mTLS client certificate/key in TlsConfig.client_cert_pem/client_key_pem: {e}"
                ))
            })?);
        }
        let connector = tls.build().map_err(|e| {
            Error::invalid_argument().message(format!("Failed to create HTTP client: {e}"))
        })?;
        Ok(Some(Self { connector }))
    }

    /// `revocation` is the effective mode (Windows only; rejected at open elsewhere).
    #[cfg(feature = "tls-rustls")]
    fn load(config: &TlsConfig, revocation: Option<bool>) -> Result<Option<Self>> {
        #[cfg(windows)]
        if let Some(accept_undetermined) = revocation {
            let config = super::tls_revocation::client_config(config, accept_undetermined)?;
            return Ok(Some(Self {
                system_roots: Vec::new(),
                revocation: Some(config),
            }));
        }
        let _ = (config, revocation);
        let loaded = rustls_native_certs::load_native_certs();
        let mut store = rustls::RootCertStore::empty();
        let (mut system_roots, mut invalid) = (Vec::new(), 0);
        for cert in loaded.certs {
            // Like reqwest, skip certificates rustls cannot use as roots.
            if store.add(cert.clone()).is_err() {
                invalid += 1;
                continue;
            }
            system_roots.push(reqwest::Certificate::from_der(&cert).map_err(|e| {
                Error::invalid_argument().message(format!("Failed to create HTTP client: {e}"))
            })?);
        }
        if system_roots.is_empty() && invalid > 0 {
            return Err(Error::invalid_argument().message(
                "Failed to create HTTP client: zero valid certificates found in native root store",
            ));
        }
        Ok(Some(Self {
            system_roots,
            #[cfg(windows)]
            revocation: None,
        }))
    }

    fn apply(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        #[cfg(all(windows, feature = "tls-rustls"))]
        if let Some(config) = &self.revocation {
            return builder.use_preconfigured_tls(config.clone());
        }
        #[cfg(feature = "tls-native")]
        let builder = builder.use_preconfigured_tls(self.connector.clone());
        #[cfg(feature = "tls-rustls")]
        let builder = self.system_roots.iter().cloned().fold(
            builder.tls_built_in_native_certs(false),
            reqwest::ClientBuilder::add_root_certificate,
        );
        builder
    }
}

/// HTTP client for communicating with Databricks SQL endpoints.
///
/// This client handles:
/// - Connection pooling (via reqwest)
/// - Idempotency-aware retry with exponential backoff, jitter, and Retry-After
/// - Per-category retry configuration with global defaults
/// - Bearer token authentication (set via two-phase initialization)
/// - User-Agent header injection
///
/// ## Two-Phase Initialization
///
/// The client uses `OnceLock` for auth provider to avoid circular dependencies:
/// OAuth providers need the HTTP client to fetch tokens, but the HTTP client
/// traditionally required auth at construction. The solution:
///
/// 1. Create the HTTP client first (no auth)
/// 2. Create the auth provider (can use the HTTP client)
/// 3. Set auth on the HTTP client via `set_auth_provider()`
///
/// OAuth providers use `execute_without_auth()` for token endpoint calls
/// (which authenticate via form-encoded credentials, not Bearer tokens).
#[derive(Debug)]
pub struct DatabricksHttpClient {
    client: Client,
    /// Replaces `client` for new requests once a Negotiate proxy `407` made
    /// the kernel rebuild it with a fresh token (its pool keeps that tunnel).
    negotiate_client: std::sync::RwLock<Option<Client>>,
    /// With Negotiate, the TLS setup shared by every client build.
    negotiate_tls: Arc<SharedTls>,
    config: HttpClientConfig,
    auth_provider: OnceLock<Arc<dyn AuthProvider>>,
    retry_configs: HashMap<RequestCategory, RetryConfig>,
    revocation: Option<bool>,
}

impl DatabricksHttpClient {
    /// Creates a new HTTP client with the given configuration and per-category retry configs.
    ///
    /// Auth provider must be set separately via `set_auth_provider()` before
    /// calling `execute()`. Use `execute_without_auth()` for requests that
    /// don't need authentication (e.g., OAuth token endpoint calls).
    ///
    /// With Negotiate, this creates the first token on the caller's thread
    /// with no deadline. Async callers should use [`Session::open`](crate::Session::open),
    /// which creates it off the async workers within the request timeout.
    pub fn new(
        config: HttpClientConfig,
        retry_configs: HashMap<RequestCategory, RetryConfig>,
    ) -> Result<Self> {
        Self::with_revocation(config, retry_configs, None)
    }

    /// Like [`Self::new`], with a revocation policy applied to every connection this client
    /// makes. The policy is kept outside [`TlsConfig`], so that struct keeps its published
    /// shape.
    ///
    /// With Negotiate, this creates the first token on the caller's thread
    /// with no deadline. Async callers should use [`Session::open`](crate::Session::open),
    /// which bounds token creation by the request timeout.
    pub(crate) fn with_revocation(
        mut config: HttpClientConfig,
        retry_configs: HashMap<RequestCategory, RetryConfig>,
        revocation: Option<bool>,
    ) -> Result<Self> {
        // Fold any caller-supplied `User-Agent` custom header into the
        // effective UA, and remove it from `custom_headers` so it isn't
        // re-applied per-request.
        //
        // A caller `User-Agent` **replaces** the kernel's base UA
        // entirely: the effective UA becomes the caller string verbatim
        // (e.g. the connector's composed `PyDatabricksSqlConnector/x
        // (entry)`), with no `DatabricksSQLKernel/...` prefix. This is
        // intentional — it gives the SEA server an accurate driver
        // identity for query-source attribution (the appended-prefix shape
        // matched none of the gateway's `parseUserAgent` patterns and was
        // recorded as driver="other").
        //
        // PRECONDITION: the caller's UA prefix MUST be present in the
        // gateway's `databricks.sqlexecapi.known_driver_prefixes` SAFE
        // flag. The server gates the `INLINE_OR_EXTERNAL_LINKS` result
        // disposition (which the kernel relies on for single-response
        // chunk links / parallel downloads) on a `startsWith` prefix match
        // of that flag; a UA whose prefix is not allow-listed is rejected
        // with HTTP 400 "not a supported disposition" / redirected to
        // Thrift. `PyDatabricksSqlConnector` is allow-listed for this
        // reason. The base UA below remains `DatabricksSQLKernel/...`
        // so requests with NO caller UA still pass the gate.
        //
        // Last UA wins if a caller somehow set several.
        if let Some(caller_ua) = config
            .custom_headers
            .iter()
            .rfind(|(n, _)| n.eq_ignore_ascii_case("user-agent"))
            .map(|(_, v)| v.clone())
        {
            config
                .custom_headers
                .retain(|(n, _)| !n.eq_ignore_ascii_case("user-agent"));
            let caller_ua = caller_ua.trim();
            // Guard against a pathologically large UA on every request.
            // 1 KiB is far above any legitimate `product/version (entry)`
            // string; truncate (don't reject) so an over-long entry
            // degrades gracefully rather than failing the session.
            const MAX_UA: usize = 1024;
            let caller_ua = if caller_ua.len() > MAX_UA {
                warn!(
                    len = caller_ua.len(),
                    "caller User-Agent exceeds {MAX_UA} bytes; truncating"
                );
                // Truncate on a UTF-8 char boundary at or below the limit so
                // the byte slice can never split a multi-byte codepoint
                // (which would panic).
                let mut end = MAX_UA;
                while end > 0 && !caller_ua.is_char_boundary(end) {
                    end -= 1;
                }
                &caller_ua[..end]
            } else {
                caller_ua
            };
            // An empty/whitespace-only caller UA is ignored — keep the
            // base UA rather than blanking the identity.
            if !caller_ua.is_empty() {
                config.user_agent = caller_ua.to_string();
            }
        }

        // Validate the remaining custom headers up front so a malformed
        // name/value fails at session-open rather than on every request
        // build (where it would surface as a confusing per-request
        // error). Reserved names are still dropped at request time; we
        // only reject structurally-invalid headers here.
        for (name, value) in &config.custom_headers {
            reqwest::header::HeaderName::try_from(name.as_str()).map_err(|e| {
                Error::invalid_argument()
                    .message(format!("invalid custom HTTP header name {name:?}: {e}"))
            })?;
            reqwest::header::HeaderValue::try_from(value.as_str()).map_err(|e| {
                Error::invalid_argument().message(format!(
                    "invalid custom HTTP header value for {name:?}: {e}"
                ))
            })?;
        }

        // `allow_self_signed` turns revocation off, so the effective mode is what this client
        // stores and what the telemetry cache keys on. `build_reqwest_client` applies the same rule.
        let revocation = revocation.filter(|_| config.tls.allow_self_signed != Some(true));

        // Follow redirects for normal traffic (reqwest's default policy).
        // `read_timeout` is a historical name; reqwest applies it as the
        // total deadline from connect through response-body completion.
        let negotiate_tls = Arc::new(SharedTls::new());
        let client = Self::build_reqwest_client(
            &config,
            Self::redirect_policy(&config),
            revocation,
            Some(config.read_timeout),
            Self::shared_tls(&config, &negotiate_tls),
        )?;

        // Surface which TLS backend was compiled in so oncall debugging
        // a handshake / unknown-CA report can tell at a glance whether
        // this binary is on native-tls or rustls. Both read the OS system
        // CA store (rustls via `rustls-tls-native-roots`, which also keeps
        // the Mozilla webpki-roots as a fallback — see odbc#323), but the
        // two stacks still differ on cert validation behavior, OCSP, and
        // TLS 1.3 quirks.
        debug!(
            tls_backend = if cfg!(feature = "tls-rustls") {
                "rustls"
            } else {
                "native-tls"
            },
            "DatabricksHttpClient initialised"
        );

        Ok(Self {
            client,
            negotiate_client: std::sync::RwLock::new(None),
            negotiate_tls,
            config,
            auth_provider: OnceLock::new(),
            retry_configs,
            revocation,
        })
    }

    /// [`Self::with_revocation`] for async callers: with Negotiate the first
    /// token is created off the async workers (GSSAPI may contact the KDC; a
    /// token callback may block), within the request timeout
    /// (`read_timeout`), like a token rebuilt after a 407. Default proxy auth
    /// builds inline.
    ///
    /// A token call that times out keeps its blocking thread until it
    /// returns: a GSSAPI or callback call cannot be cancelled.
    pub(crate) async fn with_revocation_async(
        config: HttpClientConfig,
        retry_configs: HashMap<RequestCategory, RetryConfig>,
        revocation: Option<bool>,
    ) -> Result<Self> {
        if matches!(config.proxy.auth, crate::config::ProxyAuth::Default) {
            return Self::with_revocation(config, retry_configs, revocation);
        }
        let budget = config.read_timeout;
        let task = tokio::task::spawn_blocking(move || {
            Self::with_revocation(config, retry_configs, revocation)
        });
        match tokio::time::timeout(budget, task).await {
            Ok(joined) => joined.map_err(|e| {
                Error::internal().message(format!("Negotiate token task failed: {e}"))
            })?,
            Err(_) => Err(Error::timeout()
                .message(format!(
                    "Negotiate proxy authentication timed out: no token within the {budget:?} \
                     request timeout"
                ))
                .with_retryable(false)),
        }
    }

    /// Build a `reqwest::Client` from `config` with the given redirect policy
    /// and total request timeout.
    ///
    /// Factored out of `new()` so tenant discovery can obtain a client that
    /// does NOT follow redirects (to read the first `/aad/auth` hop's
    /// `Location`) while still honouring the workspace's TLS, proxy, timeout,
    /// and user-agent configuration.
    ///
    /// `tls` (Negotiate only) is loaded at the first build and reused after.
    fn build_reqwest_client(
        config: &HttpClientConfig,
        redirect: reqwest::redirect::Policy,
        revocation: Option<bool>,
        timeout: Option<Duration>,
        tls: Option<&SharedTls>,
    ) -> Result<Client> {
        check_revocation_support(&config.tls, revocation)?;
        #[cfg(feature = "tls-rustls")]
        super::tls_provider::install();
        let mut builder = Client::builder()
            .connect_timeout(config.connect_timeout)
            .pool_max_idle_per_host(config.max_connections_per_host)
            .user_agent(&config.user_agent)
            .redirect(redirect);
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        // reqwest defaults to native-tls when any crate in the build enables it.
        #[cfg(feature = "tls-rustls")]
        {
            builder = builder.use_rustls_tls();
        }

        // Negotiate tokens ride only on an HTTPS CONNECT. Keep the client HTTPS-only
        // even when TLS is disabled; this also covers requests made through `inner()`.
        if !matches!(config.proxy.auth, crate::config::ProxyAuth::Default) {
            builder = builder.https_only(true);
        }

        // Apply TLS configuration
        if config.tls.enabled == Some(false) {
            if matches!(config.proxy.auth, crate::config::ProxyAuth::Default) {
                builder = builder.https_only(false);
            }
            warn!("TLS is disabled — plain HTTP is permitted where proxy authentication allows");
        }

        // reqwest does not support accepting only self-signed certs while still
        // validating the trust chain — danger_accept_invalid_certs(true) disables
        // ALL certificate validation (CA trust, expiration, etc.). Attach
        // `org_id` to the warning so a central log store can attribute the
        // relaxation back to the workspace that opted in.
        if config.tls.allow_self_signed.unwrap_or(false) {
            warn!(
                org_id = ?config.org_id,
                "TLS certificate validation is disabled — this is insecure and should only be used in development. Note: reqwest does not distinguish self-signed from fully unvalidated; this disables ALL certificate validation."
            );
            builder = builder.danger_accept_invalid_certs(true);
        }

        if config.tls.allow_hostname_mismatch.unwrap_or(false) {
            warn!(
                org_id = ?config.org_id,
                "TLS hostname verification is disabled — this is insecure and should only be used in development"
            );
            builder = builder.danger_accept_invalid_hostnames(true);
        }

        if let Some(ref cert_path) = config.tls.trusted_certificate_path {
            let pem = std::fs::read(cert_path).map_err(|e| {
                Error::invalid_argument().message(format!(
                    "Failed to read TLS certificate '{}': {}",
                    cert_path, e
                ))
            })?;
            // `from_pem_bundle` (not `from_pem`) so a concatenated
            // root + intermediate bundle loads every certificate.
            // Under `tls-native`, the single-cert `from_pem` would
            // silently drop everything past the first `-----END
            // CERTIFICATE-----`, which is exactly the corporate
            // re-signing TLS case the custom-CA surface targets.
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
                Error::invalid_argument()
                    .message(format!("Invalid PEM certificate '{}': {}", cert_path, e))
            })?;
            // `from_pem_bundle` returns Ok(empty Vec) for input that
            // contains no `-----BEGIN CERTIFICATE-----` blocks
            // (garbage, JSON, etc.). Surface that as an explicit
            // error rather than silently doing nothing.
            if certs.is_empty() {
                return Err(Error::invalid_argument().message(format!(
                    "Invalid PEM certificate '{}': no certificates found in file",
                    cert_path
                )));
            }
            let cert_count = certs.len();
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
            debug!(
                "Added {} custom CA certificate(s) from: {}",
                cert_count, cert_path
            );
        }

        if let Some(ref pem) = config.tls.trusted_certificate_pem {
            // `from_pem_bundle` so root + intermediate concatenations
            // (the common corporate-CA case) load fully. See the
            // `trusted_certificate_path` branch above for why.
            let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|e| {
                Error::invalid_argument().message(format!(
                    "Invalid PEM bytes in TlsConfig.custom_ca_cert: {}",
                    e
                ))
            })?;
            // See the path branch above: empty bundle on non-empty
            // input is a caller error (garbage / wrong format), not
            // a silent no-op.
            if certs.is_empty() {
                return Err(Error::invalid_argument().message(
                    "Invalid PEM bytes in TlsConfig.custom_ca_cert: no certificates found",
                ));
            }
            let cert_count = certs.len();
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
            debug!(
                "Added {} custom CA certificate(s) from in-memory bytes ({} bytes)",
                cert_count,
                pem.len()
            );
        }

        // Apply mTLS client identity. Both halves must be present —
        // a cert without a key (or vice versa) is a caller error, not
        // a partial handshake we should attempt.
        match (&config.tls.client_cert_pem, &config.tls.client_key_pem) {
            (Some(cert), Some(key)) => {
                let identity = build_mtls_identity(cert, key)?;
                builder = builder.identity(identity);
                debug!(
                    "Configured mTLS client identity ({} cert bytes)",
                    cert.len()
                );
            }
            (Some(_), None) => {
                return Err(Error::invalid_argument().message(
                    "TlsConfig.client_cert_pem is set without client_key_pem; \
                     mTLS requires both the client certificate and its private key",
                ));
            }
            (None, Some(_)) => {
                return Err(Error::invalid_argument().message(
                    "TlsConfig.client_key_pem is set without client_cert_pem; \
                     mTLS requires both the client certificate and its private key",
                ));
            }
            (None, None) => {}
        }

        // Negotiate: validated before any I/O; the token is created per
        // client build (preemptive) and rides only on the proxy CONNECT.
        let negotiate = NegotiateSource::resolve(
            config.proxy.url.as_deref(),
            config.proxy.username.as_deref(),
            config.proxy.password.as_deref(),
            &config.proxy.auth,
        )?;

        // Apply proxy configuration
        if let Some(ref proxy_url) = config.proxy.url {
            // Validate proxy URL scheme
            let scheme_ok = proxy_url
                .split_once("://")
                .is_some_and(|(scheme, _)| PROXY_URL_SCHEMES.contains(&scheme));
            if !scheme_ok {
                return Err(Error::invalid_argument().message(format!(
                    "Proxy URL must use one of the {}:// schemes, got: '{}'",
                    PROXY_URL_SCHEMES.join("://, "),
                    redact_proxy_url(proxy_url)
                )));
            }

            let mut proxy = Proxy::all(proxy_url).map_err(|e| {
                Error::invalid_argument().message(format!(
                    "Invalid proxy URL '{}': {}",
                    redact_proxy_url(proxy_url),
                    e
                ))
            })?;

            if let Some(ref negotiate) = negotiate {
                proxy = proxy.custom_http_auth(negotiate.header()?);
                debug!("HTTP proxy auth: Negotiate configured ({negotiate:?})");
            }
            // Add basic auth if credentials provided.
            // Explicit username/password override any credentials embedded in the URL.
            else if let Some(ref username) = config.proxy.username {
                if proxy_url.contains('@') {
                    warn!("Proxy URL contains embedded credentials, but explicit username/password are also set; explicit credentials take precedence");
                }
                let password = config.proxy.password.as_deref().unwrap_or("");
                proxy = proxy.basic_auth(username, password);
            } else if config.proxy.password.is_some() {
                warn!("Proxy password provided without username; password will be ignored");
            }
            if proxy_url.starts_with("socks4")
                && (config.proxy.username.is_some() || proxy_url.contains('@'))
            {
                warn!("SOCKS4 proxy credentials will be ignored: SOCKS4 has no password, and the user ID is not sent");
            }

            // Apply bypass_hosts list to the proxy.
            // Normalize by trimming whitespace around entries (e.g., "host1, host2").
            if let Some(ref bypass_hosts) = config.proxy.bypass_hosts {
                let normalized: String = bypass_hosts
                    .split(',')
                    .map(|s| s.trim())
                    .collect::<Vec<_>>()
                    .join(",");
                proxy = proxy.no_proxy(NoProxy::from_string(&normalized));
            }

            builder = builder.proxy(proxy);

            debug!(
                "HTTP client configured with proxy: {} (bypass_hosts: {:?})",
                redact_proxy_url(proxy_url),
                config.proxy.bypass_hosts
            );
        } else {
            if config.proxy.username.is_some() {
                warn!(
                    "Proxy credentials provided but no proxy URL set; credentials will be ignored"
                );
            }
            if config.proxy.bypass_hosts.is_some() {
                warn!("Proxy bypass_hosts provided but no proxy URL set; bypass list will be ignored (env var NO_PROXY is unaffected)");
            }
            debug!("HTTP client using default proxy behavior (env vars)");
        }

        // With revocation on, the verifier replaces reqwest's trust roots and identity.
        // Those were already validated above. `allow_self_signed` turns revocation off.
        // With Negotiate it is part of the reused TLS setup below.
        let revocation = revocation.filter(|_| config.tls.allow_self_signed != Some(true));
        #[cfg(all(windows, feature = "tls-rustls"))]
        if let Some(accept_undetermined) = revocation.filter(|_| tls.is_none()) {
            builder = builder.use_preconfigured_tls(super::tls_revocation::client_config(
                &config.tls,
                accept_undetermined,
            )?);
        }

        // After the token, so a missing ticket still fails fast.
        if let Some(shared) = tls {
            if shared.get().is_none() {
                #[cfg(test)]
                TLS_LOADS.lock().unwrap().push(config.proxy.url.clone());
                let _ = shared.set(ReusableTls::load(&config.tls, revocation)?);
            }
            if let Some(Some(reusable)) = shared.get() {
                builder = reusable.apply(builder);
            }
        }

        builder.build().map_err(|e| {
            Error::invalid_argument().message(format!("Failed to create HTTP client: {e}"))
        })
    }

    /// Creates a new HTTP client with default retry configs for all request categories.
    ///
    /// Convenience method for tests and simple use cases where custom retry
    /// configuration is not needed.
    ///
    /// With Negotiate, this creates the first token on the caller's thread
    /// with no deadline. Async callers should use [`Session::open`](crate::Session::open),
    /// which bounds token creation by the request timeout.
    pub fn with_default_retry(config: HttpClientConfig) -> Result<Self> {
        use crate::client::retry::build_retry_configs;
        let retry_configs =
            build_retry_configs(&RetryConfig::default(), &std::collections::HashMap::new());
        Self::new(config, retry_configs)
    }

    /// Sets the auth provider for this client.
    ///
    /// This must be called exactly once after construction and before calling `execute()`.
    /// Calling this method more than once will panic (OnceLock semantics).
    pub fn set_auth_provider(&self, provider: Arc<dyn AuthProvider>) {
        self.auth_provider
            .set(provider)
            .expect("Auth provider can only be set once");
    }

    /// Build the client for Volume storage requests: the session's connection
    /// settings without a total deadline or redirect following.
    pub(crate) fn storage_client(
        config: &HttpClientConfig,
        revocation: Option<bool>,
    ) -> Result<Client> {
        Self::build_reqwest_client(
            config,
            reqwest::redirect::Policy::none(),
            revocation,
            None,
            None,
        )
    }

    /// Storage client construction for async callers. Default proxy auth keeps
    /// the inline build; Negotiate token creation runs off the async workers,
    /// bounded by the request timeout. A timed-out blocking call cannot be
    /// cancelled and keeps its thread until it returns.
    pub(crate) async fn storage_client_async(
        config: &HttpClientConfig,
        revocation: Option<bool>,
    ) -> Result<Client> {
        if matches!(config.proxy.auth, crate::config::ProxyAuth::Default) {
            return Self::storage_client(config, revocation);
        }
        let (config, budget) = (config.clone(), config.read_timeout);
        let task = tokio::task::spawn_blocking(move || Self::storage_client(&config, revocation));
        match tokio::time::timeout(budget, task).await {
            Ok(joined) => joined.map_err(|e| {
                Error::internal().message(format!("Negotiate token task failed: {e}"))
            })?,
            Err(_) => Err(Error::timeout()
                .message(format!(
                    "Negotiate proxy authentication timed out: no token within the {budget:?} \
                     request timeout"
                ))
                .with_retryable(false)),
        }
    }

    /// Returns the client configuration.
    pub fn config(&self) -> &HttpClientConfig {
        &self.config
    }

    /// The effective revocation mode: `None` when checking is off, including when
    /// `allow_self_signed` disables it, otherwise `Some(accept_undetermined)`.
    pub(crate) fn revocation(&self) -> Option<bool> {
        self.revocation
    }

    /// Returns the underlying reqwest client for building requests.
    pub fn inner(&self) -> &Client {
        &self.client
    }

    /// The client new requests go through: the Negotiate rebuild, if any.
    pub(crate) fn current_client(&self) -> Client {
        self.negotiate_client
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| self.client.clone())
    }

    /// Negotiate clients follow no redirects: [`Self::send_once`] follows
    /// them hop by hop so a proxy 407 is retried at the failing hop.
    fn redirect_policy(config: &HttpClientConfig) -> reqwest::redirect::Policy {
        match config.proxy.auth {
            crate::config::ProxyAuth::Default => reqwest::redirect::Policy::default(),
            _ => reqwest::redirect::Policy::none(),
        }
    }

    /// The shared TLS setup to build with: only with Negotiate.
    fn shared_tls<'a>(config: &HttpClientConfig, tls: &'a SharedTls) -> Option<&'a SharedTls> {
        (!matches!(config.proxy.auth, crate::config::ProxyAuth::Default)).then_some(tls)
    }

    /// Rebuild the client with a fresh Negotiate token after a proxy 407.
    async fn rebuild_negotiate_client(&self) -> Result<Client> {
        self.build_negotiate_client(Self::redirect_policy(&self.config))
            .await
    }

    /// Build a client with a fresh Negotiate token, off the async workers
    /// (GSSAPI may contact the KDC; a token callback may block). It reuses
    /// the client's TLS setup, so only the token is new. Callers bound it
    /// with a timeout; a timed-out token call keeps its blocking thread until
    /// it returns, because a GSSAPI or callback call cannot be cancelled.
    async fn build_negotiate_client(&self, redirect: reqwest::redirect::Policy) -> Result<Client> {
        let (config, tls) = (self.config.clone(), self.negotiate_tls.clone());
        let revocation = self.revocation;
        tokio::task::spawn_blocking(move || {
            Self::build_reqwest_client(
                &config,
                redirect,
                revocation,
                Some(config.read_timeout),
                Some(&tls),
            )
        })
        .await
        .map_err(|e| Error::internal().message(format!("Negotiate token task failed: {e}")))?
    }

    /// Send `request` once, without the retry ladder. The outer error is a
    /// kernel failure; the inner result is the transport outcome.
    ///
    /// Without Negotiate this is `execute` on the client. With Negotiate (D3)
    /// it follows redirects itself ([`next_redirect`]). A proxy 407 on a
    /// hop's `CONNECT` gets one retry of that hop on a client rebuilt with a
    /// fresh token, so hops that already reached their server are never
    /// resent. A second 407 on the same hop fails closed.
    ///
    /// Like reqwest's own redirect handling, one deadline (the request's
    /// timeout, else the client's) covers every hop, the token rebuild and
    /// the final response body: each hop is sent with the remaining time.
    ///
    /// With Negotiate, plain-HTTP requests are refused (`InvalidArgument`, no
    /// I/O), and so is a redirect to plain HTTP (`NetworkError`): the token
    /// is only ever sent on a `CONNECT`. This applies to hosts on the bypass
    /// list too: reqwest does not expose its bypass matching, and every
    /// Databricks endpoint the kernel calls is `https://`.
    ///
    /// Limit: a request whose body cannot be cloned (a streaming body) gets
    /// one plain attempt. It has no 407 retry, and a redirect on it comes back
    /// to the caller unfollowed, because the Negotiate client does not follow
    /// redirects itself. Kernel callers of this method send cloneable JSON
    /// bodies (`sea.rs`) or none. Volume storage requests instead recreate their
    /// streaming bodies and handle the proxy 407 retry in `volume.rs`.
    pub(crate) async fn send_once(
        &self,
        request: Request,
    ) -> Result<std::result::Result<Response, reqwest::Error>> {
        let mut client = self.current_client();
        if matches!(self.config.proxy.auth, crate::config::ProxyAuth::Default) {
            return Ok(client.execute(request).await);
        }
        let budget = request
            .timeout()
            .copied()
            .unwrap_or(self.config.read_timeout);
        // An extreme timeout (e.g. `Duration::MAX`) must not overflow `Instant`.
        let now = tokio::time::Instant::now();
        let deadline = now
            .checked_add(budget)
            .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 24 * 3600));
        // An exhausted budget fails the hop with reqwest's own timeout error.
        let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut rebuilt = false;
        let mut previous = Vec::new();
        let mut hop = request;
        loop {
            // The token must ride only on CONNECT. reqwest forwards a plain-HTTP
            // request to the proxy with the token and no tunnel, and a 407 there
            // is an ordinary response that gets no fresh-token retry. So refuse
            // plain-HTTP hops: the request itself, or an https -> http redirect.
            if hop.url().scheme() != "https" {
                let host = hop.url().host_str().unwrap_or("<no host>").to_string();
                return Err(if previous.is_empty() {
                    Error::invalid_argument().message(format!(
                        "Negotiate proxy authentication needs https:// requests; refusing a \
                         plain-HTTP request to {host}"
                    ))
                } else {
                    Error::network_error().message(format!(
                        "Negotiate proxy authentication needs https:// requests; refusing a \
                         redirect to plain HTTP at {host}"
                    ))
                });
            }
            let mut fresh_token = false;
            let response = loop {
                // A streaming body cannot be resent: one plain attempt.
                let Some(mut attempt) = hop.try_clone() else {
                    *hop.timeout_mut() = Some(remaining());
                    return Ok(client.execute(hop).await);
                };
                *attempt.timeout_mut() = Some(remaining());
                match client.execute(attempt).await {
                    Ok(response) => break response,
                    Err(mut e) if is_proxy_auth_required(&e) => {
                        if fresh_token {
                            if let Some(url) = e.url_mut() {
                                url.set_query(None);
                            }
                            let mut causes = super::error_chain(&e)
                                .map(ToString::to_string)
                                .collect::<Vec<_>>();
                            causes.dedup();
                            return Err(Error::unauthenticated().message(format!(
                                "Negotiate proxy authentication failed: the proxy rejected a \
                                 fresh token (HTTP 407): {}",
                                causes.join(": ")
                            )));
                        }
                        debug!("proxy 407; retrying this hop once with a fresh Negotiate token");
                        client = tokio::time::timeout(remaining(), self.rebuild_negotiate_client())
                            .await
                            .map_err(|_| {
                                Error::timeout()
                                    .message(format!(
                                        "Negotiate proxy authentication timed out: no fresh token \
                                         within the {budget:?} request timeout"
                                    ))
                                    .with_retryable(false)
                            })??;
                        (rebuilt, fresh_token) = (true, true);
                    }
                    Err(e) => return Ok(Err(e)),
                }
            };
            if rebuilt {
                // Its tunnel is up: later requests reuse its pool. Concurrent
                // 407s each rebuild their own client and the last one to land
                // here wins, so the other rebuilt clients' tunnels close after
                // their requests. A later new tunnel then pays the one 407 per
                // new tunnel that a replay-caching proxy costs anyway (each
                // tunnel needs a token the proxy has not seen); coalescing the
                // rebuilds would keep a few more pooled tunnels, not avoid it.
                *self
                    .negotiate_client
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(client.clone());
            }
            match next_redirect(&hop, &response, &mut previous)? {
                Some(next) => hop = next,
                None => return Ok(Ok(response)),
            }
        }
    }

    /// Get the authorization header value.
    ///
    /// Returns an error if the auth provider has not been set via `set_auth_provider()`.
    pub fn auth_header(&self) -> Result<String> {
        let provider = self.auth_provider.get().ok_or_else(|| {
            Error::invalid_state().message("Auth provider not set. Call set_auth_provider() first.")
        })?;
        provider.get_auth_header()
    }

    /// Extra auth headers to attach alongside `Authorization` (e.g. the Azure SP
    /// management-token pair). Empty for every provider except the Azure SP one.
    /// Errors if the auth provider has not been set.
    pub fn auth_extra_headers(&self) -> Result<Vec<(String, String)>> {
        let provider = self.auth_provider.get().ok_or_else(|| {
            Error::invalid_state().message("Auth provider not set. Call set_auth_provider() first.")
        })?;
        provider.extra_headers()
    }

    /// All auth headers for one authenticated request (`Authorization` plus
    /// any extra auth headers), from a single provider call. Errors if the
    /// auth provider has not been set.
    pub async fn auth_request_headers(&self) -> Result<Vec<(String, String)>> {
        let provider = self.auth_provider.get().ok_or_else(|| {
            Error::invalid_state().message("Auth provider not set. Call set_auth_provider() first.")
        })?;
        provider.request_headers_async().await
    }

    /// Returns the retry config for the given request category.
    fn retry_config(&self, category: RequestCategory) -> &RetryConfig {
        self.retry_configs
            .get(&category)
            .expect("All categories should have retry configs")
    }

    /// Execute an HTTP request with authentication and idempotency-aware retry.
    ///
    /// The `RequestType` determines which `RetryConfig` and `RetryStrategy` to use.
    pub async fn execute(&self, request: Request, request_type: RequestType) -> Result<Response> {
        self.execute_impl(request, true, request_type).await
    }

    /// Execute a request without authentication (for CloudFetch, OAuth endpoints).
    ///
    /// Same retry logic as `execute()`, just skips the Authorization header.
    pub async fn execute_without_auth(
        &self,
        request: Request,
        request_type: RequestType,
    ) -> Result<Response> {
        self.execute_impl(request, false, request_type).await
    }

    /// Issue a single unauthenticated GET to `url` WITHOUT following redirects
    /// and return the `Location` header of the (expected) 3xx response.
    ///
    /// Unlike [`execute`](Self::execute) / [`execute_without_auth`], which use a
    /// redirect-following client, this builds a one-off client with a
    /// no-redirect policy — reqwest fixes the redirect policy at client-build
    /// time — while reusing the workspace's TLS/proxy/timeout config. Used by
    /// Azure tenant discovery to read the tenant off the FIRST `/aad/auth`
    /// redirect hop (matching the connector's `get_azure_tenant_id_from_host`),
    /// rather than parsing the final URL after following the whole Entra
    /// redirect chain (which can traverse non-tenant-prefixed hops like
    /// `/common/` or a `login.live.com` bounce).
    ///
    /// NOT retry-aware: unlike [`execute`](Self::execute) /
    /// [`execute_without_auth`], this one-off client does NOT run the kernel's
    /// retry ladder, so a transient 5xx / timeout / connection reset on this
    /// single probe surfaces as an error. Because the only caller
    /// (`azure::discover_tenant`) propagates that error with `?` and there is
    /// no automatic retry or fallback at the call site, a transient blip during
    /// discovery is fatal to `Session::open` for a zero-config-tenant
    /// `azure-sp-m2m` caller; the recourse is to re-run with an explicit
    /// `azure_tenant_id` (which skips discovery entirely). A single hop is
    /// sufficient for discovery, so no retry is attempted here. One request
    /// timeout covers both token creation and the GET.
    pub async fn first_redirect_location(&self, url: &str) -> Result<Option<String>> {
        let budget = self.config.read_timeout;
        let now = tokio::time::Instant::now();
        let deadline = now
            .checked_add(budget)
            .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 24 * 3600));
        let redirect = reqwest::redirect::Policy::none();
        let client = if matches!(self.config.proxy.auth, crate::config::ProxyAuth::Default) {
            Self::build_reqwest_client(
                &self.config,
                redirect,
                self.revocation,
                Some(self.config.read_timeout),
                None,
            )?
        } else {
            // As in `send_once`: the token rides only on CONNECT, so refuse a
            // plain-HTTP probe rather than forward it to the proxy with the token.
            if reqwest::Url::parse(url).map_or(true, |u| u.scheme() != "https") {
                return Err(Error::invalid_argument().message(
                    "Negotiate proxy authentication needs https:// requests; refusing a \
                     plain-HTTP tenant-discovery probe",
                ));
            }
            tokio::time::timeout_at(deadline, self.build_negotiate_client(redirect))
                .await
                .map_err(|_| {
                    Error::timeout()
                        .message(format!(
                            "Negotiate proxy authentication timed out: no token within the \
                             {budget:?} request timeout"
                        ))
                        .with_retryable(false)
                })??
        };
        let negotiate = !matches!(self.config.proxy.auth, crate::config::ProxyAuth::Default);
        // Token creation and the probe share one budget, just as send_once's
        // token rebuild and request hops do.
        let response = client
            .get(url)
            .timeout(deadline.saturating_duration_since(tokio::time::Instant::now()))
            .send()
            .await
            .map_err(|e| {
                // The probe's client carries a fresh token, so a 407 fails closed
                // as `send_once` does after its retry.
                if negotiate && is_proxy_auth_required(&e) {
                    Error::unauthenticated().message(format!(
                        "Negotiate proxy authentication failed: the proxy rejected a fresh token \
                     (HTTP 407) on the tenant-discovery probe to {url}"
                    ))
                } else {
                    Error::network_error()
                        .message(format!("Redirect-probe request to {url} failed: {e}"))
                }
            })?;
        Ok(response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string))
    }

    /// Internal implementation of execute with configurable auth and retry strategy.
    async fn execute_impl(
        &self,
        request: Request,
        with_auth: bool,
        request_type: RequestType,
    ) -> Result<Response> {
        let config = self.retry_config(request_type.category());
        let strategy = RetryStrategy::for_request(request_type, config);
        let max_attempts = config.max_retries + 1;
        let start_time = Instant::now();

        let mut attempts: u32 = 0;

        // Clone the request parts we need for retries
        let method = request.method().clone();
        let url = request.url().clone();
        let headers = request.headers().clone();
        // Preserve any per-request timeout the caller set on the incoming
        // request (e.g. the CloudFetch download path caps each attempt at
        // the remaining chunk budget). Rebuilding the request per attempt
        // below would otherwise silently drop it and fall back to the
        // client-wide `.timeout()`, defeating the deadline (audit H05).
        let per_request_timeout = request.timeout().copied();
        let body_bytes = request
            .body()
            .and_then(|b| b.as_bytes())
            .map(|b| b.to_vec());
        loop {
            attempts += 1;

            // Build a fresh request for this attempt
            let mut req_builder = self.client.request(method.clone(), url.clone());

            // `Authorization` plus extra auth headers (the Azure SP
            // management-token pair, or a custom provider's headers), from
            // one provider call per attempt. Applied only on authenticated
            // requests, never on the token/OIDC calls that use
            // `execute_without_auth`. They replace same-named headers below.
            let auth_headers = if with_auth {
                self.auth_request_headers().await?
            } else {
                Vec::new()
            };
            let replaced = |name: &str| crate::auth::replaced_by_auth(&auth_headers, name);

            // Caller-supplied custom headers go on FIRST, so the
            // kernel's own auth / routing headers (set last, below) take
            // precedence — matching the Thrift connector, where
            // `auth_provider.add_headers` runs after the custom-header
            // dict. We SKIP any custom header named `Authorization` or
            // `x-databricks-org-id` (case-insensitive) so a stray caller
            // header can't sit alongside the kernel's (reqwest appends
            // same-named headers rather than replacing, which for those
            // two would send a duplicate and could confuse the server).
            // `User-Agent` is NOT in this map — it was folded into the
            // client's effective UA in `new()` (a caller UA replaces the
            // base, which then becomes reqwest's default UA header).
            //
            // Note: this loop runs for BOTH `execute` and
            // `execute_without_auth`, so custom headers (and the effective
            // User-Agent) also ride OAuth token-endpoint requests. This
            // is intentional and matches the Thrift connector, where
            // `setCustomHeaders` applies to every request on the
            // transport, IdP calls included.
            for (name, value) in &self.config.custom_headers {
                let lname = name.to_ascii_lowercase();
                if lname == "authorization" || lname == "x-databricks-org-id" {
                    warn!(
                        header = %name,
                        "ignoring caller-supplied custom header; this name is \
                         managed by the kernel and cannot be overridden"
                    );
                    continue;
                }
                if lname == "accept-encoding"
                    && with_auth
                    && !self.config.sea_response_compression_enabled
                {
                    warn!(
                        header = %name,
                        "ignoring caller-supplied Accept-Encoding header because SEA response \
                         compression is disabled"
                    );
                    continue;
                }
                if replaced(name) {
                    debug!(header = %name, "custom header replaced by an auth header");
                    continue;
                }
                req_builder = req_builder.header(name, value);
            }

            for (name, value) in headers.iter() {
                if !replaced(name.as_str()) {
                    req_builder = req_builder.header(name, value);
                }
            }

            if with_auth {
                if !self.config.sea_response_compression_enabled {
                    req_builder = req_builder.header("Accept-Encoding", "identity");
                }
                for (name, value) in auth_headers {
                    req_builder = req_builder.header(name, value);
                }
            }

            // Add org ID header for multi-tenant workspace routing
            if let Some(ref org_id) = self.config.org_id {
                req_builder = req_builder.header("x-databricks-org-id", org_id);
            }

            if let Some(ref body) = body_bytes {
                req_builder = req_builder.body(body.clone());
            }

            // Re-apply the caller's per-request timeout on every rebuilt
            // attempt so it survives the per-attempt request reconstruction.
            if let Some(timeout) = per_request_timeout {
                req_builder = req_builder.timeout(timeout);
            }

            let request = req_builder.build().map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

            debug!(
                "{:?}: {} {} (attempt {}/{})",
                request_type,
                method,
                url.as_str().split('?').next().unwrap_or_default(),
                attempts,
                max_attempts
            );

            // Negotiate's proxy 407 retry happens per hop inside `send_once`.
            match self.send_once(request).await? {
                Ok(response) => {
                    let status = response.status();

                    if status.is_success() {
                        if attempts > 1 {
                            debug!(
                                "{:?}: completed after {} attempts in {:.1}s — success",
                                request_type,
                                attempts,
                                start_time.elapsed().as_secs_f64()
                            );
                        }
                        return Ok(response);
                    }

                    // Extract Retry-After header before consuming response
                    let retry_after = response
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());

                    let has_retry_after = retry_after.is_some();

                    if strategy.is_retryable_status(status, has_retry_after)
                        && attempts < max_attempts
                    {
                        let elapsed = start_time.elapsed();
                        let wait = calculate_backoff(config, attempts, retry_after.as_deref());

                        // Check overall timeout: don't start a retry that will time out
                        if elapsed + wait > config.overall_timeout {
                            let error_body = response.text().await.unwrap_or_default();
                            debug!(
                                "{:?}: failed after {} attempts in {:.1}s — retry timeout exceeded",
                                request_type,
                                attempts,
                                elapsed.as_secs_f64()
                            );
                            return Err(http_error(
                                status.as_u16(),
                                &error_body,
                                format_args!(
                                    "HTTP {} — retry timeout exceeded after {} attempts ({:.1}s)",
                                    status.as_u16(),
                                    attempts,
                                    elapsed.as_secs_f64()
                                ),
                            ));
                        }

                        warn!(
                            "{:?}: HTTP {} (attempt {}/{}), waiting {:.1}s before retry",
                            request_type,
                            status.as_u16(),
                            attempts,
                            max_attempts,
                            wait.as_secs_f64()
                        );
                        sleep(wait).await;
                        continue;
                    }

                    // Non-retryable or max retries exceeded
                    let error_body = response.text().await.unwrap_or_default();
                    debug!(
                        "{:?}: failed after {} attempts in {:.1}s — HTTP {}",
                        request_type,
                        attempts,
                        start_time.elapsed().as_secs_f64(),
                        status.as_u16()
                    );
                    return Err(http_error(
                        status.as_u16(),
                        &error_body,
                        format_args!("HTTP {}", status.as_u16()),
                    ));
                }
                Err(mut e) => {
                    // reqwest's Display prints the request URL; a presigned URL's query is its credential.
                    if let Some(url) = e.url_mut() {
                        url.set_query(None);
                    }
                    let mut causes = super::error_chain(&e)
                        .map(ToString::to_string)
                        .collect::<Vec<_>>();
                    causes.dedup();
                    let error_message = causes.join(": ");
                    if strategy.is_retryable_error(&e) && attempts < max_attempts {
                        let elapsed = start_time.elapsed();
                        let wait = calculate_backoff(config, attempts, None);

                        if elapsed + wait > config.overall_timeout {
                            debug!(
                                "{:?}: failed after {} attempts in {:.1}s — retry timeout exceeded",
                                request_type,
                                attempts,
                                elapsed.as_secs_f64()
                            );
                            return Err(Error::network_error().message(format!(
                                "HTTP request failed — retry timeout exceeded after {} attempts ({:.1}s): {}",
                                attempts,
                                elapsed.as_secs_f64(),
                                error_message
                            )));
                        }

                        warn!(
                            "{:?}: error (attempt {}/{}): {}, waiting {:.1}s before retry",
                            request_type,
                            attempts,
                            max_attempts,
                            error_message,
                            wait.as_secs_f64()
                        );
                        sleep(wait).await;
                        continue;
                    }

                    debug!(
                        "{:?}: failed after {} attempts in {:.1}s — {}",
                        request_type,
                        attempts,
                        start_time.elapsed().as_secs_f64(),
                        error_message
                    );
                    return Err(Error::network_error()
                        .with_retryable(
                            !is_certificate_verification_failure(&e)
                                && !is_socks_authentication_failure(&e),
                        )
                        .message(format!(
                            "HTTP request failed after {} attempts: {}",
                            attempts, error_message
                        )));
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "http_tls_tests.rs"]
mod tls_tests;

#[cfg(all(test, feature = "tls-rustls"))]
#[path = "http_pqc_tests.rs"]
mod pqc_tests;

#[cfg(test)]
mod revocation_support_tests {
    use super::{revocation_unsupported_message, DatabricksHttpClient, HttpClientConfig};

    #[test]
    fn allow_self_signed_makes_the_effective_revocation_mode_off() {
        // The requested mode is strict, but self-signed turns revocation off, so the stored
        // (effective) mode is None. The telemetry cache keys on this value.
        let mut config = HttpClientConfig::default();
        config.tls.allow_self_signed = Some(true);
        let retry = crate::client::retry::build_retry_configs(
            &crate::client::retry::RetryConfig::default(),
            &std::collections::HashMap::new(),
        );
        let client = DatabricksHttpClient::with_revocation(config, retry, Some(false))
            .expect("self-signed with revocation builds a client");
        assert_eq!(client.revocation(), None);
    }

    #[test]
    fn revocation_message_covers_every_platform_and_backend() {
        assert_eq!(revocation_unsupported_message(true, true), None);
        assert_eq!(
            revocation_unsupported_message(true, false),
            Some("TLS certificate revocation checking requires the tls-rustls backend")
        );
        assert_eq!(
            revocation_unsupported_message(false, true),
            Some("TLS certificate revocation checking is supported only on Windows")
        );
        assert_eq!(
            revocation_unsupported_message(false, false),
            Some("TLS certificate revocation checking is supported only on Windows")
        );
    }
}

#[cfg(test)]
#[path = "http_negotiate_tests.rs"]
pub(crate) mod negotiate_tests;

#[cfg(test)]
#[path = "http_socks_tests.rs"]
mod socks_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::PersonalAccessToken;
    use crate::client::retry::build_retry_configs;

    fn default_retry_configs() -> HashMap<RequestCategory, RetryConfig> {
        build_retry_configs(&RetryConfig::default(), &HashMap::new())
    }

    #[test]
    fn revocation_mode_maps_the_public_options() {
        assert_eq!(revocation_mode(None, None), None);
        assert_eq!(revocation_mode(Some(false), Some(true)), None);
        assert_eq!(revocation_mode(Some(true), None), Some(false));
        assert_eq!(revocation_mode(Some(true), Some(false)), Some(false));
        assert_eq!(revocation_mode(Some(true), Some(true)), Some(true));
    }

    #[test]
    fn revocation_request_is_refused_where_it_is_not_implemented() {
        let tls = HttpClientConfig::default().tls;
        check_revocation_support(&tls, None).expect("no request");
        let mut self_signed = tls.clone();
        self_signed.allow_self_signed = Some(true);
        check_revocation_support(&self_signed, Some(false))
            .expect("allow_self_signed turns revocation off");
        if cfg!(all(windows, feature = "tls-rustls")) {
            check_revocation_support(&tls, Some(false)).expect("implemented on this platform");
        } else {
            let error = check_revocation_support(&tls, Some(false))
                .expect_err("revocation is refused off Windows with tls-rustls");
            assert_eq!(
                error.code,
                crate::kernel_error::ErrorCode::InvalidArgument,
                "{error}"
            );
            assert!(
                error
                    .message
                    .contains("TLS certificate revocation checking"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_http_client_config_default() {
        let config = HttpClientConfig::default();
        assert_eq!(config.connect_timeout, Duration::from_secs(30));
        assert_eq!(config.read_timeout, Duration::from_secs(60));
        assert_eq!(config.max_connections_per_host, 100);
        assert_eq!(
            config.user_agent,
            format!("DatabricksSQLKernel/{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[tokio::test]
    async fn negotiate_proxy_stays_https_only_when_tls_is_disabled() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://127.0.0.1:9".to_string());
        config.proxy.auth = crate::config::ProxyAuth::NegotiateCallback(
            crate::config::NegotiateTokenCallback::new(|| Ok(b"token".to_vec())),
        );
        config.tls.enabled = Some(false);
        let client = DatabricksHttpClient::build_reqwest_client(
            &config,
            reqwest::redirect::Policy::none(),
            None,
            Some(Duration::from_secs(1)),
            None,
        )
        .unwrap();

        let error = client
            .get("http://127.0.0.1:1/")
            .send()
            .await
            .expect_err("Negotiate must reject plain HTTP before connecting");
        assert!(error.is_builder(), "{error}");
    }

    #[tokio::test]
    async fn test_http_client_creation() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn test_auth_header_after_set() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
        client.set_auth_provider(auth);

        let header = client.auth_header().unwrap();
        assert_eq!(header, "Bearer test-token");
    }

    #[tokio::test]
    async fn test_execute_fails_before_auth_set() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();

        let result = client.auth_header();
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("Auth provider not set"));
    }

    #[tokio::test]
    async fn test_execute_succeeds_after_auth_set() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));

        client.set_auth_provider(auth);

        let header = client.auth_header().unwrap();
        assert_eq!(header, "Bearer test-token");
    }

    #[tokio::test]
    async fn test_custom_headers_applied_with_auth_winning() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;

        // Expect: our benign custom header present; the caller's
        // User-Agent REPLACES the kernel's base UA entirely (so the SEA
        // server sees the caller's driver identity for attribution; its
        // prefix is presumed allow-listed for the result disposition);
        // Authorization is the kernel's real token (NOT the caller's
        // bogus one).
        Mock::given(method("GET"))
            .and(path("/probe"))
            .and(header("x-custom-header", "custom-value"))
            .and(header("user-agent", "MyConnector/1.0 (entry)"))
            .and(header("authorization", "Bearer real-token"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let config = HttpClientConfig {
            // Fixed base UA to prove the caller UA fully replaces it
            // (the real default embeds the crate version).
            user_agent: "KernelBase/9.9".to_string(),
            custom_headers: vec![
                ("x-custom-header".to_string(), "custom-value".to_string()),
                (
                    "User-Agent".to_string(),
                    "MyConnector/1.0 (entry)".to_string(),
                ),
                // Caller attempt to override auth — must be ignored; the
                // kernel's real token wins.
                (
                    "Authorization".to_string(),
                    "Bearer caller-bogus".to_string(),
                ),
            ],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        client.set_auth_provider(Arc::new(PersonalAccessToken::new("real-token".to_string())));

        let req = client
            .inner()
            .request(reqwest::Method::GET, format!("{}/probe", server.uri()))
            .build()
            .unwrap();
        let resp = client
            .execute(req, RequestType::GetStatementStatus)
            .await
            .expect("request should succeed against the mock");
        assert_eq!(resp.status().as_u16(), 200);
        // If the matchers above didn't all match, wiremock returns the
        // default 404 and the status assert fails — so a 200 confirms
        // custom header + caller UA present AND auth = real-token.
    }

    use crate::auth::test_headers::{collision_cases, FixedAuthHeaders};

    /// Every value of `name` on a received request, in order.
    fn wire_values(request: &wiremock::Request, name: &str) -> Vec<String> {
        request
            .headers
            .get_all(name)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn auth_headers_replace_same_named_custom_headers() {
        let server = wiremock::MockServer::start().await;
        for (custom, auth, expected) in collision_cases() {
            server.reset().await;
            wiremock::Mock::given(wiremock::matchers::any())
                .respond_with(wiremock::ResponseTemplate::new(200))
                .mount(&server)
                .await;
            let config = HttpClientConfig {
                custom_headers: custom.clone(),
                ..HttpClientConfig::default()
            };
            let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
            client.set_auth_provider(Arc::new(FixedAuthHeaders(auth.clone())));
            let req = client
                .inner()
                .request(reqwest::Method::GET, format!("{}/probe", server.uri()))
                .build()
                .unwrap();
            client
                .execute(req, RequestType::GetStatementStatus)
                .await
                .expect("request");
            let received = server.received_requests().await.unwrap();
            assert_eq!(received.len(), 1);
            for (name, want) in expected {
                assert_eq!(
                    wire_values(&received[0], name),
                    want,
                    "{name}: custom {custom:?}, auth {auth:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn external_provider_cannot_override_per_request_routing_headers() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(wiremock::ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let client = DatabricksHttpClient::with_default_retry(HttpClientConfig::default()).unwrap();
        let provider = crate::config::HeaderProviderFn(|| async {
            Ok(vec![
                ("Authorization".into(), "Bearer test".into()),
                (
                    "X-Databricks-Metadata-Operation-Type".into(),
                    "wrong".into(),
                ),
                ("X-Databricks-Sea-Can-Run-Fully-Sync".into(), "wrong".into()),
                (
                    "X-Databricks-Require-Thrift-Native-Metadata".into(),
                    "wrong".into(),
                ),
            ])
        });
        client.set_auth_provider(Arc::new(crate::auth::external::ExternalAuthProvider::new(
            Box::new(provider),
        )));
        let req = client
            .inner()
            .get(format!("{}/probe", server.uri()))
            .header("x-databricks-metadata-operation-type", "GetCatalogs")
            .header("x-databricks-sea-can-run-fully-sync", "true")
            .header("x-databricks-require-thrift-native-metadata", "true")
            .build()
            .unwrap();
        client
            .execute(req, RequestType::GetStatementStatus)
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            wire_values(&requests[0], "x-databricks-metadata-operation-type"),
            vec!["GetCatalogs"]
        );
        assert_eq!(
            wire_values(&requests[0], "x-databricks-sea-can-run-fully-sync"),
            vec!["true"]
        );
        assert_eq!(
            wire_values(&requests[0], "x-databricks-require-thrift-native-metadata"),
            vec!["true"]
        );
    }

    #[tokio::test]
    async fn authenticated_requests_use_identity_encoding_by_default() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/probe"))
            .and(header("accept-encoding", "identity"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let config = HttpClientConfig {
            custom_headers: vec![("Accept-Encoding".to_string(), "gzip".to_string())],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::with_default_retry(config).unwrap();
        client.set_auth_provider(Arc::new(PersonalAccessToken::new("token".to_string())));
        let request = client
            .inner()
            .get(format!("{}/probe", server.uri()))
            .build()
            .unwrap();
        let response = client
            .execute(request, RequestType::GetStatementStatus)
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);

        let requests = server.received_requests().await.unwrap();
        let accept_encodings: Vec<_> = requests[0]
            .headers
            .get_all("accept-encoding")
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect();
        assert_eq!(accept_encodings, vec!["identity"]);
    }

    #[tokio::test]
    async fn authenticated_requests_can_enable_response_compression() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/probe"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let config = HttpClientConfig {
            sea_response_compression_enabled: true,
            custom_headers: vec![("Accept-Encoding".to_string(), "gzip".to_string())],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::with_default_retry(config).unwrap();
        client.set_auth_provider(Arc::new(PersonalAccessToken::new("token".to_string())));
        let request = client
            .inner()
            .get(format!("{}/probe", server.uri()))
            .build()
            .unwrap();
        client
            .execute(request, RequestType::GetStatementStatus)
            .await
            .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests[0]
                .headers
                .get("accept-encoding")
                .map(|value| value.to_str().unwrap()),
            Some("gzip")
        );
    }

    #[test]
    fn test_caller_user_agent_replaces_base() {
        // A caller User-Agent fully replaces the base UA, and is removed
        // from the custom-header list (so it isn't re-applied per request;
        // it becomes reqwest's default UA instead).
        let config = HttpClientConfig {
            user_agent: "DatabricksSQLKernel/9.9".to_string(),
            custom_headers: vec![
                ("x-keep".to_string(), "v".to_string()),
                (
                    "user-agent".to_string(), // lowercase: match is case-insensitive
                    "PyDatabricksSqlConnector/4.2.7 (entry)".to_string(),
                ),
            ],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        assert_eq!(
            client.config().user_agent,
            "PyDatabricksSqlConnector/4.2.7 (entry)"
        );
        assert!(
            !client
                .config()
                .custom_headers
                .iter()
                .any(|(n, _)| n.eq_ignore_ascii_case("user-agent")),
            "caller User-Agent must be folded out of custom_headers"
        );
        // Non-UA custom headers are untouched.
        assert!(client
            .config()
            .custom_headers
            .iter()
            .any(|(n, v)| n == "x-keep" && v == "v"));
    }

    #[test]
    fn test_empty_caller_user_agent_keeps_base() {
        // A whitespace-only caller UA is ignored — the base UA stays so
        // the request still carries an identity (and the
        // disposition-gating prefix when the base is allow-listed).
        let config = HttpClientConfig {
            user_agent: "DatabricksSQLKernel/9.9".to_string(),
            custom_headers: vec![("User-Agent".to_string(), "   ".to_string())],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        assert_eq!(client.config().user_agent, "DatabricksSQLKernel/9.9");
    }

    #[test]
    fn test_no_caller_user_agent_keeps_base() {
        let config = HttpClientConfig {
            user_agent: "DatabricksSQLKernel/9.9".to_string(),
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        assert_eq!(client.config().user_agent, "DatabricksSQLKernel/9.9");
    }

    #[test]
    fn test_oversized_caller_user_agent_truncated_on_char_boundary() {
        // An over-long UA is truncated without panicking even when the
        // 1024-byte cut would land inside a multi-byte codepoint.
        let mut ua = "x".repeat(1023);
        ua.push('é'); // 2 bytes straddling the 1024-byte limit
        let config = HttpClientConfig {
            user_agent: "DatabricksSQLKernel/9.9".to_string(),
            custom_headers: vec![("User-Agent".to_string(), ua)],
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        // Truncated to the char boundary at byte 1023 (the 'é' is dropped).
        assert_eq!(client.config().user_agent.len(), 1023);
        assert!(client.config().user_agent.chars().all(|c| c == 'x'));
    }

    #[test]
    fn test_malformed_custom_header_rejected_at_construction() {
        // A structurally-invalid header name must fail at `new()`
        // (session-open) rather than on the first request build.
        let bad_name = HttpClientConfig {
            custom_headers: vec![("Bad Header Name".to_string(), "v".to_string())],
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(bad_name, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
        assert!(err.message.contains("header name"), "{}", err.message);

        // An invalid header value (control char) is likewise rejected.
        let bad_value = HttpClientConfig {
            custom_headers: vec![("X-Custom".to_string(), "bad\nvalue".to_string())],
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(bad_value, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
        assert!(err.message.contains("header value"), "{}", err.message);
    }

    #[tokio::test]
    #[should_panic(expected = "Auth provider can only be set once")]
    async fn test_set_auth_provider_twice_panics() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        let auth1 = Arc::new(PersonalAccessToken::new("token1".to_string()));
        let auth2 = Arc::new(PersonalAccessToken::new("token2".to_string()));

        client.set_auth_provider(auth1);
        client.set_auth_provider(auth2); // Should panic
    }

    #[tokio::test]
    async fn test_execute_without_auth_works_before_auth_set() {
        let config = HttpClientConfig::default();
        let client = DatabricksHttpClient::new(config, default_retry_configs()).unwrap();
        assert!(client.auth_provider.get().is_none());
    }

    #[test]
    fn test_proxy_config_default() {
        let config = ProxyConfig::default();
        assert!(config.url.is_none());
        assert!(config.username.is_none());
        assert!(config.password.is_none());
        assert!(config.bypass_hosts.is_none());
    }

    #[test]
    fn test_http_client_config_default_has_default_proxy() {
        let config = HttpClientConfig::default();
        assert!(config.proxy.url.is_none());
    }

    #[test]
    fn test_http_client_with_proxy() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://proxy.example.com:8080".to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_authenticated_proxy() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://proxy.example.com:8080".to_string());
        config.proxy.username = Some("user".to_string());
        config.proxy.password = Some("pass".to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_invalid_proxy_url() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://".to_string());
        let result = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("Invalid proxy URL"));
    }

    #[test]
    fn test_http_client_with_no_scheme_proxy_url() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("proxy.example.com:8080".to_string());
        let result = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("http://, https://"));
    }

    #[test]
    fn test_http_client_with_bypass_hosts() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://proxy.example.com:8080".to_string());
        config.proxy.bypass_hosts = Some("localhost,*.internal.corp,.example.com".to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_bypass_hosts_whitespace() {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some("http://proxy.example.com:8080".to_string());
        config.proxy.bypass_hosts = Some("localhost , *.internal.corp , .example.com".to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_proxy_scheme_table() {
        let cases = [
            ("http://proxy.example.com:8080", true),
            ("https://proxy.example.com:8443", true),
            ("socks4://proxy.example.com:1080", true),
            ("socks4a://proxy.example.com:1080", true),
            ("socks5://proxy.example.com:1080", true),
            ("socks5h://user:pass@proxy.example.com:1080", true),
            ("socks://proxy.example.com:1080", false),
            ("socks6://proxy.example.com:1080", false),
            ("ftp://proxy.example.com:21", false),
            ("SOCKS5://proxy.example.com:1080", false),
        ];
        for (url, accepted) in cases {
            let mut config = HttpClientConfig::default();
            config.proxy.url = Some(url.to_string());
            match DatabricksHttpClient::new(config, default_retry_configs()) {
                Ok(_) => assert!(accepted, "{url} must be rejected"),
                Err(err) => {
                    assert!(!accepted, "{url} must be accepted: {err}");
                    assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
                    assert!(
                        err.message.contains(
                            "http://, https://, socks4://, socks4a://, socks5://, socks5h://"
                        ),
                        "{err}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_proxy_url_errors_redact_userinfo() {
        for url in [
            "socks://alice:s3cret@proxy.example.com:1080",
            "alice:s3cret@proxy.example.com:1080",
            "socks5h://alice:s3cret@",
            "socks5h://alice:pa/ss#s3cret@proxy.example.com:1080",
            "alice:s3cret://x@proxy.example.com:1080",
        ] {
            let mut config = HttpClientConfig::default();
            config.proxy.url = Some(url.to_string());
            let err = DatabricksHttpClient::new(config, default_retry_configs()).unwrap_err();
            let text = format!("{err} {err:?}");
            assert!(!text.contains("s3cret"), "{text}");
            assert!(!text.contains("alice"), "{text}");
            assert!(text.contains("***@"), "{text}");
        }
    }

    #[test]
    fn test_redact_proxy_url() {
        let cases = [
            (
                "socks5h://user:secret@proxy:1080",
                "socks5h://***@proxy:1080",
            ),
            ("http://user@proxy:8080/", "http://***@proxy:8080/"),
            ("http://proxy:8080", "http://proxy:8080"),
            ("user:secret@proxy:1080", "***@proxy:1080"),
            ("socks5://a:b@c@proxy:1080", "socks5://***@proxy:1080"),
            // A `://` inside credentials without a scheme is not a scheme boundary.
            ("user:pa://ss@proxy:1080", "***@proxy:1080"),
            ("us er://x@proxy:1080", "***@proxy:1080"),
            ("1x://x@proxy:1080", "***@proxy:1080"),
            ("svn+ssh://u@proxy:1080", "svn+ssh://***@proxy:1080"),
        ];
        for (url, expected) in cases {
            assert_eq!(redact_proxy_url(url), expected, "{url}");
        }
    }

    #[test]
    fn test_http_client_proxy_username_without_url() {
        let mut config = HttpClientConfig::default();
        config.proxy.username = Some("user".to_string());
        config.proxy.password = Some("pass".to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_tls_config_default() {
        let config = TlsConfig::default();
        assert!(config.enabled.is_none());
        assert!(config.allow_self_signed.is_none());
        assert!(config.allow_hostname_mismatch.is_none());
        assert!(config.trusted_certificate_path.is_none());
    }

    #[test]
    fn test_http_client_config_default_has_default_tls() {
        let config = HttpClientConfig::default();
        assert!(config.tls.enabled.is_none());
        assert!(config.tls.trusted_certificate_path.is_none());
    }

    #[test]
    fn test_http_client_with_allow_self_signed() {
        let mut config = HttpClientConfig::default();
        config.tls.allow_self_signed = Some(true);
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_hostname_mismatch_allowed() {
        let mut config = HttpClientConfig::default();
        config.tls.allow_hostname_mismatch = Some(true);
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_tls_disabled() {
        let mut config = HttpClientConfig::default();
        config.tls.enabled = Some(false);
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    /// A self-signed CA certificate for testing. Generated once and hardcoded
    /// to avoid platform-specific dependencies (e.g., openssl not on Windows).
    const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIDBTCCAe2gAwIBAgIUbS3CBzF8+mVOJShXAIjPBRUCFWMwDQYJKoZIhvcNAQEL
BQAwEjEQMA4GA1UEAwwHVGVzdCBDQTAeFw0yNjAzMjUwNjQwMjhaFw0zNjAzMjIw
NjQwMjhaMBIxEDAOBgNVBAMMB1Rlc3QgQ0EwggEiMA0GCSqGSIb3DQEBAQUAA4IB
DwAwggEKAoIBAQDRoAl14R0QgADk1N3utgSbojOAh/Ub5v6sC8z8dXGxxAFBI+vV
UYNYNV6iF458lsgo+v1xUBDqmR7+k6YsJhwxrWCBZAei471DrAZid6MtSqP9m+I5
HAa5qH4TE+NB+npCjQQsFlPl0rdoDSPnsCVMaEgxnkkZdYQTztaUjfapF+kDRPMe
XedQWRKbdolsmGNV9l6yuX8IDLRWFp4ublly+EszulszhCBqfBolc/eMBn8yRmdN
txbAhLnklwDBBewP2AU5zpeVcwX+iZM5gj3AN7CDJkAC68ZJKBFLqttsJZKx5NuT
2isq14/YA5TvoXsaN5rkH5VbmyrRUb3TNILfAgMBAAGjUzBRMB0GA1UdDgQWBBQa
Vn826exMR5xKRr2ArIOhlNWeLzAfBgNVHSMEGDAWgBQaVn826exMR5xKRr2ArIOh
lNWeLzAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBAQBVxFNYazoo
uGa3MnOKoK73K/Ew2PSfK+7RbUNxJxsv0mtKZXkaq/TFqnpbqjTllSe9JK+bOaDF
s5dTvaMxGsAgwKc5TqFuF2jdqiZytUZFsr65gAIFlZOI8zuAiVfj/B1iOtk84Jh/
PCJ2x3ALIWD5mGMHZM/4tdtajjM+uiSehLzpSp2B2FFupmDLrmQkpr9zKet83ZtG
If8L/vYYFGAGmphgF1V/Qb4CuP9ZmbgZZgjPAEo9oY2CXwf/TMz7kc3JuKYscc7y
SKEDvq0G7Lbxl85EtEswMp1mdl7+WOUWgPk3whOzl8rn8BfQAyPBWjzzTWT3eoWv
lGrv15pBcePj
-----END CERTIFICATE-----
";

    #[test]
    fn test_http_client_with_custom_ca_cert() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), TEST_CA_CERT_PEM).unwrap();

        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_path = Some(tmp.path().to_string_lossy().to_string());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_http_client_with_invalid_cert_path() {
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_path = Some("/nonexistent/path/cert.pem".to_string());
        let result = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("Failed to read TLS certificate"));
    }

    #[test]
    fn test_http_client_with_invalid_pem() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), "not a valid PEM certificate").unwrap();
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_path = Some(tmp.path().to_string_lossy().to_string());
        let result = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        // `from_pem_bundle` returns Ok(empty Vec) for input with no
        // `-----BEGIN CERTIFICATE-----` markers; the kernel surfaces
        // that as "no certificates found".
        assert!(
            err_msg.contains("Invalid PEM certificate")
                && err_msg.contains("no certificates found"),
            "expected 'Invalid PEM certificate' + 'no certificates found', got: {err_msg}"
        );
    }

    #[test]
    fn test_http_client_with_multi_cert_pem_bundle() {
        // Corporate-CA case: concatenated root + intermediate. Both
        // must load (regression guard against the single-cert
        // `from_pem` path that silently dropped the second cert on
        // the `tls-native` backend).
        let bundle = format!("{TEST_CA_CERT_PEM}{TEST_CA_CERT_PEM}");
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_pem = Some(bundle.into_bytes());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok(), "multi-cert bundle should load cleanly");
    }

    #[test]
    fn test_http_client_with_empty_pem_bytes_errors() {
        // Empty / non-PEM input via `custom_ca_cert` is an explicit
        // error, not a silent no-op.
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_pem = Some(b"not pem at all".to_vec());
        let result = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("TlsConfig.custom_ca_cert")
                && err_msg.contains("no certificates found"),
            "expected error to name the public field + 'no certificates found', got: {err_msg}"
        );
    }

    #[test]
    fn test_http_client_with_in_memory_pem_bytes() {
        // Public-API path: PEM bytes pass through the internal
        // `trusted_certificate_pem` field directly (no tempfile shim
        // required by foreign-language wrappers).
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_pem = Some(TEST_CA_CERT_PEM.as_bytes().to_vec());
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(client.is_ok());
    }

    #[test]
    fn test_tls_config_from_public_maps_all_fields() {
        // accept_self_signed=true maps to Some(true);
        // skip_hostname_verification=true maps to Some(true);
        // custom_ca_cert maps to trusted_certificate_pem.
        let public = crate::config::TlsConfig {
            custom_ca_cert: Some(b"pem-bytes".to_vec()),
            accept_self_signed: true,
            skip_hostname_verification: true,
            client_cert_pem: Some(b"cert-bytes".to_vec()),
            client_key_pem: Some(b"key-bytes".to_vec()),
            check_certificate_revocation: Some(true),
            accept_undetermined_certificate_revocation: Some(true),
        };
        let internal = TlsConfig::from_public(&public);
        assert_eq!(internal.allow_self_signed, Some(true));
        assert_eq!(internal.allow_hostname_mismatch, Some(true));
        assert_eq!(
            internal.trusted_certificate_pem,
            Some(b"pem-bytes".to_vec())
        );
        assert_eq!(internal.client_cert_pem, Some(b"cert-bytes".to_vec()));
        assert_eq!(internal.client_key_pem, Some(b"key-bytes".to_vec()));
        // `enabled` and `trusted_certificate_path` stay at internal
        // defaults — the public surface doesn't expose them.
        assert!(internal.enabled.is_none());
        assert!(internal.trusted_certificate_path.is_none());
    }

    #[test]
    fn test_tls_config_from_public_default_is_strict() {
        // A default public TlsConfig produces an internal config that
        // **explicitly** force-disables every permissive switch
        // (`Some(false)`), not `None`. The reason: if a future
        // internal default were to flip lenient, a public caller
        // relying on `TlsConfig::default()` must still get strict TLS
        // — `None` here would inherit the (hypothetical) lenient
        // default, `Some(false)` overrides it.
        let internal = TlsConfig::from_public(&crate::config::TlsConfig::default());
        assert_eq!(internal.allow_self_signed, Some(false));
        assert_eq!(internal.allow_hostname_mismatch, Some(false));
        assert!(internal.trusted_certificate_pem.is_none());
        assert!(internal.trusted_certificate_path.is_none());
        // mTLS unset by default.
        assert!(internal.client_cert_pem.is_none());
        assert!(internal.client_key_pem.is_none());
    }

    #[test]
    fn test_http_client_via_public_tls_config_with_self_signed_accepts_build() {
        // End-to-end builder check: a Session-style construction
        // (public TlsConfig -> from_public -> HttpClientConfig ->
        // reqwest builder) succeeds when accept_self_signed is set.
        let public = crate::config::TlsConfig {
            custom_ca_cert: None,
            accept_self_signed: true,
            skip_hostname_verification: false,
            ..crate::config::TlsConfig::default()
        };
        let config = HttpClientConfig {
            tls: TlsConfig::from_public(&public),
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(
            client.is_ok(),
            "reqwest client construction should succeed when accept_self_signed=true is set"
        );
    }

    #[test]
    fn test_http_client_via_public_tls_config_with_custom_ca_accepts_build() {
        let public = crate::config::TlsConfig {
            custom_ca_cert: Some(TEST_CA_CERT_PEM.as_bytes().to_vec()),
            accept_self_signed: false,
            skip_hostname_verification: false,
            ..crate::config::TlsConfig::default()
        };
        let config = HttpClientConfig {
            tls: TlsConfig::from_public(&public),
            ..HttpClientConfig::default()
        };
        let client = DatabricksHttpClient::new(config, default_retry_configs());
        assert!(
            client.is_ok(),
            "reqwest client construction should succeed when custom_ca_cert is set with a valid PEM"
        );
    }

    #[test]
    fn test_mtls_requires_both_cert_and_key() {
        // A client cert without its key (or vice versa) is a caller
        // error — surface it as InvalidArgument at build time rather
        // than attempting a half-configured handshake.
        let cert_only = HttpClientConfig {
            tls: TlsConfig {
                client_cert_pem: Some(b"cert".to_vec()),
                client_key_pem: None,
                ..TlsConfig::default()
            },
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(cert_only, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
        assert!(err.message.contains("client_key_pem"));

        let key_only = HttpClientConfig {
            tls: TlsConfig {
                client_cert_pem: None,
                client_key_pem: Some(b"key".to_vec()),
                ..TlsConfig::default()
            },
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(key_only, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
        assert!(err.message.contains("client_cert_pem"));
    }

    #[test]
    fn test_mtls_invalid_pem_is_rejected() {
        // Garbage cert+key bytes must fail the reqwest Identity parse
        // with an InvalidArgument, not panic. The PEM headers are
        // assembled at runtime (rather than written as string literals)
        // so the repo's secret scanner doesn't flag a bare
        // `BEGIN PRIVATE KEY` marker — the body is the non-key literal
        // "nope" regardless.
        let pem = |label: &str| format!("-----BEGIN {label}-----\nnope\n-----END {label}-----\n");
        let config = HttpClientConfig {
            tls: TlsConfig {
                client_cert_pem: Some(pem("CERTIFICATE").into_bytes()),
                client_key_pem: Some(pem(&format!("{} KEY", "PRIVATE")).into_bytes()),
                ..TlsConfig::default()
            },
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(config, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
    }

    #[test]
    fn test_mtls_mismatched_cert_and_key_is_rejected() {
        let cert_key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["client.invalid".to_string()])
            .unwrap()
            .self_signed(&cert_key)
            .unwrap();
        let other_key = rcgen::KeyPair::generate().unwrap();
        let config = HttpClientConfig {
            tls: TlsConfig {
                client_cert_pem: Some(cert.pem().into_bytes()),
                client_key_pem: Some(other_key.serialize_pem().into_bytes()),
                ..TlsConfig::default()
            },
            ..HttpClientConfig::default()
        };
        let err = DatabricksHttpClient::new(config, default_retry_configs()).unwrap_err();
        assert_eq!(err.code, crate::kernel_error::ErrorCode::InvalidArgument);
    }

    #[test]
    fn test_proxy_config_debug_redacts_password() {
        let config = ProxyConfig {
            url: Some("socks5h://urluser:urlsecret@proxy:1080".to_string()),
            username: Some("user".to_string()),
            password: Some("secret123".to_string()),
            bypass_hosts: None,
            ..Default::default()
        };
        let debug_output = format!("{:?}", config);
        assert!(debug_output.contains("[REDACTED]"));
        assert!(!debug_output.contains("secret123"));
        assert!(debug_output.contains("socks5h://***@proxy:1080"));
        assert!(!debug_output.contains("urlsecret"));
        assert!(!debug_output.contains("urluser"));
    }

    // --- Retry integration tests (with wiremock) ---

    mod retry_integration {
        use super::*;
        use crate::client::retry::{
            build_retry_configs, RequestCategory, RequestType, RetryConfig, RetryConfigOverrides,
        };
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicU32, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn test_client_with_http_config(
            retry_config: RetryConfig,
            http_config: HttpClientConfig,
        ) -> DatabricksHttpClient {
            let mut overrides = HashMap::new();
            let ovr = RetryConfigOverrides {
                min_wait: Some(retry_config.min_wait),
                max_wait: Some(retry_config.max_wait),
                overall_timeout: Some(retry_config.overall_timeout),
                max_retries: Some(retry_config.max_retries),
                override_retryable_codes: retry_config.override_retryable_codes.clone(),
            };
            overrides.insert(RequestCategory::Sea, ovr.clone());
            overrides.insert(RequestCategory::CloudFetch, ovr.clone());
            overrides.insert(RequestCategory::Auth, ovr.clone());
            overrides.insert(RequestCategory::Telemetry, ovr);

            let global = RetryConfig::default();
            let retry_configs = build_retry_configs(&global, &overrides);
            let client = DatabricksHttpClient::new(http_config, retry_configs).unwrap();
            let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
            client.set_auth_provider(auth);
            client
        }

        /// Build a client pointed at the mock server with short retry waits for fast tests.
        fn test_client(
            mock_server: &MockServer,
            retry_config: RetryConfig,
        ) -> DatabricksHttpClient {
            // Override the client's base URL by using the mock_server URI directly in requests
            let _ = mock_server; // used by caller to build request URLs
            test_client_with_http_config(retry_config, HttpClientConfig::default())
        }

        /// Short retry config for fast tests (10ms waits instead of 1s).
        fn fast_retry_config(max_retries: u32) -> RetryConfig {
            RetryConfig {
                min_wait: Duration::from_millis(10),
                max_wait: Duration::from_millis(50),
                overall_timeout: Duration::from_secs(10),
                max_retries,
                override_retryable_codes: None,
            }
        }

        async fn read_request_head(stream: &mut TcpStream) {
            let mut received = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let read = stream.read(&mut buffer).await.unwrap();
                if read == 0 {
                    return;
                }
                received.extend_from_slice(&buffer[..read]);
                if received.windows(4).any(|window| window == b"\r\n\r\n") {
                    return;
                }
            }
        }

        async fn write_ok_response(stream: &mut TcpStream) {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn test_connection_refused_retries_until_attempt_limit() {
            // Reserve an ephemeral port and release it so every connection is
            // refused. The final error records the number of attempts made.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);

            let client =
                test_client_with_http_config(fast_retry_config(2), HttpClientConfig::default());
            let request = client
                .inner()
                .get(format!("http://{address}/test"))
                .build()
                .unwrap();

            let error = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect_err("closed port must fail");
            assert!(
                error.message.contains("after 3 attempts"),
                "connection refusal should consume the retry budget: {error}"
            );
        }

        #[tokio::test]
        async fn test_connection_closed_before_response_is_retried() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let accepted = Arc::new(AtomicU32::new(0));
            let server_accepted = Arc::clone(&accepted);

            let server = tokio::spawn(async move {
                for attempt in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    server_accepted.fetch_add(1, Ordering::SeqCst);
                    read_request_head(&mut stream).await;
                    if attempt == 0 {
                        // EOF before any response bytes simulates a connection
                        // dropped/reset after the request reached the peer.
                        continue;
                    }
                    write_ok_response(&mut stream).await;
                }
            });

            let client =
                test_client_with_http_config(fast_retry_config(2), HttpClientConfig::default());
            let request = client
                .inner()
                .get(format!("http://{address}/test"))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect("idempotent request should recover after a dropped connection");
            assert_eq!(response.text().await.unwrap(), "ok");
            assert_eq!(
                accepted.load(Ordering::SeqCst),
                2,
                "server must observe the retry before its task is awaited"
            );
            server.await.unwrap();
        }

        #[tokio::test]
        async fn test_per_request_timeout_is_retried() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let accepted = Arc::new(AtomicU32::new(0));
            let server_accepted = Arc::clone(&accepted);

            let server = tokio::spawn(async move {
                for attempt in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    server_accepted.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        tokio::spawn(async move {
                            read_request_head(&mut stream).await;
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        });
                    } else {
                        read_request_head(&mut stream).await;
                        write_ok_response(&mut stream).await;
                    }
                }
            });

            let http_config = HttpClientConfig {
                connect_timeout: Duration::from_millis(100),
                read_timeout: Duration::from_millis(75),
                ..HttpClientConfig::default()
            };
            let client = test_client_with_http_config(fast_retry_config(2), http_config);
            let request = client
                .inner()
                .get(format!("http://{address}/test"))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect("idempotent request should recover after its deadline");
            assert_eq!(response.text().await.unwrap(), "ok");
            assert_eq!(
                accepted.load(Ordering::SeqCst),
                2,
                "server must observe the retry before its task is awaited"
            );
            server.await.unwrap();
        }

        #[tokio::test]
        async fn test_non_idempotent_read_timeout_preserves_retryable_flag() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
                .mount(&server)
                .await;
            let client = test_client_with_http_config(
                fast_retry_config(2),
                HttpClientConfig {
                    read_timeout: Duration::from_millis(75),
                    ..HttpClientConfig::default()
                },
            );
            let request = client
                .inner()
                .post(format!("{}/test", server.uri()))
                .build()
                .unwrap();
            let error = client
                .execute(request, RequestType::ExecuteStatement)
                .await
                .expect_err("response must time out after the request is sent");

            assert_eq!(server.received_requests().await.unwrap().len(), 1);
            assert!(error.message.contains("after 1 attempts"), "{error}");
            assert!(error.message.contains("timed out"), "{error}");
            assert!(
                error.retryable,
                "preserve the existing network-error flag: {error}"
            );
        }

        #[tokio::test]
        async fn test_redirect_failure_preserves_retryable_flag() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(
                    ResponseTemplate::new(302)
                        .insert_header("Location", format!("{}/test", server.uri())),
                )
                .mount(&server)
                .await;
            let client = test_client(&server, fast_retry_config(2));
            let request = client
                .inner()
                .get(format!("{}/test", server.uri()))
                .build()
                .unwrap();
            let error = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect_err("redirect loop must fail");

            assert!(error.message.contains("after 1 attempts"), "{error}");
            assert!(error.message.contains("redirect"), "{error}");
            assert!(
                error.retryable,
                "preserve the existing network-error flag: {error}"
            );
        }

        #[tokio::test]
        async fn test_idempotent_request_succeeds_on_retry_after_503() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 503 twice, then 200
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        ResponseTemplate::new(503)
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(5));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 3);
        }

        #[tokio::test]
        async fn test_idempotent_request_fails_after_max_retries() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Always return 503
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(503)
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let result = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(result.is_err());
            // max_retries=3 means 4 total attempts (1 initial + 3 retries)
            assert_eq!(attempt_count.load(Ordering::SeqCst), 4);
        }

        #[tokio::test]
        async fn test_idempotent_request_retries_500() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 500 once, then 200 — idempotent strategy retries 500
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        ResponseTemplate::new(500)
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn test_idempotent_no_retry_on_400() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(400).set_body_string("bad request")
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let result = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(result.is_err());
            // 400 is non-retryable — only 1 attempt
            assert_eq!(attempt_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn test_http_error_parses_sea_error_envelope() {
            // A transport-level 4xx whose body is the SEA error envelope
            // must surface the structured error_code / sql_state on the
            // returned Error (not just the raw body in the message),
            // mirroring the statement-level terminal_outcome path.
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(ResponseTemplate::new(400).set_body_string(
                    r#"{"error_code":"BAD_REQUEST","message":"bad thing happened","sql_state":"42000"}"#,
                ))
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();
            let err = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect_err("400 must error");

            assert_eq!(err.error_code.as_deref(), Some("BAD_REQUEST"));
            assert_eq!(err.sql_state.as_deref(), Some("42000"));
            // The structured server message is folded into the message.
            assert!(
                err.message.contains("bad thing happened"),
                "message should carry the server text, got: {}",
                err.message
            );
        }

        #[tokio::test]
        async fn test_http_error_non_envelope_body_falls_back_to_raw() {
            // A non-JSON body keeps today's behavior: raw body in the
            // message, no structured error_code/sql_state.
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(ResponseTemplate::new(400).set_body_string("plain text error"))
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();
            let err = client
                .execute(request, RequestType::GetStatementStatus)
                .await
                .expect_err("400 must error");

            assert!(err.error_code.is_none());
            assert!(err.message.contains("plain text error"));
        }

        #[tokio::test]
        async fn test_idempotent_no_retry_on_401() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(401).set_body_string("unauthorized")
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let result = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(result.is_err());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn test_non_idempotent_no_retry_on_500() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(500).set_body_string("server error")
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .post(format!("{}/test", mock_server.uri()))
                .body("sql query")
                .build()
                .unwrap();

            let result = client.execute(request, RequestType::ExecuteStatement).await;
            assert!(result.is_err());
            // Non-idempotent: 500 is NOT retryable — only 1 attempt
            assert_eq!(attempt_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn test_non_idempotent_retries_on_429_without_retry_after() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // 429 without Retry-After — still retried for non-idempotent
            // (rate-limited means the request was not executed)
            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        ResponseTemplate::new(429)
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .post(format!("{}/test", mock_server.uri()))
                .body("sql query")
                .build()
                .unwrap();

            let response = client.execute(request, RequestType::ExecuteStatement).await;
            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn test_non_idempotent_no_retry_on_503_without_retry_after() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // 503 WITHOUT Retry-After — should NOT retry for non-idempotent
            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(503)
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .post(format!("{}/test", mock_server.uri()))
                .body("sql query")
                .build()
                .unwrap();

            let result = client.execute(request, RequestType::ExecuteStatement).await;
            assert!(result.is_err());
            // No Retry-After on 503 → not retried for non-idempotent — only 1 attempt
            assert_eq!(attempt_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn test_non_idempotent_retries_on_503_with_retry_after() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 503 with Retry-After twice, then 200
            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        ResponseTemplate::new(503).append_header("Retry-After", "0")
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .post(format!("{}/test", mock_server.uri()))
                .body("sql query")
                .build()
                .unwrap();

            let response = client.execute(request, RequestType::ExecuteStatement).await;
            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 3);
        }

        #[tokio::test]
        async fn test_retry_after_header_honored() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 429 with Retry-After: 0, then 200
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        ResponseTemplate::new(429).append_header("Retry-After", "0")
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let start = std::time::Instant::now();
            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            let elapsed = start.elapsed();

            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 2);
            // Retry-After: 0 clamped to min_wait=10ms + jitter(50-750ms)
            // Should complete quickly (under 2s)
            assert!(elapsed < Duration::from_secs(2));
        }

        #[tokio::test]
        async fn test_overall_timeout_stops_retries() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Always return 503
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(503)
                })
                .mount(&mock_server)
                .await;

            // overall_timeout=2s with min_wait=500ms + jitter means ~2-3 attempts max
            let config = RetryConfig {
                min_wait: Duration::from_millis(500),
                max_wait: Duration::from_millis(800),
                overall_timeout: Duration::from_secs(2),
                max_retries: 100, // high limit — timeout should stop us first
                override_retryable_codes: None,
            };
            let client = test_client(&mock_server, config);
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let result = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(result.is_err());
            let err_msg = format!("{:?}", result.unwrap_err());
            assert!(err_msg.contains("retry timeout exceeded"));
            // Should have made 2-4 attempts before timeout (not 100)
            let attempts = attempt_count.load(Ordering::SeqCst);
            assert!(
                (2..=5).contains(&attempts),
                "Expected 2-5 attempts, got {}",
                attempts
            );
        }

        #[tokio::test]
        async fn test_override_retryable_codes() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 418 once, then 200
            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        ResponseTemplate::new(418) // I'm a teapot — not normally retryable
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            // Override: make 418 retryable
            let mut codes = HashSet::new();
            codes.insert(418);
            let config = RetryConfig {
                min_wait: Duration::from_millis(10),
                max_wait: Duration::from_millis(50),
                overall_timeout: Duration::from_secs(10),
                max_retries: 3,
                override_retryable_codes: Some(codes),
            };

            let client = test_client(&mock_server, config);
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(response.is_ok());
            assert_eq!(attempt_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn test_cloudfetch_403_not_retried_at_http_layer() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 403 (expired presigned URL) — should NOT be retried at HTTP layer
            Mock::given(method("GET"))
                .and(path("/presigned"))
                .respond_with(move |_req: &wiremock::Request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(403).set_body_string("access denied")
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .get(format!("{}/presigned", mock_server.uri()))
                .build()
                .unwrap();

            let result = client
                .execute_without_auth(request, RequestType::CloudFetchDownload)
                .await;
            assert!(result.is_err());
            // 403 is non-retryable for idempotent requests — only 1 attempt
            assert_eq!(attempt_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn test_exponential_backoff_timing() {
            // Verify that delays between attempts follow exponential backoff.
            // Config: min_wait=100ms, max_wait=500ms
            // Per spec: exp_backoff = 2^attempt * min_wait
            // Expected: attempt 1→2: ~200ms+jitter, attempt 2→3: ~400ms+jitter, attempt 3→4: ~500ms(capped)+jitter
            let mock_server = MockServer::start().await;
            let timestamps = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
            let ts = timestamps.clone();

            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    ts.lock().unwrap().push(Instant::now());
                    ResponseTemplate::new(503)
                })
                .mount(&mock_server)
                .await;

            let config = RetryConfig {
                min_wait: Duration::from_millis(100),
                max_wait: Duration::from_millis(500),
                overall_timeout: Duration::from_secs(30),
                max_retries: 3,
                override_retryable_codes: None,
            };
            let client = test_client(&mock_server, config);
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let _ = client
                .execute(request, RequestType::GetStatementStatus)
                .await;

            let ts = timestamps.lock().unwrap();
            assert_eq!(ts.len(), 4, "Expected 4 attempts (1 initial + 3 retries)");

            // Proportional jitter: 5-25% of base (min 50ms)
            // Gap 1→2: 200ms base, jitter 50-50ms (5%=10ms clamped to 50ms) → 250-300ms
            let gap1 = ts[1].duration_since(ts[0]);
            assert!(
                gap1 >= Duration::from_millis(200) && gap1 <= Duration::from_millis(400),
                "Gap 1→2: {:?}, expected 200-400ms",
                gap1
            );

            // Gap 2→3: 400ms base, jitter 50-100ms → 450-500ms
            let gap2 = ts[2].duration_since(ts[1]);
            assert!(
                gap2 >= Duration::from_millis(400) && gap2 <= Duration::from_millis(600),
                "Gap 2→3: {:?}, expected 400-600ms",
                gap2
            );

            // Gap 3→4: 800ms capped to 500ms base, jitter 50-125ms → 550-625ms
            let gap3 = ts[3].duration_since(ts[2]);
            assert!(
                gap3 >= Duration::from_millis(500) && gap3 <= Duration::from_millis(750),
                "Gap 3→4: {:?}, expected 500-750ms (capped at max_wait=500ms)",
                gap3
            );

            // Exponential growth verified: gap1 < gap2 < gap3
            // Proportional jitter keeps ranges tight, so growth is clearly visible.
        }

        #[tokio::test]
        async fn test_retry_after_header_delays_correctly() {
            // Verify that Retry-After: N causes a delay of at least N seconds
            // (clamped to min_wait, plus jitter)
            let mock_server = MockServer::start().await;
            let timestamps = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
            let ts = timestamps.clone();

            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = ts.lock().unwrap().len();
                    ts.lock().unwrap().push(Instant::now());
                    if n < 1 {
                        // Tell client to wait 1 second
                        ResponseTemplate::new(429).append_header("Retry-After", "1")
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let config = RetryConfig {
                min_wait: Duration::from_millis(50), // low min so Retry-After dominates
                max_wait: Duration::from_secs(5),
                overall_timeout: Duration::from_secs(30),
                max_retries: 3,
                override_retryable_codes: None,
            };
            let client = test_client(&mock_server, config);
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(response.is_ok());

            let ts = timestamps.lock().unwrap();
            assert_eq!(ts.len(), 2);

            // Gap should be ~1s (Retry-After) + 5-25% jitter = 1050ms-1250ms
            let gap = ts[1].duration_since(ts[0]);
            assert!(
                gap >= Duration::from_millis(1000) && gap <= Duration::from_millis(1500),
                "Gap with Retry-After:1: {:?}, expected 1050-1500ms",
                gap
            );
        }

        #[tokio::test]
        async fn test_retry_after_clamped_to_max_wait() {
            // Retry-After: 10 but max_wait: 500ms → should clamp to 500ms + jitter
            let mock_server = MockServer::start().await;
            let timestamps = Arc::new(std::sync::Mutex::new(Vec::<Instant>::new()));
            let ts = timestamps.clone();

            Mock::given(method("GET"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = ts.lock().unwrap().len();
                    ts.lock().unwrap().push(Instant::now());
                    if n < 1 {
                        // Tell client to wait 10 seconds — but max_wait will clamp this
                        ResponseTemplate::new(429).append_header("Retry-After", "10")
                    } else {
                        ResponseTemplate::new(200).set_body_string("ok")
                    }
                })
                .mount(&mock_server)
                .await;

            let config = RetryConfig {
                min_wait: Duration::from_millis(50),
                max_wait: Duration::from_millis(500), // clamp Retry-After:10 down to 500ms
                overall_timeout: Duration::from_secs(30),
                max_retries: 3,
                override_retryable_codes: None,
            };
            let client = test_client(&mock_server, config);
            let request = client
                .inner()
                .get(format!("{}/test", mock_server.uri()))
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::GetStatementStatus)
                .await;
            assert!(response.is_ok());

            let ts = timestamps.lock().unwrap();
            assert_eq!(ts.len(), 2);

            // Gap should be ~500ms (clamped max_wait) + 5-25% jitter = 525-625ms
            // Crucially, NOT 10 seconds
            let gap = ts[1].duration_since(ts[0]);
            assert!(
                gap >= Duration::from_millis(500) && gap <= Duration::from_millis(800),
                "Gap with clamped Retry-After: {:?}, expected 525-800ms (NOT 10s)",
                gap
            );
        }

        #[tokio::test]
        async fn test_metadata_query_retries_as_idempotent() {
            let mock_server = MockServer::start().await;
            let attempt_count = Arc::new(AtomicU32::new(0));
            let counter = attempt_count.clone();

            // Return 500 once, then 200
            // ExecuteMetadataQuery is idempotent so 500 should be retried
            Mock::given(method("POST"))
                .and(path("/test"))
                .respond_with(move |_req: &wiremock::Request| {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        ResponseTemplate::new(500)
                    } else {
                        ResponseTemplate::new(200).set_body_string("{}")
                    }
                })
                .mount(&mock_server)
                .await;

            let client = test_client(&mock_server, fast_retry_config(3));
            let request = client
                .inner()
                .post(format!("{}/test", mock_server.uri()))
                .body("SHOW CATALOGS")
                .build()
                .unwrap();

            let response = client
                .execute(request, RequestType::ExecuteMetadataQuery)
                .await;
            assert!(response.is_ok());
            // Idempotent: 500 is retried — 2 attempts
            assert_eq!(attempt_count.load(Ordering::SeqCst), 2);
        }
    }
}
