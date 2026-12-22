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

//! Translate Python auth kwargs into a kernel `AuthConfig`.
//!
//! Supports six `auth_type` values:
//!
//! - `"pat"` — personal access token (`access_token`).
//! - `"oauth-m2m"` — OAuth 2.0 client-credentials (service principal):
//!   `client_id` + `client_secret`, optional `scopes` / `token_url`.
//! - `"oauth-m2m-jwt"` — OAuth 2.0 client-credentials with a JWT
//!   private-key client assertion (RFC 7523): `client_id` +
//!   `jwt_key_file` + `jwt_kid`, optional `jwt_passphrase` /
//!   `jwt_algorithm` / `scopes` / `token_url`.
//! - `"oauth-u2m"` — OAuth 2.0 authorization-code + PKCE browser flow:
//!   optional `client_id` / `redirect_ports` / `scopes` / `token_url` /
//!   `oauth_callback_timeout_secs`.
//! - `"azure-sp-m2m"` — Azure Entra service-principal M2M:
//!   `azure_client_id` + `azure_client_secret`, optional
//!   `azure_tenant_id` (auto-discovered from the workspace when omitted)
//!   / `azure_workspace_resource_id` (opts into the Azure management
//!   token by setting the management-token resource-id header).
//! - `"external"` — a Python `header_provider` callable, called once per
//!   authenticated request (see [`build_external_auth_config`]).
//!
//! OAuth is **kernel-owned**: the kernel acquires and refreshes tokens
//! itself (OIDC discovery against the workspace host, transparent
//! refresh for long-running sessions). The Python wrapper only forwards
//! the credentials / flow parameters.
//!
//! `AuthConfig::OAuthFederation` remains unwired — the
//! wrapper rejects unknown `auth_type` values here so the mistake
//! surfaces at construction time, not deep inside an HTTP retry loop.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use databricks_sql_kernel::auth::oauth::persistence::{
    token_from_store_json, token_to_store_json, TokenPersistence,
};
use databricks_sql_kernel::auth::oauth::OAuthToken;
use databricks_sql_kernel::config::HeaderProviderFn;
use databricks_sql_kernel::{AuthConfig, Error as KError, TokenCacheConfig};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3::{PyTraverseError, PyVisit};

/// OAuth parameters forwarded from the Python `Session` constructor.
///
/// All fields are optional at the Python boundary; per-`auth_type`
/// validation (e.g. M2M requires `client_id` + `client_secret`) happens
/// in [`build_auth_config`]. Grouping them in one struct keeps
/// [`build_auth_config`]'s signature stable as OAuth knobs grow.
#[derive(Default)]
pub(crate) struct OAuthParams {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub scopes: Option<Vec<String>>,
    pub token_url: Option<String>,
    /// Candidate U2M redirect ports, tried in order (first free binds). A
    /// single fixed port is just a one-element list (`vec![port]`); a
    /// multi-port list gives the busy-port fallback the Thrift connector has
    /// across its registered ports (`databricks-sql-python` → the discrete
    /// set `8020`/`8025`, not a contiguous range).
    /// `None` → the databricks-sql-python default (8020) when the
    /// default client is in use, else the kernel default. At the pyo3
    /// boundary an explicit *empty* list is rejected (see
    /// [`build_auth_config`]), not defaulted.
    pub redirect_ports: Option<Vec<u16>>,
    pub callback_timeout_secs: Option<u64>,
    // JWT private-key M2M (`auth_type="oauth-m2m-jwt"`).
    pub jwt_key_file: Option<String>,
    pub jwt_kid: Option<String>,
    pub jwt_passphrase: Option<String>,
    pub jwt_algorithm: Option<String>,
    pub identity_federation_client_id: Option<String>,
    /// Azure Entra service-principal credentials (`azure-sp-m2m`). The kernel
    /// resolves the Entra endpoint / scope and (when `azure_tenant_id` is
    /// omitted) the tenant itself.
    pub azure_client_id: Option<String>,
    pub azure_client_secret: Option<String>,
    pub azure_tenant_id: Option<String>,
    pub azure_workspace_resource_id: Option<String>,
    /// U2M on-disk token-cache control. `None` ⇒ kernel default (enabled,
    /// machine-local key). `Some(false)` disables on-disk persistence;
    /// `Some(true)` keeps it. A passphrase with no explicit flag implies
    /// enabled.
    pub token_cache_enabled: Option<bool>,
    /// Optional passphrase for the U2M on-disk token cache (AES-256 key).
    /// `None`/blank ⇒ a machine-local derived key.
    pub token_cache_passphrase: Option<String>,
    /// Caller token store for U2M (see [`build_token_store`]). It replaces the
    /// on-disk cache, so the `token_cache_*` fields have no effect with it.
    pub token_store: Option<Arc<dyn TokenPersistence>>,
}

/// Default U2M OAuth client id for the **Python** binding.
///
/// Matches the standalone Thrift connector's `PYSQL_OAUTH_CLIENT_ID`
/// (`databricks-sql-python`) rather than the kernel's bare-Rust
/// fallback (`databricks-sql-connector`). Two reasons:
///
/// 1. **OAuth app identity** — the `use_kernel=True` path registers as
///    the same OAuth app the standalone Python connector does, so
///    admin-side consent screens / SSO policies attribute it
///    consistently (not as the generic CLI client).
/// 2. **Per-binding cache-key isolation** — the kernel's U2M token
///    cache is keyed on `{host, client_id, scopes}`. Distinct client
///    ids keep the pyo3 (Python) and napi (Node,
///    `databricks-sql-connector`) caches from colliding.
///
/// Note: this does NOT share a token-cache *entry* with the standalone
/// Thrift connector — the kernel writes to its own
/// `~/.config/databricks-sql-kernel/oauth/` directory, and the Thrift
/// connector caches U2M tokens in-memory only. The alignment is of the
/// OAuth app identity, not the on-disk cache.
const PYSQL_OAUTH_CLIENT_ID: &str = "databricks-sql-python";

/// Default U2M scopes for the **Python** binding when the caller relies
/// on the default `PYSQL_OAUTH_CLIENT_ID` above.
///
/// The Python binding overrides the U2M client to `databricks-sql-python`
/// (see `PYSQL_OAUTH_CLIENT_ID`), which is registered for `sql` (plus
/// `offline_access`) on the Databricks IdP. These scopes currently match the
/// kernel's own default (`sql offline_access`), but the binding pins them
/// explicitly so the `databricks-sql-python` bundle
/// (`{client_id, scopes, redirect_port}`) stays self-consistent and would not
/// silently break if the kernel default ever changed — a `databricks-sql-python`
/// authorization requesting `all-apis`, say, would fail with
/// `access_denied — Scopes 'all-apis' are not assigned to the client
/// databricks-sql-python`.
///
/// Matches `PYSQL_OAUTH_SCOPES` in the Thrift connector
/// (`databricks-sql-python` `auth/auth.py`), so `use_kernel=True` is
/// drop-in compatible with the standalone Thrift path.
///
/// Only applied when the caller passed neither `client_id` nor `scopes`
/// — a caller supplying their own `client_id` may legitimately want
/// different scopes, and an explicit `scopes` is always honoured verbatim.
const PYSQL_OAUTH_SCOPES: &[&str] = &["sql", "offline_access"];

/// Default U2M redirect port for the **Python** binding.
///
/// The kernel's intrinsic default is `8030` — the port registered for its
/// default `databricks-sql-connector` app. But the Python binding overrides
/// the client to `databricks-sql-python`, whose registered redirect port is
/// `8020` (the standalone connector's `PYSQL_OAUTH_REDIRECT_PORT_RANGE` starts
/// at 8020). `client_id`, `scopes`, and `redirect_port` are a coupled bundle —
/// overriding the client without pinning its port would inherit the kernel's
/// `8030` and fail the browser redirect with `redirect_uri_mismatch`.
///
/// Only applied when the caller relies on the default `client_id`; a caller
/// supplying their own `client_id` owns the matching port too.
const PYSQL_OAUTH_REDIRECT_PORT: u16 = 8020;

/// Build a kernel `AuthConfig` from the Python kwargs the `Session`
/// constructor accepts.
///
/// `auth_type` is one of `"pat"`, `"oauth-m2m"`, `"oauth-m2m-jwt"`,
/// `"oauth-u2m"`, `"azure-sp-m2m"`. Thin
/// wrapper over [`build_auth_config_inner`] that maps its plain-`String`
/// validation error onto a `PyValueError`. Keeping the logic in the
/// inner fn lets the unit tests assert on the error text without an
/// initialized Python interpreter (formatting a `PyErr` needs the GIL).
pub(crate) fn build_auth_config(
    auth_type: &str,
    access_token: Option<String>,
    oauth: OAuthParams,
) -> PyResult<AuthConfig> {
    build_auth_config_inner(auth_type, access_token, oauth).map_err(PyValueError::new_err)
}

/// Pure (Python-free) core of [`build_auth_config`]. Returns the
/// validation error as a `String` so it's unit-testable without the
/// GIL.
fn build_auth_config_inner(
    auth_type: &str,
    access_token: Option<String>,
    oauth: OAuthParams,
) -> Result<AuthConfig, String> {
    if oauth.token_store.is_some() && auth_type != "oauth-u2m" {
        return Err("token_store requires auth_type='oauth-u2m'".to_owned());
    }
    match auth_type {
        "pat" => {
            let token =
                access_token.ok_or_else(|| "auth_type='pat' requires access_token".to_owned())?;
            if token.is_empty() {
                return Err("access_token must not be empty".to_owned());
            }
            AuthConfig::pat(Some(token), oauth.identity_federation_client_id)
                .map_err(|err| err.to_string())
        }
        "oauth-m2m" => {
            // Client credentials grant: both halves are mandatory.
            let client_id = non_empty(oauth.client_id, "auth_type='oauth-m2m' requires client_id")?;
            let client_secret = non_empty(
                oauth.client_secret,
                "auth_type='oauth-m2m' requires client_secret",
            )?;
            AuthConfig::oauth_m2m(
                Some(client_id),
                Some(client_secret),
                oauth.scopes,
                oauth.token_url,
                oauth.identity_federation_client_id,
            )
            .map_err(|err| err.to_string())
        }
        "oauth-m2m-jwt" => {
            // JWT private-key client assertion: client_id + key file +
            // kid are mandatory; passphrase/algorithm are optional (the
            // kernel defaults the algorithm to RS256 and validates the
            // key/algorithm/passphrase at session open).
            let client_id = non_empty(
                oauth.client_id,
                "auth_type='oauth-m2m-jwt' requires client_id",
            )?;
            let jwt_key_file = non_empty(
                oauth.jwt_key_file,
                "auth_type='oauth-m2m-jwt' requires jwt_key_file",
            )?;
            let jwt_kid = non_empty(oauth.jwt_kid, "auth_type='oauth-m2m-jwt' requires jwt_kid")?;
            AuthConfig::oauth_m2m_private_key(
                Some(client_id),
                Some(jwt_key_file),
                Some(jwt_kid),
                oauth.jwt_passphrase,
                oauth.jwt_algorithm,
                oauth.scopes,
                oauth.token_url,
            )
            .map_err(|e| e.message)
        }
        "oauth-u2m" => {
            // Browser flow: every field is optional and `None` lets the
            // kernel apply its defaults (client_id "databricks-sql-connector",
            // redirect port 8030, scopes ["sql", "offline_access"],
            // callback timeout 120s). But a *present-yet-degenerate*
            // value is a footgun the kernel can't distinguish from an
            // intentional setting, so reject those here:
            //   - client_id="" would bypass the default and bind an
            //     empty client id;
            //   - an empty redirect_ports list, or a 0 entry (which binds an
            //     OS-assigned ephemeral port that can't match the IdP's
            //     static redirect_uri);
            //   - callback_timeout_secs=0 means "time out immediately",
            //     not "wait forever" (a common cross-system confusion).
            if matches!(oauth.client_id.as_deref(), Some("")) {
                return Err(
                    "auth_type='oauth-u2m' client_id must be non-empty when set; \
                     omit it to use the default 'databricks-sql-python'"
                        .to_owned(),
                );
            }
            if oauth.callback_timeout_secs == Some(0) {
                return Err(
                    "auth_type='oauth-u2m' oauth_callback_timeout_secs must be > 0 when set \
                     (0 would time out the browser flow immediately); omit it for the default"
                        .to_owned(),
                );
            }
            // `redirect_ports` is the ordered list of candidate callback ports
            // (a single fixed port is just `[port]`). Reject the degenerate
            // shapes: an empty list carries no port, and a 0 entry binds an
            // ephemeral port that can't match the IdP's static redirect_uri.
            if let Some(ports) = oauth.redirect_ports.as_deref() {
                if ports.is_empty() {
                    return Err(
                        "auth_type='oauth-u2m' redirect_ports must be non-empty when set; \
                         omit it for the default"
                            .to_owned(),
                    );
                }
                if ports.contains(&0) {
                    return Err(
                        "auth_type='oauth-u2m' redirect_ports entries must be non-zero \
                         (each must be a static port the IdP redirect_uri can match)"
                            .to_owned(),
                    );
                }
            }
            // Default the U2M OAuth client to the Python connector's
            // own registered client (`databricks-sql-python`), NOT the
            // kernel's bare-Rust fallback (`databricks-sql-connector`). This
            // matches the standalone Thrift connector
            // (`PYSQL_OAUTH_CLIENT_ID` in databricks-sql-python's
            // auth.py) so a user gets the same OAuth app identity whether
            // they use the Thrift backend or `use_kernel=True`. It also
            // keeps the kernel's per-{host,client_id,scopes} cache key
            // distinct from the napi (Node) binding's, which defaults to
            // its own client.
            //
            // Note this does NOT share a token cache *entry* with the
            // standalone Thrift connector: the kernel writes to its own
            // `~/.config/databricks-sql-kernel/oauth/` directory, and the
            // Thrift connector caches U2M tokens in memory only. What is
            // aligned is the OAuth app identity, not the on-disk cache.
            //
            // When BOTH defaults are in play (caller passed no
            // `client_id` and no `scopes`), also default the scopes to
            // the Python-binding set so the default client/scopes pair
            // is internally consistent. The kernel's intrinsic scope
            // default is for its `databricks-sql-connector` client, not for
            // `databricks-sql-python` — see `PYSQL_OAUTH_SCOPES` above.
            let caller_set_client_id = oauth.client_id.is_some();
            let client_id = oauth
                .client_id
                .or_else(|| Some(PYSQL_OAUTH_CLIENT_ID.to_owned()));
            let scopes = match oauth.scopes {
                Some(s) => Some(s),
                None if !caller_set_client_id => {
                    Some(PYSQL_OAUTH_SCOPES.iter().map(|s| (*s).to_owned()).collect())
                }
                None => None,
            };
            // Pin the databricks-sql-python app's own redirect port when
            // relying on the default client_id — the kernel default (8030) is
            // for the databricks-sql-connector app and would mismatch. An
            // explicit caller list (e.g. the connector's registered range for
            // busy-port fallback) is used as-is; otherwise, under the default
            // client, forward the pinned databricks-sql-python port as a
            // one-element list. A custom client_id with no ports defers to the
            // kernel (None) — that app owns its own redirect port.
            let redirect_ports = match oauth.redirect_ports {
                Some(ports) => Some(ports),
                None if !caller_set_client_id => Some(vec![PYSQL_OAUTH_REDIRECT_PORT]),
                None => None,
            };
            let auth = AuthConfig::oauth_u2m(
                client_id,
                redirect_ports,
                scopes,
                oauth.token_url,
                oauth.callback_timeout_secs.map(Duration::from_secs),
                // U2M on-disk token-cache control. Both omitted ⇒ kernel
                // default (enabled, machine-local derived key — preserves
                // cross-restart SSO reuse without writing the token in the
                // clear). Otherwise honor the caller's enable flag /
                // passphrase; a passphrase alone implies enabled.
                match (oauth.token_cache_enabled, oauth.token_cache_passphrase) {
                    (None, None) => None,
                    (enabled, passphrase) => Some(TokenCacheConfig {
                        enabled: enabled.unwrap_or(true),
                        passphrase,
                    }),
                },
                oauth.identity_federation_client_id,
            );
            match oauth.token_store {
                Some(store) => auth
                    .with_u2m_token_store(store)
                    .map_err(|err| err.to_string()),
                None => Ok(auth),
            }
        }
        "azure-sp-m2m" => {
            // Azure Entra service-principal M2M. The kernel owns Azure
            // resolution: it builds the Entra token endpoint + `.default`
            // scope and auto-discovers the tenant from the workspace when
            // `azure_tenant_id` is omitted. The binding forwards the Entra
            // credentials (+ optional tenant + optional workspace resource id
            // for the management-token resource-id header).
            AuthConfig::azure_service_principal(
                oauth.azure_client_id,
                oauth.azure_client_secret,
                oauth.azure_tenant_id,
                oauth.azure_workspace_resource_id,
                oauth.identity_federation_client_id,
            )
            .map_err(|err| err.to_string())
        }
        other => Err(format!(
            "unsupported auth_type {other:?}; expected one of 'pat', 'oauth-m2m', \
             'oauth-m2m-jwt', 'oauth-u2m', 'azure-sp-m2m', 'external'"
        )),
    }
}

/// Build `AuthConfig::External` for `auth_type="external"` from a Python
/// callable. The kernel calls it once per authenticated request, with the
/// GIL acquired only for the call; it returns the request headers as a
/// `dict[str, str]` (or a list of `(name, value)` pairs). An exception it
/// raises fails that request with `KernelError(code="Unauthenticated")`
/// whose message includes the exception's text. No caching or federation is
/// added: the Python connector passes its own provider chain.
///
/// The callable is owned by a [`HeaderProviderOwner`]; the returned link is
/// the `Session`'s reference to it, which each child handle clones.
pub(crate) fn build_external_auth_config(
    header_provider: Option<Py<PyAny>>,
) -> PyResult<(AuthConfig, ProviderLink)> {
    let callable = header_provider
        .ok_or_else(|| PyValueError::new_err("auth_type='external' requires header_provider"))?;
    if !Python::attach(|py| callable.bind(py).is_callable()) {
        return Err(PyValueError::new_err("header_provider must be callable"));
    }
    let (slot, link) = owned_callable(callable)?;
    let auth = AuthConfig::External(Box::new(HeaderProviderFn(move || {
        let slot = Arc::clone(&slot);
        // The GIL wait and the Python call are synchronous: run them on the
        // blocking pool so they never hold a runtime worker that other
        // in-flight requests need.
        async move { call_blocking(move || Python::attach(|py| call_header_provider(py, &slot))).await }
    })));
    Ok((auth, link))
}

/// Build the U2M token store for a Python object with
/// `load(host, client_id, scopes) -> Optional[str]` and
/// `save(host, client_id, scopes, token_json) -> None`. The object is kept
/// alive through the returned link, like a `header_provider`.
pub(crate) fn build_token_store(
    store: Py<PyAny>,
) -> PyResult<(Arc<dyn TokenPersistence>, ProviderLink)> {
    Python::attach(|py| -> PyResult<()> {
        for method in ["load", "save"] {
            let callable = store
                .bind(py)
                .getattr(method)
                .is_ok_and(|attr| attr.is_callable());
            if !callable {
                return Err(PyValueError::new_err(format!(
                    "token_store must have a callable {method}() method"
                )));
            }
        }
        Ok(())
    })?;
    let (slot, link) = owned_callable(store)?;
    Ok((Arc::new(PyTokenStore { slot }), link))
}

/// A caller's Python token store as the kernel's U2M persistence.
///
/// The kernel calls `load` during session open, on each token refresh, and on
/// background refresh, so each call takes the GIL on a blocking-pool thread.
/// Every Python entry point that drives the kernel releases the GIL first, so
/// that wait always ends.
struct PyTokenStore {
    slot: HeaderProviderSlot,
}

#[async_trait::async_trait]
impl TokenPersistence for PyTokenStore {
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> databricks_sql_kernel::Result<Option<OAuthToken>> {
        let slot = Arc::clone(&self.slot);
        let (host, client_id, scopes) = (host.to_owned(), client_id.to_owned(), scopes.to_vec());
        let json = call_blocking(move || {
            Python::try_attach(|py| call_store_load(py, &slot, &host, &client_id, &scopes))
                .unwrap_or_else(|| Err(interpreter_unavailable()))
        })
        .await?;
        json.as_deref().map(token_from_store_json).transpose()
    }

    async fn save(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
        token: &OAuthToken,
    ) -> databricks_sql_kernel::Result<()> {
        let json = token_to_store_json(token)?;
        let slot = Arc::clone(&self.slot);
        let (host, client_id, scopes) = (host.to_owned(), client_id.to_owned(), scopes.to_vec());
        call_blocking(move || {
            Python::try_attach(|py| call_store_save(py, &slot, &host, &client_id, &scopes, &json))
                .unwrap_or_else(|| Err(interpreter_unavailable()))
        })
        .await
    }
}

impl std::fmt::Debug for PyTokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PyTokenStore")
    }
}

/// Runs a Python callback on the blocking pool. The GIL wait and the call are
/// synchronous, so they must not hold a runtime worker that other in-flight
/// requests need.
async fn call_blocking<T: Send + 'static>(
    call: impl FnOnce() -> databricks_sql_kernel::Result<T> + Send + 'static,
) -> databricks_sql_kernel::Result<T> {
    match tokio::task::spawn_blocking(call).await {
        Ok(result) => result,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(KError::io().message(format!("Python callback did not finish: {e}"))),
    }
}

/// A Python object the kernel calls from Rust: the slot the Rust side reads,
/// `None` once the cycle collector cleared it.
pub(crate) type HeaderProviderSlot = Arc<Mutex<Option<Py<PyAny>>>>;

/// A new reference to the slot's object, or `None` once it was released.
fn slot_object(py: Python<'_>, slot: &Mutex<Option<Py<PyAny>>>) -> Option<Py<PyAny>> {
    slot.lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|object| object.clone_ref(py))
}

/// A store call that arrives while the interpreter is finalizing (a background
/// refresh at exit) fails rather than attaching, as the Negotiate callback does.
fn interpreter_unavailable() -> KError {
    KError::io().message("Python interpreter is not available for the OAuth token store")
}

/// Maps a Python exception raised by a token store into the kernel error.
/// The kernel treats a `load` error as a cache miss and logs a `save` error.
/// Only the exception type is kept: its message may quote the token.
fn store_error(py: Python<'_>, call: &str, err: PyErr) -> KError {
    let kind = err
        .get_type(py)
        .name()
        .map(|name| name.to_string())
        .unwrap_or_else(|_| "exception".to_string());
    KError::io().message(format!("OAuth token store {call} raised {kind}"))
}

fn call_store_load(
    py: Python<'_>,
    slot: &HeaderProviderSlot,
    host: &str,
    client_id: &str,
    scopes: &[String],
) -> databricks_sql_kernel::Result<Option<String>> {
    let store = slot_object(py, slot)
        .ok_or_else(|| KError::io().message("token store was released with its Session"))?;
    let result = store
        .bind(py)
        .call_method1("load", (host, client_id, scopes.to_vec()))
        .map_err(|e| store_error(py, "load", e))?;
    if result.is_none() {
        return Ok(None);
    }
    result
        .extract::<String>()
        .map(Some)
        .map_err(|e| store_error(py, "load", e))
}

fn call_store_save(
    py: Python<'_>,
    slot: &HeaderProviderSlot,
    host: &str,
    client_id: &str,
    scopes: &[String],
    token_json: &str,
) -> databricks_sql_kernel::Result<()> {
    let store = slot_object(py, slot)
        .ok_or_else(|| KError::io().message("token store was released with its Session"))?;
    store
        .bind(py)
        .call_method1("save", (host, client_id, scopes.to_vec(), token_json))
        .map(drop)
        .map_err(|e| store_error(py, "save", e))
}

/// Parks a Python callable or store object where the kernel's Rust code can
/// reach it and where the cycle collector can see it. Returns the slot the Rust
/// side reads and the link the holder keeps.
pub(crate) fn owned_callable(callable: Py<PyAny>) -> PyResult<(HeaderProviderSlot, ProviderLink)> {
    let slot: HeaderProviderSlot = Arc::new(Mutex::new(Some(callable)));
    let owner = Python::attach(|py| {
        let slot = Arc::clone(&slot);
        Py::new(py, HeaderProviderOwner { slot })
    })?;
    Ok((slot, ProviderLink(vec![owner])))
}

/// The one Python object that reports the kernel's Python callables (the
/// `header_provider`, the Negotiate token callable, and the token store) to the
/// cycle collector. The kernel reads the same slots from Rust, which Python
/// cannot see, so each object's reference is attributed here.
///
/// Every handle sharing the kernel session (`Session`, `Statement`,
/// `ResultStream`, ...) holds a [`ProviderLink`] to this owner. A reachable
/// handle therefore keeps the callable alive, and a cycle from the callable
/// back to any set of handles is collectable once none is reachable.
#[pyclass(name = "_HeaderProviderOwner")]
pub(crate) struct HeaderProviderOwner {
    slot: HeaderProviderSlot,
}

#[pymethods]
impl HeaderProviderOwner {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // A call in flight holds the lock: skipping it only keeps the
        // callable alive for this pass.
        if let Ok(callable) = self.slot.try_lock() {
            visit.call(&*callable)?;
        }
        Ok(())
    }

    /// Runs only when every handle is unreachable; later callable calls (a
    /// best-effort close) fail closed.
    fn __clear__(&mut self) {
        let callable = self.slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        drop(callable);
    }
}

/// A handle's GC-visible references to its session's [`HeaderProviderOwner`]s;
/// empty unless the session has a Python callable.
#[derive(Default)]
pub(crate) struct ProviderLink(Vec<Py<HeaderProviderOwner>>);

impl ProviderLink {
    /// The link for a child handle created from this one.
    pub(crate) fn clone_ref(&self, py: Python<'_>) -> Self {
        Self(self.0.iter().map(|owner| owner.clone_ref(py)).collect())
    }

    /// Adds the owners of `other` to this link.
    pub(crate) fn absorb(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    /// For the holder's `__traverse__`.
    pub(crate) fn traverse(&self, visit: &PyVisit<'_>) -> Result<(), PyTraverseError> {
        for owner in &self.0 {
            visit.call(owner)?;
        }
        Ok(())
    }

    /// For the holder's `__clear__`.
    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }
}

/// Call the Python header provider and convert its result.
fn call_header_provider(
    py: Python<'_>,
    slot: &Mutex<Option<Py<PyAny>>>,
) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
    let callable = slot_object(py, slot).ok_or_else(|| {
        KError::unauthenticated().message("header_provider was released with its Session")
    })?;
    let to_kernel = |e: PyErr| KError::unauthenticated().message(e.to_string());
    let result = callable.bind(py).call0().map_err(to_kernel)?;
    if let Ok(dict) = result.cast::<PyDict>() {
        dict.iter()
            .map(|(name, value)| Ok((name.extract()?, value.extract()?)))
            .collect::<PyResult<Vec<(String, String)>>>()
    } else {
        result.extract::<Vec<(String, String)>>()
    }
    .map_err(|_| {
        KError::unauthenticated()
            .message("header_provider must return a dict of str to str or a list of (str, str)")
    })
}

/// Unwrap an `Option<String>` that must be present and non-empty,
/// mapping both the missing and the empty case to the same error
/// message.
fn non_empty(value: Option<String>, msg: &str) -> Result<String, String> {
    match value {
        Some(s) if !s.is_empty() => Ok(s),
        _ => Err(msg.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pat_requires_token() {
        let err = build_auth_config_inner("pat", None, OAuthParams::default()).unwrap_err();
        assert!(err.contains("requires access_token"));
        let err = build_auth_config_inner("pat", Some(String::new()), OAuthParams::default())
            .unwrap_err();
        assert!(err.contains("must not be empty"));
    }

    #[test]
    fn pat_builds() {
        let cfg = build_auth_config_inner(
            "pat",
            Some("dapi123".into()),
            OAuthParams {
                identity_federation_client_id: Some("federation-client".into()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(matches!(
            cfg,
            AuthConfig::Pat {
                token,
                identity_federation_client_id: Some(client_id),
            } if token == "dapi123" && client_id == "federation-client"
        ));
    }

    #[test]
    fn m2m_requires_client_id_and_secret() {
        // No client_id.
        let err = build_auth_config_inner(
            "oauth-m2m",
            None,
            OAuthParams {
                client_secret: Some("sec".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("client_id"));

        // client_id but no secret.
        let err = build_auth_config_inner(
            "oauth-m2m",
            None,
            OAuthParams {
                client_id: Some("id".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("client_secret"));

        // Empty client_id rejected like a missing one.
        let err = build_auth_config_inner(
            "oauth-m2m",
            None,
            OAuthParams {
                client_id: Some(String::new()),
                client_secret: Some("sec".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("client_id"));
    }

    #[test]
    fn m2m_builds_with_optional_fields() {
        let cfg = build_auth_config_inner(
            "oauth-m2m",
            None,
            OAuthParams {
                client_id: Some("id".into()),
                client_secret: Some("sec".into()),
                scopes: Some(vec!["all-apis".into()]),
                token_url: Some("https://example/token".into()),
                identity_federation_client_id: Some("federation-client".into()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthM2M {
                client_id,
                client_secret,
                scopes,
                token_url_override,
                identity_federation_client_id,
            } => {
                assert_eq!(client_id, "id");
                assert_eq!(client_secret, "sec");
                assert_eq!(scopes, Some(vec!["all-apis".to_string()]));
                assert_eq!(token_url_override.as_deref(), Some("https://example/token"));
                assert_eq!(
                    identity_federation_client_id.as_deref(),
                    Some("federation-client")
                );
            }
            other => panic!("expected OAuthM2M, got {other:?}"),
        }
    }

    #[test]
    fn m2m_jwt_requires_client_id_key_file_and_kid() {
        // Missing client_id.
        let err = build_auth_config_inner(
            "oauth-m2m-jwt",
            None,
            OAuthParams {
                jwt_key_file: Some("/k.pem".into()),
                jwt_kid: Some("kid".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("client_id"), "{err}");

        // Missing key file.
        let err = build_auth_config_inner(
            "oauth-m2m-jwt",
            None,
            OAuthParams {
                client_id: Some("id".into()),
                jwt_kid: Some("kid".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("jwt_key_file"), "{err}");

        // Missing kid.
        let err = build_auth_config_inner(
            "oauth-m2m-jwt",
            None,
            OAuthParams {
                client_id: Some("id".into()),
                jwt_key_file: Some("/k.pem".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("jwt_kid"), "{err}");
    }

    #[test]
    fn m2m_jwt_builds_with_all_fields() {
        let cfg = build_auth_config_inner(
            "oauth-m2m-jwt",
            None,
            OAuthParams {
                client_id: Some("id".into()),
                jwt_key_file: Some("/k.pem".into()),
                jwt_kid: Some("kid".into()),
                jwt_passphrase: Some("pass".into()),
                jwt_algorithm: Some("ES256".into()),
                scopes: Some(vec!["all-apis".into()]),
                token_url: Some("https://example/token".into()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthM2MPrivateKey {
                client_id,
                jwt_key_file,
                jwt_kid,
                jwt_passphrase,
                jwt_algorithm,
                scopes,
                token_url_override,
            } => {
                assert_eq!(client_id, "id");
                assert_eq!(jwt_key_file, "/k.pem");
                assert_eq!(jwt_kid, "kid");
                assert_eq!(jwt_passphrase.as_deref(), Some("pass"));
                assert_eq!(jwt_algorithm.as_deref(), Some("ES256"));
                assert_eq!(scopes, Some(vec!["all-apis".to_string()]));
                assert_eq!(token_url_override.as_deref(), Some("https://example/token"));
            }
            other => panic!("expected OAuthM2MPrivateKey, got {other:?}"),
        }
    }

    #[test]
    fn u2m_defaults_client_id_and_scopes_to_python_connector() {
        // U2M takes no mandatory fields. The Python binding defaults the
        // OAuth client_id to `databricks-sql-python` (NOT the kernel's
        // default `databricks-sql-connector`) so it matches the standalone
        // Thrift connector and gets a cache key distinct from the napi
        // binding. It pins scopes to `["sql", "offline_access"]` for the
        // databricks-sql-python app; these match the kernel's default scopes
        // but are pinned explicitly so the bundle stays self-consistent.
        let cfg = build_auth_config_inner("oauth-u2m", None, OAuthParams::default()).unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                client_id,
                redirect_ports,
                scopes,
                token_url_override,
                callback_timeout,
                token_cache,
                identity_federation_client_id,
                token_store,
                ..
            } => {
                assert!(token_store.is_none());
                assert_eq!(client_id.as_deref(), Some("databricks-sql-python"));
                // Python bundle pins its own app's registered port (8020),
                // NOT the kernel default 8030 (databricks-sql-connector). With
                // no explicit range, the single pinned port is forwarded as a
                // one-element candidate list.
                assert_eq!(redirect_ports, Some(vec![8020]));
                assert_eq!(
                    scopes,
                    Some(vec!["sql".to_string(), "offline_access".to_string()])
                );
                assert!(token_url_override.is_none());
                assert!(callback_timeout.is_none());
                // Left as `None` so the kernel default applies: on-disk cache
                // enabled, encrypted under a machine-local derived key. Pinned
                // because overriding it here would silently drop the
                // cross-connection SSO reuse the cache exists to provide.
                assert!(
                    token_cache.is_none(),
                    "Python U2M should defer to the kernel's token-cache default"
                );
                assert!(identity_federation_client_id.is_none());
            }
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
    }

    #[test]
    fn u2m_redirect_ports_are_forwarded() {
        // A caller-supplied port range (the connector's registered redirect
        // URIs) is carried through onto the config for busy-port fallback.
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                client_id: Some("databricks-sql-python".to_string()),
                redirect_ports: Some(vec![8020, 8021, 8022, 8023, 8024]),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M { redirect_ports, .. } => {
                assert_eq!(redirect_ports, Some(vec![8020, 8021, 8022, 8023, 8024]));
            }
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
    }

    #[test]
    fn u2m_token_cache_control_maps_to_config() {
        // Neither field set → None → the kernel default (enabled, machine key).
        match build_auth_config_inner("oauth-u2m", None, OAuthParams::default()).unwrap() {
            AuthConfig::OAuthU2M { token_cache, .. } => assert!(token_cache.is_none()),
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
        // Explicit disable → Some(TokenCacheConfig { enabled: false }).
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                token_cache_enabled: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                token_cache: Some(tc),
                ..
            } => {
                assert!(!tc.enabled);
                assert!(tc.passphrase.is_none());
            }
            other => panic!("expected OAuthU2M with token_cache, got {other:?}"),
        }
        // Passphrase with no explicit flag implies enabled.
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                token_cache_passphrase: Some("s3cret".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                token_cache: Some(tc),
                ..
            } => {
                assert!(tc.enabled);
                assert_eq!(tc.passphrase.as_deref(), Some("s3cret"));
            }
            other => panic!("expected OAuthU2M with token_cache, got {other:?}"),
        }
    }

    #[test]
    fn u2m_empty_redirect_ports_rejected() {
        let err = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                redirect_ports: Some(vec![]),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            err.contains("redirect_ports must be non-empty"),
            "got: {err}"
        );
    }

    #[test]
    fn u2m_zero_in_redirect_ports_rejected() {
        let err = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                redirect_ports: Some(vec![8020, 0]),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("non-zero"), "got: {err}");
    }

    #[test]
    fn u2m_explicit_client_id_overrides_default() {
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                client_id: Some("my-custom-app".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                client_id,
                scopes,
                redirect_ports,
                ..
            } => {
                assert_eq!(client_id.as_deref(), Some("my-custom-app"));
                // Custom client_id without scopes/port: don't pin the Python
                // bundle's defaults — a custom app owns its own scopes and
                // redirect port, so both defer to the kernel (None).
                assert!(scopes.is_none());
                assert!(redirect_ports.is_none());
            }
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
    }

    #[test]
    fn u2m_explicit_scopes_are_honoured_verbatim() {
        // Caller-supplied scopes win over the Python-binding default,
        // both with the default client_id and with a custom one.
        let custom = vec!["all-apis".to_string(), "offline_access".to_string()];
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                scopes: Some(custom.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                client_id, scopes, ..
            } => {
                assert_eq!(client_id.as_deref(), Some("databricks-sql-python"));
                assert_eq!(scopes, Some(custom));
            }
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
    }

    #[test]
    fn u2m_maps_callback_timeout_secs_to_duration() {
        let cfg = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                redirect_ports: Some(vec![9999]),
                callback_timeout_secs: Some(300),
                identity_federation_client_id: Some("federation-client".into()),
                ..Default::default()
            },
        )
        .unwrap();
        match cfg {
            AuthConfig::OAuthU2M {
                redirect_ports,
                callback_timeout,
                identity_federation_client_id,
                ..
            } => {
                // The single caller port is forwarded as a one-element list.
                assert_eq!(redirect_ports, Some(vec![9999]));
                assert_eq!(callback_timeout, Some(Duration::from_secs(300)));
                assert_eq!(
                    identity_federation_client_id.as_deref(),
                    Some("federation-client")
                );
            }
            other => panic!("expected OAuthU2M, got {other:?}"),
        }
    }

    #[test]
    fn u2m_rejects_empty_client_id() {
        // Some("") would bypass the kernel's None-only default and bind
        // an empty client id.
        let err = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                client_id: Some(String::new()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("client_id must be non-empty"), "{err}");
    }

    #[test]
    fn u2m_rejects_zero_callback_timeout() {
        let err = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                callback_timeout_secs: Some(0),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            err.contains("oauth_callback_timeout_secs must be > 0"),
            "{err}"
        );
    }

    #[test]
    fn unknown_auth_type_rejected() {
        let err = build_auth_config_inner("kerberos", None, OAuthParams::default()).unwrap_err();
        assert!(err.contains("unsupported auth_type"));
    }

    /// A slow Python provider (GIL wait plus call) runs on the blocking pool,
    /// so it never holds the runtime's only worker: another task keeps making
    /// progress meanwhile. Bounded by the provider's own 10 s wait.
    #[test]
    fn slow_header_provider_does_not_hold_a_runtime_worker() {
        Python::initialize();
        let (callable, entered, release) = Python::attach(|py| -> PyResult<_> {
            let globals = PyDict::new(py);
            py.run(
                c"import threading
entered = threading.Event()
release = threading.Event()
def provider():
    entered.set()
    release.wait(10)
    return {'Authorization': 'Bearer slow'}
",
                Some(&globals),
                None,
            )?;
            let get = |name: &str| -> PyResult<Py<PyAny>> {
                Ok(globals.get_item(name)?.expect("defined above").unbind())
            };
            Ok((get("provider")?, get("entered")?, get("release")?))
        })
        .unwrap();
        let (auth, link) = build_external_auth_config(Some(callable)).unwrap();
        let provider = match auth {
            AuthConfig::External(provider) => provider,
            other => panic!("expected External, got {other:?}"),
        };
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let slow_call = rt.spawn(async move { provider.headers().await });
        // `Event.wait` releases the GIL, so the provider can take it.
        let started = Python::attach(|py| {
            entered
                .bind(py)
                .call_method1("wait", (10,))?
                .extract::<bool>()
        })
        .unwrap();
        assert!(started, "provider started");
        let (progress_tx, progress) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let _ = progress_tx.send(());
        });
        let progressed = progress.recv_timeout(Duration::from_secs(5)).is_ok();
        Python::attach(|py| release.bind(py).call_method0("set").map(drop)).unwrap();
        let headers = rt.block_on(slow_call).unwrap().expect("headers");
        assert!(progressed, "a slow provider held the only runtime worker");
        assert_eq!(
            headers,
            vec![("Authorization".to_string(), "Bearer slow".to_string())]
        );
        Python::attach(|_py| drop((link, entered, release)));
    }
    /// Python token store: `save` keeps the JSON so `load` returns it, and
    /// `save` records its arguments in `saved`. Both raise when `fail` is set.
    const STORE_CLASS: &std::ffi::CStr = c"
class Store:
    def __init__(self, stored=None, fail=False):
        self.stored = stored
        self.fail = fail
        self.saved = []
    def load(self, host, client_id, scopes):
        if self.fail:
            raise RuntimeError('load boom')
        return self.stored
    def save(self, host, client_id, scopes, token_json):
        if self.fail:
            raise RuntimeError('save boom')
        self.saved.append((host, client_id, list(scopes), token_json))
        self.stored = token_json
";

    fn py_store(stored: Option<String>, fail: bool) -> Py<PyAny> {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(STORE_CLASS, Some(&globals), None).unwrap();
            let class = globals.get_item("Store").unwrap().expect("defined above");
            class.call1((stored, fail)).unwrap().unbind()
        })
    }

    fn sample_token() -> OAuthToken {
        OAuthToken::new(
            "access".to_string(),
            "Bearer".to_string(),
            3600,
            Some("refresh".to_string()),
            vec!["sql".to_string()],
        )
    }

    #[test]
    fn token_store_round_trips_through_the_python_object() {
        let object = py_store(None, false);
        let (store, _link) = build_token_store(Python::attach(|py| object.clone_ref(py))).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let scopes = vec!["sql".to_string()];
        let token = sample_token();
        rt.block_on(store.save("https://h", "cid", &scopes, &token))
            .unwrap();
        let loaded = rt
            .block_on(store.load("https://h", "cid", &scopes))
            .unwrap()
            .expect("the saved token");
        assert_eq!(loaded.access_token, "access");
        assert_eq!(loaded.refresh_token.as_deref(), Some("refresh"));
        assert_eq!(loaded.expires_at, token.expires_at);

        let saved = Python::attach(|py| {
            object
                .bind(py)
                .getattr("saved")?
                .extract::<Vec<(String, String, Vec<String>, String)>>()
        })
        .unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].0, "https://h");
        assert_eq!(saved[0].1, "cid");
        assert_eq!(saved[0].2, vec!["sql".to_string()]);
        assert_eq!(saved[0].3, token_to_store_json(&token).unwrap());
    }

    #[test]
    fn token_store_python_exceptions_become_kernel_errors() {
        let (store, _link) = build_token_store(py_store(None, true)).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let scopes = vec!["sql".to_string()];
        let load_err = rt
            .block_on(store.load("https://h", "cid", &scopes))
            .unwrap_err();
        assert!(load_err.to_string().contains("load raised"), "{load_err}");
        // The exception message may quote the token, so it is not kept.
        assert!(!load_err.to_string().contains("load boom"), "{load_err}");
        let save_err = rt
            .block_on(store.save("https://h", "cid", &scopes, &sample_token()))
            .unwrap_err();
        assert!(save_err.to_string().contains("save raised"), "{save_err}");
    }

    #[test]
    fn token_store_rejects_an_object_without_load_and_save() {
        Python::initialize();
        let object = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"class OnlyLoad:\n    def load(self, host, client_id, scopes):\n        return None\n",
                Some(&globals),
                None,
            )
            .unwrap();
            globals
                .get_item("OnlyLoad")
                .unwrap()
                .expect("defined above")
                .call0()
                .unwrap()
                .unbind()
        });
        let err = build_token_store(object).err().expect("rejected");
        Python::attach(|py| {
            assert!(err.is_instance_of::<PyValueError>(py));
            assert!(err.to_string().contains("save()"), "{err}");
        });
    }

    #[test]
    fn token_store_is_u2m_only() {
        let store: Arc<dyn TokenPersistence> = Arc::new(
            databricks_sql_kernel::auth::oauth::DiskTokenCache::new("pass".to_string()),
        );
        let err = build_auth_config_inner(
            "pat",
            Some("dapi".into()),
            OAuthParams {
                token_store: Some(Arc::clone(&store)),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.contains("oauth-u2m"), "{err}");

        let auth = build_auth_config_inner(
            "oauth-u2m",
            None,
            OAuthParams {
                token_store: Some(store),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(matches!(
            auth,
            AuthConfig::OAuthU2M {
                token_store: Some(_),
                ..
            }
        ));
    }

    /// A slow Python token store runs on the blocking pool, so another task
    /// keeps making progress while `load` waits for the GIL and the callback.
    #[test]
    fn slow_token_store_does_not_hold_a_runtime_worker() {
        Python::initialize();
        let (object, entered, release) = Python::attach(|py| -> PyResult<_> {
            let globals = PyDict::new(py);
            py.run(
                c"import threading
entered = threading.Event()
release = threading.Event()
class SlowStore:
    def load(self, host, client_id, scopes):
        entered.set()
        release.wait(10)
        return None
    def save(self, host, client_id, scopes, token_json):
        pass
",
                Some(&globals),
                None,
            )?;
            let get = |name: &str| -> PyResult<Py<PyAny>> {
                Ok(globals.get_item(name)?.expect("defined above").unbind())
            };
            let store = get("SlowStore")?.bind(py).call0()?.unbind();
            Ok((store, get("entered")?, get("release")?))
        })
        .unwrap();
        let (store, link) = build_token_store(object).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let slow_load = {
            let store = Arc::clone(&store);
            rt.spawn(async move {
                store
                    .load("https://h", "cid", &[])
                    .await
                    .map(|token| token.is_none())
            })
        };
        // `Event.wait` releases the GIL, so the store call can take it.
        let started = Python::attach(|py| {
            entered
                .bind(py)
                .call_method1("wait", (10,))?
                .extract::<bool>()
        })
        .unwrap();
        assert!(started, "store load started");
        let (progress_tx, progress) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let _ = progress_tx.send(());
        });
        let progressed = progress.recv_timeout(Duration::from_secs(5)).is_ok();
        Python::attach(|py| release.bind(py).call_method0("set").map(drop)).unwrap();
        let missing = rt.block_on(slow_load).unwrap().expect("load returned");
        assert!(
            progressed,
            "a slow token store held the only runtime worker"
        );
        assert!(missing);
        drop(store);
        Python::attach(|_py| drop((link, entered, release)));
    }
}
