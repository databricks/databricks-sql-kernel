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

//! U2M (User-to-Machine) OAuth authentication using authorization code + PKCE flow.
//!
//! This module implements the OAuth 2.0 authorization code grant with PKCE for
//! interactive browser-based authentication. The flow:
//!
//! 1. Try loading cached token from disk (~/.config/databricks-sql-kernel/oauth/)
//! 2. If cached token has valid refresh_token, use it (refresh if stale/expired)
//! 3. If no cache or refresh token expired, launch browser flow:
//!    a. Generate PKCE challenge/verifier
//!    b. Start local callback server
//!    c. Open browser with authorization URL
//!    d. Wait for callback with authorization code
//!    e. Exchange code for access token
//! 4. Save token to cache after every acquisition/refresh
//!
//! U2M tokens include a `refresh_token` that can be used to obtain new access tokens
//! without re-launching the browser, until the refresh token itself expires.
//!
//! Steps 1 and 4 are skipped entirely when the on-disk cache is disabled
//! (see [`crate::config::TokenCacheConfig`]); the in-memory token store
//! still handles reuse and refresh for the lifetime of the session. When
//! the cache IS enabled the payload is always encrypted under the
//! configured passphrase, because it carries that long-lived refresh token.

use crate::auth::oauth::callback::CallbackServer;
use crate::auth::oauth::oidc::OidcEndpoints;
use crate::auth::oauth::persistence::{DiskTokenCache, TokenPersistence};
use crate::auth::oauth::token::OAuthToken;
use crate::auth::oauth::token_store::TokenStore;
use crate::auth::AuthProvider;
use crate::client::http::DatabricksHttpClient;
use crate::kernel_error::{Error, Result};
use crate::util::runtime::block_on_in_runtime;
use futures::future::BoxFuture;
use oauth2::basic::BasicClient;
use oauth2::{
    AuthUrl, AuthorizationCode, ClientId, CsrfToken, PkceCodeChallenge, RedirectUrl, RefreshToken,
    Scope, TokenResponse, TokenUrl,
};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::runtime::Handle as RuntimeHandle;

/// Default callback server port for OAuth redirects. Matches the redirect
/// URI registered for the kernel's default U2M OAuth app
/// (`databricks-sql-connector`, `http://localhost:8030`).
const DEFAULT_CALLBACK_PORT: u16 = 8030;

/// Default timeout for waiting for the OAuth callback.
const DEFAULT_CALLBACK_TIMEOUT: Duration = Duration::from_secs(120);

/// How long one token-store call may take. A caller-supplied store calls back
/// into host-language code, and a hung call must not hang connect or every
/// query waiting on a refresh.
const DEFAULT_TOKEN_STORE_TIMEOUT: Duration = Duration::from_secs(30);

/// The token store a provider loads from and saves to, with its call timeout.
#[derive(Clone)]
struct PersistenceHandle {
    store: Arc<dyn TokenPersistence>,
    timeout: Duration,
    /// Refresh tokens this provider has taken up (loaded at open, spent or
    /// received on a refresh, or saved), newest last. A stored token carrying
    /// one of them is no newer than the token this provider holds.
    known_refresh_tokens: Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    /// Set while a store call's thread is running, including after the caller
    /// stopped waiting for it.
    call_in_flight: Arc<std::sync::atomic::AtomicBool>,
}

/// Leaves out the remembered refresh tokens, and the store, whose `Debug` is
/// caller code that may print what it holds.
impl std::fmt::Debug for PersistenceHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersistenceHandle")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl PersistenceHandle {
    /// Runs one store call on its own thread, bounded by the timeout. Binding
    /// stores may block inline (taking the Python GIL, a cgo call), which a
    /// timeout on the future alone could not interrupt. A call that times out
    /// keeps its thread until it returns; the thread is not in the runtime's
    /// blocking pool, so it cannot stall runtime shutdown. `None` means it
    /// timed out.
    ///
    /// Only one call runs at a time. While a timed-out call is still running,
    /// later calls fail at once, so a hung store holds one thread rather than
    /// one per refresh, and a late save cannot overwrite a newer one.
    async fn call<T, F>(&self, call: F) -> Option<Result<T>>
    where
        T: Send + 'static,
        F: FnOnce(Arc<dyn TokenPersistence>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        use std::sync::atomic::Ordering;
        if self.call_in_flight.swap(true, Ordering::AcqRel) {
            return Some(Err(
                Error::internal().message("a previous OAuth token store call has not returned")
            ));
        }
        // Cleared when the thread ends, even if the store panics.
        struct ClearOnDrop(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for ClearOnDrop {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::Release);
            }
        }
        let in_flight = ClearOnDrop(Arc::clone(&self.call_in_flight));
        let runtime = RuntimeHandle::current();
        let store = Arc::clone(&self.store);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let spawned = std::thread::Builder::new()
            .name("kernel-token-store".to_string())
            .stack_size(crate::util::runtime::runtime_thread_stack_size(
                crate::util::runtime::ambient_rust_min_stack(),
            ))
            .spawn(move || {
                let in_flight = in_flight;
                let result = runtime.block_on(call(store));
                // Before sending, so the caller's next call is not refused.
                drop(in_flight);
                let _ = sender.send(result);
            });
        if let Err(e) = spawned {
            return Some(Err(Error::internal()
                .message(format!("could not start an OAuth token store call: {e}"))));
        }
        match tokio::time::timeout(self.timeout, receiver).await {
            Ok(Ok(result)) => Some(result),
            Ok(Err(_)) => Some(Err(
                Error::internal().message("OAuth token store call ended without a result")
            )),
            Err(_) => None,
        }
    }

    fn remember_refresh_token(&self, refresh_token: Option<&str>) {
        remember_refresh_token(&self.known_refresh_tokens, refresh_token);
    }

    /// Whether `stored` carries a refresh token this provider has taken up. A
    /// token another session stored stays unseen until a refresh with it
    /// succeeds, so a failed attempt is retried with it.
    fn has_seen(&self, stored: &OAuthToken) -> bool {
        let Some(refresh_token) = &stored.refresh_token else {
            return false;
        };
        self.known_refresh_tokens
            .lock()
            .map(|known| known.contains(refresh_token))
            .unwrap_or(false)
    }

    /// Loads the stored token, and whether this provider had already seen its
    /// refresh token. An error or timeout is a cache miss, per
    /// the [`TokenPersistence`] contract.
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> Option<(OAuthToken, bool)> {
        let (host, client_id, scopes) = (host.to_string(), client_id.to_string(), scopes.to_vec());
        let result = self
            .call(move |store| {
                Box::pin(async move { store.load(&host, &client_id, &scopes).await })
            })
            .await;
        match result {
            Some(Ok(token)) => token.map(|token| {
                let seen = self.has_seen(&token);
                (token, seen)
            }),
            Some(Err(e)) => {
                crate::klog::warn!(
                    "Failed to load OAuth token from store (treating as miss): {}",
                    e.code.slug()
                );
                None
            }
            None => {
                crate::klog::warn!("OAuth token store load timed out (treating as miss)");
                None
            }
        }
    }

    /// Saves `token`. An error or timeout is logged and swallowed: a failed
    /// write must not fail an otherwise successful authentication.
    async fn save(&self, host: &str, client_id: &str, scopes: &[String], token: &OAuthToken) {
        let (host, client_id, scopes) = (host.to_string(), client_id.to_string(), scopes.to_vec());
        let saved = token.clone();
        let known = Arc::clone(&self.known_refresh_tokens);
        let result = self
            .call(move |store| {
                Box::pin(async move {
                    store.save(&host, &client_id, &scopes, &saved).await?;
                    // Recorded on the call's thread, so a save that finishes
                    // after the caller stopped waiting still counts as seen.
                    remember_refresh_token(&known, saved.refresh_token.as_deref());
                    Ok(())
                })
            })
            .await;
        match result {
            Some(Ok(())) => {}
            Some(Err(e)) => {
                crate::klog::warn!("Failed to save OAuth token to store: {}", e.code.slug())
            }
            None => crate::klog::warn!("OAuth token store save timed out"),
        }
    }
}

/// How many refresh tokens a provider remembers. Enough to cover every token
/// a store could still hold from this provider after a run of failed saves.
const MAX_KNOWN_REFRESH_TOKENS: usize = 16;

fn remember_refresh_token(
    known: &std::sync::Mutex<std::collections::VecDeque<String>>,
    refresh_token: Option<&str>,
) {
    let (Some(refresh_token), Ok(mut known)) = (refresh_token, known.lock()) else {
        return;
    };
    if !known.iter().any(|t| t == refresh_token) {
        if known.len() == MAX_KNOWN_REFRESH_TOKENS {
            known.pop_front();
        }
        known.push_back(refresh_token.to_owned());
    }
}

/// Saves `token` via the configured store; a no-op when persistence is off.
///
/// Exists so the two save sites in the token-acquisition flow (post-refresh
/// and post-browser-flow) cannot drift apart.
async fn persist_token(
    persistence: &Option<PersistenceHandle>,
    host: &str,
    client_id: &str,
    scopes: &[String],
    token: &OAuthToken,
) {
    match persistence {
        Some(persistence) => persistence.save(host, client_id, scopes, token).await,
        None => crate::klog::debug!("Token persistence disabled; not saving token"),
    }
}

/// OAuth provider for U2M (User-to-Machine) authentication.
///
/// Uses the OAuth 2.0 authorization code grant with PKCE to authenticate users
/// via browser-based login. The provider:
/// - Attempts to load cached tokens from disk on creation
/// - Falls back to browser flow if no cache or refresh token expired
/// - Uses TokenStore for automatic token refresh lifecycle
/// - Persists tokens to disk after every acquisition/refresh
///
/// # Token Lifecycle
///
/// - **Cache hit with valid refresh_token**: Token loaded from cache, stored in TokenStore
/// - **Cache hit but refresh_token expired**: Falls back to full browser flow
/// - **Cache miss**: Full browser flow (PKCE + authorization code exchange)
/// - **Fresh token**: Returned immediately from TokenStore (no HTTP call)
/// - **Stale token**: Returned immediately, background refresh spawned
/// - **Expired token**: Blocking refresh via refresh_token exchange
///
/// # Example
///
/// ```no_run
/// use databricks_sql_kernel::auth::AuthProvider;
/// use databricks_sql_kernel::auth::oauth::u2m::AuthorizationCodeProvider;
/// use databricks_sql_kernel::client::http::{DatabricksHttpClient, HttpClientConfig};
/// use std::sync::Arc;
///
/// # async fn example() -> databricks_sql_kernel::Result<()> {
/// let http_client = Arc::new(DatabricksHttpClient::with_default_retry(HttpClientConfig::default())?);
/// let provider = AuthorizationCodeProvider::new(
///     "https://my-workspace.cloud.databricks.com",
///     "my-client-id",
///     &http_client,
/// ).await?;
///
/// // Get auth header (may launch browser on first call if no cached token)
/// let auth_header = provider.get_auth_header()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct AuthorizationCodeProvider {
    /// Databricks workspace host
    host: String,
    /// OAuth client ID
    client_id: String,
    /// Discovered OIDC endpoints
    token_endpoint: String,
    auth_endpoint: String,
    /// Thread-safe token store managing the token lifecycle
    token_store: TokenStore,
    /// HTTP client for token endpoint requests. Weak; see
    /// [`super::upgrade_http_client`].
    http_client: Weak<DatabricksHttpClient>,
    /// OAuth scopes to request (typically "all-apis offline_access")
    scopes: Vec<String>,
    /// Candidate callback-server ports, tried in order (first free binds).
    callback_ports: Vec<u16>,
    /// Callback timeout
    callback_timeout: Duration,
    /// Whether to open browser automatically (set to false in tests)
    open_browser: bool,
    /// Token store used to load a cached token before opening a browser and to
    /// persist after every acquisition/refresh, or `None` when persistence is
    /// disabled. `Session::open` installs the built-in encrypted disk cache
    /// ([`DiskTokenCache`](crate::auth::oauth::persistence::DiskTokenCache))
    /// here by default, or a caller-supplied store. See
    /// [`crate::auth::oauth::persistence`].
    token_persistence: Option<PersistenceHandle>,
    /// Tokio runtime handle captured from the constructing context;
    /// used to drive the async token exchange from the sync
    /// `get_auth_header` trait method safely whether or not the
    /// caller is already inside a runtime (see
    /// `crate::util::runtime::block_on_in_runtime`).
    runtime_handle: RuntimeHandle,
}

impl AuthorizationCodeProvider {
    /// Creates a new U2M authentication provider.
    ///
    /// Discovers the OIDC endpoints. The first call to `get_auth_header()`
    /// launches the browser flow; the resulting token is then held in memory
    /// and refreshed automatically when stale/expired.
    ///
    /// The on-disk token cache is **disabled** here — persisting a refresh
    /// token requires an encryption passphrase, which this signature cannot
    /// accept. Use [`Self::new_with_full_config`] (as
    /// [`Session::open`](crate::Session::open) does) to enable it.
    ///
    /// # Arguments
    ///
    /// * `host` - Databricks workspace URL (e.g., "https://my-workspace.cloud.databricks.com")
    /// * `client_id` - OAuth client ID for the application
    /// * `http_client` - Shared HTTP client for token endpoint requests. The
    ///   caller must keep it alive; the provider holds only a weak reference.
    ///
    /// # Returns
    ///
    /// A configured provider ready for authentication, or an error if:
    /// - OIDC discovery fails (network error, invalid response, etc.)
    /// - The runtime handle cannot be obtained
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use databricks_sql_kernel::auth::oauth::u2m::AuthorizationCodeProvider;
    /// # use databricks_sql_kernel::client::http::{DatabricksHttpClient, HttpClientConfig};
    /// # use std::sync::Arc;
    /// # async fn example() -> databricks_sql_kernel::Result<()> {
    /// let http_client = Arc::new(DatabricksHttpClient::with_default_retry(HttpClientConfig::default())?);
    /// let provider = AuthorizationCodeProvider::new(
    ///     "https://my-workspace.cloud.databricks.com",
    ///     "client-id",
    ///     &http_client,
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(
        host: &str,
        client_id: &str,
        http_client: &Arc<DatabricksHttpClient>,
    ) -> Result<Self> {
        // Scopes must match the app registered for `DEFAULT_CALLBACK_PORT`
        // (8030 → `databricks-sql-connector`, whose redirect URI is registered
        // for `sql offline_access`). Keeping these coherent means the `new()`
        // default bundle describes one OAuth app, not two. Callers wiring a
        // different app must use `new_with_config` and override the whole
        // coupled {scopes, port} bundle. See PECOBLR-4039.
        Self::new_with_config(
            host,
            client_id,
            http_client,
            vec!["sql".to_string(), "offline_access".to_string()],
            DEFAULT_CALLBACK_PORT,
            DEFAULT_CALLBACK_TIMEOUT,
        )
        .await
    }

    /// Creates a new U2M provider with custom configuration.
    ///
    /// This is useful for testing or when specific scopes/ports are required.
    /// Most users should use `new()` which provides sensible defaults.
    ///
    /// The on-disk token cache is **disabled** for providers built this way:
    /// encrypting it requires a passphrase, and this signature has no way to
    /// accept one. Use [`Self::new_with_full_config`] to enable it.
    pub async fn new_with_config(
        host: &str,
        client_id: &str,
        http_client: &Arc<DatabricksHttpClient>,
        scopes: Vec<String>,
        callback_port: u16,
        callback_timeout: Duration,
    ) -> Result<Self> {
        Self::new_with_full_config(
            host,
            client_id,
            http_client,
            scopes,
            vec![callback_port],
            callback_timeout,
            None, // No token_endpoint override
            None, // No token store: persistence disabled
        )
        .await
    }

    /// Creates a new U2M provider with full configuration including optional token endpoint override.
    ///
    /// This is used by Database when a custom token endpoint is configured.
    /// Most users should use `new()` or `new_with_config()` which use OIDC discovery.
    ///
    /// `cache_passphrase` is `Some` to enable the encrypted on-disk token
    /// cache and `None` to disable it; the enabled-but-passphraseless case is
    /// rejected upstream by [`crate::config::TokenCacheConfig::resolve`].
    /// [`Self::new_with_token_store`] takes any [`TokenPersistence`] instead.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_full_config(
        host: &str,
        client_id: &str,
        http_client: &Arc<DatabricksHttpClient>,
        scopes: Vec<String>,
        callback_ports: Vec<u16>,
        callback_timeout: Duration,
        token_endpoint_override: Option<String>,
        cache_passphrase: Option<String>,
    ) -> Result<Self> {
        Self::new_with_token_store(
            host,
            client_id,
            http_client,
            scopes,
            callback_ports,
            callback_timeout,
            token_endpoint_override,
            cache_passphrase.map(|passphrase| {
                Arc::new(DiskTokenCache::new(passphrase)) as Arc<dyn TokenPersistence>
            }),
        )
        .await
    }

    /// Like [`Self::new_with_full_config`], loading and saving tokens through
    /// `token_persistence` (the built-in disk cache or a caller-supplied
    /// store), or keeping them in memory only when it is `None`.
    // The "full config" constructor is a flat parameter list by design — it is
    // the single place every U2M knob is threaded in from `Session::open`.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_token_store(
        host: &str,
        client_id: &str,
        http_client: &Arc<DatabricksHttpClient>,
        scopes: Vec<String>,
        callback_ports: Vec<u16>,
        callback_timeout: Duration,
        token_endpoint_override: Option<String>,
        token_persistence: Option<Arc<dyn TokenPersistence>>,
    ) -> Result<Self> {
        let token_persistence = token_persistence.map(|store| PersistenceHandle {
            store,
            timeout: DEFAULT_TOKEN_STORE_TIMEOUT,
            known_refresh_tokens: Arc::default(),
            call_in_flight: Arc::default(),
        });
        // Discover OIDC endpoints (unless token_endpoint is overridden, we still need auth endpoint)
        let endpoints = OidcEndpoints::discover(host, http_client).await?;

        // Use override if provided, otherwise use discovered endpoint
        let token_endpoint = token_endpoint_override.unwrap_or(endpoints.token_endpoint);

        // Create token store
        let token_store = TokenStore::new();

        // Try loading a cached token. A `None` store means persistence is
        // disabled, so nothing is read — the in-memory TokenStore above still
        // reuses and refreshes within this process. Per the TokenPersistence
        // contract a load error is treated as a cache miss (browser flow on
        // first auth), never fatal.
        if let Some(persistence) = &token_persistence {
            match persistence
                .load(host, client_id, &scopes)
                .await
                .map(|(token, _)| token)
            {
                Some(cached_token) if cached_token.refresh_token.is_some() => {
                    crate::klog::debug!("Loaded cached token with refresh_token for U2M flow");
                    persistence.remember_refresh_token(cached_token.refresh_token.as_deref());
                    // Seed the in-memory TokenStore; it will refresh if needed.
                    let _ = token_store.get_or_refresh(move || Ok(cached_token.clone()));
                }
                Some(_) => {
                    crate::klog::debug!(
                        "Cached token has no refresh_token, will trigger browser flow"
                    );
                }
                None => {
                    crate::klog::debug!(
                        "No cached token found for U2M flow, will trigger browser flow on first auth"
                    );
                }
            }
        } else {
            crate::klog::debug!("Token persistence disabled; browser flow on first auth");
        }

        Ok(Self {
            host: host.to_string(),
            client_id: client_id.to_string(),
            token_endpoint,
            auth_endpoint: endpoints.authorization_endpoint,
            token_store,
            http_client: Arc::downgrade(http_client),
            scopes,
            callback_ports,
            callback_timeout,
            open_browser: true,
            token_persistence,
            // `new_with_full_config` is `async`, so we're guaranteed
            // to be inside a tokio runtime here. Capture that handle
            // so `get_auth_header` can dispatch correctly later via
            // `block_on_in_runtime`.
            runtime_handle: RuntimeHandle::current(),
        })
    }
}

impl AuthorizationCodeProvider {
    /// Disables automatic browser opening during the U2M flow.
    ///
    /// This is primarily useful for testing scenarios where the browser
    /// flow fallback should not launch a real browser.
    #[doc(hidden)]
    pub fn suppress_browser(&mut self) {
        self.open_browser = false;
    }

    /// Overrides how long one token-store call may take (tests only).
    #[doc(hidden)]
    pub fn set_token_store_timeout(&mut self, timeout: Duration) {
        if let Some(persistence) = &mut self.token_persistence {
            persistence.timeout = timeout;
        }
    }
}

impl AuthProvider for AuthorizationCodeProvider {
    /// Returns a valid Bearer token for authentication.
    ///
    /// This method implements the token lifecycle state machine via TokenStore:
    /// - **Empty (no token)**: Triggers browser flow to obtain initial token
    /// - **Fresh**: Returns cached token immediately (no HTTP call)
    /// - **Stale**: Returns cached token immediately, spawns background refresh
    /// - **Expired**: Blocks and refreshes via refresh_token exchange
    ///
    /// If refresh fails (e.g., refresh token expired), falls back to full browser flow.
    ///
    /// The method is safe to call from multiple threads concurrently. Only one
    /// token fetch/refresh will execute at a time, coordinated by TokenStore.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Browser flow fails (user denies consent, network error, etc.)
    /// - Token refresh fails and browser flow fallback also fails
    /// - The token store lock is poisoned (indicates panic in another thread)
    fn get_auth_header(&self) -> Result<String> {
        // Capture variables for the closure
        let host = self.host.clone();
        let client_id = self.client_id.clone();
        let token_endpoint = self.token_endpoint.clone();
        let auth_endpoint = self.auth_endpoint.clone();
        let scopes = self.scopes.clone();
        let callback_ports = self.callback_ports.clone();
        let callback_timeout = self.callback_timeout;
        let open_browser = self.open_browser;
        let http_client = self.http_client.clone();
        let token_persistence = self.token_persistence.clone();
        let held_tokens = self.token_store.clone();

        // Get or refresh token via TokenStore
        let runtime_handle = self.runtime_handle.clone();
        let token = self.token_store.get_or_refresh(move || {
            // The token this session holds, read here rather than before the
            // call: this closure runs under the refresh flag, so it sees a
            // refresh another caller finished after this one saw the token
            // expire, and does not repeat it.
            let held_token = held_tokens.current();
            if let Some(token) = held_token
                .as_ref()
                .filter(|t| !t.is_expired() && !t.is_stale())
            {
                return Ok(token.clone());
            }
            // Kept so a store that misses or fails mid-session does not send
            // the session back to the browser.
            let held_token = held_token.filter(|t| t.refresh_token.is_some());
            let http_client = super::upgrade_http_client(&http_client)?;
            // Execute async token fetch/refresh via the kernel's
            // captured runtime handle. `block_on_in_runtime`
            // dispatches on `Handle::try_current()`: `block_in_place`
            // inside a runtime, direct `block_on` otherwise. See
            // `crate::util::runtime`.
            block_on_in_runtime(&runtime_handle, async {
                    // Try loading from the store first (skipped when
                    // persistence is disabled; a load error is treated as a
                    // miss and falls through to the browser flow).
                    let cached_token = match &token_persistence {
                        Some(persistence) => persistence.load(&host, &client_id, &scopes).await,
                        None => None,
                    };
                    // This closure runs only when the in-memory token is
                    // missing, stale or expired, so a fresh stored token was
                    // saved by another session sharing the store. Use it
                    // rather than spend the refresh token again. A seen
                    // refresh token is reused only when it is the held one
                    // (an IdP that does not rotate it) with a newer access
                    // token; otherwise it may already be rotated.
                    let reusable = |t: &OAuthToken, seen: bool| {
                        t.refresh_token.is_some()
                            && !t.is_stale()
                            && !t.is_expired()
                            && (!seen
                                || held_token.as_ref().is_some_and(|h| {
                                    h.refresh_token == t.refresh_token
                                        && h.access_token != t.access_token
                                }))
                    };
                    if let Some((cached_token, _)) =
                        cached_token.as_ref().filter(|(t, seen)| reusable(t, *seen))
                    {
                        crate::klog::debug!("Using a fresh token from the token store");
                        if let Some(persistence) = &token_persistence {
                            persistence.remember_refresh_token(cached_token.refresh_token.as_deref());
                        }
                        return Ok(cached_token.clone());
                    }
                    // Refresh with the held token unless another session has
                    // stored a newer one: after a failed save the store still
                    // holds a token this provider has seen, whose refresh token
                    // it may already have rotated.
                    let refresh_token = match (
                        cached_token.filter(|(t, _)| t.refresh_token.is_some()),
                        held_token,
                    ) {
                        (Some((_, true)), Some(held)) => held.refresh_token,
                        (Some((stored, _)), _) => stored.refresh_token,
                        (None, held) => held.and_then(|t| t.refresh_token),
                    };
                    {
                        if let Some(ref refresh_token_str) = refresh_token {
                            // Try refreshing the token
                            crate::klog::debug!("Attempting to refresh token via refresh_token");

                            // Build OAuth client
                            let oauth_client = BasicClient::new(ClientId::new(client_id.clone()))
                                .set_auth_uri(AuthUrl::new(auth_endpoint.clone()).map_err(|e| {
                                    Error::invalid_argument()
                                        .message(format!("Invalid authorization endpoint URL: {}", e))
                                })?)
                                .set_token_uri(TokenUrl::new(token_endpoint.clone()).map_err(
                                    |e| {
                                        Error::invalid_argument()
                                            .message(format!("Invalid token endpoint URL: {}", e))
                                    },
                                )?);

                            // Try refresh
                            match oauth_client
                                .exchange_refresh_token(&RefreshToken::new(
                                    refresh_token_str.clone(),
                                ))
                                .request_async(http_client.inner())
                                .await
                            {
                                Ok(token_response) => {
                                    crate::klog::debug!("Token refresh successful");
                                    // That refresh token is spent now, so a store
                                    // still holding it (if the save below fails)
                                    // holds nothing newer.
                                    if let Some(persistence) = &token_persistence {
                                        persistence.remember_refresh_token(Some(refresh_token_str));
                                    }
                                    // Convert to OAuthToken
                                    let access_token =
                                        token_response.access_token().secret().to_string();
                                    let token_type =
                                        token_response.token_type().as_ref().to_string();
                                    let expires_in = token_response
                                        .expires_in()
                                        .map(|d| d.as_secs() as i64)
                                        .unwrap_or(3600);

                                    let refresh_token_result = token_response
                                        .refresh_token()
                                        .map(|rt| rt.secret().to_string())
                                        .or_else(|| Some(refresh_token_str.clone()));

                                    let scopes_result = token_response
                                        .scopes()
                                        .map(|s| {
                                            s.iter().map(|scope| scope.to_string()).collect()
                                        })
                                        .unwrap_or_else(|| scopes.clone());

                                    let token = OAuthToken::new(
                                        access_token,
                                        token_type,
                                        expires_in,
                                        refresh_token_result,
                                        scopes_result,
                                    );
                                    if let Some(persistence) = &token_persistence {
                                        persistence
                                            .remember_refresh_token(token.refresh_token.as_deref());
                                    }

                                    // Save via the store (no-op when disabled)
                                    persist_token(
                                        &token_persistence,
                                        &host,
                                        &client_id,
                                        &scopes,
                                        &token,
                                    )
                                    .await;
                                    return Ok(token);
                                }
                                Err(e) => {
                                    // We HAD a refresh token and it failed
                                    // (expired / revoked / invalid_grant).
                                    // Do NOT fall through to the interactive
                                    // browser flow: in a headless / long-lived
                                    // server context (no browser, no human)
                                    // that would block this query thread for
                                    // the full callback timeout (~120s) and
                                    // then fail opaquely. Fail fast with an
                                    // auth error instead — matching the Thrift
                                    // connector, whose mid-session refresh path
                                    // (oauth.py check_and_refresh_access_token)
                                    // raises and never launches a browser. The
                                    // browser flow remains reachable only for a
                                    // genuine first connect (no cached token),
                                    // below.
                                    crate::klog::warn!("OAuth token refresh failed: {}", e);
                                    return Err(Error::unauthenticated().message(format!(
                                        "OAuth token refresh failed (refresh token expired or \
                                         revoked); re-authentication required: {e}"
                                    )));
                                }
                            }
                        }
                    }

                    // No cached token or refresh failed - trigger browser flow
                    crate::klog::debug!("Initiating browser-based authorization code flow");

                    // Generate PKCE challenge
                    let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();

                    // Start callback server, binding the first free candidate
                    // port (busy-port fallback across the registered range).
                    let callback_server = CallbackServer::new_first_free(&callback_ports).await?;
                    let redirect_uri = callback_server.redirect_uri();

                    // Build OAuth client
                    let oauth_client = BasicClient::new(ClientId::new(client_id.clone()))
                        .set_auth_uri(AuthUrl::new(auth_endpoint.clone()).map_err(|e| {
                            Error::invalid_argument()
                                .message(format!("Invalid authorization endpoint URL: {}", e))
                        })?)
                        .set_token_uri(TokenUrl::new(token_endpoint.clone()).map_err(|e| {
                            Error::invalid_argument()
                                .message(format!("Invalid token endpoint URL: {}", e))
                        })?)
                        .set_redirect_uri(RedirectUrl::new(redirect_uri.clone()).map_err(
                            |e| {
                                Error::invalid_argument()
                                    .message(format!("Invalid redirect URI: {}", e))
                            },
                        )?);

                    // Build authorization URL with PKCE
                    let mut auth_url_builder = oauth_client
                        .authorize_url(CsrfToken::new_random)
                        .set_pkce_challenge(pkce_challenge);

                    for scope in &scopes {
                        auth_url_builder =
                            auth_url_builder.add_scope(Scope::new(scope.clone()));
                    }

                    let (auth_url, csrf_state) = auth_url_builder.url();

                    // Launch browser (unless suppressed for testing)
                    if open_browser {
                        crate::klog::info!("Opening browser for OAuth authorization: {}", auth_url);
                        if let Err(e) = open::that(auth_url.as_str()) {
                            crate::klog::warn!("Failed to automatically open browser: {}. Please manually navigate to: {}", e, auth_url);
                        }
                    } else {
                        crate::klog::debug!("Browser opening suppressed, authorization URL: {}", auth_url);
                    }

                    // Wait for callback
                    let authorization_code = callback_server
                        .wait_for_code(csrf_state.secret(), callback_timeout)
                        .await?;

                    // Exchange code for token
                    let token_response = oauth_client
                        .exchange_code(AuthorizationCode::new(authorization_code))
                        .set_pkce_verifier(pkce_verifier)
                        .request_async(http_client.inner())
                        .await
                        .map_err(|e| {
                            Error::unauthenticated()
                                .message(format!("U2M authorization code exchange failed: {}", e))
                                .context("authorization code grant")
                        })?;

                    // Convert to OAuthToken
                    let access_token = token_response.access_token().secret().to_string();
                    let token_type = token_response.token_type().as_ref().to_string();
                    let expires_in = token_response
                        .expires_in()
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(3600);

                    let refresh_token = token_response
                        .refresh_token()
                        .map(|rt| rt.secret().to_string());

                    let scopes_result = token_response
                        .scopes()
                        .map(|s| s.iter().map(|scope| scope.to_string()).collect())
                        .unwrap_or_else(|| scopes.clone());

                    let token = OAuthToken::new(
                        access_token,
                        token_type,
                        expires_in,
                        refresh_token,
                        scopes_result,
                    );

                    // Save via the store (no-op when disabled)
                    persist_token(&token_persistence, &host, &client_id, &scopes, &token).await;

                    Ok(token)
            })
        })?;

        // Return Bearer token
        Ok(format!("Bearer {}", token.access_token))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::oauth::cache::TokenCache;
    use crate::client::http::HttpClientConfig;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Passphrase used by the cache-backed tests below. These tests seed the
    /// on-disk cache and then assert the provider picks it up, so they must
    /// build the provider with disk caching ENABLED (via
    /// `new_with_full_config`) and with the same passphrase used to write —
    /// otherwise the load silently misses and the test would pass while
    /// proving nothing.
    const TEST_CACHE_PASSPHRASE: &str = "unit-test-passphrase";

    /// Helper to mock OIDC discovery response
    async fn mock_oidc_discovery(mock_server: &MockServer) {
        Mock::given(method("GET"))
            .and(path("/oidc/.well-known/oauth-authorization-server"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "authorization_endpoint": format!("{}/oidc/v1/authorize", mock_server.uri()),
                "token_endpoint": format!("{}/oidc/v1/token", mock_server.uri()),
            })))
            .mount(mock_server)
            .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_u2m_refresh_token_flow() {
        let mock_server = MockServer::start().await;
        mock_oidc_discovery(&mock_server).await;

        // Mock token endpoint - expects grant_type=refresh_token
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(body_string_contains("grant_type=refresh_token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "refreshed-access-token",
                "token_type": "Bearer",
                "expires_in": 3600,
                "refresh_token": "new-refresh-token",
                "scope": "all-apis offline_access"
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(HttpClientConfig::default())
                .expect("Failed to create HTTP client"),
        );

        // Create a cached token with refresh_token
        let cached_token = OAuthToken::new(
            "old-access-token".to_string(),
            "Bearer".to_string(),
            1, // Expire immediately to trigger refresh
            Some("old-refresh-token".to_string()),
            vec!["all-apis".to_string(), "offline_access".to_string()],
        );

        // Save it to cache
        TokenCache::save(
            &mock_server.uri(),
            "test-client-id",
            &["all-apis".to_string(), "offline_access".to_string()],
            &cached_token,
            TEST_CACHE_PASSPHRASE,
        );

        // Create provider - should load cached token
        let provider = AuthorizationCodeProvider::new_with_full_config(
            &mock_server.uri(),
            "test-client-id",
            &http_client,
            vec!["all-apis".to_string(), "offline_access".to_string()],
            vec![8020],
            Duration::from_secs(120),
            None,
            Some(TEST_CACHE_PASSPHRASE.to_string()),
        )
        .await
        .expect("Failed to create provider");

        // Wait a bit to ensure token expires
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Get auth header - should trigger refresh
        let auth_header = provider
            .get_auth_header()
            .expect("Failed to get auth header");

        assert_eq!(auth_header, "Bearer refreshed-access-token");
    }

    #[test]
    fn persistence_handle_debug_omits_the_remembered_refresh_token() {
        let handle = PersistenceHandle {
            store: Arc::new(crate::auth::oauth::persistence::DiskTokenCache::new(
                "passphrase".to_string(),
            )),
            timeout: DEFAULT_TOKEN_STORE_TIMEOUT,
            known_refresh_tokens: Arc::new(std::sync::Mutex::new(
                ["distinctive-refresh-value".to_string()].into(),
            )),
            call_in_flight: Arc::default(),
        };
        let debug = format!("{handle:?}");
        assert!(!debug.contains("distinctive-refresh-value"), "{debug}");
    }

    /// With persistence disabled there is nothing to load, so an expired token
    /// refreshes with the refresh token the provider holds (the browser flow
    /// would time out and fail the request).
    #[tokio::test(flavor = "multi_thread")]
    async fn held_token_refreshes_without_a_store() {
        let mock_server = MockServer::start().await;
        mock_oidc_discovery(&mock_server).await;
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(body_string_contains("refresh_token=held-refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "refreshed",
                "token_type": "Bearer",
                "expires_in": 3600,
                "refresh_token": "next-refresh",
            })))
            .expect(1)
            .mount(&mock_server)
            .await;
        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(HttpClientConfig::default())
                .expect("Failed to create HTTP client"),
        );
        let scopes = vec!["all-apis".to_string(), "offline_access".to_string()];
        let mut provider = AuthorizationCodeProvider::new_with_token_store(
            &mock_server.uri(),
            "test-client-id",
            &http_client,
            scopes.clone(),
            vec![0],
            Duration::from_secs(1),
            None,
            None,
        )
        .await
        .expect("Failed to create provider");
        provider.suppress_browser();
        let held = OAuthToken::new(
            "held".to_string(),
            "Bearer".to_string(),
            1,
            Some("held-refresh".to_string()),
            scopes,
        );
        provider
            .token_store
            .get_or_refresh(move || Ok(held))
            .unwrap();

        assert_eq!(provider.get_auth_header().unwrap(), "Bearer refreshed");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_u2m_cache_hit() {
        let mock_server = MockServer::start().await;
        mock_oidc_discovery(&mock_server).await;

        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(HttpClientConfig::default())
                .expect("Failed to create HTTP client"),
        );

        // Create a fresh cached token (long expiry)
        let cached_token = OAuthToken::new(
            "cached-access-token".to_string(),
            "Bearer".to_string(),
            3600, // 1 hour - should be FRESH
            Some("cached-refresh-token".to_string()),
            vec!["all-apis".to_string(), "offline_access".to_string()],
        );

        // Save it to cache
        TokenCache::save(
            &mock_server.uri(),
            "test-client-id",
            &["all-apis".to_string(), "offline_access".to_string()],
            &cached_token,
            TEST_CACHE_PASSPHRASE,
        );

        // Create provider - should load cached token
        let provider = AuthorizationCodeProvider::new_with_full_config(
            &mock_server.uri(),
            "test-client-id",
            &http_client,
            vec!["all-apis".to_string(), "offline_access".to_string()],
            vec![8020],
            Duration::from_secs(120),
            None,
            Some(TEST_CACHE_PASSPHRASE.to_string()),
        )
        .await
        .expect("Failed to create provider");

        // Get auth header - should return cached token without any HTTP calls
        let auth_header = provider
            .get_auth_header()
            .expect("Failed to get auth header");

        assert_eq!(auth_header, "Bearer cached-access-token");
        // No HTTP mocks for token endpoint - if it tries to refresh, the test will fail
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_u2m_cache_miss_with_expired_refresh() {
        let mock_server = MockServer::start().await;
        mock_oidc_discovery(&mock_server).await;

        // Mock token endpoint for refresh attempt - return error (expired refresh token)
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(body_string_contains("grant_type=refresh_token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_grant",
                "error_description": "Refresh token expired"
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

        // Mock token endpoint for authorization code exchange - should not be called in this test
        // (we're not actually launching browser/callback in unit test)

        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(HttpClientConfig::default())
                .expect("Failed to create HTTP client"),
        );

        // Create an expired cached token with refresh_token
        let cached_token = OAuthToken::new(
            "expired-access-token".to_string(),
            "Bearer".to_string(),
            1, // Expire immediately
            Some("expired-refresh-token".to_string()),
            vec!["all-apis".to_string(), "offline_access".to_string()],
        );

        // Save it to cache
        TokenCache::save(
            &mock_server.uri(),
            "test-client-id",
            &["all-apis".to_string(), "offline_access".to_string()],
            &cached_token,
            TEST_CACHE_PASSPHRASE,
        );

        // Create provider with browser opening suppressed. Must use
        // `new_with_full_config` so the on-disk cache seeded above is
        // actually read — `new_with_config` disables it, and the refresh
        // attempt this test asserts on would never be made.
        let mut provider = AuthorizationCodeProvider::new_with_full_config(
            &mock_server.uri(),
            "test-client-id",
            &http_client,
            vec!["all-apis".to_string(), "offline_access".to_string()],
            vec![0],                // Use port 0 to avoid conflicts
            Duration::from_secs(5), // Short timeout for test
            None,
            Some(TEST_CACHE_PASSPHRASE.to_string()),
        )
        .await
        .expect("Failed to create provider");
        provider.suppress_browser();

        // Wait to ensure token expires
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Get auth header - should attempt refresh, fail, then try browser flow
        // Browser flow will fail (no actual browser/callback in test), which is expected
        let result = provider.get_auth_header();

        // Should fail because we can't complete browser flow in unit test
        assert!(
            result.is_err(),
            "Should fail when falling back to browser flow in unit test"
        );
    }

    /// The HTTP client owns its auth provider, so a provider holding the client
    /// strongly would leak both, plus the provider's tokio runtime handle.
    #[tokio::test(flavor = "multi_thread")]
    async fn provider_does_not_retain_http_client() {
        let mock_server = MockServer::start().await;
        mock_oidc_discovery(&mock_server).await;
        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(HttpClientConfig::default())
                .expect("Failed to create HTTP client"),
        );
        let weak_http_client = Arc::downgrade(&http_client);
        let provider = Arc::new(
            AuthorizationCodeProvider::new_with_full_config(
                &mock_server.uri(),
                "test-client-id",
                &http_client,
                vec!["sql".to_string(), "offline_access".to_string()],
                vec![0],
                Duration::from_secs(5),
                None,
                None,
            )
            .await
            .expect("provider"),
        );
        let weak_provider = Arc::downgrade(&provider);
        http_client.set_auth_provider(provider);

        drop(http_client);

        assert!(weak_http_client.upgrade().is_none());
        assert!(weak_provider.upgrade().is_none());
    }
}
