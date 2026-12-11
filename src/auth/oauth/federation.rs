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

//! Mandatory OIDC token exchange (BYOT federation).
//!
//! [`FederationProvider`] wraps another [`AuthProvider`] and, when the inner
//! provider yields a JWT that was **not** issued by the target Databricks
//! workspace (Azure AD, an external IdP, a Bring-Your-Own-Token, or a Workload
//! Identity Federation token), exchanges it for an in-house Databricks OAuth
//! token at the workspace `/oidc/v1/token` endpoint before it is used on any
//! Databricks API.
//!
//! # When the exchange fires
//!
//! Gated entirely by the inner token's `iss` claim vs. the workspace host, so
//! it is free for the common cases:
//!
//! - PAT (`dapi…`) tokens are not JWTs → pass through, no HTTP call.
//! - Same-host M2M / U2M tokens → `iss == host` → pass through, no HTTP call.
//! - Only genuinely foreign-issuer JWTs are exchanged.
//!
//! # Non-breaking fallback
//!
//! If the exchange fails for any reason, the original token is used instead of
//! surfacing an error. This matches the BYOT spec ("in order to not break
//! existing use cases … if any failure happens we will continue with the
//! existing JWT token instead of throwing right away"). Successful outcomes are
//! cached per source until 40 seconds before expiry; an exchange with a lifetime
//! of 40 seconds or less is used once but not reused. Failed exchanges are retried
//! after 60 seconds. The cache holds at most 1024 sources and evicts the oldest
//! when full, so an evicted source may be exchanged again sooner.
//!
//! # Wire contract
//!
//! ```text
//! POST {host}/oidc/v1/token
//! Accept: */*
//! Content-Type: application/x-www-form-urlencoded
//!
//! grant_type = urn:ietf:params:oauth:grant-type:jwt-bearer
//! assertion  = <source JWT>
//! scope      = sql
//! # exactly one of:
//! identity_federation_client_id = <id>            (SP-wide WIF)
//! return_original_token_if_authenticated = true   (BYOT / account-wide WIF)
//! ```

use crate::auth::oauth::jwt;
use crate::auth::oauth::token::{OAuthToken, EXPIRY_BUFFER_SECONDS};
use crate::auth::AuthProvider;
use crate::client::http::DatabricksHttpClient;
use crate::client::retry::RequestType;
use crate::kernel_error::{Error, Result};
use crate::klog::{debug, warn};
use crate::util::runtime::block_on_in_runtime;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use tokio::runtime::{Handle as RuntimeHandle, RuntimeFlavor};

const TOKEN_EXCHANGE_PATH: &str = "/oidc/v1/token";
const GRANT_TYPE_JWT_BEARER: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";

/// The token-exchange response fields we consume.
#[derive(Debug, Deserialize)]
struct ExchangeResponse {
    access_token: String,
    #[serde(default = "default_token_type")]
    token_type: String,
    /// Lifetime in seconds. Defaults to one hour when the server omits it,
    /// matching the M2M provider's handling.
    #[serde(default = "default_expires_in")]
    expires_in: i64,
}

fn default_token_type() -> String {
    "Bearer".to_string()
}

fn default_expires_in() -> i64 {
    3600
}

type FlightMap = Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>;

/// An [`AuthProvider`] decorator that performs mandatory token exchange for
/// foreign-issuer JWTs. See the [module docs](self).
///
/// Async request headers exchange directly on any Tokio runtime. The legacy
/// synchronous `get_auth_header` requires a multi-thread captured runtime and
/// cannot run inside a current-thread runtime; use the async method there.
pub struct FederationProvider {
    /// The wrapped provider that yields the source token.
    inner: Arc<dyn AuthProvider>,
    /// Full token-exchange endpoint URL: `{host}/oidc/v1/token`.
    token_endpoint: String,
    /// The workspace hostname used to decide whether an issuer is in-house.
    workspace_host: String,
    /// SP-wide Workload Identity Federation client id. `None` → BYOT /
    /// account-wide WIF, where the exchange sends
    /// `return_original_token_if_authenticated=true` instead.
    identity_federation_client_id: Option<String>,
    /// Shared HTTP client used for the exchange request. Weak because the
    /// client owns this provider after two-phase auth initialization, avoiding
    /// a new ownership cycle for PAT sessions.
    http_client: Weak<DatabricksHttpClient>,
    /// Runtime handle captured at construction so the sync `get_auth_header`
    /// can drive the async exchange (see [`block_on_in_runtime`]).
    runtime_handle: RuntimeHandle,
    /// Exchange results and async single-flight locks, both keyed by source.
    cache: RwLock<HashMap<String, CacheEntry>>,
    cache_sequence: AtomicU64,
    flights: FlightMap,
}

/// Delay before retrying a failed exchange for the same source token.
const FAILED_EXCHANGE_RETRY_DELAY_SECONDS: i64 = 60;
/// Bound retained source credentials even when a provider rotates on every call.
const MAX_CACHED_EXCHANGES: usize = 1024;

/// A cached exchange outcome: the source token it was derived from, and the
/// resulting in-house token.
struct CacheEntry {
    exchanged: OAuthToken,
    sequence: u64,
}

impl std::fmt::Debug for CacheEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheEntry")
            .field("source_token", &"<redacted>")
            .field("exchanged", &"<redacted>")
            .finish()
    }
}

impl std::fmt::Debug for FederationProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FederationProvider")
            .field("inner", &"<redacted>")
            .field("token_endpoint", &self.token_endpoint)
            .field("workspace_host", &self.workspace_host)
            .field(
                "identity_federation_client_id",
                &self.identity_federation_client_id,
            )
            .field("http_client", &"<weak>")
            .field("cache", &"<redacted>")
            .finish()
    }
}

impl FederationProvider {
    /// Wraps `inner` with mandatory token exchange against `host`.
    ///
    /// `host` is the workspace URL (e.g.
    /// `https://my-workspace.cloud.databricks.com`); it is used to build the
    /// exchange endpoint and to recognize in-house issuers. `async` so it can
    /// capture the current tokio runtime handle, matching the other OAuth
    /// providers. The caller must retain `http_client`; the provider stores a
    /// weak reference so the PAT wrapper does not introduce a cycle after the
    /// client installs the provider.
    pub async fn new(
        inner: Arc<dyn AuthProvider>,
        host: &str,
        identity_federation_client_id: Option<String>,
        http_client: &Arc<DatabricksHttpClient>,
    ) -> Result<Self> {
        let host = host.trim_end_matches('/');
        Ok(Self {
            inner,
            token_endpoint: format!("{host}{TOKEN_EXCHANGE_PATH}"),
            workspace_host: host_of(host).unwrap_or_default(),
            identity_federation_client_id,
            http_client: Arc::downgrade(http_client),
            runtime_handle: RuntimeHandle::current(),
            cache: RwLock::new(HashMap::new()),
            cache_sequence: AtomicU64::new(0),
            flights: Mutex::new(HashMap::new()),
        })
    }

    /// Whether a token with issuer `iss` needs exchange (i.e. it is foreign to
    /// this workspace). An unparseable / empty issuer host is treated as "same
    /// host" (no exchange) so malformed values fall back to pass-through.
    fn issuer_is_foreign(&self, iss: &str) -> bool {
        match host_of(iss) {
            Some(issuer_host) => !issuer_host.eq_ignore_ascii_case(&self.workspace_host),
            None => false,
        }
    }

    /// Performs the token exchange and returns the in-house token. Errors here
    /// are turned into the pass-through fallback by the caller.
    async fn exchange(&self, source_token: &str) -> Result<OAuthToken> {
        let http_client = super::upgrade_http_client(&self.http_client)?;
        let mut form: Vec<(&str, &str)> = vec![
            ("grant_type", GRANT_TYPE_JWT_BEARER),
            ("assertion", source_token),
            ("scope", "sql"),
        ];
        // `identity_federation_client_id` and
        // `return_original_token_if_authenticated` are mutually exclusive: the
        // server ignores the latter when the former is present.
        match self.identity_federation_client_id.as_deref() {
            Some(client_id) => form.push(("identity_federation_client_id", client_id)),
            None => form.push(("return_original_token_if_authenticated", "true")),
        }

        let request = http_client
            .inner()
            .post(&self.token_endpoint)
            .header("Accept", "*/*")
            .form(&form)
            .build()
            .map_err(|e| {
                Error::invalid_argument()
                    .message(format!("Failed to build token-exchange request: {e}"))
            })?;

        // No auth header: the request authenticates via the `assertion`, not
        // the kernel bearer. `AuthTokenRequest` is idempotent, so the
        // Auth-category ladder retries with backoff on all 5xx / 429 / 408 and
        // timeouts — everything except the fixed non-retryable 4xx set.
        let response = http_client
            .execute_without_auth(request, RequestType::AuthTokenRequest)
            .await?;

        let body: ExchangeResponse = response.json().await.map_err(|e| {
            Error::unauthenticated()
                .message(format!("Failed to parse token-exchange response: {e}"))
        })?;

        validate_exchange_token(&body.access_token)?;
        Ok(OAuthToken::new(
            body.access_token,
            body.token_type,
            body.expires_in,
            None,
            vec!["sql".to_string()],
        ))
    }

    /// Coalesce async exchanges by source token. Dropping a cancelled leader's
    /// mutex guard lets a waiter retry rather than leaving it blocked.
    async fn exchanged_or_original_async(&self, source_token: &str) -> String {
        if let Some(hit) = self.cached_for(source_token) {
            return hit;
        }
        let flight = FlightLease::new(&self.flights, source_token);
        let _leader = flight.lock().await;
        if let Some(hit) = self.cached_for(source_token) {
            return hit;
        }
        match self.exchange(source_token).await {
            Ok(token) => {
                let result = token.access_token.clone();
                self.store(source_token, token);
                debug!("Token federation: exchanged foreign-issuer token");
                result
            }
            Err(_) => {
                // Do not include the error: an upstream response could echo credentials.
                warn!("Token federation: exchange failed; using the original token");
                self.store(source_token, Self::fallback_token(source_token));
                source_token.to_string()
            }
        }
    }

    /// Returns a non-expired cached token for this source, if present.
    fn cached_for(&self, source_token: &str) -> Option<String> {
        let cache = self.cache.read().ok()?;
        let entry = cache.get(source_token)?;
        (!entry.exchanged.is_expired()).then(|| entry.exchanged.access_token.clone())
    }

    /// Cache the original token until the next failed-exchange retry. Add the
    /// OAuth expiry buffer so it does not shorten the configured retry delay.
    fn fallback_token(source_token: &str) -> OAuthToken {
        OAuthToken::new(
            source_token.to_string(),
            "Bearer".to_string(),
            FAILED_EXCHANGE_RETRY_DELAY_SECONDS + EXPIRY_BUFFER_SECONDS,
            None,
            vec![],
        )
    }

    /// Store this source's outcome, pruning expired entries and bounding retained
    /// credentials by evicting the oldest cached source when the cache is full.
    fn store(&self, source_token: &str, exchanged: OAuthToken) {
        if let Ok(mut cache) = self.cache.write() {
            cache.retain(|_, entry| !entry.exchanged.is_expired());
            if cache.len() >= MAX_CACHED_EXCHANGES && !cache.contains_key(source_token) {
                if let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, entry)| entry.sequence)
                    .map(|(source, _)| source.clone())
                {
                    cache.remove(&oldest);
                }
            }
            let sequence = self.cache_sequence.fetch_add(1, Ordering::Relaxed);
            cache.insert(
                source_token.to_string(),
                CacheEntry {
                    exchanged,
                    sequence,
                },
            );
        }
    }
}

/// Owns one participant's reference to a per-source single flight. The last
/// participant removes the source key even on cancellation or panic.
struct FlightLease<'a> {
    flights: &'a FlightMap,
    source: &'a str,
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl<'a> FlightLease<'a> {
    fn new(flights: &'a FlightMap, source: &'a str) -> Self {
        let mut entries = flights.lock().unwrap_or_else(|e| e.into_inner());
        let lock = match entries.get(source).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                entries.insert(source.to_string(), Arc::downgrade(&lock));
                lock
            }
        };
        Self {
            flights,
            source,
            lock: Some(lock),
        }
    }

    async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock.as_ref().expect("live flight").lock().await
    }
}

impl Drop for FlightLease<'_> {
    fn drop(&mut self) {
        let lock = self.lock.take().expect("live flight");
        let mut entries = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        if Arc::strong_count(&lock) == 1
            && entries
                .get(self.source)
                .is_some_and(|weak| weak.ptr_eq(&Arc::downgrade(&lock)))
        {
            entries.remove(self.source);
        }
        // Release the strong reference while holding the map lock, so two
        // simultaneous final drops cannot both observe another owner.
        drop(lock);
    }
}

fn validate_exchange_token(token: &str) -> Result<()> {
    let value = format!("Bearer {token}");
    if token.is_empty()
        || token.contains(['\r', '\n', '\0'])
        || reqwest::header::HeaderValue::from_str(&value).is_err()
    {
        return Err(
            Error::unauthenticated().message("Token federation returned an invalid access token")
        );
    }
    Ok(())
}

#[async_trait::async_trait]
impl AuthProvider for FederationProvider {
    async fn preflight(&self) -> Result<()> {
        self.inner.preflight().await
    }

    async fn request_headers_async(&self) -> Result<Vec<(String, String)>> {
        let mut headers = self.inner.request_headers_async().await?;
        for (name, value) in &mut headers {
            if !name.eq_ignore_ascii_case("authorization") {
                continue;
            }
            let Some((scheme, source)) = value.split_once(' ') else {
                continue;
            };
            if !scheme.eq_ignore_ascii_case("bearer") {
                continue;
            }
            // RFC authentication permits multiple spaces between scheme and
            // credentials; they are not part of the assertion token.
            let source = source.trim_start_matches(' ');
            if !jwt::issuer(source).is_some_and(|issuer| self.issuer_is_foreign(&issuer)) {
                continue;
            }
            let token = self.exchanged_or_original_async(source).await;
            let replacement = format!("{scheme} {token}");
            if replacement.contains(['\r', '\n', '\0'])
                || reqwest::header::HeaderValue::from_str(&replacement).is_err()
            {
                return Err(Error::unauthenticated()
                    .message("Token federation returned an invalid authorization header"));
            }
            *value = replacement;
        }
        Ok(headers)
    }

    /// Delegate extra headers (e.g. the Azure SP management-token pair) to the
    /// wrapped provider — the federation exchange only rewrites the bearer, not
    /// the accompanying headers.
    fn extra_headers(&self) -> Result<Vec<(String, String)>> {
        self.inner.extra_headers()
    }

    fn get_auth_header(&self) -> Result<String> {
        let header = self.inner.get_auth_header()?;

        // The inner header is `Bearer <token>`. Only bearer JWTs are
        // candidates for exchange; anything else passes through unchanged.
        let Some(source_token) = header.strip_prefix("Bearer ") else {
            return Ok(header);
        };

        // Re-check the issuer on every call (rather than trusting a cached
        // decision) so a fresher in-house token from the inner provider is
        // never shadowed by a stale exchange.
        match jwt::issuer(source_token) {
            Some(iss) if self.issuer_is_foreign(&iss) => {
                // Neither an ambient nor a captured current-thread runtime can
                // safely drive this synchronous bridge. Use the async API there.
                if matches!(
                    self.runtime_handle.runtime_flavor(),
                    RuntimeFlavor::CurrentThread
                ) || RuntimeHandle::try_current().is_ok_and(|handle| {
                    matches!(handle.runtime_flavor(), RuntimeFlavor::CurrentThread)
                }) {
                    return Err(Error::invalid_state().message(
                        "synchronous federation requires a multi-thread runtime; use request_headers_async",
                    ));
                }
                let token = block_on_in_runtime(
                    &self.runtime_handle,
                    self.exchanged_or_original_async(source_token),
                );
                let value = format!("Bearer {token}");
                if value.contains(['\r', '\n', '\0'])
                    || reqwest::header::HeaderValue::from_str(&value).is_err()
                {
                    return Err(Error::unauthenticated()
                        .message("Token federation returned an invalid authorization header"));
                }
                Ok(value)
            }
            // Not a JWT, or issued by this workspace: use as-is.
            _ => Ok(header),
        }
    }
}

/// Extracts the hostname from a URL-ish string, lowercased and without its
/// port. Accepts values with or without a scheme and returns `None` if no host
/// can be found.
pub(super) fn host_of(url: &str) -> Option<String> {
    let normalized;
    let url = if url.contains("://") {
        url
    } else {
        normalized = format!("https://{url}");
        &normalized
    };

    reqwest::Url::parse(url)
        .ok()?
        .host_str()
        .filter(|host| !host.is_empty())
        .map(str::to_ascii_lowercase)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_exchange_token_error_redacts_credential() {
        let error = validate_exchange_token("fake-secret\r\n").unwrap_err();
        assert!(!format!("{error:?} {error}").contains("fake-secret"));
        assert!(validate_exchange_token("").is_err());
    }

    #[test]
    fn host_of_handles_scheme_and_path() {
        assert_eq!(
            host_of("https://adb-123.4.azuredatabricks.net/oidc").as_deref(),
            Some("adb-123.4.azuredatabricks.net")
        );
        assert_eq!(
            host_of("adb-123.4.azuredatabricks.net").as_deref(),
            Some("adb-123.4.azuredatabricks.net")
        );
        assert_eq!(
            host_of("https://host.example.com:443/path?q=1").as_deref(),
            Some("host.example.com")
        );
        assert_eq!(host_of("").as_deref(), None);
    }

    #[test]
    fn host_of_ignores_ports() {
        assert_eq!(
            host_of("http://host.example.com:80").as_deref(),
            Some("host.example.com")
        );
        assert_eq!(
            host_of("host.example.com:443").as_deref(),
            Some("host.example.com")
        );
        assert_eq!(
            host_of("https://host.example.com:8443").as_deref(),
            Some("host.example.com")
        );
        assert_eq!(
            host_of("http://host.example.com:443").as_deref(),
            Some("host.example.com")
        );
    }

    #[test]
    fn host_of_lowercases() {
        assert_eq!(
            host_of("https://ADB-123.Azuredatabricks.NET/oidc").as_deref(),
            Some("adb-123.azuredatabricks.net")
        );
    }

    #[test]
    fn fallback_cache_retries_after_configured_delay() {
        let before = chrono::Utc::now();
        let fallback = FederationProvider::fallback_token("source-token");
        let after = chrono::Utc::now();
        let retry_at = fallback.expires_at - chrono::Duration::seconds(EXPIRY_BUFFER_SECONDS);

        assert!(
            retry_at >= before + chrono::Duration::seconds(FAILED_EXCHANGE_RETRY_DELAY_SECONDS)
        );
        assert!(retry_at <= after + chrono::Duration::seconds(FAILED_EXCHANGE_RETRY_DELAY_SECONDS));
    }

    /// A provider stub whose `get_auth_header` returns a canned value.
    #[derive(Debug)]
    struct StubProvider(String);
    impl AuthProvider for StubProvider {
        fn get_auth_header(&self) -> Result<String> {
            Ok(self.0.clone())
        }
    }

    fn provider_for(host: &str, inner_header: &str) -> FederationProvider {
        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(Default::default()).expect("http client"),
        );
        let host = host.trim_end_matches('/');
        FederationProvider {
            inner: Arc::new(StubProvider(inner_header.to_string())),
            token_endpoint: format!("{host}{TOKEN_EXCHANGE_PATH}"),
            workspace_host: host_of(host).unwrap_or_default(),
            identity_federation_client_id: None,
            http_client: Arc::downgrade(&http_client),
            runtime_handle: RuntimeHandle::current(),
            cache: RwLock::new(HashMap::new()),
            cache_sequence: AtomicU64::new(0),
            flights: Mutex::new(HashMap::new()),
        }
    }

    #[tokio::test]
    async fn flight_keys_are_removed_after_failure_cancellation_and_panic() {
        let provider = provider_for("https://ws.cloud.databricks.com", "Bearer x");
        // The helper has a dead weak HTTP client, making the exchange fail.
        assert_eq!(
            provider
                .exchanged_or_original_async("fake-source-secret")
                .await,
            "fake-source-secret"
        );
        assert!(provider.flights.lock().unwrap().is_empty());

        let flights = Arc::new(FlightMap::new(HashMap::new()));
        let first = FlightLease::new(&flights, "fake-source-secret");
        let second = FlightLease::new(&flights, "fake-source-secret");
        drop(first);
        assert_eq!(flights.lock().unwrap().len(), 1, "retain the active waiter");
        drop(second);
        assert!(flights.lock().unwrap().is_empty());

        let (started, ready) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn({
            let flights = Arc::clone(&flights);
            async move {
                let flight = FlightLease::new(&flights, "fake-source-secret");
                let _guard = flight.lock().await;
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        ready.await.unwrap();
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        assert!(flights.lock().unwrap().is_empty());

        let worker = tokio::spawn({
            let flights = Arc::clone(&flights);
            async move {
                let _flight = FlightLease::new(&flights, "fake-source-secret");
                panic!("test flight panic");
            }
        });
        assert!(worker.await.unwrap_err().is_panic());
        let entries = flights.lock().unwrap();
        assert!(entries.is_empty());
        assert!(!format!("{entries:?}").contains("fake-source-secret"));
    }

    #[test]
    fn simultaneous_last_flight_drops_remove_key() {
        let flights = FlightMap::new(HashMap::new());
        for _ in 0..50 {
            let first = FlightLease::new(&flights, "fake-source-secret");
            let second = FlightLease::new(&flights, "fake-source-secret");
            let barrier = Arc::new(std::sync::Barrier::new(2));
            std::thread::scope(|scope| {
                let barrier2 = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier2.wait();
                    drop(first);
                });
                scope.spawn(move || {
                    barrier.wait();
                    drop(second);
                });
            });
            assert!(flights.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn exchange_cache_evicts_oldest_source_at_capacity() {
        let provider = provider_for("https://ws.cloud.databricks.com", "Bearer x");
        for n in 0..MAX_CACHED_EXCHANGES {
            let source = format!("fake-source-{n}");
            provider.store(&source, FederationProvider::fallback_token(&source));
        }
        // Replacing an existing source does not evict another entry, and makes
        // the replacement newer than the remaining entries.
        provider.store(
            "fake-source-0",
            FederationProvider::fallback_token("fake-source-0"),
        );
        assert_eq!(provider.cache.read().unwrap().len(), MAX_CACHED_EXCHANGES);
        provider.store("fake-new", FederationProvider::fallback_token("fake-new"));
        assert_eq!(provider.cache.read().unwrap().len(), MAX_CACHED_EXCHANGES);
        assert!(provider.cached_for("fake-source-0").is_some());
        assert!(provider.cached_for("fake-source-1").is_none());
        assert!(provider.cached_for("fake-new").is_some());
    }

    // These use `provider_for`, which calls `RuntimeHandle::current()`, so
    // they must run inside a tokio runtime even though the assertions
    // themselves are synchronous.
    #[tokio::test(flavor = "multi_thread")]
    async fn issuer_same_host_is_not_foreign() {
        let p = provider_for("https://ws.cloud.databricks.com", "Bearer x");
        assert!(!p.issuer_is_foreign("https://ws.cloud.databricks.com/oidc"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn issuer_same_host_ignores_port() {
        let p = provider_for("https://ws.cloud.databricks.com:443", "Bearer x");
        assert!(!p.issuer_is_foreign("https://ws.cloud.databricks.com/oidc"));

        let p = provider_for("https://ws.cloud.databricks.com", "Bearer x");
        assert!(!p.issuer_is_foreign("https://ws.cloud.databricks.com:8443/oidc"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn issuer_other_host_is_foreign() {
        let p = provider_for("https://ws.cloud.databricks.com", "Bearer x");
        assert!(p.issuer_is_foreign("https://login.microsoftonline.com/tenant/v2.0"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn non_bearer_header_passes_through() {
        let p = provider_for("https://ws.cloud.databricks.com", "Basic abc123");
        assert_eq!(p.get_auth_header().unwrap(), "Basic abc123");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn non_jwt_pat_passes_through() {
        // `dapi…` is not a JWT → no issuer → pass through, no HTTP call.
        let p = provider_for("https://ws.cloud.databricks.com", "Bearer dapiabc123");
        assert_eq!(p.get_auth_header().unwrap(), "Bearer dapiabc123");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pat_wrapper_does_not_retain_http_client() {
        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(Default::default()).expect("http client"),
        );
        let weak_http_client = Arc::downgrade(&http_client);
        let provider = Arc::new(
            FederationProvider::new(
                Arc::new(StubProvider("Bearer dapiabc123".to_string())),
                "https://ws.cloud.databricks.com",
                None,
                &http_client,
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

    #[tokio::test(flavor = "multi_thread")]
    async fn debug_redacts_all_credentials() {
        let http_client = Arc::new(
            DatabricksHttpClient::with_default_retry(Default::default()).expect("http client"),
        );
        let provider = FederationProvider::new(
            Arc::new(StubProvider("Bearer inner-provider-secret".to_string())),
            "https://ws.cloud.databricks.com",
            Some("federation-client-id".to_string()),
            &http_client,
        )
        .await
        .expect("provider");
        provider.store(
            "source-jwt-secret",
            OAuthToken::new(
                "exchanged-token-secret".to_string(),
                "Bearer".to_string(),
                3600,
                Some("refresh-token-secret".to_string()),
                vec!["sql".to_string()],
            ),
        );

        let provider_debug = format!("{provider:?}");
        let cache_debug = format!(
            "{:?}",
            provider.cache.read().unwrap().values().next().unwrap()
        );
        for secret in [
            "inner-provider-secret",
            "source-jwt-secret",
            "exchanged-token-secret",
            "refresh-token-secret",
        ] {
            assert!(
                !provider_debug.contains(secret),
                "secret leaked: {provider_debug}"
            );
            assert!(
                !cache_debug.contains(secret),
                "secret leaked: {cache_debug}"
            );
        }
        assert!(provider_debug.contains("<redacted>"));
        assert!(cache_debug.contains("<redacted>"));
    }
}
