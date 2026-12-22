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

//! U2M with a caller-supplied token store, against wiremock OIDC discovery and
//! token endpoints. No browser is opened: every test starts from a stored
//! token or expects the browser flow to time out.

use databricks_sql_kernel::auth::oauth::persistence::TokenPersistence;
use databricks_sql_kernel::auth::oauth::token::OAuthToken;
use databricks_sql_kernel::auth::oauth::u2m::AuthorizationCodeProvider;
use databricks_sql_kernel::auth::AuthProvider;
use databricks_sql_kernel::client::http::{DatabricksHttpClient, HttpClientConfig};
use databricks_sql_kernel::{Error, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CLIENT_ID: &str = "test-client-id";

fn scopes() -> Vec<String> {
    vec!["sql".to_string(), "offline_access".to_string()]
}

/// An in-memory store shared by several providers, standing in for a
/// database or keychain an application owns.
#[derive(Debug, Default)]
struct SharedStore {
    tokens: Mutex<HashMap<String, OAuthToken>>,
    loads: AtomicUsize,
    saves: AtomicUsize,
    fail_loads: AtomicBool,
    hang_loads: AtomicBool,
    block_loads: AtomicBool,
    panic_loads: AtomicBool,
    fail_saves: bool,
}

fn key(host: &str, client_id: &str, scopes: &[String]) -> String {
    format!("{host}|{client_id}|{}", scopes.join(" "))
}

#[async_trait::async_trait]
impl TokenPersistence for SharedStore {
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> Result<Option<OAuthToken>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if self.block_loads.load(Ordering::SeqCst) {
            // Blocks the thread, as a store taking the Python GIL or calling
            // through cgo would.
            std::thread::sleep(Duration::from_secs(3));
        }
        if self.hang_loads.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        if self.panic_loads.load(Ordering::SeqCst) {
            panic!("store bug");
        }
        if self.fail_loads.load(Ordering::SeqCst) {
            return Err(Error::io().message("store unavailable"));
        }
        Ok(self
            .tokens
            .lock()
            .unwrap()
            .get(&key(host, client_id, scopes))
            .cloned())
    }

    async fn save(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
        token: &OAuthToken,
    ) -> Result<()> {
        self.saves.fetch_add(1, Ordering::SeqCst);
        if self.fail_saves {
            return Err(Error::io().message("store is read-only"));
        }
        self.tokens
            .lock()
            .unwrap()
            .insert(key(host, client_id, scopes), token.clone());
        Ok(())
    }
}

impl SharedStore {
    /// Seeds the token a previous session saved: expired, with a refresh token.
    fn seed_expired(self, host: &str) -> Self {
        self.seed_expiring_in(host, 1)
    }

    /// Seeds an expired token (inside the 40s expiry buffer) that expires
    /// `seconds` from now.
    fn seed_expiring_in(self, host: &str, seconds: i64) -> Self {
        let token = OAuthToken::new(
            "old-access".to_string(),
            "Bearer".to_string(),
            seconds,
            Some("old-refresh".to_string()),
            scopes(),
        );
        self.tokens
            .lock()
            .unwrap()
            .insert(key(host, CLIENT_ID, &scopes()), token);
        self
    }

    fn stored(&self, host: &str) -> Option<OAuthToken> {
        self.tokens
            .lock()
            .unwrap()
            .get(&key(host, CLIENT_ID, &scopes()))
            .cloned()
    }
}

async fn mock_oidc(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/oidc/.well-known/oauth-authorization-server"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "authorization_endpoint": format!("{}/oidc/v1/authorize", server.uri()),
            "token_endpoint": format!("{}/oidc/v1/token", server.uri()),
        })))
        .mount(server)
        .await;
}

/// Mounts a refresh grant for `old-refresh` that must be called `times` times.
async fn mock_refresh(server: &MockServer, times: u64) {
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .and(body_string_contains("grant_type=refresh_token"))
        .and(body_string_contains("refresh_token=old-refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "new-access",
            "token_type": "Bearer",
            "expires_in": 3600,
            "refresh_token": "new-refresh",
        })))
        .expect(times)
        .mount(server)
        .await;
}

fn http_client() -> Arc<DatabricksHttpClient> {
    Arc::new(DatabricksHttpClient::with_default_retry(HttpClientConfig::default()).unwrap())
}

async fn provider(
    server: &MockServer,
    http_client: &Arc<DatabricksHttpClient>,
    store: Arc<SharedStore>,
    callback_timeout: Duration,
) -> AuthorizationCodeProvider {
    let mut provider = AuthorizationCodeProvider::new_with_token_store(
        &server.uri(),
        CLIENT_ID,
        http_client,
        scopes(),
        vec![0],
        callback_timeout,
        None,
        Some(store as Arc<dyn TokenPersistence>),
    )
    .await
    .expect("provider builds");
    provider.suppress_browser();
    provider
}

/// A token one session saved is reused by another: both sessions start from
/// the same expired stored token, the first refreshes it and saves the
/// result, and the second then uses that saved token instead of refreshing a
/// second time (the token endpoint allows exactly one refresh).
#[tokio::test(flavor = "multi_thread")]
async fn token_saved_by_one_session_is_reused_by_another() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_refresh(&server, 1).await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let first = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    let second = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;

    assert_eq!(first.get_auth_header().unwrap(), "Bearer new-access");
    let saved = store.stored(&server.uri()).expect("refreshed token saved");
    assert_eq!(saved.access_token, "new-access");
    assert_eq!(saved.refresh_token.as_deref(), Some("new-refresh"));

    assert_eq!(second.get_auth_header().unwrap(), "Bearer new-access");
    assert_eq!(store.saves.load(Ordering::SeqCst), 1);
}

/// A failing `load` is a cache miss: the session still builds and goes to
/// the browser flow (which times out here) rather than failing on the store.
#[tokio::test(flavor = "multi_thread")]
async fn load_error_is_a_cache_miss() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    let store = Arc::new(SharedStore {
        fail_loads: AtomicBool::new(true),
        ..Default::default()
    });

    let http_client = http_client();
    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    let err = provider.get_auth_header().unwrap_err().to_string();
    assert!(!err.contains("store unavailable"), "{err}");
    assert_eq!(store.loads.load(Ordering::SeqCst), 2);
}

/// A failing `save` is logged and swallowed: the refreshed token is still
/// returned.
#[tokio::test(flavor = "multi_thread")]
async fn save_error_does_not_fail_authentication() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_refresh(&server, 1).await;
    let store = Arc::new(
        SharedStore {
            fail_saves: true,
            ..Default::default()
        }
        .seed_expired(&server.uri()),
    );

    let http_client = http_client();
    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer new-access");
    assert_eq!(store.saves.load(Ordering::SeqCst), 1);
}

/// Mounts a refresh grant: `refresh_token` in, `access_token` out, expiring
/// immediately so the next request needs another refresh.
async fn mock_short_refresh(server: &MockServer, refresh_token: &str, access_token: &str) {
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .and(body_string_contains(format!(
            "refresh_token={refresh_token}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": 1,
            "refresh_token": format!("{access_token}-refresh"),
        })))
        .expect(1)
        .mount(server)
        .await;
}

/// When the store fails in the middle of a session, the session refreshes
/// with the refresh token it already holds instead of opening a browser
/// (the browser flow here would time out and fail the request).
#[tokio::test(flavor = "multi_thread")]
async fn mid_session_store_failure_refreshes_with_the_held_token() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_short_refresh(&server, "old-refresh", "first").await;
    mock_short_refresh(&server, "first-refresh", "second").await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");

    store.tokens.lock().unwrap().clear();
    store.fail_loads.store(true, Ordering::SeqCst);
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer second");
}

/// A store call that hangs times out as a miss rather than hanging the
/// request; the held refresh token still refreshes.
#[tokio::test(flavor = "multi_thread")]
async fn hung_store_load_times_out() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_refresh(&server, 1).await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let mut provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    provider.set_token_store_timeout(Duration::from_millis(200));
    store.hang_loads.store(true, Ordering::SeqCst);

    let started = std::time::Instant::now();
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer new-access");
    assert!(started.elapsed() < Duration::from_secs(10));
    // One load when the provider was built, then the hung one. It still holds
    // its thread, so the save after the refresh is skipped rather than started
    // on a second thread.
    assert_eq!(store.loads.load(Ordering::SeqCst), 2);
    assert_eq!(store.saves.load(Ordering::SeqCst), 0);
}

/// A store that blocks its thread (rather than awaiting) is bounded by the
/// timeout too.
#[tokio::test(flavor = "multi_thread")]
async fn blocking_store_load_times_out() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_refresh(&server, 1).await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let mut provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    provider.set_token_store_timeout(Duration::from_millis(200));
    store.block_loads.store(true, Ordering::SeqCst);

    let started = std::time::Instant::now();
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer new-access");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}

/// After a failed save the store still holds the older token, whose refresh
/// token the provider has already spent; the session refreshes with the newer
/// token it holds instead.
#[tokio::test(flavor = "multi_thread")]
async fn older_stored_token_does_not_override_the_held_one() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_short_refresh(&server, "old-refresh", "first").await;
    mock_short_refresh(&server, "first-refresh", "second").await;
    let http_client = http_client();
    let store = Arc::new(
        SharedStore {
            fail_saves: true,
            ..Default::default()
        }
        .seed_expired(&server.uri()),
    );

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer second");
    // Still the held token on later refreshes, not the store's original one.
    mock_short_refresh(&server, "second-refresh", "third").await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer third");
}

/// The same, when the older stored token expires later than the token the
/// session refreshed into: expiry says nothing about which refresh token is
/// newer.
#[tokio::test(flavor = "multi_thread")]
async fn older_stored_token_with_later_expiry_does_not_override_the_held_one() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_short_refresh(&server, "old-refresh", "first").await;
    mock_short_refresh(&server, "first-refresh", "second").await;
    let http_client = http_client();
    let store = Arc::new(
        SharedStore {
            fail_saves: true,
            ..Default::default()
        }
        .seed_expiring_in(&server.uri(), 30),
    );

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer second");
}

/// A newer token another session stored mid-session wins over the one this
/// session holds.
#[tokio::test(flavor = "multi_thread")]
async fn newer_token_stored_by_another_session_is_used() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_short_refresh(&server, "old-refresh", "first").await;
    mock_short_refresh(&server, "other-refresh", "third").await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");

    let other = OAuthToken::new(
        "other-access".to_string(),
        "Bearer".to_string(),
        1,
        Some("other-refresh".to_string()),
        scopes(),
    );
    store
        .tokens
        .lock()
        .unwrap()
        .insert(key(&server.uri(), CLIENT_ID, &scopes()), other);
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer third");
}

/// A store that panics fails that call only: the next store call still runs.
#[tokio::test(flavor = "multi_thread")]
async fn panicking_store_load_does_not_block_later_calls() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_refresh(&server, 1).await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    store.panic_loads.store(true, Ordering::SeqCst);
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer new-access");
    // The save after the panicked load still reached the store.
    assert_eq!(store.saves.load(Ordering::SeqCst), 1);
}

/// A newer token another session stored is retried after a refresh with it
/// fails, rather than given up for this session's older refresh token.
#[tokio::test(flavor = "multi_thread")]
async fn failed_refresh_with_another_sessions_token_is_retried_with_it() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    mock_short_refresh(&server, "old-refresh", "first").await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .and(body_string_contains("refresh_token=other-refresh"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "temporarily_unavailable",
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    mock_short_refresh(&server, "other-refresh", "third").await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");

    let other = OAuthToken::new(
        "other-access".to_string(),
        "Bearer".to_string(),
        1,
        Some("other-refresh".to_string()),
        scopes(),
    );
    store
        .tokens
        .lock()
        .unwrap()
        .insert(key(&server.uri(), CLIENT_ID, &scopes()), other);
    assert!(provider.get_auth_header().is_err());
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer third");
}

/// With an IdP that does not rotate refresh tokens, a fresh access token
/// another session stored under the same refresh token is reused rather than
/// refreshed again (the token endpoint allows one refresh).
#[tokio::test(flavor = "multi_thread")]
async fn fresh_token_under_an_unrotated_refresh_token_is_reused() {
    let server = MockServer::start().await;
    mock_oidc(&server).await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .and(body_string_contains("refresh_token=old-refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "first",
            "token_type": "Bearer",
            "expires_in": 1,
        })))
        .expect(1)
        .mount(&server)
        .await;
    let http_client = http_client();
    let store = Arc::new(SharedStore::default().seed_expired(&server.uri()));

    let provider = provider(&server, &http_client, store.clone(), Duration::from_secs(1)).await;
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer first");

    let other = OAuthToken::new(
        "other-access".to_string(),
        "Bearer".to_string(),
        3600,
        Some("old-refresh".to_string()),
        scopes(),
    );
    store
        .tokens
        .lock()
        .unwrap()
        .insert(key(&server.uri(), CLIENT_ID, &scopes()), other);
    assert_eq!(provider.get_auth_header().unwrap(), "Bearer other-access");
}
