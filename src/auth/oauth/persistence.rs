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

//! Pluggable OAuth token persistence.
//!
//! The U2M flow caches its refresh token so a browser login survives process
//! restarts. By default that is an encrypted on-disk cache ([`DiskTokenCache`],
//! under `~/.config/databricks-sql-kernel/oauth/`), but a caller can inject any
//! [`TokenPersistence`] — a database, an OS keychain, an in-memory store — via
//! the `token_store` field of
//! [`AuthConfig::OAuthU2M`](crate::config::AuthConfig). This is the kernel-side
//! contract the driver bindings map their `OAuthPersistence` (Node) /
//! `experimental_oauth_persistence` (Python) objects onto.

use crate::auth::oauth::cache::TokenCache;
use crate::auth::oauth::token::OAuthToken;
use crate::kernel_error::{Error, Result};
use chrono::{DateTime, Utc};
use serde::Deserialize;

/// Longest stale threshold a loaded token gets when its store did not keep
/// one; matches the cap [`OAuthToken::new`] applies.
const MAX_STALE_THRESHOLD_SECONDS: i64 = 20 * 60;

/// Serializes `token` as the JSON a binding hands to a caller-supplied store.
///
/// This is the kernel's full [`OAuthToken`], so a store that keeps the string
/// as-is round-trips it losslessly through [`token_from_store_json`].
pub fn token_to_store_json(token: &OAuthToken) -> Result<String> {
    serde_json::to_string(token).map_err(|e| {
        Error::invalid_state().message(format!("failed to serialize OAuth token: {e}"))
    })
}

/// Parses the token JSON a caller-supplied store returned.
///
/// Only `access_token` is required, so stores that keep less than the
/// kernel's token still work: the Python and Node connectors' persistence
/// APIs hold just the access and refresh tokens (and scopes, for Node).
/// - `expires_at` missing: taken from the access token's JWT `exp` claim, as
///   those connectors do; an opaque token is treated as expired, so the
///   kernel refreshes it before use.
/// - `stale_threshold_seconds` missing: recomputed from the remaining
///   lifetime, as [`OAuthToken::new`] does at acquisition.
/// - `token_type` missing: `Bearer`.
pub fn token_from_store_json(json: &str) -> Result<OAuthToken> {
    #[derive(Deserialize)]
    struct StoredToken {
        access_token: String,
        token_type: Option<String>,
        refresh_token: Option<String>,
        expires_at: Option<DateTime<Utc>>,
        #[serde(default)]
        scopes: Vec<String>,
        stale_threshold_seconds: Option<i64>,
    }

    let stored: StoredToken = serde_json::from_str(json).map_err(|e| {
        Error::invalid_argument().message(format!("token store returned malformed token JSON: {e}"))
    })?;
    let now = Utc::now();
    let expires_at = stored
        .expires_at
        .or_else(|| {
            super::jwt::expiry(&stored.access_token)
                .and_then(|exp| DateTime::<Utc>::from_timestamp(exp, 0))
        })
        .unwrap_or(now);
    let stale_threshold_seconds = stored.stale_threshold_seconds.unwrap_or_else(|| {
        ((expires_at - now).num_seconds() / 2).clamp(0, MAX_STALE_THRESHOLD_SECONDS)
    });
    Ok(OAuthToken {
        access_token: stored.access_token,
        token_type: stored.token_type.unwrap_or_else(|| "Bearer".to_string()),
        refresh_token: stored.refresh_token,
        expires_at,
        scopes: stored.scopes,
        stale_threshold_seconds,
    })
}

/// A store for U2M OAuth tokens, keyed by the `{host, client_id, scopes}`
/// triple.
///
/// The kernel calls [`load`](TokenPersistence::load) before deciding whether to
/// open a browser — a returned token carrying a refresh token is reused and
/// refreshed instead of prompting — and [`save`](TokenPersistence::save) after
/// every acquisition or refresh.
///
/// **Error handling is lenient by contract:** a `load` error is treated as a
/// cache miss (the kernel falls back to a fresh browser login and never fails
/// the connection on it), and a `save` error is logged and swallowed (a failed
/// cache write must not fail an otherwise-successful authentication). So
/// implementations may surface store/transport errors freely.
#[async_trait::async_trait]
pub trait TokenPersistence: Send + Sync + std::fmt::Debug {
    /// Load the cached token for this `{host, client_id, scopes}` key, or
    /// `Ok(None)` on a miss.
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> Result<Option<OAuthToken>>;

    /// Persist `token` under this `{host, client_id, scopes}` key.
    async fn save(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
        token: &OAuthToken,
    ) -> Result<()>;
}

/// The default [`TokenPersistence`]: the built-in encrypted on-disk cache.
///
/// Wraps [`TokenCache`] with the resolved passphrase, preserving the kernel's
/// historical caching behavior exactly. [`Session::open`](crate::Session::open)
/// installs this when the caller supplies no custom `token_store` and on-disk
/// caching is enabled.
#[derive(Debug, Clone)]
pub struct DiskTokenCache {
    passphrase: String,
}

impl DiskTokenCache {
    /// Create a disk cache that encrypts entries under `passphrase`.
    pub fn new(passphrase: String) -> Self {
        Self { passphrase }
    }
}

#[async_trait::async_trait]
impl TokenPersistence for DiskTokenCache {
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> Result<Option<OAuthToken>> {
        // `TokenCache::load` is synchronous, local, and fast (one small
        // encrypted file). The U2M paths that call this already run inside a
        // `block_in_place` region, so invoking it directly preserves the exact
        // prior behavior without an extra `spawn_blocking` hop.
        Ok(TokenCache::load(host, client_id, scopes, &self.passphrase))
    }

    async fn save(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
        token: &OAuthToken,
    ) -> Result<()> {
        TokenCache::save(host, client_id, scopes, token, &self.passphrase);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// In-memory [`TokenPersistence`] test double: records calls and serves
    /// tokens from a map keyed by `{host}|{client_id}|{scopes}`.
    #[derive(Debug, Default)]
    pub(crate) struct InMemoryTokenStore {
        pub tokens: Mutex<HashMap<String, OAuthToken>>,
        pub loads: Mutex<Vec<String>>,
        pub saves: Mutex<Vec<String>>,
    }

    fn key(host: &str, client_id: &str, scopes: &[String]) -> String {
        format!("{host}|{client_id}|{}", scopes.join(" "))
    }

    #[async_trait::async_trait]
    impl TokenPersistence for InMemoryTokenStore {
        async fn load(
            &self,
            host: &str,
            client_id: &str,
            scopes: &[String],
        ) -> Result<Option<OAuthToken>> {
            let k = key(host, client_id, scopes);
            self.loads.lock().unwrap().push(k.clone());
            Ok(self.tokens.lock().unwrap().get(&k).cloned())
        }

        async fn save(
            &self,
            host: &str,
            client_id: &str,
            scopes: &[String],
            token: &OAuthToken,
        ) -> Result<()> {
            let k = key(host, client_id, scopes);
            self.saves.lock().unwrap().push(k.clone());
            self.tokens.lock().unwrap().insert(k, token.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn in_memory_store_roundtrips() {
        let store = InMemoryTokenStore::default();
        let scopes = vec!["sql".to_string(), "offline_access".to_string()];
        assert!(store
            .load("https://h", "cid", &scopes)
            .await
            .unwrap()
            .is_none());

        let token = OAuthToken::new(
            "access".to_string(),
            "Bearer".to_string(),
            3600,
            Some("refresh".to_string()),
            scopes.clone(),
        );
        store
            .save("https://h", "cid", &scopes, &token)
            .await
            .unwrap();

        let got = store.load("https://h", "cid", &scopes).await.unwrap();
        assert_eq!(got.unwrap().access_token, "access");
        assert_eq!(store.loads.lock().unwrap().len(), 2);
        assert_eq!(store.saves.lock().unwrap().len(), 1);
    }

    fn jwt_expiring_at(exp: i64) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let payload = URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string());
        format!("e30.{payload}.sig")
    }

    #[test]
    fn store_json_round_trips_the_full_token() {
        let token = OAuthToken::new(
            "access".to_string(),
            "Bearer".to_string(),
            3600,
            Some("refresh".to_string()),
            vec!["sql".to_string()],
        );
        let back = token_from_store_json(&token_to_store_json(&token).unwrap()).unwrap();
        assert_eq!(back.access_token, token.access_token);
        assert_eq!(back.refresh_token, token.refresh_token);
        assert_eq!(back.expires_at, token.expires_at);
        assert_eq!(back.scopes, token.scopes);
        assert_eq!(back.stale_threshold_seconds, token.stale_threshold_seconds);
    }

    #[test]
    fn store_json_without_expiry_uses_the_jwt_exp_claim() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        let json = serde_json::json!({
            "access_token": jwt_expiring_at(exp),
            "refresh_token": "refresh",
        })
        .to_string();
        let token = token_from_store_json(&json).unwrap();
        assert_eq!(token.expires_at.timestamp(), exp);
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh"));
        assert!(!token.is_expired());
        assert_eq!(token.stale_threshold_seconds, MAX_STALE_THRESHOLD_SECONDS);

        // A short-lived token gets half its remaining lifetime.
        let exp = (Utc::now() + chrono::Duration::minutes(10)).timestamp();
        let json = serde_json::json!({ "access_token": jwt_expiring_at(exp) }).to_string();
        let token = token_from_store_json(&json).unwrap();
        assert!((295..=300).contains(&token.stale_threshold_seconds));
    }

    #[test]
    fn store_json_without_any_expiry_is_expired_so_it_refreshes() {
        let json = r#"{"access_token":"opaque","refresh_token":"refresh"}"#;
        let token = token_from_store_json(json).unwrap();
        assert!(token.is_expired());
        assert_eq!(token.stale_threshold_seconds, 0);
    }

    #[test]
    fn malformed_store_json_is_an_error() {
        assert!(token_from_store_json("not json").is_err());
        assert!(token_from_store_json(r#"{"refresh_token":"r"}"#).is_err());
    }

    #[test]
    fn disk_token_cache_is_debug_and_clone() {
        // Guards the `Debug` bound that `AuthorizationCodeProvider`'s derived
        // `Debug` and `AuthConfig`'s manual `Debug` rely on.
        let c = DiskTokenCache::new("pass".to_string());
        let _ = format!("{c:?}");
        let _ = c.clone();
    }

    /// The trait must stay object-safe (`Arc<dyn TokenPersistence>` is how it
    /// is threaded through `AuthConfig` and the provider).
    #[allow(dead_code)]
    fn assert_object_safe(_: Arc<dyn TokenPersistence>) {}
}
