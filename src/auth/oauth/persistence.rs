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
//! [`SessionBuilder::u2m_token_store`](crate::SessionBuilder::u2m_token_store)
//! ([`SessionConfig::u2m_token_store`](crate::config::SessionConfig)). This is the kernel-side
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

/// Reads a stored expiry: an RFC 3339 string, or seconds, milliseconds or
/// microseconds since the Unix epoch (fractions allowed). Anything else is
/// `None`, so the caller falls back to the JWT `exp` claim.
fn parse_stored_expiry(value: &serde_json::Value) -> Option<DateTime<Utc>> {
    if let Some(text) = value.as_str() {
        return DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|at| at.with_timezone(&Utc));
    }
    let epoch = value.as_f64()?;
    // Seconds until year 2286, then milliseconds, then microseconds.
    let seconds = match epoch.abs() {
        e if e < 1e10 => epoch,
        e if e < 1e13 => epoch / 1e3,
        e if e < 1e16 => epoch / 1e6,
        _ => return None,
    };
    DateTime::<Utc>::from_timestamp(seconds as i64, 0)
}

/// Reads stored scopes: a list of strings or one space-separated string.
fn parse_stored_scopes(value: Option<serde_json::Value>) -> Vec<String> {
    match value {
        Some(serde_json::Value::String(scopes)) => {
            scopes.split_whitespace().map(str::to_string).collect()
        }
        Some(serde_json::Value::Array(scopes)) => scopes
            .into_iter()
            .filter_map(|scope| scope.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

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
/// - `expires_at`: an RFC 3339 string, or seconds, milliseconds or
///   microseconds since the Unix epoch. When missing or unreadable it is taken
///   from the access token's JWT `exp` claim, as those connectors do; an
///   opaque token is then treated as expired, so the kernel refreshes it.
/// - `scopes`: a list or one space-separated string; ignored if unreadable.
/// - `stale_threshold_seconds`: when missing, half the token's full lifetime
///   (JWT `iat` to expiry), as [`OAuthToken::new`] computes at acquisition,
///   or the 20-minute cap when the lifetime is unknown. It is never derived
///   from the remaining lifetime: that would make a loaded token always look
///   fresh, so it would never be refreshed early. Clamped to that cap.
/// - `token_type` missing: `Bearer`.
pub fn token_from_store_json(json: &str) -> Result<OAuthToken> {
    #[derive(Deserialize)]
    struct StoredToken {
        access_token: String,
        token_type: Option<String>,
        refresh_token: Option<String>,
        expires_at: Option<serde_json::Value>,
        scopes: Option<serde_json::Value>,
        stale_threshold_seconds: Option<serde_json::Value>,
    }

    let stored: StoredToken = serde_json::from_str(json).map_err(|e| {
        // Only the error's category and position: serde's message can quote
        // the offending value, which may be a token.
        Error::invalid_argument().message(format!(
            "token store returned malformed token JSON ({:?} error at line {}, column {})",
            e.classify(),
            e.line(),
            e.column()
        ))
    })?;
    let (jwt_expiry, jwt_issued_at) = super::jwt::lifetime(&stored.access_token);
    let expires_at = stored
        .expires_at
        .as_ref()
        .and_then(parse_stored_expiry)
        .or_else(|| jwt_expiry.and_then(|exp| DateTime::<Utc>::from_timestamp(exp, 0)))
        .unwrap_or_else(Utc::now);
    let stale_threshold_seconds = stored
        .stale_threshold_seconds
        .as_ref()
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .or_else(|| {
            let issued_at = jwt_issued_at?;
            Some(expires_at.timestamp().saturating_sub(issued_at) / 2)
        })
        .unwrap_or(MAX_STALE_THRESHOLD_SECONDS)
        .clamp(0, MAX_STALE_THRESHOLD_SECONDS);
    Ok(OAuthToken {
        access_token: stored.access_token,
        token_type: stored.token_type.unwrap_or_else(|| "Bearer".to_string()),
        refresh_token: stored.refresh_token,
        expires_at,
        scopes: parse_stored_scopes(stored.scopes),
        stale_threshold_seconds,
    })
}

/// A caller's [`TokenPersistence`] as held in
/// [`SessionConfig`](crate::config::SessionConfig). Its `Debug` does not call
/// the store's own, which is caller code that may print the tokens it holds.
#[derive(Clone)]
pub struct U2mTokenStore(std::sync::Arc<dyn TokenPersistence>);

impl U2mTokenStore {
    pub fn new(store: std::sync::Arc<dyn TokenPersistence>) -> Self {
        Self(store)
    }

    pub fn into_inner(self) -> std::sync::Arc<dyn TokenPersistence> {
        self.0
    }
}

impl std::fmt::Debug for U2mTokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("U2mTokenStore(..)")
    }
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
///
/// Each call is bounded by a timeout (30 seconds), after which it counts as
/// that failure. Calls run on a kernel-owned thread while the thread
/// that issued the query waits, so an implementation must not need that thread
/// (for example the Python GIL or the Node.js event loop held by the caller).
///
/// Sessions sharing a store reuse a fresh token one of them saved. Two whose
/// tokens go stale together may still both refresh with the same refresh
/// token; if the identity provider rejects reused refresh tokens, the second
/// fails with an authentication error. Lock in the store to rule that out.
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
#[derive(Clone)]
pub struct DiskTokenCache {
    passphrase: String,
}

impl std::fmt::Debug for DiskTokenCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskTokenCache")
            .field("passphrase", &"<redacted>")
            .finish()
    }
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
        // `TokenCache::load` is synchronous, local and fast (one small
        // encrypted file), so it runs directly on the thread the kernel gives
        // every store call.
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

    fn jwt(claims: serde_json::Value) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        format!("e30.{}.sig", URL_SAFE_NO_PAD.encode(claims.to_string()))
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
    fn u2m_token_store_debug_does_not_call_the_store() {
        #[derive(Debug)]
        struct Leaky {
            #[allow(dead_code)]
            refresh_token: &'static str,
        }
        #[async_trait::async_trait]
        impl TokenPersistence for Leaky {
            async fn load(&self, _: &str, _: &str, _: &[String]) -> Result<Option<OAuthToken>> {
                Ok(None)
            }
            async fn save(&self, _: &str, _: &str, _: &[String], _: &OAuthToken) -> Result<()> {
                Ok(())
            }
        }
        let store = U2mTokenStore::new(std::sync::Arc::new(Leaky {
            refresh_token: "distinctive-refresh-value",
        }));
        let debug = format!("{:?}", Some(store));
        assert!(!debug.contains("distinctive-refresh-value"), "{debug}");
    }

    #[test]
    fn float_stale_threshold_is_read() {
        let json = serde_json::json!({
            "access_token": "access",
            "refresh_token": "refresh",
            "expires_at": (Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
            "stale_threshold_seconds": 300.0,
        })
        .to_string();
        assert_eq!(
            token_from_store_json(&json)
                .unwrap()
                .stale_threshold_seconds,
            300
        );
    }

    #[test]
    fn extreme_jwt_issued_at_does_not_overflow() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        let json = serde_json::json!({
            "access_token": jwt(serde_json::json!({ "exp": exp, "iat": -1e300 })),
            "refresh_token": "refresh",
        })
        .to_string();
        let token = token_from_store_json(&json).unwrap();
        assert_eq!(token.stale_threshold_seconds, MAX_STALE_THRESHOLD_SECONDS);
    }

    #[test]
    fn store_json_without_expiry_uses_the_jwt_claims() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        let json = serde_json::json!({
            "access_token": jwt(serde_json::json!({ "exp": exp })),
            "refresh_token": "refresh",
        })
        .to_string();
        let token = token_from_store_json(&json).unwrap();
        assert_eq!(token.expires_at.timestamp(), exp);
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.refresh_token.as_deref(), Some("refresh"));
        assert!(!token.is_expired());
        // Lifetime unknown without `iat`: the cap.
        assert_eq!(token.stale_threshold_seconds, MAX_STALE_THRESHOLD_SECONDS);

        // A 10-minute token gets half its full lifetime.
        let iat = exp - 600;
        let json = serde_json::json!({ "access_token": jwt(serde_json::json!({ "exp": exp, "iat": iat })) })
            .to_string();
        assert_eq!(
            token_from_store_json(&json)
                .unwrap()
                .stale_threshold_seconds,
            300
        );
    }

    /// A token from a store that keeps no threshold must go stale on
    /// schedule, not look fresh again every time it is reloaded.
    #[test]
    fn reloaded_lossy_token_still_goes_stale() {
        let exp = (Utc::now() + chrono::Duration::minutes(10)).timestamp();
        let iat = exp - 3600;
        let json = serde_json::json!({ "access_token": jwt(serde_json::json!({ "exp": exp, "iat": iat })) })
            .to_string();
        let token = token_from_store_json(&json).unwrap();
        assert!(token.is_stale());
        assert!(!token.is_expired());
    }

    #[test]
    fn store_json_without_any_expiry_is_expired_so_it_refreshes() {
        let json = r#"{"access_token":"opaque","refresh_token":"refresh"}"#;
        assert!(token_from_store_json(json).unwrap().is_expired());
    }

    #[test]
    fn store_json_accepts_epoch_expiry() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        for expires_at in [exp, exp * 1000] {
            let json =
                serde_json::json!({ "access_token": "a", "expires_at": expires_at }).to_string();
            assert_eq!(
                token_from_store_json(&json).unwrap().expires_at.timestamp(),
                exp
            );
        }
    }

    #[test]
    fn store_json_reads_other_expiry_and_scope_shapes() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        let iso = DateTime::<Utc>::from_timestamp(exp, 0)
            .unwrap()
            .to_rfc3339();
        for expires_at in [
            serde_json::json!(exp as f64 + 0.5),
            serde_json::json!(exp * 1_000_000),
            serde_json::json!(iso),
        ] {
            let json =
                serde_json::json!({ "access_token": "a", "expires_at": expires_at }).to_string();
            assert_eq!(
                token_from_store_json(&json).unwrap().expires_at.timestamp(),
                exp
            );
        }
        let json =
            serde_json::json!({ "access_token": "a", "scopes": "sql offline_access" }).to_string();
        assert_eq!(
            token_from_store_json(&json).unwrap().scopes,
            ["sql", "offline_access"]
        );
    }

    /// An unreadable optional field never rejects the token: the expiry falls
    /// back to the JWT `exp` claim.
    #[test]
    fn unreadable_expiry_falls_back_to_the_jwt() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        for expires_at in [
            serde_json::json!("tomorrow"),
            serde_json::json!(1e20),
            serde_json::json!({}),
        ] {
            let json = serde_json::json!({
                "access_token": jwt(serde_json::json!({ "exp": exp })),
                "expires_at": expires_at,
                "scopes": 7,
            })
            .to_string();
            let token = token_from_store_json(&json).unwrap();
            assert_eq!(token.expires_at.timestamp(), exp);
            assert!(token.scopes.is_empty());
        }
    }

    #[test]
    fn stored_stale_threshold_is_clamped() {
        for (stored, expected) in [(-5, 0), (i64::MAX, MAX_STALE_THRESHOLD_SECONDS), (60, 60)] {
            let json =
                serde_json::json!({ "access_token": "a", "stale_threshold_seconds": stored })
                    .to_string();
            assert_eq!(
                token_from_store_json(&json)
                    .unwrap()
                    .stale_threshold_seconds,
                expected
            );
        }
    }

    #[test]
    fn malformed_store_json_is_an_error() {
        assert!(token_from_store_json("not json").is_err());
        assert!(token_from_store_json(r#"{"refresh_token":"r"}"#).is_err());
    }

    #[test]
    fn disk_token_cache_debug_redacts_the_passphrase() {
        let debug = format!("{:?}", DiskTokenCache::new("secret-passphrase".to_string()));
        assert!(!debug.contains("secret-passphrase"), "{debug}");
    }

    /// The trait must stay object-safe (`Arc<dyn TokenPersistence>` is how it
    /// is threaded through `AuthConfig` and the provider).
    #[allow(dead_code)]
    fn assert_object_safe(_: Arc<dyn TokenPersistence>) {}
}
