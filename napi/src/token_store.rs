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

//! U2M token persistence backed by JS `load` / `save` callbacks.
//!
//! The kernel's [`TokenPersistence`] is keyed by `{host, client_id, scopes}`
//! and moves the token as kernel store JSON. A JS store (the Node driver's
//! `OAuthPersistence`) is host-keyed and holds its own token shape, so the
//! JS side does the mapping. Each callback runs on the JS thread and returns a
//! Promise that the kernel awaits on its own runtime, so the JS thread is never
//! blocked on a kernel call and a kernel-side wait cannot deadlock the JS side.

use std::sync::Arc;

use async_trait::async_trait;
use databricks_sql_kernel::auth::oauth::persistence::{
    token_from_store_json, token_to_store_json, TokenPersistence,
};
use databricks_sql_kernel::auth::oauth::OAuthToken;
use databricks_sql_kernel::{AuthConfig, Error as KernelError, Result as KernelResult};
use napi::bindgen_prelude::Promise;
use napi::threadsafe_function::ThreadsafeFunction;
use napi::Status;

use crate::error::napi_err_from_kernel;

/// The key a JS `tokenLoad` callback is called with.
#[napi(object)]
pub struct TokenStoreKey {
    pub host: String,
    pub client_id: String,
    pub scopes: Vec<String>,
}

/// The key a JS `tokenSave` callback is called with, plus the token as kernel
/// store JSON (`token`), which the JS side parses with `JSON.parse`.
#[napi(object)]
pub struct TokenStoreSave {
    pub host: String,
    pub client_id: String,
    pub scopes: Vec<String>,
    pub token: String,
}

/// Weak (unref'd) like the header provider, so an idle store does not keep the
/// Node event loop alive; an in-flight call keeps it alive by itself.
pub type TokenLoadFn =
    ThreadsafeFunction<TokenStoreKey, Promise<Option<String>>, TokenStoreKey, Status, false, true>;
pub type TokenSaveFn =
    ThreadsafeFunction<TokenStoreSave, Promise<()>, TokenStoreSave, Status, false, true>;

/// [`TokenPersistence`] over the JS `tokenLoad` / `tokenSave` callbacks.
pub struct TokenStore {
    load: TokenLoadFn,
    save: TokenSaveFn,
}

impl TokenStore {
    /// Pairs the callbacks passed to `openSession`. Both or neither: a store
    /// that could only load (or only save) would silently drop tokens.
    pub fn from_callbacks(
        load: Option<TokenLoadFn>,
        save: Option<TokenSaveFn>,
    ) -> napi::Result<Option<Self>> {
        match (load, save) {
            (Some(load), Some(save)) => Ok(Some(Self { load, save })),
            (None, None) => Ok(None),
            _ => Err(napi_err_from_kernel(
                KernelError::invalid_argument()
                    .message("tokenLoad and tokenSave must be supplied together"),
            )),
        }
    }
}

impl std::fmt::Debug for TokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenStore").finish_non_exhaustive()
    }
}

#[async_trait]
impl TokenPersistence for TokenStore {
    async fn load(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
    ) -> KernelResult<Option<OAuthToken>> {
        let pending = self
            .load
            .call_async_catch(load_request(host, client_id, scopes))
            .await
            .map_err(callback_error)?;
        let json = pending.await.map_err(callback_error)?;
        decode_loaded(json)
    }

    async fn save(
        &self,
        host: &str,
        client_id: &str,
        scopes: &[String],
        token: &OAuthToken,
    ) -> KernelResult<()> {
        let request = save_request(host, client_id, scopes, token)?;
        let pending = self
            .save
            .call_async_catch(request)
            .await
            .map_err(callback_error)?;
        pending.await.map_err(callback_error)
    }
}

/// Attaches `store` to a U2M config. The kernel rejects it for any other auth
/// mode, so the caller gets the kernel's message rather than a silent no-op.
pub fn attach_token_store<S>(auth: AuthConfig, store: S) -> napi::Result<AuthConfig>
where
    S: TokenPersistence + 'static,
{
    auth.with_u2m_token_store(Arc::new(store))
        .map_err(napi_err_from_kernel)
}

/// Reports whether this binding honours `openSession`'s `tokenLoad` /
/// `tokenSave`. An older binding ignores extra arguments without error, so the
/// JS driver calls this before relying on a store.
#[napi]
pub fn supports_u2m_token_store() -> bool {
    true
}

fn load_request(host: &str, client_id: &str, scopes: &[String]) -> TokenStoreKey {
    TokenStoreKey {
        host: host.to_owned(),
        client_id: client_id.to_owned(),
        scopes: scopes.to_vec(),
    }
}

fn save_request(
    host: &str,
    client_id: &str,
    scopes: &[String],
    token: &OAuthToken,
) -> KernelResult<TokenStoreSave> {
    Ok(TokenStoreSave {
        host: host.to_owned(),
        client_id: client_id.to_owned(),
        scopes: scopes.to_vec(),
        token: token_to_store_json(token)?,
    })
}

/// A `null` / `undefined` from the JS store is a cache miss. Malformed JSON is
/// an error, which the kernel also treats as a miss.
fn decode_loaded(json: Option<String>) -> KernelResult<Option<OAuthToken>> {
    json.as_deref().map(token_from_store_json).transpose()
}

/// Surfaces a JS rejection to the kernel, which logs and swallows store
/// errors. The rejection reason is dropped: it may quote the token or a
/// credentialed store URL.
fn callback_error(e: napi::Error) -> KernelError {
    KernelError::internal().message(format!("OAuth token store callback failed ({})", e.status))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use chrono::{TimeZone, Utc};

    /// A store that is never called; it only lets `attach_token_store` be
    /// exercised without a JS callback.
    #[derive(Debug)]
    struct NoopStore;

    #[async_trait]
    impl TokenPersistence for NoopStore {
        async fn load(
            &self,
            _host: &str,
            _client_id: &str,
            _scopes: &[String],
        ) -> KernelResult<Option<OAuthToken>> {
            Ok(None)
        }

        async fn save(
            &self,
            _host: &str,
            _client_id: &str,
            _scopes: &[String],
            _token: &OAuthToken,
        ) -> KernelResult<()> {
            Ok(())
        }
    }

    fn scopes() -> Vec<String> {
        vec!["sql".to_string(), "offline_access".to_string()]
    }

    fn token(access_token: &str) -> OAuthToken {
        OAuthToken {
            access_token: access_token.to_string(),
            token_type: "Bearer".to_string(),
            refresh_token: Some("refresh-1".to_string()),
            expires_at: Utc.with_ymd_and_hms(2100, 1, 1, 0, 0, 0).unwrap(),
            scopes: scopes(),
            stale_threshold_seconds: 60,
        }
    }

    /// An unsigned JWT whose payload carries only `exp`, enough for the
    /// kernel's signature-free expiry read.
    fn jwt_with_exp(exp: i64) -> String {
        let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let header = engine.encode(br#"{"alg":"none"}"#);
        let payload = engine.encode(format!(r#"{{"exp":{exp}}}"#));
        format!("{header}.{payload}.sig")
    }

    #[test]
    fn supports_u2m_token_store_reports_true() {
        assert!(supports_u2m_token_store());
    }

    #[test]
    fn save_request_carries_key_and_kernel_store_json() {
        let request = save_request("https://h", "cid", &scopes(), &token("a-1")).unwrap();
        assert_eq!(request.host, "https://h");
        assert_eq!(request.client_id, "cid");
        assert_eq!(request.scopes, scopes());
        let back = token_from_store_json(&request.token).unwrap();
        assert_eq!(back.access_token, "a-1");
        assert_eq!(back.refresh_token.as_deref(), Some("refresh-1"));
        assert_eq!(back.scopes, scopes());
    }

    #[test]
    fn load_request_carries_the_key_unchanged() {
        let request = load_request("https://h", "cid", &scopes());
        assert_eq!(request.host, "https://h");
        assert_eq!(request.client_id, "cid");
        assert_eq!(request.scopes, scopes());
    }

    #[test]
    fn decode_loaded_treats_absent_as_a_miss() {
        assert!(decode_loaded(None).unwrap().is_none());
    }

    #[test]
    fn decode_loaded_takes_expiry_from_the_jwt_when_the_store_omits_it() {
        let access = jwt_with_exp(4_102_444_800); // 2100-01-01T00:00:00Z
        let json = format!(r#"{{"access_token":"{access}","refresh_token":"r"}}"#);
        let decoded = decode_loaded(Some(json)).unwrap().unwrap();
        assert_eq!(decoded.access_token, access);
        assert_eq!(decoded.expires_at.timestamp(), 4_102_444_800);
        assert_eq!(decoded.token_type, "Bearer");
    }

    #[test]
    fn decode_loaded_rejects_malformed_json() {
        assert!(decode_loaded(Some("{not json".to_string())).is_err());
    }

    #[test]
    fn callback_error_does_not_carry_the_rejection_reason() {
        let err = callback_error(napi::Error::from_reason("refresh_token=secret-value"));
        assert!(!err.to_string().contains("secret-value"), "{err}");
    }

    #[test]
    fn attach_token_store_accepts_u2m_and_rejects_other_modes() {
        let u2m = AuthConfig::oauth_u2m(None, None, None, None, None, None, None);
        assert!(attach_token_store(u2m, NoopStore).is_ok());

        let pat = AuthConfig::pat(Some("tok".to_string()), None).unwrap();
        let err = attach_token_store(pat, NoopStore).unwrap_err();
        assert!(
            err.reason.contains("only supported for OAuth U2M"),
            "{}",
            err.reason
        );
    }
}
