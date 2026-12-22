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

//! `kernel_session_config_set_u2m_token_store` through the C ABI, against a
//! mocked OIDC token endpoint and SEA server.
//!
//! Every session here starts from a stored token that carries a refresh token,
//! so no browser opens. The miss and load-error paths would start the browser
//! flow, so they are covered at the bridge in `src/c_abi/session.rs` instead.

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr::null;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use databricks_sql_kernel::c_abi::session::{
    kernel_session_close, kernel_session_config_free, kernel_session_config_new,
    kernel_session_config_set_auth_pat, kernel_session_config_set_auth_u2m,
    kernel_session_config_set_http_path, kernel_session_config_set_u2m_token_store,
    kernel_session_open, kernel_session_t, kernel_token_store_set_error,
    kernel_token_store_set_token, KernelSessionConfig, KernelTokenStoreResult,
};
use databricks_sql_kernel::c_abi::KernelStatusCode;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SESSIONS: &str = "/api/2.0/sql/warehouses/test_wh/sessions";
const DEFAULT_CLIENT_ID: &str = "databricks-sql-connector";
const EXPIRED_STORED_TOKEN: &str = r#"{"access_token":"old-access","token_type":"Bearer","refresh_token":"old-refresh","expires_at":"2001-01-01T00:00:00Z","scopes":["sql","offline_access"],"stale_threshold_seconds":0}"#;

/// A `{host, client_id, scopes}` key as the kernel passed it to a callback.
type StoreKey = (String, String, Vec<String>);

/// Shared state behind the callbacks: what the store was asked for, and the
/// token JSON it was given.
#[derive(Default)]
struct StoreProbe {
    /// Token JSON a load returns. `None` leaves the load a miss.
    seed: Mutex<Option<String>>,
    save_fails: AtomicBool,
    load_keys: Mutex<Vec<StoreKey>>,
    save_keys: Mutex<Vec<StoreKey>>,
    saved_json: Mutex<Vec<String>>,
    releases: AtomicUsize,
}

impl StoreProbe {
    fn seeded(json: &str) -> Arc<Self> {
        Arc::new(Self {
            seed: Mutex::new(Some(json.to_string())),
            ..Default::default()
        })
    }
}

unsafe fn read_key(
    host: *const c_char,
    client_id: *const c_char,
    scopes: *const *const c_char,
    scopes_len: usize,
) -> StoreKey {
    let text = |p: *const c_char| CStr::from_ptr(p).to_string_lossy().into_owned();
    // The kernel passes NULL when there are no scopes.
    let scopes = if scopes.is_null() {
        Vec::new()
    } else {
        std::slice::from_raw_parts(scopes, scopes_len)
            .iter()
            .map(|&s| text(s))
            .collect()
    };
    (text(host), text(client_id), scopes)
}

unsafe extern "C" fn load(
    user_data: *mut c_void,
    host: *const c_char,
    client_id: *const c_char,
    scopes: *const *const c_char,
    scopes_len: usize,
    result: *mut KernelTokenStoreResult,
) -> i32 {
    let probe = &*(user_data as *const StoreProbe);
    probe
        .load_keys
        .lock()
        .unwrap()
        .push(read_key(host, client_id, scopes, scopes_len));
    let seed = probe.seed.lock().unwrap().clone();
    if let Some(json) = seed {
        let json = CString::new(json).unwrap();
        kernel_token_store_set_token(result, json.as_ptr());
    }
    0
}

unsafe extern "C" fn save(
    user_data: *mut c_void,
    host: *const c_char,
    client_id: *const c_char,
    scopes: *const *const c_char,
    scopes_len: usize,
    token_json: *const c_char,
    result: *mut KernelTokenStoreResult,
) -> i32 {
    let probe = &*(user_data as *const StoreProbe);
    probe
        .save_keys
        .lock()
        .unwrap()
        .push(read_key(host, client_id, scopes, scopes_len));
    probe
        .saved_json
        .lock()
        .unwrap()
        .push(CStr::from_ptr(token_json).to_string_lossy().into_owned());
    if probe.save_fails.load(Ordering::SeqCst) {
        let message = CString::new("store is read-only").unwrap();
        kernel_token_store_set_error(result, message.as_ptr());
        return 1;
    }
    0
}

/// Drops the reference the config held. The probe stays alive in the test.
unsafe extern "C" fn release(user_data: *mut c_void) {
    let probe = Arc::from_raw(user_data as *const StoreProbe);
    probe.releases.fetch_add(1, Ordering::SeqCst);
}

/// Hands the probe to the config as `user_data`; the release callback balances
/// the reference taken here.
fn register(config: *mut KernelSessionConfig, probe: &Arc<StoreProbe>) -> KernelStatusCode {
    let user_data = Arc::into_raw(Arc::clone(probe)) as *mut c_void;
    unsafe {
        kernel_session_config_set_u2m_token_store(
            config,
            user_data,
            Some(load),
            Some(save),
            Some(release),
        )
    }
}

unsafe fn new_config(host: &str) -> *mut KernelSessionConfig {
    let mut config = std::ptr::null_mut();
    assert_eq!(
        kernel_session_config_new(&mut config),
        KernelStatusCode::Success
    );
    let host = CString::new(host).unwrap();
    let http_path = CString::new("/sql/1.0/warehouses/test_wh").unwrap();
    assert_eq!(
        kernel_session_config_set_http_path(config, host.as_ptr(), http_path.as_ptr()),
        KernelStatusCode::Success
    );
    config
}

unsafe fn open_u2m(config: *mut KernelSessionConfig) -> (KernelStatusCode, *mut kernel_session_t) {
    assert_eq!(
        kernel_session_config_set_auth_u2m(config, null(), 0, null()),
        KernelStatusCode::Success
    );
    let mut session = std::ptr::null_mut();
    let status = kernel_session_open(config, &mut session);
    (status, session)
}

/// Mocks the OIDC discovery document, one refresh grant for `old-refresh`
/// (answered with `new-access` / `new-refresh`), and the SEA session create.
fn mount_u2m_server(rt: &tokio::runtime::Runtime, server: &MockServer) {
    rt.block_on(async {
        Mock::given(method("GET"))
            .and(path("/oidc/.well-known/oauth-authorization-server"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "authorization_endpoint": format!("{}/oidc/v1/authorize", server.uri()),
                "token_endpoint": format!("{}/oidc/v1/token", server.uri()),
            })))
            .mount(server)
            .await;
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
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path(SESSIONS))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"session_id":"sess-u2m","warehouse_id":"test_wh"}"#),
            )
            .mount(server)
            .await;
    });
}

fn refresh_requests(rt: &tokio::runtime::Runtime, server: &MockServer) -> usize {
    rt.block_on(async {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| {
                r.url.path() == "/oidc/v1/token"
                    && String::from_utf8_lossy(&r.body).contains("grant_type=refresh_token")
            })
            .count()
    })
}

/// A stored token with a refresh token is refreshed through the token endpoint,
/// and the refreshed token is saved back through the store.
#[test]
fn load_hit_refreshes_and_saves_the_new_token() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(MockServer::start());
    mount_u2m_server(&rt, &server);
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);

    unsafe {
        let config = new_config(&server.uri());
        assert_eq!(register(config, &probe), KernelStatusCode::Success);
        let (status, session) = open_u2m(config);
        assert_eq!(status, KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }

    assert_eq!(refresh_requests(&rt, &server), 1, "one refresh grant");
    let loads = probe.load_keys.lock().unwrap().clone();
    let expected_key = (
        server.uri(),
        DEFAULT_CLIENT_ID.to_string(),
        vec!["sql".to_string(), "offline_access".to_string()],
    );
    assert!(
        !loads.is_empty(),
        "the store is consulted before refreshing"
    );
    assert!(loads.iter().all(|k| *k == expected_key), "{loads:?}");

    let saved = probe.saved_json.lock().unwrap().clone();
    assert_eq!(saved.len(), 1, "one save after the refresh");
    let saved: serde_json::Value = serde_json::from_str(&saved[0]).unwrap();
    assert_eq!(saved["access_token"], "new-access");
    assert_eq!(saved["refresh_token"], "new-refresh");
    assert_eq!(
        probe.save_keys.lock().unwrap().as_slice(),
        std::slice::from_ref(&expected_key)
    );
}

/// A failing save is logged and ignored: the refreshed token still
/// authenticates the session.
#[test]
fn save_error_does_not_fail_the_open() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(MockServer::start());
    mount_u2m_server(&rt, &server);
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    probe.save_fails.store(true, Ordering::SeqCst);

    unsafe {
        let config = new_config(&server.uri());
        assert_eq!(register(config, &probe), KernelStatusCode::Success);
        let (status, session) = open_u2m(config);
        assert_eq!(status, KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }

    assert_eq!(refresh_requests(&rt, &server), 1);
    assert_eq!(
        probe.saved_json.lock().unwrap().len(),
        1,
        "save was attempted"
    );
}

/// `release` runs once when the session is closed and dropped.
#[test]
fn release_runs_once_after_the_session_closes() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(MockServer::start());
    mount_u2m_server(&rt, &server);
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);

    unsafe {
        let config = new_config(&server.uri());
        assert_eq!(register(config, &probe), KernelStatusCode::Success);
        let (status, session) = open_u2m(config);
        assert_eq!(status, KernelStatusCode::Success);
        assert_eq!(
            probe.releases.load(Ordering::SeqCst),
            0,
            "not released while open"
        );
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }
    assert_eq!(probe.releases.load(Ordering::SeqCst), 1);
}

/// Opening with a non-U2M mode fails before any network call, and the config
/// is consumed, so `release` runs once.
#[test]
fn non_u2m_open_is_rejected_and_releases_the_store() {
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    unsafe {
        let config = new_config("https://workspace.invalid");
        let token = CString::new("dapi-test").unwrap();
        assert_eq!(
            kernel_session_config_set_auth_pat(config, token.as_ptr()),
            KernelStatusCode::Success
        );
        assert_eq!(register(config, &probe), KernelStatusCode::Success);
        let mut session = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::InvalidArgument
        );
    }
    assert_eq!(probe.releases.load(Ordering::SeqCst), 1);
}

/// A rejected setter never registers the store, so `release` never runs for
/// it and the caller keeps `user_data`.
#[test]
fn rejected_setter_does_not_release() {
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    unsafe {
        let config = new_config("https://workspace.invalid");
        let user_data = Arc::into_raw(Arc::clone(&probe)) as *mut c_void;
        assert_eq!(
            kernel_session_config_set_u2m_token_store(
                config,
                user_data,
                None,
                Some(save),
                Some(release),
            ),
            KernelStatusCode::InvalidArgument
        );
        assert_eq!(probe.releases.load(Ordering::SeqCst), 0);
        // The caller still owns `user_data`, so it reclaims the reference.
        drop(Arc::from_raw(user_data as *const StoreProbe));
        kernel_session_config_free(config);
    }
    assert_eq!(probe.releases.load(Ordering::SeqCst), 0);
}

/// Freeing a config that was never opened releases the store.
#[test]
fn freeing_an_unopened_config_releases_the_store_once() {
    let probe = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    unsafe {
        let config = new_config("https://workspace.invalid");
        assert_eq!(register(config, &probe), KernelStatusCode::Success);
        kernel_session_config_free(config);
    }
    assert_eq!(probe.releases.load(Ordering::SeqCst), 1);
}

/// Setting a second store replaces the first, which is released right then.
#[test]
fn replacing_the_store_releases_the_previous_one() {
    let first = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    let second = StoreProbe::seeded(EXPIRED_STORED_TOKEN);
    unsafe {
        let config = new_config("https://workspace.invalid");
        assert_eq!(register(config, &first), KernelStatusCode::Success);
        assert_eq!(register(config, &second), KernelStatusCode::Success);
        assert_eq!(first.releases.load(Ordering::SeqCst), 1);
        assert_eq!(second.releases.load(Ordering::SeqCst), 0);
        kernel_session_config_free(config);
    }
    assert_eq!(second.releases.load(Ordering::SeqCst), 1);
    assert_eq!(first.releases.load(Ordering::SeqCst), 1);
}
