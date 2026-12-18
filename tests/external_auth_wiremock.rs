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

//! `AuthConfig::External` end to end against a mocked SEA server, through the
//! Rust API and the C ABI: the provider runs once per authenticated request
//! (retries included), its headers reach every request, errors fail only the
//! affected operation, and the kernel federation exchange never runs.

use std::ffi::{c_void, CString};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use databricks_sql_kernel::config::TokenProvider;
use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, Error, ErrorCode, ExecutedStatementHandle, HttpConfig, Session,
};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const WAREHOUSE: &str = "test_wh";
const SESSIONS: &str = "/api/2.0/sql/warehouses/test_wh/sessions";
const STATEMENTS: &str = "/api/2.0/sql/statements";

/// A fake, unsigned JWT from a foreign issuer: the kernel federation exchange
/// would try to swap it if it wrapped `External`.
fn foreign_jwt(jti: usize) -> String {
    let payload = URL_SAFE_NO_PAD.encode(
        json!({"iss": "https://idp.example.com", "sub": "probe", "jti": jti, "exp": 4_102_444_800i64})
            .to_string(),
    );
    format!("e30.{payload}.sig")
}

/// Provider that returns a fresh token on every call (`Bearer tok-<n>` or a
/// foreign JWT), an extra header and `User-Agent` / `Accept-Encoding` override
/// attempts, and can be switched to fail.
#[derive(Default)]
struct CountingProvider {
    calls: AtomicUsize,
    fail: AtomicBool,
    jwt: bool,
    no_authorization: bool,
}

#[async_trait::async_trait]
impl TokenProvider for CountingProvider {
    async fn token(&self) -> databricks_sql_kernel::Result<String> {
        unreachable!("headers() is overridden")
    }

    async fn headers(&self) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail.load(Ordering::SeqCst) {
            return Err(Error::io().message("probe provider is down"));
        }
        let mut headers = vec![
            ("X-Ddf-Probe".to_string(), format!("p{n}")),
            ("User-Agent".to_string(), "provider-override".to_string()),
            ("Accept-Encoding".to_string(), "br".to_string()),
        ];
        if !self.no_authorization {
            let token = if self.jwt {
                foreign_jwt(n)
            } else {
                format!("tok-{n}")
            };
            headers.insert(0, ("Authorization".to_string(), format!("Bearer {token}")));
        }
        Ok(headers)
    }
}

/// Shares one provider between the session and the test.
struct Shared(Arc<CountingProvider>);

#[async_trait::async_trait]
impl TokenProvider for Shared {
    async fn token(&self) -> databricks_sql_kernel::Result<String> {
        self.0.token().await
    }
    async fn headers(&self) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
        self.0.headers().await
    }
}

/// Implements only `token()`, so the default `headers()` applies.
struct TokenOnly;

#[async_trait::async_trait]
impl TokenProvider for TokenOnly {
    async fn token(&self) -> databricks_sql_kernel::Result<String> {
        Ok("tok-default".to_string())
    }
}

fn select_one_body(statement_id: &str) -> String {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let mut ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    json!({
        "statement_id": statement_id,
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "format": "ARROW_STREAM",
            "schema": {"column_count": 1, "columns": [
                {"name": "n", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0}
            ]},
            "total_chunk_count": 1, "total_row_count": 1,
            "total_byte_count": ipc.len(), "truncated": false,
        },
        "result": {"chunk_index": 0, "row_offset": 0, "row_count": 1,
                   "byte_count": ipc.len(), "attachment": STANDARD.encode(&ipc)},
    })
    .to_string()
}

async fn mock_warehouse() -> MockServer {
    // Session Drop can send a detached DELETE after this fixture is released.
    // A pooled listener could then record it in another test's header checks.
    let server = MockServer::builder().start().await;
    Mock::given(method("POST"))
        .and(path(SESSIONS))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(r#"{"session_id":"sess-ext","warehouse_id":"test_wh"}"#),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(STATEMENTS))
        .respond_with(ResponseTemplate::new(200).set_body_string(select_one_body("stmt-ext")))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    server
}

async fn open(server: &MockServer, auth: AuthConfig) -> databricks_sql_kernel::Result<Session> {
    open_with_headers(server, auth, Vec::new()).await
}

async fn open_with_headers(
    server: &MockServer,
    auth: AuthConfig,
    custom_headers: Vec<(String, String)>,
) -> databricks_sql_kernel::Result<Session> {
    let mut http = HttpConfig::default();
    http.retry_max_retries = 0;
    http.custom_headers = custom_headers;
    Session::builder()
        .connection(
            ConnectionConfig::from_http_path(
                server.uri(),
                &format!("/sql/1.0/warehouses/{WAREHOUSE}"),
            )
            .unwrap(),
        )
        .auth(auth)
        .http(http)
        .open()
        .await
}

async fn select_one(session: &Session) -> databricks_sql_kernel::Result<()> {
    let mut stmt = session.statement();
    stmt.spec().sql("SELECT 1 AS n");
    let mut exec = stmt.execute().await?;
    while exec.result_stream_mut().next_batch().await?.is_some() {}
    exec.close().await
}

/// Requests to the SQL API (session, statement, close), in arrival order.
async fn sql_requests(server: &MockServer) -> Vec<Request> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.url.path().starts_with("/api/2.0/sql/"))
        .collect()
}

fn header<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    request.headers.get(name).and_then(|v| v.to_str().ok())
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_headers_reach_every_request_and_refresh_per_request() {
    let server = mock_warehouse().await;
    let provider = Arc::new(CountingProvider {
        jwt: true,
        ..Default::default()
    });
    let session = open(
        &server,
        AuthConfig::External(Box::new(Shared(provider.clone()))),
    )
    .await
    .expect("open");
    select_one(&session).await.expect("first query");
    select_one(&session).await.expect("second query");
    session.close().await.expect("close");

    let requests = sql_requests(&server).await;
    assert!(
        requests.len() >= 5,
        "session, 2 statements, closes: {}",
        requests.len()
    );
    let mut seen = std::collections::HashSet::new();
    for r in &requests {
        let auth = header(r, "authorization").expect("Authorization on every request");
        assert!(
            auth.starts_with("Bearer e30."),
            "provider token on the wire: {auth}"
        );
        assert!(
            seen.insert(auth.to_string()),
            "a fresh provider call per request"
        );
        assert!(
            header(r, "x-ddf-probe").is_some(),
            "extra header on every request"
        );
        assert_ne!(header(r, "user-agent"), Some("provider-override"));
        assert_eq!(header(r, "accept-encoding"), Some("identity"));
    }
    assert!(provider.calls.load(Ordering::SeqCst) >= requests.len());
    let exchanges = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.url.path() == "/oidc/v1/token")
        .count();
    assert_eq!(
        exchanges, 0,
        "the kernel federation exchange does not wrap External"
    );
}

/// A session's detached cleanup must not be recorded by the next fixture.
#[tokio::test]
async fn warehouse_fixtures_isolate_late_session_cleanup() {
    let previous = mock_warehouse().await;
    let session = open(&previous, AuthConfig::External(Box::new(TokenOnly)))
        .await
        .expect("open");
    drop(previous);
    let server = mock_warehouse().await;
    // Reproduce cleanup arriving after the old fixture has been released.
    let _ = session.close().await;
    assert!(
        sql_requests(&server).await.is_empty(),
        "late cleanup from another session reached this fixture"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn token_only_provider_sends_bearer_on_a_current_thread_runtime() {
    let server = mock_warehouse().await;
    let session = open(&server, AuthConfig::External(Box::new(TokenOnly)))
        .await
        .expect("open");
    select_one(&session).await.expect("query");
    for r in sql_requests(&server).await {
        assert_eq!(header(&r, "authorization"), Some("Bearer tok-default"));
    }
}

/// Gets its token from a task on the session's own runtime.
struct ViaRuntimeTask(tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<String>>);

#[async_trait::async_trait]
impl TokenProvider for ViaRuntimeTask {
    async fn token(&self) -> databricks_sql_kernel::Result<String> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let gone = || Error::io().message("token task gone");
        self.0.send(reply).await.map_err(|_| gone())?;
        answer.await.map_err(|_| gone())
    }
}

/// A provider awaiting a task scheduled on the session's current-thread
/// runtime: open, a query and close must all finish. Runs on its own thread
/// so a deadlock fails the test after 30 s instead of hanging it.
#[test]
fn provider_awaiting_the_session_runtime_completes_on_a_current_thread_runtime() {
    let (done, outcome) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = rt.block_on(async {
            let server = mock_warehouse().await;
            let (requests, mut inbox) =
                tokio::sync::mpsc::channel::<tokio::sync::oneshot::Sender<String>>(1);
            tokio::spawn(async move {
                while let Some(reply) = inbox.recv().await {
                    let _ = reply.send("tok-task".to_string());
                }
            });
            let session = open(
                &server,
                AuthConfig::External(Box::new(ViaRuntimeTask(requests))),
            )
            .await?;
            select_one(&session).await?;
            session.close().await?;
            let requests = sql_requests(&server).await;
            Ok::<_, Error>(
                requests
                    .iter()
                    .map(|r| header(r, "authorization").map(str::to_string))
                    .collect::<Vec<_>>(),
            )
        });
        let _ = done.send(result);
    });
    let seen = outcome
        .recv_timeout(Duration::from_secs(30))
        .expect("provider deadlocked the session's current-thread runtime")
        .expect("open, query and close");
    assert!(!seen.is_empty());
    for auth in seen {
        assert_eq!(auth.as_deref(), Some("Bearer tok-task"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_without_authorization_sends_only_its_headers() {
    let server = mock_warehouse().await;
    let provider = CountingProvider {
        no_authorization: true,
        ..Default::default()
    };
    let session = open(&server, AuthConfig::External(Box::new(provider)))
        .await
        .expect("open");
    select_one(&session).await.expect("query");
    for r in sql_requests(&server).await {
        assert_eq!(header(&r, "authorization"), None);
        assert!(header(&r, "x-ddf-probe").is_some());
    }
}

/// A provider header replaces a configured header of the same name (any case),
/// as on Thrift, so a stale static value never rides next to the fresh one.
#[tokio::test(flavor = "multi_thread")]
async fn provider_headers_replace_same_named_configured_headers() {
    for no_authorization in [false, true] {
        let server = mock_warehouse().await;
        let provider = CountingProvider {
            no_authorization,
            ..Default::default()
        };
        let custom = vec![
            ("x-ddf-probe".to_string(), "stale".to_string()),
            ("X-Static".to_string(), "keep".to_string()),
        ];
        let session = open_with_headers(&server, AuthConfig::External(Box::new(provider)), custom)
            .await
            .expect("open");
        select_one(&session).await.expect("query");
        session.close().await.expect("close");
        let requests = sql_requests(&server).await;
        assert!(!requests.is_empty());
        for r in &requests {
            let probe: Vec<_> = r.headers.get_all("x-ddf-probe").iter().collect();
            assert_eq!(
                probe.len(),
                1,
                "one value (no_authorization={no_authorization})"
            );
            assert!(
                probe[0].to_str().unwrap().starts_with('p'),
                "the provider value wins: {:?}",
                probe[0]
            );
            assert_eq!(header(r, "x-static"), Some("keep"));
            assert_eq!(header(r, "authorization").is_some(), !no_authorization);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_error_at_open_fails_fast_without_a_request() {
    let server = mock_warehouse().await;
    let provider = Arc::new(CountingProvider::default());
    provider.fail.store(true, Ordering::SeqCst);
    let err = open(
        &server,
        AuthConfig::External(Box::new(Shared(provider.clone()))),
    )
    .await
    .expect_err("open must fail");
    assert_eq!(err.code, ErrorCode::Unauthenticated);
    assert!(
        err.message.contains("probe provider is down"),
        "{}",
        err.message
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1, "no retry");
    assert!(sql_requests(&server).await.is_empty(), "nothing sent");
}

/// The open-time check reuses its headers for CreateSession, so the provider
/// runs exactly once per authenticated request, as on the Thrift baseline.
#[tokio::test(flavor = "multi_thread")]
async fn provider_calls_equal_authenticated_requests() {
    let server = mock_warehouse().await;
    let provider = Arc::new(CountingProvider::default());
    let session = open(
        &server,
        AuthConfig::External(Box::new(Shared(provider.clone()))),
    )
    .await
    .expect("open");
    assert_eq!(sql_requests(&server).await.len(), 1, "CreateSession only");
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "no extra preflight call"
    );
    session.close().await.expect("close");
    assert_eq!(sql_requests(&server).await.len(), 2, "plus CloseSession");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_error_mid_session_fails_only_that_operation() {
    let server = mock_warehouse().await;
    let provider = Arc::new(CountingProvider::default());
    let session = open(
        &server,
        AuthConfig::External(Box::new(Shared(provider.clone()))),
    )
    .await
    .expect("open");
    let before = sql_requests(&server).await.len();

    provider.fail.store(true, Ordering::SeqCst);
    let calls = provider.calls.load(Ordering::SeqCst);
    let err = select_one(&session).await.expect_err("query must fail");
    assert_eq!(err.code, ErrorCode::Unauthenticated);
    assert!(
        err.message.contains("probe provider is down"),
        "{}",
        err.message
    );
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        calls + 1,
        "fail fast"
    );
    assert_eq!(sql_requests(&server).await.len(), before, "nothing sent");

    provider.fail.store(false, Ordering::SeqCst);
    select_one(&session).await.expect("the session still works");
}

/// Answers 503 to the first `CreateSession`, then succeeds.
struct FlakySessionCreate(AtomicUsize);

impl Respond for FlakySessionCreate {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            ResponseTemplate::new(503)
        } else {
            ResponseTemplate::new(200)
                .set_body_string(r#"{"session_id":"sess-ext","warehouse_id":"test_wh"}"#)
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_retry_attempt_calls_the_provider_again() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(SESSIONS))
        .respond_with(FlakySessionCreate(AtomicUsize::new(0)))
        .mount(&server)
        .await;
    let mut http = HttpConfig::default();
    http.retry_max_retries = 2;
    http.retry_min_wait = Duration::from_millis(10);
    http.retry_max_wait = Duration::from_millis(10);
    Session::builder()
        .connection(
            ConnectionConfig::from_http_path(server.uri(), "/sql/1.0/warehouses/test_wh").unwrap(),
        )
        .auth(AuthConfig::External(Box::new(CountingProvider::default())))
        .http(http)
        .open()
        .await
        .expect("open after one retry");
    let creates: Vec<_> = sql_requests(&server)
        .await
        .into_iter()
        .filter(|r| r.url.path() == SESSIONS)
        .collect();
    assert_eq!(creates.len(), 2);
    assert_ne!(
        header(&creates[0], "authorization"),
        header(&creates[1], "authorization"),
        "the retry carries a fresh provider value"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_statements_share_one_provider() {
    let server = mock_warehouse().await;
    let provider = Arc::new(CountingProvider::default());
    let session = Arc::new(
        open(
            &server,
            AuthConfig::External(Box::new(Shared(provider.clone()))),
        )
        .await
        .expect("open"),
    );
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let session = session.clone();
            tokio::spawn(async move { select_one(&session).await })
        })
        .collect();
    let done = tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(tasks))
        .await
        .expect("no deadlock");
    for result in done {
        result.expect("task").expect("parallel query");
    }
    let statements = sql_requests(&server)
        .await
        .into_iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == STATEMENTS)
        .count();
    assert_eq!(statements, 4);
    assert!(provider.calls.load(Ordering::SeqCst) >= statements);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_carries_the_provider_credential() {
    let server = mock_warehouse().await;
    Mock::given(method("POST"))
        .and(path(STATEMENTS))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            json!({"statement_id": "stmt-run", "status": {"state": "PENDING"}}).to_string(),
        ))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/stmt-run/cancel"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    let session = open(
        &server,
        AuthConfig::External(Box::new(CountingProvider::default())),
    )
    .await
    .expect("open");
    let mut stmt = session.statement();
    stmt.spec().sql("SELECT 1");
    let running = stmt.submit().await.expect("submit");
    running.cancel().await.expect("cancel");
    let cancel = sql_requests(&server)
        .await
        .into_iter()
        .find(|r| r.url.path().ends_with("/cancel"))
        .expect("cancel request");
    assert!(header(&cancel, "authorization").is_some_and(|v| v.starts_with("Bearer tok-")));
    assert!(header(&cancel, "x-ddf-probe").is_some());
}

// ─── C ABI ──────────────────────────────────────────────────────────

mod c_abi {
    use super::*;
    use databricks_sql_kernel::c_abi::metadata::{
        kernel_metadata_operation_close, kernel_metadata_operation_status,
        kernel_metadata_operation_t, kernel_metadata_submit_list_catalogs,
    };
    use databricks_sql_kernel::c_abi::session::{
        kernel_auth_headers_add, kernel_session_close, kernel_session_config_new,
        kernel_session_config_set_auth_external,
        kernel_session_config_set_auth_external_with_context, kernel_session_config_set_http_path,
        kernel_session_open, kernel_session_t, KernelAuthHeaders, KernelSessionConfig,
    };
    use databricks_sql_kernel::c_abi::session::{
        kernel_session_config_set_driver_system_configuration,
        kernel_session_config_set_retry_config, kernel_session_new_statement, kernel_session_test,
    };
    use databricks_sql_kernel::c_abi::statement::KernelStatementStatusKind;
    use databricks_sql_kernel::c_abi::statement::{
        kernel_executed_statement_close, kernel_executed_statement_t, kernel_statement_close,
        kernel_statement_execute, kernel_statement_set_sql, kernel_statement_t,
    };
    use databricks_sql_kernel::c_abi::{kernel_set_call_context, KernelStatusCode};
    use std::sync::{Condvar, Mutex};

    #[derive(Default)]
    struct Probe {
        calls: AtomicUsize,
        releases: AtomicUsize,
    }

    unsafe extern "C" fn headers(user_data: *mut c_void, out: *mut KernelAuthHeaders) -> i32 {
        let probe = &*(user_data as *const Probe);
        let n = probe.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let value = CString::new(format!("Bearer c-tok-{n}")).unwrap();
        let name = CString::new("Authorization").unwrap();
        let extra = CString::new("X-Ddf-Probe").unwrap();
        let extra_value = CString::new("c").unwrap();
        // The kernel copies both strings, so they may be freed on return.
        assert_eq!(
            kernel_auth_headers_add(out, name.as_ptr(), value.as_ptr()),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_auth_headers_add(out, extra.as_ptr(), extra_value.as_ptr()),
            KernelStatusCode::Success
        );
        0
    }

    unsafe extern "C" fn release(user_data: *mut c_void) {
        (*(user_data as *const Probe))
            .releases
            .fetch_add(1, Ordering::SeqCst);
    }

    #[derive(Default)]
    struct ContextProbe {
        seen: Mutex<Vec<u64>>,
        changed: Condvar,
        active: AtomicUsize,
        overlapped: AtomicBool,
    }

    unsafe extern "C" fn context_headers(
        user_data: *mut c_void,
        call_context: u64,
        out: *mut KernelAuthHeaders,
    ) -> i32 {
        let probe = &*(user_data as *const ContextProbe);
        let mut seen = probe.seen.lock().unwrap();
        seen.push(call_context);
        probe.changed.notify_all();
        if call_context == 101 || call_context == 202 {
            if probe.active.fetch_add(1, Ordering::SeqCst) == 1 {
                probe.overlapped.store(true, Ordering::SeqCst);
                probe.changed.notify_all();
            }
            let (_seen, _) = probe
                .changed
                .wait_timeout_while(seen, Duration::from_secs(10), |_| {
                    !probe.overlapped.load(Ordering::SeqCst)
                })
                .unwrap();
            probe.active.fetch_sub(1, Ordering::SeqCst);
        }
        let name = CString::new("X-Call-Context").unwrap();
        let value = CString::new(call_context.to_string()).unwrap();
        if kernel_auth_headers_add(out, name.as_ptr(), value.as_ptr()) != KernelStatusCode::Success
        {
            return 1;
        }
        0
    }

    unsafe extern "C" fn release_context_probe(user_data: *mut c_void) {
        drop(Arc::from_raw(user_data as *const ContextProbe));
    }

    #[test]
    fn call_context_is_isolated_for_open_retry_parallel_calls_and_detached_cleanup() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let server = rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/connector-service/feature-flags/GOLANG/1.2.3",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"flags":[]}"#))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(SESSIONS))
                .respond_with(FlakySessionCreate(AtomicUsize::new(0)))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(STATEMENTS))
                .respond_with(|request: &Request| {
                    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    let sql = body["statement"].as_str().unwrap();
                    let id = sql.strip_prefix("SELECT ").unwrap_or("missing");
                    ResponseTemplate::new(200)
                        .set_body_string(select_one_body(&format!("stmt-{id}")))
                })
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                .mount(&server)
                .await;
            server
        });
        let probe = Arc::new(ContextProbe::default());
        let session = unsafe {
            let mut config: *mut KernelSessionConfig = std::ptr::null_mut();
            assert_eq!(
                kernel_session_config_new(&mut config),
                KernelStatusCode::Success
            );
            let host = CString::new(server.uri()).unwrap();
            let http_path = CString::new("/sql/1.0/warehouses/test_wh").unwrap();
            assert_eq!(
                kernel_session_config_set_http_path(config, host.as_ptr(), http_path.as_ptr()),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_config_set_retry_config(config, 10, 10, 2, 10000),
                KernelStatusCode::Success
            );
            let driver = CString::new("databricks-sql-go").unwrap();
            let version = CString::new("1.2.3").unwrap();
            let null = std::ptr::null();
            assert_eq!(
                kernel_session_config_set_driver_system_configuration(
                    config,
                    driver.as_ptr(),
                    version.as_ptr(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                ),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_config_set_auth_external_with_context(
                    config,
                    Some(context_headers),
                    Some(release_context_probe),
                    Arc::into_raw(Arc::clone(&probe)) as *mut c_void
                ),
                KernelStatusCode::Success
            );
            let mut session: *mut kernel_session_t = std::ptr::null_mut();
            kernel_set_call_context(77);
            let status = kernel_session_open(config, &mut session);
            kernel_set_call_context(0);
            assert_eq!(status, KernelStatusCode::Success);
            session
        };
        assert_eq!(
            &*probe.seen.lock().unwrap(),
            &[77, 77, 77],
            "preflight, CreateSession, and retry belong to open"
        );
        let requests = rt.block_on(async { server.received_requests().await.unwrap() });
        assert!(
            requests.iter().any(|r| r.method.as_str() == "GET"
                && r.url.path().contains("feature-flags")
                && header(r, "x-call-context") == Some("77")),
            "feature flag GET uses preflight headers"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.url.path() == SESSIONS && header(r, "x-call-context") == Some("77"))
                .count(),
            2
        );
        unsafe {
            assert_eq!(kernel_session_test(session, 0), KernelStatusCode::Success);
        }
        assert!(
            probe.seen.lock().unwrap().contains(&0),
            "unset context is zero"
        );

        let address = session as usize;
        let threads: Vec<_> = [101, 202]
            .into_iter()
            .map(|id| {
                std::thread::spawn(move || unsafe {
                    let mut stmt: *mut kernel_statement_t = std::ptr::null_mut();
                    assert_eq!(
                        kernel_session_new_statement(address as *mut kernel_session_t, &mut stmt),
                        KernelStatusCode::Success
                    );
                    let sql = CString::new(format!("SELECT {id}")).unwrap();
                    assert_eq!(
                        kernel_statement_set_sql(stmt, sql.as_ptr()),
                        KernelStatusCode::Success
                    );
                    let mut executed: *mut kernel_executed_statement_t = std::ptr::null_mut();
                    kernel_set_call_context(id);
                    let status = kernel_statement_execute(stmt, &mut executed);
                    if status == KernelStatusCode::Success {
                        let next_sql = CString::new(format!("SELECT {}", id * 10 + 1)).unwrap();
                        assert_eq!(
                            kernel_statement_set_sql(stmt, next_sql.as_ptr()),
                            KernelStatusCode::Success
                        );
                        let mut second: *mut kernel_executed_statement_t = std::ptr::null_mut();
                        assert_eq!(
                            kernel_statement_execute(stmt, &mut second),
                            KernelStatusCode::Success
                        );
                        kernel_set_call_context(0);
                        assert_eq!(
                            kernel_executed_statement_close(executed),
                            KernelStatusCode::Success
                        );
                        assert_eq!(
                            kernel_executed_statement_close(second),
                            KernelStatusCode::Success
                        );
                    } else {
                        kernel_set_call_context(0);
                    }
                    assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
                    status
                })
            })
            .collect();
        for thread in threads {
            assert_eq!(thread.join().unwrap(), KernelStatusCode::Success);
        }
        assert!(
            probe.overlapped.load(Ordering::SeqCst),
            "provider calls overlapped"
        );
        let posts = rt.block_on(sql_requests(&server));
        for (sql, id) in [
            ("SELECT 1", "0"),
            ("SELECT 101", "101"),
            ("SELECT 1011", "101"),
            ("SELECT 202", "202"),
            ("SELECT 2021", "202"),
        ] {
            assert!(
                posts.iter().any(|r| {
                    let body: serde_json::Value =
                        serde_json::from_slice(&r.body).unwrap_or_default();
                    r.url.path() == STATEMENTS
                        && body["statement"].as_str() == Some(sql)
                        && header(r, "x-call-context") == Some(id)
                }),
                "missing {sql} with context {id}"
            );
        }
        let detached = rt.block_on(async {
            for _ in 0..200 {
                let requests = sql_requests(&server).await;
                if ["101", "202"].into_iter().all(|id| {
                    requests.iter().any(|r| {
                        r.method.as_str() == "DELETE"
                            && r.url.path().ends_with(&format!("/statements/stmt-{id}"))
                            && header(r, "x-call-context") == Some("0")
                    })
                }) {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            false
        });
        assert!(detached, "detached statement close must use context zero");
        // A submitted metadata operation runs after submit returns, under the
        // submitting thread's context.
        unsafe {
            let mut op: *mut kernel_metadata_operation_t = std::ptr::null_mut();
            kernel_set_call_context(505);
            let status = kernel_metadata_submit_list_catalogs(session, &mut op);
            kernel_set_call_context(0);
            assert_eq!(status, KernelStatusCode::Success);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut state = KernelStatementStatusKind::Pending;
            while state == KernelStatementStatusKind::Pending {
                assert!(
                    std::time::Instant::now() < deadline,
                    "metadata operation stuck"
                );
                std::thread::sleep(Duration::from_millis(5));
                let _ = kernel_metadata_operation_status(op, &mut state);
            }
            assert_eq!(
                kernel_metadata_operation_close(op),
                KernelStatusCode::Success
            );
        }
        let posts = rt.block_on(sql_requests(&server));
        assert!(
            posts.iter().any(|r| {
                let body: serde_json::Value = serde_json::from_slice(&r.body).unwrap_or_default();
                r.url.path() == STATEMENTS
                    && body["statement"].as_str() == Some("SHOW CATALOGS")
                    && header(r, "x-call-context") == Some("505")
            }),
            "submitted metadata POST must carry the submitting thread's context"
        );
        unsafe {
            kernel_set_call_context(404);
            let status = kernel_session_close(session);
            kernel_set_call_context(0);
            assert_eq!(status, KernelStatusCode::Success);
        }
        assert!(probe.seen.lock().unwrap().contains(&404));
    }

    #[test]
    fn cancelled_caller_does_not_prevent_inline_orphan_close() {
        struct ExpiredProbe {
            expired: AtomicBool,
            seen: Mutex<Vec<u64>>,
        }

        unsafe extern "C" fn provide(
            user_data: *mut c_void,
            id: u64,
            out: *mut KernelAuthHeaders,
        ) -> i32 {
            let probe = &*(user_data as *const ExpiredProbe);
            probe.seen.lock().unwrap().push(id);
            if id == 303 && probe.expired.load(Ordering::SeqCst) {
                return 1;
            }
            let name = CString::new("X-Call-Context").unwrap();
            let value = CString::new(id.to_string()).unwrap();
            if kernel_auth_headers_add(out, name.as_ptr(), value.as_ptr())
                == KernelStatusCode::Success
            {
                0
            } else {
                1
            }
        }

        unsafe extern "C" fn release_probe(user_data: *mut c_void) {
            drop(Arc::from_raw(user_data as *const ExpiredProbe));
        }

        let probe = Arc::new(ExpiredProbe {
            expired: AtomicBool::new(false),
            seen: Mutex::new(Vec::new()),
        });
        let rt = tokio::runtime::Runtime::new().unwrap();
        let server = rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(SESSIONS))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_string(r#"{"session_id":"sess-ext","warehouse_id":"test_wh"}"#),
                )
                .mount(&server)
                .await;
            let probe = Arc::clone(&probe);
            Mock::given(method("POST"))
                .and(path(STATEMENTS))
                .respond_with(move |_: &Request| {
                    probe.expired.store(true, Ordering::SeqCst);
                    ResponseTemplate::new(200).set_body_string(
                        r#"{"statement_id":"stmt-orphan","status":{"state":"PENDING"}}"#,
                    )
                })
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                .mount(&server)
                .await;
            server
        });
        unsafe {
            let mut config: *mut KernelSessionConfig = std::ptr::null_mut();
            assert_eq!(
                kernel_session_config_new(&mut config),
                KernelStatusCode::Success
            );
            let host = CString::new(server.uri()).unwrap();
            let path = CString::new("/sql/1.0/warehouses/test_wh").unwrap();
            assert_eq!(
                kernel_session_config_set_http_path(config, host.as_ptr(), path.as_ptr()),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_config_set_retry_config(config, 1, 1, 0, 10000),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_config_set_auth_external_with_context(
                    config,
                    Some(provide),
                    Some(release_probe),
                    Arc::into_raw(Arc::clone(&probe)) as *mut c_void
                ),
                KernelStatusCode::Success
            );
            let mut session: *mut kernel_session_t = std::ptr::null_mut();
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::Success
            );
            let mut stmt: *mut kernel_statement_t = std::ptr::null_mut();
            assert_eq!(
                kernel_session_new_statement(session, &mut stmt),
                KernelStatusCode::Success
            );
            let sql = CString::new("SELECT 303").unwrap();
            assert_eq!(
                kernel_statement_set_sql(stmt, sql.as_ptr()),
                KernelStatusCode::Success
            );
            let mut executed: *mut kernel_executed_statement_t = std::ptr::null_mut();
            kernel_set_call_context(303);
            let status = kernel_statement_execute(stmt, &mut executed);
            kernel_set_call_context(0);
            assert_eq!(status, KernelStatusCode::Unauthenticated);
            assert!(executed.is_null());
            assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
            kernel_set_call_context(707);
            let close_status = kernel_session_close(session);
            kernel_set_call_context(0);
            assert_eq!(close_status, KernelStatusCode::Success);
        }
        let requests = rt.block_on(sql_requests(&server));
        assert!(
            requests.iter().any(|r| r.method.as_str() == "POST"
                && r.url.path() == STATEMENTS
                && header(r, "x-call-context") == Some("303")),
            "execute uses the caller ID"
        );
        assert!(
            requests.iter().any(|r| r.method.as_str() == "DELETE"
                && r.url.path().ends_with("/statements/stmt-orphan")
                && header(r, "x-call-context") == Some("0")),
            "inline orphan close must reach the server without the expired caller"
        );
        assert!(
            requests.iter().any(|r| r.method.as_str() == "DELETE"
                && r.url.path().ends_with("/sessions/sess-ext")
                && header(r, "x-call-context") == Some("707")),
            "explicit close keeps its caller ID"
        );
        let seen = probe.seen.lock().unwrap();
        assert!(
            seen.iter().filter(|id| **id == 303).count() >= 2,
            "poll must try the expired caller ID"
        );
    }

    #[test]
    fn callback_headers_reach_the_wire_and_user_data_is_released() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let server = rt.block_on(mock_warehouse());
        let probe = Arc::new(Probe::default());
        unsafe {
            let mut config: *mut KernelSessionConfig = std::ptr::null_mut();
            assert_eq!(
                kernel_session_config_new(&mut config),
                KernelStatusCode::Success
            );
            let host = CString::new(server.uri()).unwrap();
            let http_path = CString::new("/sql/1.0/warehouses/test_wh").unwrap();
            kernel_session_config_set_http_path(config, host.as_ptr(), http_path.as_ptr());
            assert_eq!(
                kernel_session_config_set_auth_external(
                    config,
                    Some(headers),
                    Some(release),
                    Arc::as_ptr(&probe) as *mut c_void,
                ),
                KernelStatusCode::Success
            );
            let mut session: *mut kernel_session_t = std::ptr::null_mut();
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::Success
            );
            assert_eq!(probe.releases.load(Ordering::SeqCst), 0, "held while open");
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
        let released = rt.block_on(async {
            for _ in 0..100 {
                if probe.releases.load(Ordering::SeqCst) == 1 {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            false
        });
        assert!(released, "release runs once after close");
        let requests = rt.block_on(sql_requests(&server));
        assert!(!requests.is_empty());
        for r in &requests {
            let auth = header(r, "authorization").expect("Authorization");
            assert!(auth.starts_with("Bearer c-tok-"), "{auth}");
            assert_eq!(header(r, "x-ddf-probe"), Some("c"));
        }
        assert!(probe.calls.load(Ordering::SeqCst) >= requests.len());
    }
}
