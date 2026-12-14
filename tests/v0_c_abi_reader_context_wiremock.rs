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

//! C call-context propagation into spawned inline and CloudFetch readers.

use std::ffi::{c_void, CString};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use databricks_sql_kernel::c_abi::result::{
    kernel_result_stream_close, kernel_result_stream_next_batch, kernel_result_stream_t,
    kernel_result_stream_try_next_batch,
};
use databricks_sql_kernel::c_abi::session::{
    kernel_auth_headers_add, kernel_session_close, kernel_session_config_new,
    kernel_session_config_set_auth_external_federation,
    kernel_session_config_set_auth_external_with_context, kernel_session_config_set_client_conf,
    kernel_session_config_set_http_path, kernel_session_new_statement, kernel_session_open,
    kernel_session_t, KernelAuthHeaders, KernelAuthHeadersContextCallback, KernelSessionConfig,
};
use databricks_sql_kernel::c_abi::statement::{
    kernel_executed_statement_close, kernel_executed_statement_close_wait,
    kernel_executed_statement_get_result_stream, kernel_executed_statement_t,
    kernel_statement_close, kernel_statement_execute, kernel_statement_set_sql, kernel_statement_t,
};
use databricks_sql_kernel::c_abi::{kernel_set_call_context, KernelStatusCode};
use serde_json::{json, Value};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const SESSIONS: &str = "/api/2.0/sql/warehouses/test_wh/sessions";
const STATEMENTS: &str = "/api/2.0/sql/statements";
const CHUNKS: &str = "/api/2.0/sql/statements/stmt-reader/result/chunks/1";

#[derive(Default)]
struct Probe(Mutex<Vec<u64>>);

unsafe extern "C" fn headers(user_data: *mut c_void, id: u64, out: *mut KernelAuthHeaders) -> i32 {
    let probe = &*(user_data as *const Probe);
    probe.0.lock().unwrap().push(id);
    let name = CString::new("X-Call-Context").unwrap();
    let value = CString::new(id.to_string()).unwrap();
    if kernel_auth_headers_add(out, name.as_ptr(), value.as_ptr()) == KernelStatusCode::Success {
        0
    } else {
        1
    }
}

unsafe extern "C" fn federated_headers(
    user_data: *mut c_void,
    id: u64,
    out: *mut KernelAuthHeaders,
) -> i32 {
    if headers(user_data, id, out) != 0 {
        return 1;
    }
    let payload = URL_SAFE_NO_PAD.encode(br#"{"iss":"https://idp.invalid"}"#);
    let name = CString::new("Authorization").unwrap();
    let value = CString::new(format!("Bearer e30.{payload}.fake")).unwrap();
    if kernel_auth_headers_add(out, name.as_ptr(), value.as_ptr()) == KernelStatusCode::Success {
        0
    } else {
        1
    }
}

unsafe extern "C" fn release(user_data: *mut c_void) {
    drop(Arc::from_raw(user_data as *const Probe));
}

fn arrow_bytes(value: i64) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    bytes
}

fn response(result: Value) -> Value {
    json!({
        "statement_id": "stmt-reader",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "format": "ARROW_STREAM",
            "schema": {"column_count": 1, "columns": [
                {"name": "n", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0}
            ]},
            "total_chunk_count": 2, "total_row_count": 2, "truncated": false
        },
        "result": result
    })
}

async fn mount_session(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path(SESSIONS))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(r#"{"session_id":"sess-reader","warehouse_id":"test_wh"}"#),
        )
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(server)
        .await;
}

unsafe fn open(server: &MockServer, probe: &Arc<Probe>, cloud: bool) -> *mut kernel_session_t {
    open_with_federation(server, probe, cloud, false)
}

unsafe fn open_with_federation(
    server: &MockServer,
    probe: &Arc<Probe>,
    cloud: bool,
    federated: bool,
) -> *mut kernel_session_t {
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
    for (key, value) in if cloud {
        vec![
            ("cloudfetch_max_chunks_in_memory", "1"),
            ("cloudfetch_link_prefetch_window", "1"),
        ]
    } else {
        vec![("cloudfetch_enabled", "false")]
    } {
        let key = CString::new(key).unwrap();
        let value = CString::new(value).unwrap();
        assert_eq!(
            kernel_session_config_set_client_conf(config, key.as_ptr(), value.as_ptr()),
            KernelStatusCode::Success
        );
    }
    let callback: KernelAuthHeadersContextCallback = if federated {
        federated_headers
    } else {
        headers
    };
    assert_eq!(
        kernel_session_config_set_auth_external_with_context(
            config,
            Some(callback),
            Some(release),
            Arc::into_raw(Arc::clone(probe)) as *mut c_void
        ),
        KernelStatusCode::Success
    );
    if federated {
        assert_eq!(
            kernel_session_config_set_auth_external_federation(config, std::ptr::null()),
            KernelStatusCode::Success
        );
    }
    let mut session: *mut kernel_session_t = std::ptr::null_mut();
    kernel_set_call_context(11);
    let status = kernel_session_open(config, &mut session);
    kernel_set_call_context(0);
    assert_eq!(status, KernelStatusCode::Success);
    session
}

unsafe fn execute(
    session: *mut kernel_session_t,
) -> (
    *mut kernel_statement_t,
    *mut kernel_executed_statement_t,
    *mut kernel_result_stream_t,
) {
    let mut stmt: *mut kernel_statement_t = std::ptr::null_mut();
    assert_eq!(
        kernel_session_new_statement(session, &mut stmt),
        KernelStatusCode::Success
    );
    let sql = CString::new("SELECT n").unwrap();
    assert_eq!(
        kernel_statement_set_sql(stmt, sql.as_ptr()),
        KernelStatusCode::Success
    );
    let mut exec: *mut kernel_executed_statement_t = std::ptr::null_mut();
    kernel_set_call_context(111);
    let status = kernel_statement_execute(stmt, &mut exec);
    kernel_set_call_context(0);
    assert_eq!(status, KernelStatusCode::Success);
    let mut stream: *mut kernel_result_stream_t = std::ptr::null_mut();
    assert_eq!(
        kernel_executed_statement_get_result_stream(exec, &mut stream),
        KernelStatusCode::Success
    );
    (stmt, exec, stream)
}

unsafe fn next(stream: *mut kernel_result_stream_t, id: u64, expect_batch: bool) {
    let mut array = FFI_ArrowArray::empty();
    let mut schema = FFI_ArrowSchema::empty();
    kernel_set_call_context(id);
    let status = kernel_result_stream_next_batch(stream, &mut array, &mut schema);
    kernel_set_call_context(0);
    assert_eq!(status, KernelStatusCode::Success);
    assert_eq!(!array.is_released(), expect_batch);
}

/// Calls `kernel_result_stream_try_next_batch` as `id` and returns whether a batch
/// was handed back. A ready batch is released when the local array is dropped.
unsafe fn try_next(stream: *mut kernel_result_stream_t, id: u64) -> bool {
    let mut ready = false;
    let mut array = FFI_ArrowArray::empty();
    let mut schema = FFI_ArrowSchema::empty();
    kernel_set_call_context(id);
    let status = kernel_result_stream_try_next_batch(stream, &mut ready, &mut array, &mut schema);
    kernel_set_call_context(0);
    assert_eq!(status, KernelStatusCode::Success);
    ready
}

unsafe fn finish(
    session: *mut kernel_session_t,
    stmt: *mut kernel_statement_t,
    exec: *mut kernel_executed_statement_t,
    stream: *mut kernel_result_stream_t,
) {
    assert_eq!(
        kernel_result_stream_close(stream),
        KernelStatusCode::Success
    );
    assert_eq!(
        kernel_executed_statement_close(exec),
        KernelStatusCode::Success
    );
    assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
    kernel_set_call_context(777);
    let status = kernel_session_close(session);
    kernel_set_call_context(0);
    assert_eq!(status, KernelStatusCode::Success);
}

fn context(request: &Request) -> Option<&str> {
    request
        .headers
        .get("x-call-context")
        .and_then(|v| v.to_str().ok())
}

async fn wait_for_statement_close(server: &MockServer) -> Vec<Request> {
    for _ in 0..250 {
        let requests = server.received_requests().await.unwrap();
        if requests.iter().any(|r| {
            r.method.as_str() == "DELETE" && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
        }) {
            return requests;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("detached statement close did not reach mock server");
}

#[test]
fn inline_prefetch_keeps_execute_context_and_cleanup_has_none() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_session(&server).await;
        let first = arrow_bytes(1);
        let second = arrow_bytes(2);
        let body = response(json!({"chunk_index": 0, "row_offset": 0, "row_count": 1,
            "byte_count": first.len(), "attachment": STANDARD.encode(first), "next_chunk_index": 1}));
        Mock::given(method("POST")).and(path(STATEMENTS)).respond_with(ResponseTemplate::new(200).set_body_json(body)).mount(&server).await;
        Mock::given(method("GET")).and(path(CHUNKS))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(200))
                .set_body_json(json!({"chunk_index": 1, "row_offset": 1, "row_count": 1,
                    "byte_count": second.len(), "attachment": STANDARD.encode(second)})))
            .mount(&server).await;
        server
    });
    let probe = Arc::new(Probe::default());
    unsafe {
        let session = open(&server, &probe, false);
        let (stmt, exec, stream) = execute(session);
        next(stream, 222, true);
        next(stream, 333, true);
        next(stream, 444, false);
        finish(session, stmt, exec, stream);
    }
    let requests = rt.block_on(wait_for_statement_close(&server));
    assert!(
        requests.iter().any(|r| r.method.as_str() == "GET"
            && r.url.path() == CHUNKS
            && context(r) == Some("111")),
        "execute-time inline prefetch must retain its spawn context"
    );
    assert!(
        requests.iter().any(|r| r.method.as_str() == "DELETE"
            && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
            && context(r) == Some("444")),
        "automatic close retains the draining caller"
    );
}

#[test]
fn cloudfetch_prefetch_and_later_download_refresh_keep_spawn_context() {
    let requests = run_cloudfetch_refresh(false);
    assert_cloudfetch_refresh_contexts(&requests, "222");
}

#[test]
fn cloudfetch_try_next_batch_refill_keeps_caller_context() {
    // try_next_batch runs before any blocking read and spawns the refill as caller 222.
    let requests = run_cloudfetch_refresh(true);
    assert_cloudfetch_refresh_contexts(&requests, "222");
}

/// Runs the CloudFetch refresh scenario and returns the mock server's requests.
/// The stale link answers 403 after a short delay, so the refresh runs in the
/// download task spawned by the reader. With `try_first`, the reader calls
/// `kernel_result_stream_try_next_batch` as caller 222 before any blocking read.
fn run_cloudfetch_refresh(try_first: bool) -> Vec<Request> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (page_sent, page_seen) = mpsc::channel();
    let pages = Arc::new(AtomicUsize::new(0));
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_session(&server).await;
        let first = arrow_bytes(1);
        let second = arrow_bytes(2);
        let first_url = format!("{}/cloud0", server.uri());
        let stale_url = format!("{}/cloud1-stale", server.uri());
        let fresh_url = format!("{}/cloud1-fresh", server.uri());
        let link = |url: String, expiration: String, index: usize, next: Option<usize>| json!({
            "external_link": url, "expiration": expiration, "chunk_index": index,
            "row_offset": index, "row_count": 1, "byte_count": first.len(), "next_chunk_index": next
        });
        let first_link = link(first_url, "2099-01-01T00:00:00.000Z".to_string(), 0, Some(1));
        let body = response(json!({"external_links": [first_link]}));
        Mock::given(method("POST")).and(path(STATEMENTS)).respond_with(ResponseTemplate::new(200).set_body_json(body)).mount(&server).await;
        Mock::given(method("GET")).and(path("/cloud0")).respond_with(ResponseTemplate::new(200).set_body_bytes(first)).mount(&server).await;
        // A 40-second TTL leaves 10 seconds beyond the 30-second expiry buffer
        // to start the download; the 12-second response delay crosses that buffer.
        Mock::given(method("GET")).and(path("/cloud1-stale")).respond_with(ResponseTemplate::new(403).set_delay(Duration::from_secs(12))).mount(&server).await;
        Mock::given(method("GET")).and(path("/cloud1-fresh")).respond_with(ResponseTemplate::new(200).set_body_bytes(second)).mount(&server).await;
        let pages = Arc::clone(&pages);
        Mock::given(method("GET")).and(path(CHUNKS)).respond_with(move |_: &Request| {
            let count = pages.fetch_add(1, Ordering::SeqCst);
            let (url, expiry) = if count == 0 {
                let _ = page_sent.send(());
                (stale_url.clone(), (chrono::Utc::now() + chrono::Duration::seconds(40)).to_rfc3339())
            } else {
                (fresh_url.clone(), "2099-01-01T00:00:00.000Z".to_string())
            };
            ResponseTemplate::new(200).set_body_json(json!({"external_links": [{
                "external_link": url, "expiration": expiry, "chunk_index": 1,
                "row_offset": 1, "row_count": 1, "byte_count": 0
            }]}))
        }).mount(&server).await;
        server
    });
    let probe = Arc::new(Probe::default());
    unsafe {
        let session = open(&server, &probe, true);
        let (stmt, exec, stream) = execute(session);
        page_seen
            .recv_timeout(Duration::from_secs(10))
            .expect("execute-time link prefetch");
        if try_first {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !try_next(stream, 222) {
                assert!(
                    Instant::now() < deadline,
                    "first batch did not become ready"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            next(stream, 333, true);
        } else {
            next(stream, 222, true);
            next(stream, 333, true);
        }
        next(stream, 444, false);
        finish(session, stmt, exec, stream);
    }
    rt.block_on(wait_for_statement_close(&server))
}

#[test]
fn close_wait_preserves_context_and_waits_for_delete() {
    for drain in ["none", "next", "try"] {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let server =
            rt.block_on(async {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path(SESSIONS))
                    .respond_with(ResponseTemplate::new(200).set_body_string(
                        r#"{"session_id":"sess-reader","warehouse_id":"test_wh"}"#,
                    ))
                    .mount(&server)
                    .await;
                let first = arrow_bytes(1);
                let mut body = response(json!({"chunk_index": 0, "row_offset": 0, "row_count": 1,
                "byte_count": first.len(), "attachment": STANDARD.encode(first)}));
                body["manifest"]["total_chunk_count"] = json!(1);
                body["manifest"]["total_row_count"] = json!(1);
                Mock::given(method("POST"))
                    .and(path(STATEMENTS))
                    .respond_with(ResponseTemplate::new(200).set_body_json(body))
                    .mount(&server)
                    .await;
                Mock::given(method("DELETE"))
                    .and(path("/api/2.0/sql/statements/stmt-reader"))
                    .respond_with(move |_: &Request| {
                        let _ = entered_tx.send(());
                        let _ = release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(10));
                        ResponseTemplate::new(200).set_body_string("{}")
                    })
                    .mount(&server)
                    .await;
                Mock::given(method("DELETE"))
                    .and(path("/api/2.0/sql/warehouses/test_wh/sessions/sess-reader"))
                    .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                    .mount(&server)
                    .await;
                server
            });
        let probe = Arc::new(Probe::default());
        unsafe {
            let session = open(&server, &probe, false);
            let (stmt, exec, stream) = execute(session);
            if drain != "none" {
                next(stream, 333, true);
                if drain == "next" {
                    next(stream, 444, false);
                } else {
                    assert!(try_next(stream, 444), "try_next must observe end");
                }
            }
            let (done_tx, done_rx) = mpsc::channel();
            let address = exec as usize;
            let worker = std::thread::spawn(move || {
                kernel_set_call_context(555);
                let status = kernel_executed_statement_close_wait(
                    address as *mut kernel_executed_statement_t,
                );
                kernel_set_call_context(0);
                done_tx.send(status).unwrap();
            });
            entered_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("close reached server");
            assert!(
                done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
                "close returned before response"
            );
            release_tx.send(()).unwrap();
            assert_eq!(
                done_rx.recv_timeout(Duration::from_secs(10)).unwrap(),
                KernelStatusCode::Success
            );
            worker.join().unwrap();
            assert_eq!(
                kernel_result_stream_close(stream),
                KernelStatusCode::Success
            );
            assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
        let requests = rt.block_on(server.received_requests()).unwrap();
        let deletes: Vec<_> = requests
            .iter()
            .filter(|r| {
                r.method.as_str() == "DELETE"
                    && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
            })
            .collect();
        assert_eq!(deletes.len(), 1);
        assert_eq!(
            context(deletes[0]),
            Some(if drain == "none" { "555" } else { "444" })
        );
    }
}

async fn mount_single_batch(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path(SESSIONS))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(r#"{"session_id":"sess-reader","warehouse_id":"test_wh"}"#),
        )
        .mount(server)
        .await;
    let first = arrow_bytes(1);
    let mut body = response(json!({"chunk_index": 0, "row_offset": 0, "row_count": 1,
        "byte_count": first.len(), "attachment": STANDARD.encode(first)}));
    body["manifest"]["total_chunk_count"] = json!(1);
    body["manifest"]["total_row_count"] = json!(1);
    Mock::given(method("POST"))
        .and(path(STATEMENTS))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/2.0/sql/warehouses/test_wh/sessions/sess-reader"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(server)
        .await;
}

#[test]
fn federated_external_callback_keeps_call_context() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_single_batch(&server).await;
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "exchanged-context-test", "token_type": "Bearer", "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-reader"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        server
    });
    let probe = Arc::new(Probe::default());
    unsafe {
        let session = open_with_federation(&server, &probe, false, true);
        let (stmt, exec, stream) = execute(session);
        let seen = probe.0.lock().unwrap();
        assert!(seen.contains(&11), "session open callback must receive 11");
        assert!(seen.contains(&111), "execute callback must receive 111");
        drop(seen);
        let requests = rt.block_on(server.received_requests()).unwrap();
        let statement = requests
            .iter()
            .find(|r| r.method.as_str() == "POST" && r.url.path() == STATEMENTS)
            .expect("workspace statement request");
        assert_eq!(context(statement), Some("111"));
        assert_eq!(
            statement
                .headers
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer exchanged-context-test")
        );
        finish(session, stmt, exec, stream);
    }
}

#[test]
fn stale_undrained_handle_does_not_report_cleanup_success() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let count = Arc::new(AtomicUsize::new(0));
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_single_batch(&server).await;
        let count = Arc::clone(&count);
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-reader"))
            .respond_with(move |_: &Request| {
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    entered_tx.send(()).unwrap();
                    ResponseTemplate::new(200)
                        .set_delay(Duration::from_secs(5))
                        .set_body_string("{}")
                } else {
                    ResponseTemplate::new(200).set_body_string("{}")
                }
            })
            .mount(&server)
            .await;
        server
    });
    unsafe {
        let session = open(&server, &Arc::new(Probe::default()), false);
        let (stmt, exec, stream) = execute(session);
        let mut replacement: *mut kernel_executed_statement_t = std::ptr::null_mut();
        assert_eq!(
            kernel_statement_execute(stmt, &mut replacement),
            KernelStatusCode::Success
        );
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("parent close started");
        let started = Instant::now();
        kernel_set_call_context(555);
        let status = kernel_executed_statement_close_wait(exec);
        kernel_set_call_context(0);
        assert_eq!(status, KernelStatusCode::InvalidStatementHandle);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "parent DELETE was still pending"
        );
        assert_eq!(
            kernel_result_stream_close(stream),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_executed_statement_close(replacement),
            KernelStatusCode::Success
        );
        assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }
}

#[test]
fn failed_automatic_close_is_joined_then_drop_retries() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (sent, received) = mpsc::channel();
    let count = Arc::new(AtomicUsize::new(0));
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_single_batch(&server).await;
        let count = Arc::clone(&count);
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-reader"))
            .respond_with(move |_: &Request| {
                let n = count.fetch_add(1, Ordering::SeqCst);
                sent.send(n).unwrap();
                if n == 0 {
                    ResponseTemplate::new(400).set_body_string("{}")
                } else {
                    ResponseTemplate::new(200).set_body_string("{}")
                }
            })
            .mount(&server)
            .await;
        server
    });
    let probe = Arc::new(Probe::default());
    unsafe {
        let session = open(&server, &probe, false);
        let (stmt, exec, stream) = execute(session);
        next(stream, 333, true);
        next(stream, 444, false);
        assert_eq!(received.recv_timeout(Duration::from_secs(10)).unwrap(), 0);
        kernel_set_call_context(555);
        let status = kernel_executed_statement_close_wait(exec);
        kernel_set_call_context(0);
        assert_ne!(
            status,
            KernelStatusCode::Success,
            "failed automatic close must be joined"
        );
        assert_eq!(
            received.recv_timeout(Duration::from_secs(10)).unwrap(),
            1,
            "Drop retries failed close"
        );
        assert_eq!(
            kernel_result_stream_close(stream),
            KernelStatusCode::Success
        );
        assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }
    let requests = rt.block_on(wait_for_statement_close(&server));
    let ids: Vec<_> = requests
        .iter()
        .filter(|r| {
            r.method.as_str() == "DELETE" && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
        })
        .map(context)
        .collect();
    assert_eq!(ids, vec![Some("444"), Some("0")]);
}

#[test]
fn undrained_close_is_nonblocking_and_uses_zero() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        mount_single_batch(&server).await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-reader"))
            .respond_with(move |_: &Request| {
                let _ = entered_tx.send(());
                let _ = release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10));
                ResponseTemplate::new(200).set_body_string("{}")
            })
            .mount(&server)
            .await;
        server
    });
    let probe = Arc::new(Probe::default());
    unsafe {
        let session = open(&server, &probe, false);
        let (stmt, exec, stream) = execute(session);
        let (done_tx, done_rx) = mpsc::channel();
        let address = exec as usize;
        let worker = std::thread::spawn(move || {
            kernel_set_call_context(555);
            let status =
                kernel_executed_statement_close(address as *mut kernel_executed_statement_t);
            kernel_set_call_context(0);
            done_tx.send(status).unwrap();
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("DELETE started");
        let result = done_rx.recv_timeout(Duration::from_secs(2));
        release_tx.send(()).unwrap();
        assert_eq!(
            result.expect("close must not wait for DELETE"),
            KernelStatusCode::Success
        );
        worker.join().unwrap();
        assert_eq!(
            kernel_result_stream_close(stream),
            KernelStatusCode::Success
        );
        assert_eq!(kernel_statement_close(stmt), KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }
    let requests = rt.block_on(wait_for_statement_close(&server));
    assert!(requests.iter().any(|r| r.method.as_str() == "DELETE"
        && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
        && context(r) == Some("0")));
}

#[test]
fn close_wait_rejects_null() {
    assert_eq!(
        unsafe { kernel_executed_statement_close_wait(std::ptr::null_mut()) },
        KernelStatusCode::InvalidArgument
    );
}

fn assert_cloudfetch_refresh_contexts(requests: &[Request], refresh_context: &str) {
    let link_gets: Vec<_> = requests
        .iter()
        .filter(|r| r.method.as_str() == "GET" && r.url.path() == CHUNKS)
        .collect();
    assert_eq!(link_gets.len(), 2, "one prefetch and one link refresh");
    assert_eq!(
        context(link_gets[0]),
        Some("111"),
        "prefetch spawned during execute"
    );
    assert_eq!(
        context(link_gets[1]),
        Some(refresh_context),
        "nested download spawned during next_batch"
    );
    assert!(
        requests.iter().any(|r| r.url.path() == "/cloud1-stale"),
        "refresh originated in the download task"
    );
    assert!(
        requests
            .iter()
            .filter(|r| r.url.path().starts_with("/cloud"))
            .all(|r| context(r).is_none()),
        "presigned downloads do not invoke the auth provider"
    );
    assert!(
        requests.iter().any(|r| r.method.as_str() == "DELETE"
            && r.url.path() == "/api/2.0/sql/statements/stmt-reader"
            && context(r) == Some("444")),
        "automatic close retains the draining caller"
    );
}
