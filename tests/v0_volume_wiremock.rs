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

//! Volume transfers through sessions and statements, against a mock server.

use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use base64::{engine::general_purpose::STANDARD, Engine};
use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, DefaultOpts, DirectStatement, ErrorCode, ExecutedStatementHandle,
    HttpConfig, ResultStream, Session,
};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::bytes::Bytes;
use wiremock::matchers::{body_bytes, method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn session(server: &MockServer, http: HttpConfig) -> Session {
    session_with_paths(server, http, None).await
}

async fn session_with_paths(
    server: &MockServer,
    http: HttpConfig,
    volume_allowed_paths: Option<Vec<PathBuf>>,
) -> Session {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/warehouses/test_wh/sessions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(r#"{"session_id":"sess-test","warehouse_id":"test_wh"}"#),
        )
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex("/cancel$"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(server)
        .await;
    Session::builder()
        .connection(
            ConnectionConfig::from_http_path(server.uri(), "/sql/1.0/warehouses/test_wh").unwrap(),
        )
        .auth(AuthConfig::Pat {
            token: "dapi_test_token".into(),
            identity_federation_client_id: None,
        })
        .http(http)
        .defaults({
            let mut defaults = DefaultOpts::default();
            defaults.volume_allowed_paths = volume_allowed_paths;
            defaults
        })
        .open()
        .await
        .unwrap()
}

/// Answers every statement with one `operation` instruction for `local`, the
/// way the server does: headers as a map, and `is_volume_operation` when marked.
async fn mount_volume_result(server: &MockServer, operation: &str, local: &str, marked: bool) {
    let mut headers = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    headers.append(true).unwrap();
    let batch = RecordBatch::try_from_iter([
        (
            "operation",
            Arc::new(StringArray::from(vec![operation])) as ArrayRef,
        ),
        (
            "presignedUrl",
            Arc::new(StringArray::from(vec![format!("{}/object", server.uri())])) as _,
        ),
        ("headers", Arc::new(headers.finish()) as _),
        ("localFile", Arc::new(StringArray::from(vec![local])) as _),
    ])
    .unwrap();
    let mut ipc = Vec::new();
    let mut writer = StreamWriter::try_new(&mut ipc, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let columns: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(position, field)| {
            let (type_name, type_text) = match field.name().as_str() {
                "headers" => ("MAP", "MAP<STRING, STRING>"),
                _ => ("STRING", "STRING"),
            };
            json!({"name": field.name(), "type_name": type_name, "type_text": type_text, "position": position})
        })
        .collect();
    let body = json!({
        "statement_id": "stmt-volume",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "is_volume_operation": marked,
            "format": "ARROW_STREAM",
            "schema": {"column_count": 4, "columns": columns},
            "total_chunk_count": 1,
            "total_row_count": 1,
            "total_byte_count": ipc.len(),
            "truncated": false,
        },
        "result": {
            "chunk_index": 0,
            "row_offset": 0,
            "row_count": 1,
            "byte_count": ipc.len(),
            "attachment": STANDARD.encode(&ipc),
        },
    });
    for (verb, route) in [
        ("POST", "/api/2.0/sql/statements"),
        ("GET", "/api/2.0/sql/statements/stmt-volume"),
    ] {
        Mock::given(method(verb))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_string(body.to_string()))
            .mount(server)
            .await;
    }
}

async fn mount_object(server: &MockServer, delay: Duration, expected_requests: u64) {
    Mock::given(method("GET"))
        .and(path("/object"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("data")
                .set_delay(delay),
        )
        .expect(expected_requests)
        .mount(server)
        .await;
}

async fn object_requested(server: &MockServer) {
    while !server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|request| request.url.path() == "/object")
    {
        tokio::task::yield_now().await;
    }
}

fn paths(root: &Path) -> Option<Vec<PathBuf>> {
    Some(vec![root.to_owned()])
}

async fn instruction_rows(stream: &mut ResultStream) -> usize {
    match stream.next_batch().await.unwrap().unwrap() {
        databricks_sql_kernel::ResultBatch::Arrow(row) => row.num_rows(),
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn execution_with_options_transfers_and_keeps_the_instruction_row() {
    for direct in [false, true] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        mount_object(&server, Duration::ZERO, 1).await;
        mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
        let session = session(&server, HttpConfig::default()).await;
        let mut statement = session.statement();
        statement
            .spec()
            .sql("GET")
            .volume_allowed_paths(paths(dir.path()));
        let mut executed = if direct {
            match statement.execute_direct().await.unwrap() {
                DirectStatement::Completed(executed) => executed,
                DirectStatement::Running(_) => panic!("the mock answers inline"),
            }
        } else {
            statement.execute().await.unwrap()
        };
        assert_eq!(
            std::fs::read(&destination).unwrap(),
            b"data",
            "direct={direct}"
        );
        let stream = executed.result_stream_mut();
        assert!(stream.is_volume_operation());
        assert_eq!(instruction_rows(stream).await, 1);
    }
}

#[tokio::test]
async fn only_a_marked_result_with_options_transfers() {
    for (marked, with_options) in [(false, true), (true, false)] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        mount_object(&server, Duration::ZERO, 0).await;
        mount_volume_result(&server, "GET", destination.to_str().unwrap(), marked).await;
        let session = session(&server, HttpConfig::default()).await;
        let mut statement = session.statement();
        statement
            .spec()
            .sql("GET")
            .volume_allowed_paths(paths(dir.path()).filter(|_| with_options));
        let mut executed = statement.execute().await.unwrap();
        let stream = executed.result_stream_mut();
        assert_eq!(stream.is_volume_operation(), marked);
        assert_eq!(instruction_rows(stream).await, 1);
        assert!(!destination.exists());
    }
}

#[tokio::test]
async fn input_bytes_apply_to_one_execution() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path("/object"))
        .and(body_bytes(b"caller bytes".to_vec()))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    mount_volume_result(&server, "PUT", "__input_stream__", true).await;
    let session = session(&server, HttpConfig::default()).await;
    let mut statement = session.statement();
    statement
        .spec()
        .sql("PUT")
        .volume_allowed_paths(Some(Vec::new()))
        .volume_input(Some(Bytes::from_static(b"caller bytes")));
    statement.execute().await.unwrap();
    let error = statement.execute().await.err().unwrap();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn async_results_of_one_execution_share_one_transfer() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("download");
    mount_object(&server, Duration::ZERO, 1).await;
    mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
    let session = session(&server, HttpConfig::default()).await;
    let mut statement = session.statement();
    statement
        .spec()
        .sql("GET")
        .volume_allowed_paths(paths(dir.path()));
    let executed = statement.submit().await.unwrap();
    let reader = executed.reader().unwrap();
    executed.await_result().await.unwrap();
    reader.fetch_result().await.unwrap();
    assert_eq!(std::fs::read(&destination).unwrap(), b"data");
}

#[tokio::test]
async fn a_dropped_reader_call_leaves_the_transfer_to_the_owner() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("download");
    mount_object(&server, Duration::from_millis(500), 1).await;
    mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
    let session = session(&server, HttpConfig::default()).await;
    let mut statement = session.statement();
    statement
        .spec()
        .sql("GET")
        .volume_allowed_paths(paths(dir.path()));
    let executed = statement.submit().await.unwrap();
    let reader = executed.reader().unwrap();
    tokio::select! {
        result = reader.await_result() => panic!("the reader finished early: {:?}", result.err()),
        () = object_requested(&server) => {}
    }
    executed.await_result().await.unwrap();
    assert_eq!(std::fs::read(&destination).unwrap(), b"data");
}

#[tokio::test]
async fn a_failed_transfer_closes_the_server_statement() {
    for direct in [false, true] {
        let server = MockServer::start().await;
        let (root, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let destination = elsewhere.path().join("download");
        mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
        let session = session(&server, HttpConfig::default()).await;
        let mut statement = session.statement();
        statement
            .spec()
            .sql("GET")
            .volume_allowed_paths(paths(root.path()));
        let failed = if direct {
            statement.execute_direct().await.is_err()
        } else {
            statement.execute().await.is_err()
        };
        assert!(failed, "a GET outside the allowed root fails");
        drop(statement);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|request| {
                    request.method.as_str() == "DELETE"
                        && request.url.path() == "/api/2.0/sql/statements/stmt-volume"
                })
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no CloseStatement (direct={direct})"));
    }
}

#[tokio::test]
async fn an_attached_handle_transfers_with_the_session_paths() {
    for with_session_paths in [false, true] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        mount_object(&server, Duration::ZERO, u64::from(with_session_paths)).await;
        mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
        let session_paths = paths(dir.path()).filter(|_| with_session_paths);
        let session = session_with_paths(&server, HttpConfig::default(), session_paths).await;
        let attached = session.attach_async_statement("stmt-volume").await.unwrap();
        let mut observed = attached.fetch_result().await.unwrap();
        assert!(observed.is_volume_operation());
        assert_eq!(instruction_rows(&mut observed).await, 1);
        assert_eq!(destination.exists(), with_session_paths);
    }
}

#[tokio::test]
async fn cancellers_and_session_close_stop_a_running_transfer() {
    for case in [
        "statement canceller",
        "async canceller",
        "async handle",
        "async close",
        "owner dropped",
        "statement close",
        "statement dropped",
        "re-execute",
        "session close",
    ] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        mount_object(&server, Duration::from_secs(30), 1).await;
        mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
        let session = session(&server, HttpConfig::default()).await;
        let mut statement = session.statement();
        statement
            .spec()
            .sql("GET")
            .volume_allowed_paths(paths(dir.path()));
        let execution = async {
            match case {
                "statement canceller" => {
                    let canceller = statement.canceller();
                    let stop = async {
                        object_requested(&server).await;
                        canceller.cancel().await.unwrap();
                    };
                    tokio::join!(statement.execute(), stop).0.map(drop)
                }
                "async canceller" | "async handle" | "async close" => {
                    let executed = statement.submit().await.unwrap();
                    let canceller = executed.canceller();
                    let stop = async {
                        object_requested(&server).await;
                        let _ = match case {
                            "async handle" => executed.cancel().await,
                            "async close" => ExecutedStatementHandle::close(&executed).await,
                            _ => canceller.cancel().await,
                        };
                    };
                    tokio::join!(executed.await_result(), stop).0.map(drop)
                }
                "owner dropped" => {
                    let executed = statement.submit().await.unwrap();
                    let reader = executed.reader().unwrap();
                    let server = &server;
                    let stop = async move {
                        object_requested(server).await;
                        drop(executed);
                    };
                    tokio::join!(reader.fetch_result(), stop).0.map(drop)
                }
                "statement close" | "statement dropped" | "re-execute" => {
                    let executed = statement.submit().await.unwrap();
                    let stop = async {
                        object_requested(&server).await;
                        match case {
                            "statement close" => statement.close().await.unwrap(),
                            "statement dropped" => drop(statement),
                            _ => {
                                statement.spec().volume_allowed_paths(None);
                                statement.execute().await.unwrap();
                            }
                        }
                    };
                    tokio::join!(executed.await_result(), stop).0.map(drop)
                }
                _ => {
                    let stop = async {
                        object_requested(&server).await;
                        session.close().await.unwrap();
                    };
                    tokio::join!(statement.execute(), stop).0.map(drop)
                }
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(10), execution)
            .await
            .unwrap();
        assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled, "{case}");
        assert!(!destination.exists(), "{case}");
        // The server already finished the statement, so an async cancel only
        // stops the transfer.
        if matches!(case, "async canceller" | "async handle") {
            let cancels = server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|request| request.url.path().ends_with("/cancel"))
                .count();
            assert_eq!(cancels, 0, "{case}");
        }
    }
}

#[tokio::test]
async fn the_sql_request_timeout_is_the_transfer_idle_limit() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("download");
    mount_object(&server, Duration::from_secs(2), 1).await;
    mount_volume_result(&server, "GET", destination.to_str().unwrap(), true).await;
    let mut http = HttpConfig::default();
    http.request_timeout = Duration::from_secs(1);
    http.retry_max_retries = 0;
    let session = session(&server, http).await;
    let mut statement = session.statement();
    statement
        .spec()
        .sql("GET")
        .volume_allowed_paths(paths(dir.path()));
    let Err(error) = statement.execute().await else {
        panic!("a stalled transfer succeeded");
    };
    assert!(
        error.message.contains("made no progress"),
        "{}",
        error.message
    );
}
