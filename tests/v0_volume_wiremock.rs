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

//! Volume completion through sessions and statements, against a mock server.

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use base64::{engine::general_purpose::STANDARD, Engine};
use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, ErrorCode, ExecutedStatementHandle, HttpConfig, Session,
    VolumeCompletion, VolumeOptions,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn session(server: &MockServer, http: HttpConfig) -> Session {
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
        .open()
        .await
        .unwrap()
}

/// Answers every statement with a GET instruction for `local`.
async fn mount_volume_result(server: &MockServer, local: &Path, marked: bool) {
    let batch = RecordBatch::try_from_iter([
        (
            "operation",
            Arc::new(StringArray::from(vec!["GET"])) as ArrayRef,
        ),
        (
            "presignedUrl",
            Arc::new(StringArray::from(vec![format!("{}/object", server.uri())])) as _,
        ),
        ("headers", Arc::new(StringArray::from(vec!["{}"])) as _),
        (
            "localFile",
            Arc::new(StringArray::from(vec![local.to_str().unwrap()])) as _,
        ),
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
            json!({"name": field.name(), "type_name": "STRING", "type_text": "STRING", "position": position})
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

#[tokio::test]
async fn sync_volume_result_completes_once_and_keeps_its_row() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("download");
    mount_object(&server, Duration::ZERO, 1).await;
    mount_volume_result(&server, &destination, true).await;
    let session = session(&server, HttpConfig::default()).await;
    let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
    let mut statement = session.statement();
    statement.spec().sql("GET");
    let mut executed = statement.execute().await.unwrap();
    // Completion outlives its parent statement.
    drop(statement);
    let stream = executed.result_stream_mut();
    assert!(stream.is_volume_operation());
    for _ in 0..2 {
        assert_eq!(
            stream
                .complete_volume_operation(&options, None)
                .await
                .unwrap(),
            VolumeCompletion::Completed
        );
    }
    assert_eq!(std::fs::read(&destination).unwrap(), b"data");
    match stream.next_batch().await.unwrap().unwrap() {
        databricks_sql_kernel::ResultBatch::Arrow(row) => assert_eq!(row.num_rows(), 1),
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn only_marked_results_transfer_and_only_before_rows_are_read() {
    for marked in [false, true] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        mount_object(&server, Duration::ZERO, 0).await;
        mount_volume_result(&server, &dir.path().join("download"), marked).await;
        let session = session(&server, HttpConfig::default()).await;
        let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
        let mut statement = session.statement();
        statement.spec().sql("GET");
        let mut executed = statement.execute().await.unwrap();
        let stream = executed.result_stream_mut();
        if marked {
            // First with the instruction row current, then with the stream exhausted.
            for _ in 0..2 {
                stream.next_batch().await.unwrap();
                let error = stream
                    .complete_volume_operation(&options, None)
                    .await
                    .unwrap_err();
                assert!(error.message.contains("before reading result rows"));
            }
        } else {
            assert_eq!(
                stream
                    .complete_volume_operation(&options, None)
                    .await
                    .unwrap(),
                VolumeCompletion::NotVolume
            );
        }
    }
}

#[tokio::test]
async fn async_result_streams_share_one_transfer() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    mount_object(&server, Duration::ZERO, 1).await;
    mount_volume_result(&server, &dir.path().join("download"), true).await;
    let session = session(&server, HttpConfig::default()).await;
    let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
    let mut statement = session.statement();
    statement.spec().sql("GET");
    let executed = statement.submit().await.unwrap();
    let reader = executed.reader().unwrap();
    let mut owner = executed.await_result().await.unwrap();
    let mut other = reader.fetch_result().await.unwrap();
    for stream in [&mut owner, &mut other] {
        assert_eq!(
            stream
                .complete_volume_operation(&options, None)
                .await
                .unwrap(),
            VolumeCompletion::Completed
        );
    }
    // A handle that only observes the statement must not transfer.
    let attached = session.attach_async_statement("stmt-volume").await.unwrap();
    let mut observed = attached.fetch_result().await.unwrap();
    assert!(observed.is_volume_operation());
    let error = observed
        .complete_volume_operation(&options, None)
        .await
        .unwrap_err();
    assert!(error.message.contains("statement that submitted them"));
}

#[tokio::test]
async fn cancellers_and_session_close_stop_a_running_transfer() {
    for case in [
        "statement canceller",
        "async canceller",
        "async handle",
        "session close",
    ] {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        mount_object(&server, Duration::from_secs(30), 1).await;
        mount_volume_result(&server, &destination, true).await;
        let session = session(&server, HttpConfig::default()).await;
        let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
        let mut statement = session.statement();
        statement.spec().sql("GET");
        let completion = async {
            match case {
                "statement canceller" => {
                    let canceller = statement.canceller();
                    let mut executed = statement.execute().await.unwrap();
                    let stop = async {
                        object_requested(&server).await;
                        canceller.cancel().await.unwrap();
                    };
                    let complete = executed
                        .result_stream_mut()
                        .complete_volume_operation(&options, None);
                    tokio::join!(complete, stop).0
                }
                "async canceller" | "async handle" => {
                    let executed = statement.submit().await.unwrap();
                    let canceller = executed.canceller();
                    let mut stream = executed.await_result().await.unwrap();
                    // The transfer outlives its parent statement and, for the
                    // canceller, the handle too.
                    drop(statement);
                    let executed = (case == "async handle").then_some(executed);
                    let stop = async {
                        object_requested(&server).await;
                        let error = match &executed {
                            Some(executed) => executed.cancel().await,
                            None => canceller.cancel().await,
                        }
                        .unwrap_err();
                        assert_eq!(error.code, ErrorCode::InvalidStatementHandle);
                    };
                    tokio::join!(stream.complete_volume_operation(&options, None), stop).0
                }
                _ => {
                    let mut executed = statement.execute().await.unwrap();
                    let stop = async {
                        object_requested(&server).await;
                        session.close().await.unwrap();
                    };
                    let complete = executed
                        .result_stream_mut()
                        .complete_volume_operation(&options, None);
                    tokio::join!(complete, stop).0
                }
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(10), completion)
            .await
            .unwrap();
        assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled, "{case}");
        assert!(!destination.exists(), "{case}");
    }
}

#[tokio::test]
async fn storage_transfer_is_not_bound_by_the_sql_request_timeout() {
    let server = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    mount_object(&server, Duration::from_secs(2), 1).await;
    mount_volume_result(&server, &dir.path().join("download"), true).await;
    let mut http = HttpConfig::default();
    http.request_timeout = Duration::from_secs(1);
    let session = session(&server, http).await;
    let mut statement = session.statement();
    statement.spec().sql("GET");
    let mut executed = statement.execute().await.unwrap();
    let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
    assert_eq!(
        executed
            .result_stream_mut()
            .complete_volume_operation(&options, None)
            .await
            .unwrap(),
        VolumeCompletion::Completed
    );
}
