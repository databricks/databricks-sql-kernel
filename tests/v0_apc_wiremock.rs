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

//! P1 APC behavior through public Rust and C entry points. These fixtures prove
//! client routing and fail-closed behavior, not deployed ODBC admission.

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use base64::{engine::general_purpose::STANDARD, Engine};
use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, ErrorCode, ExecutedStatementHandle, HttpConfig, Identifier,
    LikePattern, ResultBatch, ResultConfig, Session, StatementStatus, TypedValue,
};
use serde_json::{json, Value};
use std::io::Write;
use std::sync::Arc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TARGET_KEY: &str = "backend_compute.all_purpose_cluster_compute.cluster_id";

async fn server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/sessions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-databricks-rt-session", "true")
                .set_body_json(
                    json!({"session_id":"raw-session", "negotiated_protocol_version":42250}),
                ),
        )
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    server
}

async fn open(server: &MockServer, download: bool) -> Session {
    open_with_http(server, download, HttpConfig::default()).await
}

async fn open_with_http(server: &MockServer, download: bool, http: HttpConfig) -> Session {
    let mut results = ResultConfig::default();
    results.cloudfetch_enabled = download;
    Session::builder()
        .connection(
            ConnectionConfig::from_http_path(server.uri(), "/sql/protocolv1/o/123/cluster-1")
                .unwrap(),
        )
        .auth(AuthConfig::Pat {
            token: "test-token".into(),
            identity_federation_client_id: None,
        })
        .result(results)
        .http(http)
        .session_conf(std::collections::HashMap::from([(
            "TIMEZONE".into(),
            "UTC".into(),
        )]))
        .open()
        .await
        .unwrap()
}

fn inline(values: Vec<Option<i64>>, format: &str, compressed: bool) -> Value {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let rows = values.len();
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
    let mut schema_bytes = Vec::new();
    StreamWriter::try_new(&mut schema_bytes, &schema)
        .unwrap()
        .finish()
        .unwrap();
    let schema_length = schema_bytes.len() - 8;
    schema_bytes.truncate(schema_length);
    let mut stream = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut stream, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let mut payload = if format == "ARROW_BATCH" {
        stream[schema_length..stream.len() - 8].to_vec()
    } else {
        stream
    };
    if compressed {
        let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
        encoder.write_all(&payload).unwrap();
        payload = encoder.finish().unwrap();
    }
    let result = if format == "ARROW_BATCH" {
        json!({"chunk_index":0,"row_offset":0,"row_count":rows,
            "arrow_batches":[{"batch":STANDARD.encode(payload),"row_count":rows}]})
    } else {
        json!({"chunk_index":0,"row_offset":0,"row_count":rows,"attachment":STANDARD.encode(payload)})
    };
    json!({
        "statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
        "manifest":{
            "format":format,
            "arrow_schema":STANDARD.encode(schema_bytes),
            "schema":{"column_count":1,"columns":[{"name":"value","type_name":"BIGINT","type_text":"BIGINT","position":0}]},
            "result_compression":if compressed {"LZ4_FRAME"} else {"NONE"}
        },
        "result":result
    })
}

async fn execute_body(server: &MockServer, body: Value) {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

#[test]
fn target_paths_are_strict_and_errors_do_not_echo_input() {
    for path in [
        "o/123/cluster-1",
        "/o/123/cluster-1",
        "sql/protocolv1/o/123/cluster-1",
        "/sql/protocolv1/o/123/cluster-1",
        "/SQL/ProtocolV1/O/123/Cluster_1",
        "O/123/Cluster_1",
    ] {
        let config = ConnectionConfig::from_http_path("example.invalid", path).unwrap();
        assert!(config.warehouse_id.is_empty());
        assert_eq!(config.org_id.as_deref(), Some("123"));
    }
    for path in [
        "/o//secret",
        "/o/123/",
        "/o/123/secret/extra",
        "/o/123/cluster-1/",
        "/SQL/ProtocolV1/O/123/Cluster_1/",
        "/o/123/secret?o=456",
        "/o/123/secret#fragment",
        "/cliservice",
        "/o/123/cliservice",
        "/o/123/CLISERVICE",
        "/o/123/secret//",
        "//o/123/secret",
        "/o/123/secret%2Fextra",
        "/o/123/..",
        "/o/123/secret\r\nauthorization: Bearer token",
        "/SQL/PROTOCOLV1/O//secret",
    ] {
        let error = ConnectionConfig::from_http_path("example.invalid", path).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert_eq!(error.sql_state.as_deref(), Some("HY009"));
        assert!(!error.message.contains("secret"));
        assert!(!error.message.contains(path));
    }
    let warehouse =
        ConnectionConfig::from_http_path("example.invalid", "/sql/1.0/endpoints/wh?o=123").unwrap();
    assert_eq!(warehouse.warehouse_id, "wh");
}

#[tokio::test]
async fn deferred_builder_path_errors_preserve_structural_diagnostics() {
    let server = server().await;
    for path in [
        "/o/123/sensitive/extra",
        "/o/123/cluster-1/",
        "o/123/cluster-1/",
        "/SQL/ProtocolV1/O/123/Cluster_1/",
        "SQL/ProtocolV1/O/123/Cluster_1/",
    ] {
        let error = Session::builder()
            .http_path(server.uri(), path)
            .auth(AuthConfig::Pat {
                token: "test-token".into(),
                identity_federation_client_id: None,
            })
            .open()
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert_eq!(error.sql_state.as_deref(), Some("HY009"));
        assert!(!error.message.contains("sensitive"));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn ambiguous_apc_configuration_is_rejected_before_network_access() {
    let server = server().await;
    for change in [0, 1, 2] {
        let mut connection =
            ConnectionConfig::from_http_path(server.uri(), "/o/123/cluster-1").unwrap();
        match change {
            0 => connection.warehouse_id = "ambiguous-warehouse".into(),
            1 => connection.org_id = None,
            _ => connection.org_id = Some("secret\r\ninjected-header: token".into()),
        }
        let error = Session::builder()
            .connection(connection)
            .auth(AuthConfig::Pat {
                token: "test-token".into(),
                identity_federation_client_id: None,
            })
            .open()
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert_eq!(error.sql_state.as_deref(), Some("HY009"));
        assert!(!error.message.contains("secret"));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn oversized_apc_sql_is_dispatched_and_preserves_server_errors() {
    let server = server().await;
    let session = open(&server, true).await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error_code":"SQL_TEXT_TOO_LARGE", "message":"server SQL limit", "sql_state":"HY090"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let sql = "x".repeat(16 * 1024 * 1024 + 1);
    let mut statement = session.statement();
    statement.spec().sql(sql.clone());
    let error = statement
        .execute()
        .await
        .err()
        .expect("server must enforce its limit");
    assert_eq!(error.error_code.as_deref(), Some("SQL_TEXT_TOO_LARGE"));
    assert_eq!(error.sql_state.as_deref(), Some("HY090"));
    assert!(error.message.contains("server SQL limit"));
    let requests = server.received_requests().await.unwrap();
    let request = requests
        .iter()
        .find(|request| {
            request.method.as_str() == "POST" && request.url.path() == "/api/2.0/sql/statements"
        })
        .unwrap();
    assert_eq!(request.body_json::<Value>().unwrap()["statement"], sql);
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn actual_inline_batches_ignore_deprecated_totals() {
    for format in ["ARROW_BATCH", "ARROW_STREAM"] {
        for total in [None, Some(0), Some(99)] {
            let server = server().await;
            let session = open(&server, false).await;
            let mut body = inline(vec![Some(7), None, Some(9)], format, false);
            // Contradictory deprecated chunk metadata must not drive P1 delivery.
            body["manifest"]["chunks"] = json!([
                {"chunk_index":91,"row_offset":500,"row_count":0}
            ]);
            if let Some(total) = total {
                body["manifest"]["total_chunk_count"] = json!(total);
                body["manifest"]["total_row_count"] = json!(total);
            }
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value").row_limit(Some(3));
            let mut executed = statement.execute().await.unwrap();
            let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap() else {
                panic!("expected Arrow batch")
            };
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values.len(), 3, "{format} {total:?}");
            assert_eq!(values.value(0), 7);
            assert!(values.is_null(1));
            assert_eq!(values.value(2), 9);
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
            let requests = server.received_requests().await.unwrap();
            let create: Value = requests
                .iter()
                .find(|r| r.url.path() == "/api/2.0/sql/sessions" && r.method.as_str() == "POST")
                .unwrap()
                .body_json()
                .unwrap();
            assert_eq!(
                create["backend_compute"]["all_purpose_cluster_compute"]["cluster_id"],
                "cluster-1"
            );
            assert!(create.get("warehouse_id").is_none());
            assert!(create.get("execution_mode").is_none());
            assert_eq!(create["session_confs"]["can_cloud_download"], "false");
            assert_eq!(create["session_confs"]["TIMEZONE"], "UTC");
            let execute = requests
                .iter()
                .find(|r| r.url.path() == "/api/2.0/sql/statements" && r.method.as_str() == "POST")
                .unwrap();
            let body: Value = execute.body_json().unwrap();
            assert_eq!(body["format"], "ARROW_BATCH");
            // P1 cannot decode compressed APC batches, even with default LZ4 enabled.
            assert_eq!(body["result_compression"], "NONE");
            assert_eq!(body["disposition"], "INLINE_OR_EXTERNAL_LINKS");
            assert_eq!(body["session_id"], "raw-session");
            assert_eq!(body["row_limit"], 3);
            assert_eq!(body["backend_compute"], create["backend_compute"]);
            for absent in [
                "warehouse_id",
                "wait_timeout",
                "statements",
                "parameters",
                "parameter_sets",
            ] {
                assert!(body.get(absent).is_none(), "{absent}");
            }
            assert_eq!(execute.headers.get("x-databricks-org-id").unwrap(), "123");
            assert_eq!(
                execute.headers.get("authorization").unwrap(),
                "Bearer test-token"
            );
            for request in requests.iter().filter(|r| r.method.as_str() == "DELETE") {
                assert!(request.body.is_empty());
                assert_eq!(
                    request
                        .url
                        .query_pairs()
                        .filter(|(k, _)| k == TARGET_KEY)
                        .collect::<Vec<_>>(),
                    vec![(TARGET_KEY.into(), "cluster-1".into())]
                );
            }
            assert!(!requests.iter().any(
                |r| r.url.path().contains("/warehouses/") || r.url.path().ends_with("/status")
            ));
        }
    }
}

#[tokio::test]
async fn optional_native_row_count_never_overrides_decoded_rows() {
    for row_count in [None, Some(3), Some(0), Some(-1)] {
        let server = server().await;
        let session = open(&server, true).await;
        let mut body = inline(vec![Some(7), None, Some(9)], "ARROW_BATCH", false);
        let native = &mut body["result"]["arrow_batches"][0];
        match row_count {
            Some(count) => native["row_count"] = json!(count),
            None => {
                native.as_object_mut().unwrap().remove("row_count");
            }
        }
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT value");
        let mut executed = statement
            .execute()
            .await
            .expect("informational counts must not reject usable Arrow");
        let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap() else {
            panic!("expected Arrow batch")
        };
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some(7), None, Some(9)]
        );
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn arrow_stream_counts_and_positions_are_informational() {
    for values in [vec![Some(7), None, Some(9)], vec![]] {
        let actual = values.len() as i64;
        for (row_count, row_offset, chunk_index) in [
            (None, None, None),
            (Some(actual), Some(0), Some(0)),
            (Some(actual + 1), Some(0), Some(0)),
            (Some(0), Some(0), Some(0)),
            (Some(-1), Some(0), Some(0)),
            (Some(actual), Some(1), Some(0)),
            (Some(actual), Some(-1), Some(0)),
            (Some(actual), Some(0), Some(1)),
            (Some(actual), Some(0), Some(-1)),
        ] {
            let server = server().await;
            let session = open(&server, true).await;
            let mut body = inline(values.clone(), "ARROW_STREAM", false);
            for (name, value) in [
                ("row_count", row_count),
                ("row_offset", row_offset),
                ("chunk_index", chunk_index),
            ] {
                match value {
                    Some(value) => body["result"][name] = json!(value),
                    None => {
                        body["result"].as_object_mut().unwrap().remove(name);
                    }
                }
            }
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let mut executed = statement
                .execute()
                .await
                .expect("informational metadata must preserve rows");
            let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap() else {
                panic!("expected Arrow batch")
            };
            let decoded = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(decoded.iter().collect::<Vec<_>>(), values);
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn decoded_zero_rows_and_genuine_resultless_are_distinct() {
    for (sql, body) in [
        (
            "SELECT value WHERE false",
            inline(vec![], "ARROW_BATCH", false),
        ),
        (
            "UPDATE t SET value = 1",
            json!({"statement_id":"raw-statement","status":{"state":"CLOSED","num_modified_rows":17}}),
        ),
        (
            "DELETE FROM t WHERE false",
            json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED","num_modified_rows":0},"result":{"row_count":0,"row_offset":0,"chunk_index":0}}),
        ),
        (
            "CREATE TABLE t (value BIGINT)",
            json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}}}),
        ),
        (
            "DROP TABLE t",
            json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}},"result":{"row_count":0,"row_offset":0,"chunk_index":0}}),
        ),
    ] {
        let expected_columns = usize::from(body["result"].get("arrow_batches").is_some());
        let modified_rows = body["status"]["num_modified_rows"].as_i64();
        let server = server().await;
        let session = open(&server, true).await;
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql(sql);
        let mut executed = statement.execute().await.unwrap();
        assert_eq!(executed.schema().fields().len(), expected_columns);
        assert_eq!(executed.num_modified_rows(), modified_rows);
        if expected_columns != 0 {
            let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap() else {
                panic!("expected Arrow batch")
            };
            assert_eq!(batch.num_rows(), 0);
        }
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn resultless_success_needs_no_informational_manifest_or_dml_signal() {
    for state in ["SUCCEEDED", "CLOSED"] {
        for (manifest, result, modified_rows) in [
            (None, None, None),
            (None, Some(json!({"row_count":0})), None),
            (None, Some(json!({"data_array":[],"row_count":0})), None),
            (None, Some(json!({"data_array":[],"row_count":0})), Some(0)),
            (
                Some(json!({"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}})),
                Some(json!({"data_array":[],"row_count":0})),
                None,
            ),
        ] {
            let server = server().await;
            let session = open(&server, true).await;
            let mut body = json!({"statement_id":"raw-statement","status":{"state":state}});
            if let Some(manifest) = manifest {
                body["manifest"] = manifest;
            }
            if let Some(result) = result {
                body["result"] = result;
            }
            if let Some(count) = modified_rows {
                body["status"]["num_modified_rows"] = json!(count);
            }
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("resultless command");
            let mut executed = statement.execute().await.unwrap();
            assert!(executed.schema().fields().is_empty());
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn unbound_direct_execution_and_lazy_describe_keep_ordinary_sql_classification() {
    use databricks_sql_kernel::DirectStatement;

    let server = server().await;
    let session = open(&server, true).await;
    execute_body(&server, inline(vec![Some(42)], "ARROW_BATCH", false)).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT 42");
    let DirectStatement::Completed(mut executed) = statement.execute_direct().await.unwrap() else {
        panic!("initial terminal response must be ready");
    };
    assert!(executed.next_batch().await.unwrap().is_some());
    executed.close().await.unwrap();
    statement.spec().sql("DESCRIBE QUERY SELECT '?'");
    let described = statement.execute().await.unwrap();
    described.close().await.unwrap();
    statement.close().await.unwrap();
    session.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let submits: Vec<_> = requests
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
        .collect();
    assert_eq!(submits.len(), 2, "no eager describe or SQL replay");
    assert_eq!(
        submits[1].body_json::<Value>().unwrap()["statement"],
        "DESCRIBE QUERY SELECT '?'"
    );
    for request in submits {
        assert!(!request
            .headers
            .contains_key("x-databricks-metadata-operation-type"));
        assert!(!request
            .headers
            .contains_key("x-databricks-require-thrift-native-metadata"));
        assert!(!request
            .headers
            .contains_key("x-databricks-sea-can-run-fully-sync"));
        assert!(request
            .body_json::<Value>()
            .unwrap()
            .get("wait_timeout")
            .is_none());
    }
    assert!(!requests.iter().any(|r| r.method.as_str() == "GET"));
}

#[tokio::test]
async fn resultless_success_ignores_initial_count_and_position_hints() {
    for manifest in [
        None,
        Some(json!({"format":"ARROW_BATCH", "schema":{"column_count":0,"columns":[]}})),
    ] {
        for (field, value) in [
            ("row_count", 1),
            ("row_count", -1),
            ("row_offset", 1),
            ("row_offset", -1),
            ("chunk_index", 1),
            ("chunk_index", -1),
        ] {
            let server = server().await;
            let session = open(&server, false).await;
            let mut body = json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"}, "result":{"row_count":0,"row_offset":0,"chunk_index":0}});
            if let Some(manifest) = &manifest {
                body["manifest"] = manifest.clone();
            }
            body["result"][field] = json!(value);
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("resultless command");
            let mut executed = statement.execute().await.unwrap();
            assert!(
                executed.next_batch().await.unwrap().is_none(),
                "{field}={value}"
            );
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn apc_session_requires_an_addressable_session_id() {
    for body in [json!({}), json!({"session_id":""})] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        let error = Session::builder()
            .connection(ConnectionConfig::from_http_path(server.uri(), "/o/123/cluster-1").unwrap())
            .auth(AuthConfig::Pat {
                token: "test-token".into(),
                identity_federation_client_id: None,
            })
            .open()
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::DataLoss);
        assert_eq!(error.sql_state.as_deref(), Some("HY000"));
    }
}

#[tokio::test]
async fn apc_submit_requires_an_id_but_polls_need_not_echo_it() {
    for state in ["PENDING", "RUNNING", "SUCCEEDED", "CLOSED"] {
        for statement_id in [None, Some("")] {
            for poll in [false, true] {
                let server = server().await;
                let session = open(&server, true).await;
                let mut body = json!({"status":{"state":state}});
                if let Some(id) = statement_id {
                    body["statement_id"] = json!(id);
                }
                if poll {
                    execute_body(
                        &server,
                        json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
                    )
                    .await;
                    Mock::given(method("GET"))
                        .and(path("/api/2.0/sql/statements/raw-statement"))
                        .respond_with(ResponseTemplate::new(200).set_body_json(body))
                        .expect(1)
                        .mount(&server)
                        .await;
                } else {
                    execute_body(&server, body).await;
                }
                let mut statement = session.statement();
                statement.spec().sql("SELECT 42");
                if poll {
                    let executed = statement.submit().await.unwrap();
                    let status = executed
                        .status()
                        .await
                        .expect("poll already knows its statement ID");
                    assert!(matches!(
                        (state, status),
                        ("PENDING", StatementStatus::Pending)
                            | ("RUNNING", StatementStatus::Running)
                            | ("SUCCEEDED", StatementStatus::Succeeded)
                            | ("CLOSED", StatementStatus::Closed)
                    ));
                    executed.close().await.unwrap();
                } else {
                    let error = statement
                        .submit()
                        .await
                        .err()
                        .expect("submit needs an addressable statement ID");
                    assert_eq!(error.code, ErrorCode::DataLoss, "{state}, {statement_id:?}");
                    assert_eq!(error.sql_state.as_deref(), Some("HY000"));
                }
                statement.close().await.unwrap();
                session.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn missing_apc_statement_id_skips_explicit_and_drop_cleanup() {
    for state in ["FAILED", "CANCELED"] {
        for explicit_close in [true, false] {
            let server = server().await;
            let session = open(&server, true).await;
            execute_body(&server, json!({"status":{"state":state,"sql_state":"42P01", "error":{"error_code":"TABLE_OR_VIEW_NOT_FOUND","message":"missing table"}, "display_message":"server terminal detail"}})).await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT missing_column");
            let executed = statement.submit().await.unwrap();
            let error = executed.fetch_result().await.err().unwrap();
            assert_eq!(
                error.code,
                if state == "FAILED" {
                    ErrorCode::SqlError
                } else {
                    ErrorCode::Cancelled
                }
            );
            if state == "FAILED" {
                assert_eq!(error.sql_state.as_deref(), Some("42P01"));
                assert_eq!(error.error_code.as_deref(), Some("TABLE_OR_VIEW_NOT_FOUND"));
            }
            assert_eq!(
                error.display_message.as_deref(),
                Some("server terminal detail")
            );
            if explicit_close {
                executed.close().await.unwrap();
            }
            drop(executed);
            statement.close().await.unwrap();
            session.close().await.unwrap();
            // Let the actual Drop cleanup task run before checking captured requests.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let requests = server.received_requests().await.unwrap();
            assert!(
                !requests
                    .iter()
                    .any(|r| r.url.path().starts_with("/api/2.0/sql/statements/")
                        && (r.method.as_str() == "DELETE" || r.url.path().ends_with("/cancel"))),
                "{state}, explicit_close={explicit_close}"
            );
            assert!(!requests.iter().any(|r| r.method.as_str() == "GET"));
        }
    }
}

#[tokio::test]
async fn missing_apc_statement_id_cancels_are_noops_and_keep_server_diagnostics() {
    for state in ["FAILED", "CANCELED"] {
        let server = server().await;
        let session = open(&server, true).await;
        execute_body(&server, json!({"status":{"state":state,"sql_state":"42P01", "error":{"error_code":"TABLE_OR_VIEW_NOT_FOUND","message":"missing table"}, "display_message":"server terminal detail"}})).await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements//cancel"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT missing_column");
        let signal = statement.canceller();
        let executed = statement.submit().await.unwrap();
        let before = executed.fetch_result().await.err().unwrap();
        executed.cancel().await.unwrap();
        executed.canceller().cancel().await.unwrap();
        assert!(!signal.cancel().await.unwrap());
        assert!(signal.statement_id().is_none());
        let after = executed.await_result().await.err().unwrap();
        assert_eq!(after.code, before.code);
        assert_eq!(after.sql_state, before.sql_state);
        assert_eq!(after.error_code, before.error_code);
        assert_eq!(after.display_message, before.display_message);
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        drop(signal);
        session.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        assert!(!requests.iter().any(|r| r.url.path().ends_with("/cancel")));
        assert!(!requests.iter().any(|r| r.method.as_str() == "DELETE"
            && r.url.path().starts_with("/api/2.0/sql/statements/")));
    }
}

#[tokio::test]
async fn initial_async_failures_reach_result_consumers_without_get() {
    for state in ["FAILED", "CANCELED"] {
        for (wait, statement_id) in [
            (false, None),
            (true, None),
            (false, Some("")),
            (true, Some("")),
        ] {
            let server = server().await;
            let session = open(&server, true).await;
            // A synchronous rejection can omit statement_id because no statement opened.
            let mut body = json!({"status":{"state":state, "sql_state":"42P01", "error":{"error_code":"TABLE_OR_VIEW_NOT_FOUND","message":"missing table"}, "display_message":"server terminal detail"}});
            if let Some(id) = statement_id {
                body["statement_id"] = json!(id);
            }
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT * FROM missing_table");
            let executed = statement.submit().await.unwrap();
            let error = if wait {
                executed.await_result().await
            } else {
                executed.fetch_result().await
            }
            .err()
            .expect("terminal failure must remain an error");
            assert_eq!(
                error.code,
                if state == "FAILED" {
                    ErrorCode::SqlError
                } else {
                    ErrorCode::Cancelled
                }
            );
            if state == "FAILED" {
                assert_eq!(error.sql_state.as_deref(), Some("42P01"));
            }
            assert_eq!(
                error.display_message.as_deref(),
                Some("server terminal detail")
            );
            assert!(!server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|r| r.method.as_str() == "GET"));
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn apc_arrow_schema_is_required_only_for_bare_batches() {
    for format in ["ARROW_BATCH", "ARROW_STREAM"] {
        for with_rows in [true, false] {
            let server = server().await;
            let session = open(&server, true).await;
            let mut body = if with_rows {
                inline(vec![Some(42)], format, false)
            } else {
                json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
                    "manifest":{"format":format, "schema":{"column_count":0,"columns":[]}}})
            };
            body["manifest"]["arrow_schema"] = json!("");
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("unbound statement");
            let result = statement.execute().await;
            if with_rows && format == "ARROW_BATCH" {
                let error = result.err().expect("bare batch needs its separate schema");
                assert_eq!(error.code, ErrorCode::DataLoss);
                assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            } else {
                let mut executed = result.expect("unused schema must not reject a usable response");
                if with_rows {
                    let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap()
                    else {
                        panic!("expected Arrow")
                    };
                    assert_eq!(batch.num_rows(), 1);
                }
                assert!(executed.next_batch().await.unwrap().is_none());
                executed.close().await.unwrap();
            }
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn usable_apc_arrow_does_not_require_exact_manifest_or_extra_field_metadata() {
    for format in ["ARROW_BATCH", "ARROW_STREAM"] {
        let mut cases = Vec::new();
        for (field, value) in [
            ("format", Value::Null),
            ("format", json!("FUTURE_ARROW_FORMAT")),
            ("format", json!("COLUMN_BASED_SET")),
            ("schema", Value::Null),
            ("schema", json!({"column_count":-1,"columns":[]})),
            (
                "schema",
                json!({"column_count":99,"columns":[{"name":"value"}]}),
            ),
            ("chunks", json!([{}])),
            ("total_row_count", json!("unused")),
            ("result_compression", json!("FUTURE_CODEC")),
        ] {
            let mut body = inline(vec![Some(7), None, Some(9)], format, false);
            if value.is_null() {
                body["manifest"].as_object_mut().unwrap().remove(field);
            } else {
                body["manifest"][field] = value;
            }
            cases.push(body);
        }
        let mut extra_data = inline(vec![Some(7), None, Some(9)], format, false);
        extra_data["result"]["data_array"] = json!([[7, null, 9]]);
        extra_data["result"]["row_count"] = json!("unused");
        extra_data["result"]["byte_count"] = json!("unused");
        extra_data["result"]["row_offset"] = json!("unused");
        extra_data["result"]["chunk_index"] = json!("unused");
        if format == "ARROW_BATCH" {
            extra_data["result"]["arrow_batches"][0]["row_count"] = json!("unused");
        }
        extra_data["future_field"] = json!({"any":"shape"});
        cases.push(extra_data);
        if format == "ARROW_STREAM" {
            let mut different_schema = Vec::new();
            StreamWriter::try_new(&mut different_schema, &Schema::empty())
                .unwrap()
                .finish()
                .unwrap();
            for schema in [
                json!(STANDARD.encode(different_schema)),
                Value::Null,
                json!("not base64"),
                json!(STANDARD.encode(b"not IPC")),
                inline(vec![Some(1)], "ARROW_STREAM", false)["result"]["attachment"].clone(),
            ] {
                let mut body = inline(vec![Some(7), None, Some(9)], format, false);
                body["manifest"]["arrow_schema"] = schema;
                cases.push(body);
            }
            let mut no_manifest = inline(vec![Some(7), None, Some(9)], format, false);
            no_manifest.as_object_mut().unwrap().remove("manifest");
            cases.push(no_manifest);
        }
        for body in cases {
            let server = server().await;
            let session = open(&server, false).await;
            execute_body(&server, body).await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let mut executed = statement.execute().await.unwrap();
            let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap() else {
                panic!("expected Arrow")
            };
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                vec![Some(7), None, Some(9)]
            );
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn schema_only_apc_arrow_stream_is_a_valid_empty_result() {
    let mut body = inline(vec![Some(1)], "ARROW_STREAM", false);
    body["result"]["attachment"] = body["manifest"]["arrow_schema"].clone();
    let server = server().await;
    let session = open(&server, false).await;
    execute_body(&server, body).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT value WHERE false");
    let mut executed = statement.execute().await.unwrap();
    assert_eq!(executed.schema().fields().len(), 1);
    assert!(executed.next_batch().await.unwrap().is_none());
    executed.close().await.unwrap();
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn unfinished_and_malformed_results_fail_before_cursor_success() {
    let good = inline(vec![Some(1)], "ARROW_BATCH", false);
    let storage = MockServer::start().await;
    let mut cases = Vec::new();
    for format in ["ARROW_BATCH", "ARROW_STREAM"] {
        cases.push((inline(vec![Some(1)], format, true), "HYC00"));
    }
    for (field, value) in [
        ("arrow_schema", Value::Null),
        ("arrow_schema", json!("")),
        ("arrow_schema", json!("not-base64")),
        ("arrow_schema", json!(STANDARD.encode(b"not IPC"))),
    ] {
        let mut body = good.clone();
        body["manifest"][field] = value;
        cases.push((body, "HY000"));
    }
    for (field, value) in [
        ("next_chunk_index", json!(1)),
        ("next_chunk_internal_link", json!("/next")),
        (
            "external_links",
            json!([{"external_link":format!("{}/signed?secret=private", storage.uri()), "expiration":"2099-01-01T00:00:00Z","chunk_index":0,"row_offset":0,"row_count":1,"byte_count":1}]),
        ),
    ] {
        let mut body = good.clone();
        body["result"][field] = value;
        cases.push((body, "HYC00"));
    }
    for manifest in [
        None,
        Some(json!({"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}})),
    ] {
        let mut body = json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},"result":{"data_array":[["x"]]}});
        if let Some(manifest) = manifest {
            body["manifest"] = manifest;
        }
        cases.push((body, "HYC00"));
    }
    let mut manifest_only = good.clone();
    manifest_only.as_object_mut().unwrap().remove("result");
    cases.push((manifest_only, "HYC00"));
    cases.push((
        json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
        "manifest":{"schema":{"columns":[{"name":"value"}]}}}),
        "HYC00",
    ));
    let mut multiple = good.clone();
    multiple["result"]["arrow_batches"]
        .as_array_mut()
        .unwrap()
        .push(good["result"]["arrow_batches"][0].clone());
    cases.push((multiple, "HYC00"));
    let mut invalid_stream = inline(vec![Some(1)], "ARROW_STREAM", false);
    invalid_stream["result"]["attachment"] = json!(STANDARD.encode(b"not IPC"));
    cases.push((invalid_stream, "HY000"));
    let mut missing_batch = good.clone();
    missing_batch["result"]["arrow_batches"][0] = json!({"row_count":1});
    cases.push((missing_batch, "HY000"));
    for (body, state) in cases {
        let server = server().await;
        let session = open(&server, false).await;
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT 1");
        let error = statement
            .execute()
            .await
            .err()
            .expect("must not return a cursor");
        assert_eq!(error.sql_state.as_deref(), Some(state), "{error:?}");
        if state == "HY000" {
            assert_eq!(error.code, ErrorCode::DataLoss);
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
        assert!(storage.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn bindings_and_catalogs_reject_before_any_statement_dispatch() {
    let server = server().await;
    let session = open(&server, true).await;
    for native in [false, true] {
        for value in [TypedValue::Int64(1), TypedValue::Binary(vec![1, 2])] {
            let mut statement = session.statement();
            statement
                .spec()
                .sql("INSERT INTO t VALUES (?)")
                .param(1, value)
                .unwrap();
            if native {
                statement.spec().add_parameter_set();
            }
            assert_eq!(
                statement
                    .execute()
                    .await
                    .err()
                    .unwrap()
                    .sql_state
                    .as_deref(),
                Some("HYC00")
            );
            assert_eq!(
                statement.submit().await.err().unwrap().sql_state.as_deref(),
                Some("HYC00")
            );
            assert_eq!(
                statement
                    .execute_direct()
                    .await
                    .err()
                    .unwrap()
                    .sql_state
                    .as_deref(),
                Some("HYC00")
            );
        }
    }
    let metadata = session.metadata();
    assert_eq!(
        metadata
            .list_catalogs()
            .await
            .err()
            .unwrap()
            .sql_state
            .as_deref(),
        Some("HYC00")
    );
    assert_eq!(
        metadata
            .primary_keys(None, None, Identifier::new("t").unwrap())
            .await
            .err()
            .unwrap()
            .sql_state
            .as_deref(),
        Some("HYC00")
    );
    assert_eq!(
        metadata
            .functions(None, None, None)
            .await
            .err()
            .unwrap()
            .sql_state
            .as_deref(),
        Some("HYC00")
    );
    let remote_calls = [
        metadata.list_schemas(None, None).await,
        metadata.list_tables(None, None, None, None).await,
        metadata.list_columns(None, None, None, None).await,
        metadata.procedures(None, None, None).await,
        metadata.procedure_columns(None, None, None, None).await,
        metadata
            .foreign_keys(
                None,
                None,
                None,
                Some(Identifier::new("catalog").unwrap()),
                Some(Identifier::new("schema").unwrap()),
                Some(Identifier::new("table").unwrap()),
            )
            .await,
        // Also cover the key path that does not need a namespace lookup.
        metadata
            .primary_keys(
                Some(Identifier::new("catalog").unwrap()),
                Some(Identifier::new("schema").unwrap()),
                Identifier::new("table").unwrap(),
            )
            .await,
    ];
    for result in remote_calls {
        assert_eq!(result.err().unwrap().sql_state.as_deref(), Some("HYC00"));
    }
    let mut local_types = metadata.type_info().await.unwrap();
    assert!(local_types.next_batch().await.unwrap().is_some());
    let mut local_tables = metadata.table_types().await.unwrap();
    assert!(local_tables.next_batch().await.unwrap().is_some());
    let mut empty_keys = metadata
        .foreign_keys(None, None, None, None, None, None)
        .await
        .unwrap();
    assert!(empty_keys.next_batch().await.unwrap().is_none());
    let mut empty = metadata
        .list_columns(None, None, Some(LikePattern::new("").unwrap()), None)
        .await
        .unwrap();
    assert!(empty.next_batch().await.unwrap().is_none());
    assert!(!server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|r| r.url.path().contains("statements")));
    session.close().await.unwrap();
}

#[tokio::test]
async fn derived_readers_keep_initial_closed_rows_without_get_or_ownership_transfer() {
    let server = server().await;
    let session = open(&server, true).await;
    let expected = vec![Some(7), None, Some(9)];
    let mut body = inline(expected.clone(), "ARROW_BATCH", false);
    body["status"]["state"] = json!("CLOSED");
    execute_body(&server, body).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT value");
    let executed = statement.submit().await.unwrap();
    let early = executed.reader().unwrap();
    let mut owner_stream = executed.fetch_result().await.unwrap();
    assert!(owner_stream.next_batch().await.unwrap().is_some());
    drop(owner_stream);
    let late = executed.reader().unwrap();
    for reader in [&early, &late, &early] {
        assert!(matches!(
            reader.status().await.unwrap(),
            StatementStatus::Closed
        ));
        let mut stream = reader.fetch_result().await.unwrap();
        let ResultBatch::Arrow(batch) = stream.next_batch().await.unwrap().unwrap() else {
            panic!("expected Arrow batch")
        };
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), expected);
        assert!(stream.next_batch().await.unwrap().is_none());
    }
    drop(early);
    // A reader's release must not invalidate the owning handle or another reader.
    assert!(matches!(
        executed.status().await.unwrap(),
        StatementStatus::Closed
    ));
    executed.close().await.unwrap();
    assert_eq!(
        late.fetch_result().await.err().unwrap().code,
        ErrorCode::InvalidStatementHandle
    );
    drop(late);
    statement.close().await.unwrap();
    session.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(!requests.iter().any(|r| r.method.as_str() == "GET"));
    assert!(!requests
        .iter()
        .any(|r| r.method.as_str() == "DELETE" && r.url.path().contains("/statements/")));
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .count(),
        1
    );
}

#[tokio::test]
async fn overlapping_polls_cannot_overwrite_terminal_status_or_payload() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for stale_state in [
        "PENDING",
        "RUNNING",
        "SUCCEEDED",
        "CLOSED",
        "FAILED",
        "CANCELED",
    ] {
        let server = server().await;
        let session = open(&server, true).await;
        execute_body(
            &server,
            json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
        )
        .await;
        let first_seen = Arc::new(tokio::sync::Notify::new());
        let received = Arc::clone(&first_seen);
        let calls = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/raw-statement"))
            .respond_with(move |_: &wiremock::Request| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    received.notify_one();
                    ResponseTemplate::new(200)
                        .set_body_json(
                            json!({"statement_id":"raw-statement","status":{"state":stale_state}}),
                        )
                        .set_delay(std::time::Duration::from_millis(100))
                } else {
                    ResponseTemplate::new(200).set_body_json(inline(
                        vec![Some(42)],
                        "ARROW_BATCH",
                        false,
                    ))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT 42");
        let executed = statement.submit().await.unwrap();
        let stale_poll = executed.status();
        tokio::pin!(stale_poll);
        tokio::select! {
            biased;
            () = first_seen.notified() => {},
            status = &mut stale_poll => panic!("first poll completed before overlap: {status:?}"),
        }
        // Leave the first future unpolled until the later response is published.
        assert!(matches!(
            executed.status().await.unwrap(),
            StatementStatus::Succeeded
        ));
        assert!(matches!(
            stale_poll.await.unwrap(),
            StatementStatus::Succeeded
        ));
        assert!(matches!(
            executed.status().await.unwrap(),
            StatementStatus::Succeeded
        ));
        let reader = executed.reader().unwrap();
        for mut stream in [
            executed.fetch_result().await.unwrap(),
            reader.fetch_result().await.unwrap(),
        ] {
            let ResultBatch::Arrow(batch) = stream.next_batch().await.unwrap().unwrap() else {
                panic!("expected retained Arrow batch")
            };
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                42
            );
            assert!(stream.next_batch().await.unwrap().is_none());
        }
        drop(reader);
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn overlapping_fetch_uses_the_first_terminal_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (winner, stale, wait) in [
        ("SUCCEEDED", "RUNNING", false),
        ("SUCCEEDED", "CLOSED", false),
        ("SUCCEEDED", "FAILED", false),
        ("SUCCEEDED", "CANCELED", false),
        ("FAILED", "SUCCEEDED", false),
        ("CANCELED", "SUCCEEDED", false),
        ("SUCCEEDED", "HTTP_400", false),
        ("SUCCEEDED", "HTTP_400", true),
    ] {
        let server = server().await;
        let session = open(&server, true).await;
        execute_body(
            &server,
            json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
        )
        .await;
        let first_seen = Arc::new(tokio::sync::Notify::new());
        let received = Arc::clone(&first_seen);
        let calls = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/raw-statement"))
            .respond_with(move |_: &wiremock::Request| {
                let state = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    received.notify_one();
                    stale
                } else {
                    winner
                };
                if state == "HTTP_400" {
                    return ResponseTemplate::new(400)
                        .set_body_json(json!({"message":"late poll failed"}));
                }
                let mut body = if state == "SUCCEEDED" {
                    inline(vec![Some(42)], "ARROW_BATCH", false)
                } else {
                    json!({"statement_id":"raw-statement","status":{"state":state}})
                };
                body["status"]["state"] = json!(state);
                ResponseTemplate::new(200).set_body_json(body)
            })
            .expect(2)
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT 42");
        let executed = statement.submit().await.unwrap();
        let stale_fetch = async {
            if wait {
                executed.await_result().await
            } else {
                executed.fetch_result().await
            }
        };
        tokio::pin!(stale_fetch);
        tokio::select! {
            biased;
            () = first_seen.notified() => {},
            _ = &mut stale_fetch => panic!("first fetch completed before overlap"),
        }
        // Keep the fetch suspended until status() publishes the winning terminal response.
        let status = executed.status().await.unwrap();
        assert_eq!(
            status.as_str(),
            match winner {
                "SUCCEEDED" => "Succeeded",
                "FAILED" => "Failed",
                _ => "Cancelled",
            }
        );
        let result = stale_fetch.await;
        let reader = executed.reader().unwrap();
        for (index, result) in [
            result,
            executed.fetch_result().await,
            reader.fetch_result().await,
        ]
        .into_iter()
        .enumerate()
        {
            if stale == "HTTP_400" && index == 0 {
                assert!(
                    result.is_err(),
                    "the failed request must still report its error"
                );
                continue;
            }
            if winner == "SUCCEEDED" {
                let mut stream =
                    result.unwrap_or_else(|error| panic!("{winner} before stale {stale}: {error}"));
                let ResultBatch::Arrow(batch) = stream.next_batch().await.unwrap().unwrap() else {
                    panic!("expected retained Arrow batch")
                };
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    42
                );
                assert!(stream.next_batch().await.unwrap().is_none());
            } else {
                let error = result.err().expect("first terminal error must survive");
                assert_eq!(
                    error.code,
                    if winner == "FAILED" {
                        ErrorCode::SqlError
                    } else {
                        ErrorCode::Cancelled
                    },
                    "{winner} before stale {stale}"
                );
            }
        }
        drop(reader);
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn pending_owner_materialization_retains_closed_rows_for_derived_readers() {
    for initial in ["PENDING", "RUNNING"] {
        for wait in [true, false] {
            let server = server().await;
            let session = open(&server, true).await;
            execute_body(
                &server,
                json!({"statement_id":"raw-statement", "status":{"state":initial}}),
            )
            .await;
            let expected = vec![Some(7), None, Some(9)];
            let mut terminal = inline(expected.clone(), "ARROW_BATCH", false);
            terminal["status"]["state"] = json!("CLOSED");
            Mock::given(method("GET"))
                .and(path("/api/2.0/sql/statements/raw-statement"))
                .respond_with(ResponseTemplate::new(200).set_body_json(terminal))
                .expect(1)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let executed = statement.submit().await.unwrap();
            let mut owner_stream = if wait {
                executed.await_result().await
            } else {
                executed.fetch_result().await
            }
            .unwrap();
            let ResultBatch::Arrow(batch) = owner_stream.next_batch().await.unwrap().unwrap()
            else {
                panic!("expected Arrow batch")
            };
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(owner_stream.next_batch().await.unwrap().is_none());
            drop(owner_stream);
            let reader = executed.reader().unwrap();
            assert!(matches!(
                reader.status().await.unwrap(),
                StatementStatus::Closed
            ));
            let mut reader_stream = reader.await_result().await.unwrap();
            let ResultBatch::Arrow(batch) = reader_stream.next_batch().await.unwrap().unwrap()
            else {
                panic!("expected Arrow batch")
            };
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(reader_stream.next_batch().await.unwrap().is_none());
            drop(reader_stream);
            drop(reader);
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r.method.as_str() == "GET")
                    .count(),
                1,
                "{initial}, wait={wait}"
            );
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r.method.as_str() == "POST"
                        && r.url.path() == "/api/2.0/sql/statements")
                    .count(),
                1
            );
            assert!(!requests
                .iter()
                .any(|r| r.method.as_str() == "DELETE" && r.url.path().contains("/statements/")));
        }
    }
}

#[tokio::test]
async fn attached_closed_apc_rows_reuse_the_initial_status_response() {
    let server = server().await;
    let session = open(&server, true).await;
    let mut body = inline(vec![Some(42)], "ARROW_BATCH", false);
    body["statement_id"] = json!("attached-closed");
    body["status"]["state"] = json!("CLOSED");
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/attached-closed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    let attached = session
        .attach_async_statement("attached-closed")
        .await
        .unwrap();
    let reader = attached.reader().unwrap();
    let mut stream = reader.await_result().await.unwrap();
    let ResultBatch::Arrow(batch) = stream.next_batch().await.unwrap().unwrap() else {
        panic!("expected Arrow batch")
    };
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        42
    );
    drop(stream);
    drop(reader);
    drop(attached);
    session.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method.as_str() == "GET")
            .count(),
        1
    );
    assert!(!requests
        .iter()
        .any(|r| r.method.as_str() == "DELETE" && r.url.path().contains("/statements/")));
}

#[tokio::test]
async fn initial_terminal_async_result_is_retained_without_polling() {
    for state in ["SUCCEEDED", "CLOSED"] {
        let server = server().await;
        let session = open(&server, true).await;
        let mut body = inline(vec![Some(42)], "ARROW_BATCH", false);
        body["status"]["state"] = json!(state);
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT 42");
        let executed = statement.submit().await.unwrap();
        assert!(matches!(
            executed.status().await.unwrap(),
            StatementStatus::Succeeded | StatementStatus::Closed
        ));
        assert!(matches!(
            executed.status().await.unwrap(),
            StatementStatus::Succeeded | StatementStatus::Closed
        ));
        let mut stream = executed.fetch_result().await.unwrap();
        let ResultBatch::Arrow(batch) = stream.next_batch().await.unwrap().unwrap() else {
            panic!("expected Arrow batch")
        };
        assert_eq!(batch.num_rows(), 1);
        assert!(stream.next_batch().await.unwrap().is_none());
        drop(stream);
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        assert!(!requests.iter().any(|r| r.method.as_str() == "GET"));
        let execute = requests
            .iter()
            .find(|r| r.url.path().ends_with("statements"))
            .unwrap();
        assert_eq!(execute.body_json::<Value>().unwrap()["wait_timeout"], "0s");
    }
}

#[tokio::test]
async fn running_status_cancel_and_close_keep_the_saved_target() {
    let server = server().await;
    let session = open(&server, true).await;
    execute_body(
        &server,
        json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/raw-statement"))
        .respond_with(ResponseTemplate::new(200).set_body_json(inline(
            vec![Some(1)],
            "ARROW_BATCH",
            false,
        )))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/raw-statement/cancel"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT 1");
    let executed = statement.submit().await.unwrap();
    executed.cancel().await.unwrap();
    assert!(matches!(
        executed.status().await.unwrap(),
        StatementStatus::Succeeded
    ));
    let mut stream = executed.fetch_result().await.unwrap();
    assert!(stream.next_batch().await.unwrap().is_some());
    drop(stream);
    executed.close().await.unwrap();
    statement.close().await.unwrap();
    session.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    for request in requests
        .iter()
        .filter(|r| r.method.as_str() == "GET" || r.method.as_str() == "DELETE")
    {
        assert!(request.body.is_empty());
        assert_eq!(
            request
                .url
                .query_pairs()
                .filter(|(k, _)| k == TARGET_KEY)
                .count(),
            1
        );
        assert_eq!(
            request
                .url
                .query_pairs()
                .find(|(k, _)| k == TARGET_KEY)
                .unwrap()
                .1,
            "cluster-1"
        );
        if request.method.as_str() == "GET" {
            assert_eq!(
                request
                    .url
                    .query_pairs()
                    .find(|(k, _)| k == "row_offset")
                    .unwrap()
                    .1,
                "0"
            );
        }
    }
    let cancel = requests
        .iter()
        .find(|r| r.url.path().ends_with("/cancel"))
        .unwrap();
    assert_eq!(
        cancel.body_json::<Value>().unwrap(),
        json!({"backend_compute":{"all_purpose_cluster_compute":{"cluster_id":"cluster-1"}}})
    );
}

#[tokio::test]
async fn apc_execute_retries_only_classified_failures_with_identical_requests() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    for (status, retry_after, should_retry) in [
        (500, false, false),
        (502, false, false),
        (503, false, false),
        (503, true, true),
        (429, false, true),
        (200, false, false),
    ] {
        let server = server().await;
        let mut http = HttpConfig::default();
        http.retry_min_wait = Duration::from_millis(1);
        http.retry_max_wait = Duration::from_millis(1);
        http.retry_max_retries = 2;
        http.request_timeout = Duration::from_millis(250);
        http.custom_headers = vec![(
            "User-Agent".into(),
            "DatabricksODBCDriverOSS/1.0 (test)".into(),
        )];
        let session = open_with_http(&server, true, http).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(move |_: &wiremock::Request| {
                if calls.fetch_add(1, Ordering::SeqCst) != 0 {
                    return ResponseTemplate::new(200).set_body_json(json!({
                        "statement_id":"raw-statement", "status":{"state":"CLOSED","num_modified_rows":1}
                    }));
                }
                let mut response = ResponseTemplate::new(status)
                    .set_body_json(json!({"message":"submit outcome is unknown"}));
                if retry_after {
                    response = response.insert_header("Retry-After", "0");
                }
                if status == 200 {
                    response = response.set_delay(Duration::from_millis(900));
                }
                response
            })
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("INSERT INTO t VALUES (1)");
        let result = statement.execute().await;
        if should_retry {
            result.unwrap().close().await.unwrap();
        } else {
            assert!(
                result.is_err(),
                "{status}: uncertain execution must not be replayed"
            );
        }
        assert_eq!(
            observed.load(Ordering::SeqCst),
            if should_retry { 2 } else { 1 }
        );
        let requests: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.url.path() == "/api/2.0/sql/statements")
            .collect();
        for request in &requests {
            assert_eq!(
                request.headers["user-agent"],
                "DatabricksODBCDriverOSS/1.0 (test)"
            );
            assert_eq!(request.headers["x-databricks-org-id"], "123");
            assert_eq!(request.body, requests[0].body);
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn apc_query_timeout_keeps_primary_diagnostic_and_targeted_cleanup_without_replay() {
    use std::time::Duration;

    let server = server().await;
    let session = open(&server, true).await;
    execute_body(
        &server,
        json!({
            "statement_id":"raw-statement", "status":{"state":"RUNNING"}
        }),
    )
    .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/raw-statement/cancel"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"message":"cleanup failed"})))
        .expect(1)
        .mount(&server)
        .await;
    let mut statement = session.statement();
    statement.spec().sql("INSERT INTO t VALUES (1)");
    assert!(!statement.canceller().cancel().await.unwrap());
    let error = statement
        .execute_with_timeout(Duration::from_millis(250))
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::Timeout);
    assert_eq!(error.sql_state.as_deref(), Some("HYT00"));
    assert_eq!(error.query_id.as_deref(), Some("raw-statement"));
    assert!(!error.message.contains("cleanup failed"));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if server.received_requests().await.unwrap().iter().any(|r| {
                r.method.as_str() == "DELETE"
                    && r.url.path() == "/api/2.0/sql/statements/raw-statement"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("bounded cleanup must run");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .count(),
        1
    );
    let cancel = requests
        .iter()
        .find(|r| r.url.path().ends_with("/cancel"))
        .unwrap();
    assert_eq!(
        cancel.body_json::<Value>().unwrap(),
        json!({
            "backend_compute":{"all_purpose_cluster_compute":{"cluster_id":"cluster-1"}}
        })
    );
    let close = requests
        .iter()
        .find(|r| r.method.as_str() == "DELETE")
        .unwrap();
    assert!(close.body.is_empty());
    assert_eq!(
        close
            .url
            .query_pairs()
            .find(|(key, _)| key == TARGET_KEY)
            .unwrap()
            .1,
        "cluster-1"
    );
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[test]
fn c_abi_reports_frozen_target_locally_and_checks_nulls() {
    use databricks_sql_kernel::c_abi::error::{kernel_get_last_error, KernelError};
    use databricks_sql_kernel::c_abi::session::*;
    use databricks_sql_kernel::c_abi::statement::*;
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::{CStr, CString};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(server());
    runtime.block_on(async {
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/wh/sessions"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"session_id":"warehouse-session"})),
            )
            .mount(&server)
            .await;
    });
    for apc in [true, false] {
        let before = runtime.block_on(server.received_requests()).unwrap().len();
        unsafe {
            let mut out = !apc;
            assert_eq!(
                kernel_session_is_all_purpose_cluster(std::ptr::null(), &mut out),
                KernelStatusCode::InvalidArgument
            );
            let mut config = std::ptr::null_mut();
            assert_eq!(
                kernel_session_config_new(&mut config),
                KernelStatusCode::Success
            );
            let host = CString::new(server.uri()).unwrap();
            let path = CString::new("/o/123/cluster-1").unwrap();
            let token = CString::new("test-token").unwrap();
            let status = if apc {
                kernel_session_config_set_http_path(config, host.as_ptr(), path.as_ptr())
            } else {
                let warehouse = CString::new("wh").unwrap();
                kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr())
            };
            assert_eq!(status, KernelStatusCode::Success);
            assert_eq!(
                kernel_session_config_set_auth_pat(config, token.as_ptr()),
                KernelStatusCode::Success
            );
            let mut session = std::ptr::null_mut();
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_is_all_purpose_cluster(session, std::ptr::null_mut()),
                KernelStatusCode::InvalidArgument
            );
            for _ in 0..2 {
                assert_eq!(
                    kernel_session_is_all_purpose_cluster(session, &mut out),
                    KernelStatusCode::Success
                );
                assert_eq!(out, apc);
            }
            if apc {
                let mut statement = std::ptr::null_mut();
                assert_eq!(
                    kernel_session_new_statement(session, &mut statement),
                    KernelStatusCode::Success
                );
                let sql = CString::new("INSERT INTO t VALUES (?)").unwrap();
                assert_eq!(
                    kernel_statement_set_sql(statement, sql.as_ptr()),
                    KernelStatusCode::Success
                );
                assert_eq!(
                    kernel_statement_bind_int64(statement, 1, 7),
                    KernelStatusCode::Success
                );
                let mut executed = std::ptr::null_mut();
                assert_ne!(
                    kernel_statement_execute(statement, &mut executed),
                    KernelStatusCode::Success
                );
                assert!(executed.is_null());
                let mut error = std::mem::MaybeUninit::<KernelError>::uninit();
                assert!(kernel_get_last_error(error.as_mut_ptr()));
                assert_eq!(
                    CStr::from_ptr(error.assume_init().sql_state)
                        .to_str()
                        .unwrap(),
                    "HYC00"
                );
                assert_eq!(kernel_statement_close(statement), KernelStatusCode::Success);
            }
            assert_eq!(
                runtime.block_on(server.received_requests()).unwrap().len(),
                before + 1
            );
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
    }
}
