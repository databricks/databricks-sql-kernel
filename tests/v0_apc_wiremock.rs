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
    AuthConfig, ConnectionConfig, ErrorCode, ExecutedStatementHandle, Identifier, LikePattern,
    ResultBatch, ResultConfig, Session, StatementStatus, TypedValue,
};
use serde_json::{json, Value};
use std::io::Write;
use std::sync::Arc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TARGET_KEY: &str = "backend_compute.all_purpose_cluster_compute.cluster_id";

async fn storage_server() -> MockServer {
    // Pooled SEA listeners can receive delayed cleanup after being reused as storage.
    MockServer::builder().start().await
}

async fn server() -> MockServer {
    server_negotiating(Some(42250), None).await
}

async fn server_negotiating(negotiated: Option<i64>, session_version: Option<i64>) -> MockServer {
    let server = MockServer::start().await;
    let mut session = json!({"session_id":"raw-session"});
    if let Some(version) = negotiated {
        session["negotiated_protocol_version"] = json!(version);
    }
    if let Some(version) = session_version {
        session["session_version"] = json!({"version_id": version});
    }
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/sessions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-databricks-rt-session", "true")
                .set_body_json(session),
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

#[tokio::test]
async fn paged_native_batches_and_first_fetch_use_exact_targeted_cursors() {
    for manifest_only in [false, true] {
        for (compressed, columnar) in [(false, false), (true, false), (false, true), (true, true)] {
            let server = server().await;
            let session = open(&server, false).await;
            let mut first = inline(vec![Some(7), None], "ARROW_BATCH", compressed);
            let extra = inline(vec![Some(9)], "ARROW_BATCH", compressed);
            first["result"]["arrow_batches"]
                .as_array_mut()
                .unwrap()
                .push(extra["result"]["arrow_batches"][0].clone());
            first["result"]["row_count"] = json!(3);
            first["result"]["next_chunk_index"] = json!(7);
            first["manifest"]["total_chunk_count"] = json!(0);
            first["manifest"]["total_row_count"] = json!(1);
            first["manifest"]["chunks"] = json!([]);
            let mut terminal = first.clone();
            if manifest_only {
                terminal.as_object_mut().unwrap().remove("result");
                Mock::given(method("GET"))
                    .and(path(
                        "/api/2.0/sql/statements/raw-statement/result/chunks/0",
                    ))
                    .respond_with(ResponseTemplate::new(200).set_body_json(first["result"].clone()))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            execute_body(&server, terminal).await;
            let mut zero = inline(vec![], "ARROW_STREAM", compressed);
            if columnar {
                zero["manifest"]["format"] = json!("COLUMN_BASED_SET");
                zero["manifest"]
                    .as_object_mut()
                    .unwrap()
                    .remove("arrow_schema");
                zero["result"].as_object_mut().unwrap().remove("attachment");
                zero["result"]["columnar_data"] = json!({"columns":[{"i64_values":{"values":[]}}]});
            }
            zero["result"]["chunk_index"] = json!(7);
            zero["result"]["row_offset"] = json!(3);
            zero["result"]["next_chunk_index"] = json!(13);
            zero["result"]["manifest"] = zero["manifest"].clone();
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/7",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(zero["result"].clone()))
                .expect(1)
                .mount(&server)
                .await;
            let mut last = inline(vec![Some(11)], "ARROW_BATCH", compressed);
            last["result"]["chunk_index"] = json!(13);
            last["result"]["row_offset"] = json!(3);
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/13",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(last["result"].clone()))
                .expect(1)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let mut executed = statement.execute().await.unwrap();
            let mut rows = Vec::new();
            while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
                rows.extend(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter(),
                );
            }
            assert_eq!(rows, vec![Some(7), None, Some(9), Some(11)]);
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r.method.as_str() == "POST"
                        && r.url.path() == "/api/2.0/sql/statements")
                    .count(),
                1
            );
            for request in requests.iter().filter(|r| r.method.as_str() == "GET") {
                assert!(request.body.is_empty());
                assert_eq!(request.headers.get("x-databricks-org-id").unwrap(), "123");
                let query = request
                    .url
                    .query_pairs()
                    .collect::<std::collections::HashMap<_, _>>();
                assert_eq!(query.get(TARGET_KEY).unwrap(), "cluster-1");
                assert_eq!(
                    query.get("row_offset").unwrap(),
                    if request.url.path().ends_with("/0") {
                        "0"
                    } else {
                        "3"
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn columnar_vectors_use_logical_schema_and_lsb_null_masks() {
    let arms = [
        ("BOOLEAN", "bool_values", json!(true)),
        ("TINYINT", "byte_values", json!(-7)),
        ("SMALLINT", "i16_values", json!(-1234)),
        ("INT", "i32_values", json!(123456)),
        ("BIGINT", "i64_values", json!("9007199254740993")),
        ("DOUBLE", "double_values", json!(1.25)),
        ("STRING", "string_values", json!("exact")),
        (
            "BINARY",
            "binary_values",
            json!(STANDARD.encode([0, 255, 127])),
        ),
    ];
    for mask in [None, Some(vec![0x82]), Some(vec![0x82, 0, 255])] {
        let server = server().await;
        let session = open(&server, false).await;
        let columns = arms.iter().enumerate().map(|(position, (kind, _, _))|
            json!({"name":format!("c{position}"), "type_name":kind, "type_text":kind, "position":position}))
            .collect::<Vec<_>>();
        let vectors = arms
            .iter()
            .map(|(_, arm, value)| {
                let mut values = vec![value.clone(); 10];
                if mask.is_some() {
                    values[1] = json!({"ignored":"placeholder"});
                    values[7] = Value::Null;
                }
                let mut vector = json!({(*arm):{"values":values}});
                if let Some(ref mask) = mask {
                    vector["null_mask"] = json!(STANDARD.encode(mask));
                }
                vector
            })
            .collect::<Vec<_>>();
        execute_body(
            &server,
            json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
            "manifest":{"format":"COLUMN_BASED_SET", "schema":{"column_count":8,"columns":columns},
                "total_chunk_count":0,"total_row_count":0},
            "result":{"columnar_data":{"columns":vectors},"row_count":10}}),
        )
        .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT vectors");
        let mut executed = statement.execute().await.unwrap();
        let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
            panic!("expected batch")
        };
        assert_eq!(batch.num_rows(), 10);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
            vec![
                DataType::Boolean,
                DataType::Int8,
                DataType::Int16,
                DataType::Int32,
                DataType::Int64,
                DataType::Float64,
                DataType::Utf8,
                DataType::Binary
            ]
        );
        for column in batch.columns() {
            assert_eq!(column.null_count(), if mask.is_some() { 2 } else { 0 });
            assert_eq!(column.is_null(1), mask.is_some());
            assert!(!column.is_null(8));
            assert!(!column.is_null(9));
        }
        assert_eq!(
            batch
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            9007199254740993
        );
        assert_eq!(
            batch
                .column(7)
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap()
                .value(0),
            &[0, 255, 127]
        );
        assert_eq!(
            batch
                .column(6)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .value(0),
            "exact"
        );
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn columnar_logical_decimal_date_and_float_are_materialized_without_ipc() {
    let server = server().await;
    let session = open(&server, false).await;
    execute_body(
        &server,
        json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},
        "manifest":{"format":"COLUMN_BASED_SET","schema":{"column_count":3,"columns":[
            {"name":"d","type_name":"DECIMAL","type_text":"DECIMAL(10,2)","position":0},
            {"name":"day","type_name":"DATE","type_text":"DATE","position":1},
            {"name":"f","type_name":"FLOAT","type_text":"FLOAT","position":2}]}},
        "result":{"columnar_data":{"columns":[{"string_values":{"values":["1234.56"]}},
            {"string_values":{"values":["2026-12-17"]}},{"double_values":{"values":[1.25]}}]}}}),
    )
    .await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT typed_vectors");
    let mut executed = statement.execute().await.unwrap();
    let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
        panic!("expected batch")
    };
    assert_eq!(batch.column(0).data_type(), &DataType::Decimal128(10, 2));
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Decimal128Array>()
            .unwrap()
            .value(0),
        123456
    );
    assert_eq!(batch.column(1).data_type(), &DataType::Date32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float32);
    executed.close().await.unwrap();
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn external_streams_preserve_signed_urls_headers_and_final_link_paging() {
    for compressed in [false, true] {
        for manifest_only in [false, true] {
            let server = server().await;
            let storage = storage_server().await;
            let session = open(&server, true).await;
            let mut body = inline(vec![Some(1), None], "ARROW_BATCH", compressed);
            let mut links = Vec::new();
            for (index, values) in [vec![Some(1), None], vec![Some(3)], vec![Some(4), Some(5)]]
                .into_iter()
                .enumerate()
            {
                let stream = inline(values.clone(), "ARROW_STREAM", compressed);
                let bytes = STANDARD
                    .decode(stream["result"]["attachment"].as_str().unwrap())
                    .unwrap();
                let url = format!("{}/chunk{index}?sig=a%2Fb%3D&x=1%2B2", storage.uri());
                links.push(json!({"external_link":url,"chunk_index":if index == 2 { 7 } else { index },
                    "row_offset":([0,2,3][index]),"row_count":values.len(),"byte_count":bytes.len(),
                    "expiration":"2099-01-01T00:00:00Z", "http_headers":{"x-storage-required":"exact"},
                    "next_chunk_index":match index { 0 => json!(1), 1 => json!(7), _ => Value::Null }}));
                Mock::given(method("GET"))
                    .and(path(format!("/chunk{index}")))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
                    .expect(1)
                    .mount(&storage)
                    .await;
            }
            let initial = json!({"external_links":[links[0].clone(),links[1].clone()]});
            body["result"] = initial.clone();
            body["manifest"]["total_chunk_count"] = json!(99);
            body["manifest"]["total_row_count"] = json!(0);
            body["manifest"]["chunks"] = json!([]);
            if manifest_only {
                body.as_object_mut().unwrap().remove("result");
                Mock::given(method("GET"))
                    .and(path(
                        "/api/2.0/sql/statements/raw-statement/result/chunks/0",
                    ))
                    .respond_with(ResponseTemplate::new(200).set_body_json(initial))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            execute_body(&server, body).await;
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/7",
                ))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"external_links":[links[2].clone()]})),
                )
                .expect(1)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT external_values");
            let mut executed = statement.execute().await.unwrap();
            let mut rows = Vec::new();
            while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
                rows.extend(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter(),
                );
            }
            assert_eq!(rows, vec![Some(1), None, Some(3), Some(4), Some(5)]);
            executed.close().await.unwrap();
            statement.close().await.unwrap();
            session.close().await.unwrap();
            let requests = server.received_requests().await.unwrap();
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r.method.as_str() == "POST"
                        && r.url.path() == "/api/2.0/sql/statements")
                    .count(),
                1
            );
            for request in requests.iter().filter(|r| r.method.as_str() == "GET") {
                assert!(request.body.is_empty());
                let query = request
                    .url
                    .query_pairs()
                    .collect::<std::collections::HashMap<_, _>>();
                assert_eq!(query.get(TARGET_KEY).unwrap(), "cluster-1");
                assert_eq!(
                    query.get("row_offset").unwrap(),
                    if request.url.path().ends_with("/0") {
                        "0"
                    } else {
                        "3"
                    }
                );
            }
            for request in storage.received_requests().await.unwrap() {
                let index: usize = request
                    .url
                    .path()
                    .trim_start_matches("/chunk")
                    .parse()
                    .unwrap();
                let expected =
                    reqwest::Url::parse(links[index]["external_link"].as_str().unwrap()).unwrap();
                assert_eq!(request.url.path(), expected.path());
                assert_eq!(request.url.query(), expected.query());
                assert_eq!(
                    request.headers.get("host").unwrap(),
                    storage.address().to_string().as_str()
                );
                assert_eq!(request.headers.get("x-storage-required").unwrap(), "exact");
                assert!(request.headers.get("authorization").is_none());
                assert!(request.headers.get("x-databricks-org-id").is_none());
                assert!(request.body.is_empty());
            }
        }
    }
}

fn external_link(
    url: &str,
    index: i64,
    offset: i64,
    rows: i64,
    bytes: usize,
    next: Option<i64>,
) -> Value {
    json!({"external_link":url,"chunk_index":index,"row_offset":offset,"row_count":rows,
        "byte_count":bytes,"expiration":"2099-01-01T00:00:00Z",
        "http_headers":{"x-storage-required":"exact"},"next_chunk_index":next})
}

fn external_stream_bytes(values: Vec<Option<i64>>, compressed: bool) -> Vec<u8> {
    let response = inline(values, "ARROW_STREAM", compressed);
    STANDARD
        .decode(response["result"]["attachment"].as_str().unwrap())
        .unwrap()
}

#[tokio::test]
async fn external_payload_rows_must_equal_declared_link_rows() {
    for compressed in [false, true] {
        for (decoded_rows, declared_rows) in [(0, 0), (2, 2), (2, 1), (1, 2)] {
            let server = server().await;
            let storage = storage_server().await;
            let session = open(&server, true).await;
            let bytes = external_stream_bytes(vec![Some(7); decoded_rows], compressed);
            let mut body = inline(vec![Some(7); decoded_rows], "ARROW_BATCH", compressed);
            body["result"] = json!({"external_links":[external_link(&format!("{}/chunk",storage.uri()),0,0,
                declared_rows,bytes.len(),None)]});
            execute_body(&server, body).await;
            Mock::given(method("GET"))
                .and(path("/chunk"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
                .expect(1..)
                .mount(&storage)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT external_rows");
            let result = statement.execute().await;
            if decoded_rows as i64 != declared_rows {
                let error = result
                    .err()
                    .expect("mismatched APC payload count must fail");
                assert_eq!(
                    error.code,
                    ErrorCode::DataLoss,
                    "{decoded_rows}/{declared_rows}: {error}"
                );
                assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            } else {
                let mut executed = result.unwrap();
                let mut rows = 0;
                while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
                    rows += batch.num_rows();
                }
                assert_eq!(rows, decoded_rows);
                let downloads = storage.received_requests().await.unwrap();
                assert_eq!(downloads.len(), 1,
                    "compressed={compressed}, decoded_rows={decoded_rows}, declared_rows={declared_rows}, requests={downloads:?}");
                executed.close().await.unwrap();
            }
            statement.close().await.unwrap();
            session.close().await.unwrap();
            assert_eq!(
                server
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .filter(|request| request.method.as_str() == "POST"
                        && request.url.path() == "/api/2.0/sql/statements")
                    .count(),
                1
            );
        }
    }
}

#[tokio::test]
async fn external_intra_page_continuations_match_following_server_indices() {
    for first_next in [None, Some(1), Some(5), Some(7)] {
        let server = server().await;
        let storage = storage_server().await;
        let session = open(&server, true).await;
        let bytes = external_stream_bytes(vec![Some(7)], false);
        let mut body = inline(vec![Some(7)], "ARROW_BATCH", false);
        body["result"] = json!({"external_links":[
            external_link(&format!("{}/first",storage.uri()),0,0,1,bytes.len(),first_next),
            external_link(&format!("{}/last",storage.uri()),7,1,1,bytes.len(),None)]});
        execute_body(&server, body).await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
            .mount(&storage)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT external_chain");
        let result = statement.execute().await;
        if first_next != Some(7) {
            let error = result
                .err()
                .expect("contradictory intra-page continuation must fail");
            assert_eq!(error.code, ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            let received = storage.received_requests().await.unwrap();
            assert!(
                received.is_empty(),
                "first_next={first_next:?}; api={}; storage={}; requests={received:?}",
                server.uri(),
                storage.uri()
            );
        } else {
            let mut executed = result.unwrap();
            let mut rows = 0;
            while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
                rows += batch.num_rows();
            }
            assert_eq!(rows, 2, "matching server-provided index gap is valid");
            executed.close().await.unwrap();
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn columnar_bytes_preserve_signed_boundaries_and_ignore_only_null_placeholders() {
    for (value, is_null, valid) in [
        (-128, false, true),
        (127, false, true),
        (-129, false, false),
        (128, false, false),
        (200, false, false),
        (255, false, false),
        (200, true, true),
        (-129, true, true),
    ] {
        let server = server().await;
        let session = open(&server, false).await;
        execute_body(
            &server,
            json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},
            "manifest":{"format":"COLUMN_BASED_SET","schema":{"column_count":1,"columns":[
                {"name":"value","type_name":"TINYINT","type_text":"TINYINT","position":0}]}},
            "result":{"row_count":1,"columnar_data":{"columns":[{"byte_values":{"values":[value]},
                "null_mask":STANDARD.encode([u8::from(is_null)])}]}}}),
        )
        .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT signed_byte");
        let result = statement.execute().await;
        if valid {
            let mut executed = result.unwrap();
            let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
                panic!("expected batch")
            };
            let bytes = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int8Array>()
                .unwrap();
            assert_eq!(bytes.is_null(0), is_null);
            if !is_null {
                assert_eq!(i64::from(bytes.value(0)), value);
            }
            executed.close().await.unwrap();
        } else {
            let error = result.err().expect("out-of-range signed byte must fail");
            assert_eq!(error.code, ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn expired_external_link_refresh_uses_actual_server_cursor() {
    let server = server().await;
    let storage = storage_server().await;
    let session = open(&server, true).await;
    let first = external_stream_bytes(vec![Some(1), None], false);
    let last = external_stream_bytes(vec![Some(3)], false);
    let mut body = inline(vec![Some(1), None], "ARROW_BATCH", false);
    body["result"] = json!({"external_links":[external_link(&format!("{}/first",storage.uri()),0,0,2,first.len(),Some(7))]});
    execute_body(&server, body).await;
    let mut expired = external_link(
        &format!("{}/expired?sig=old%2Furl", storage.uri()),
        7,
        2,
        1,
        last.len(),
        None,
    );
    expired["expiration"] = json!("2000-01-01T00:00:00Z");
    let fresh = external_link(
        &format!("{}/fresh?sig=new%2Furl", storage.uri()),
        7,
        2,
        1,
        last.len(),
        None,
    );
    let route = "/api/2.0/sql/statements/raw-statement/result/chunks/7";
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"external_links":[expired]})))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"external_links":[fresh]})))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;
    for (route, bytes) in [("/first", first), ("/fresh", last)] {
        Mock::given(method("GET"))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
            .expect(1)
            .mount(&storage)
            .await;
    }
    let mut statement = session.statement();
    statement.spec().sql("SELECT refreshed_external");
    let mut executed = statement.execute().await.unwrap();
    let mut rows = Vec::new();
    while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
        rows.extend(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter(),
        );
    }
    assert_eq!(rows, vec![Some(1), None, Some(3)]);
    executed.close().await.unwrap();
    statement.close().await.unwrap();
    session.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let fetches = requests
        .iter()
        .filter(|request| request.method.as_str() == "GET")
        .collect::<Vec<_>>();
    assert_eq!(fetches.len(), 2, "discovery and refresh only");
    for request in fetches {
        assert_eq!(request.url.path(), route);
        assert!(request.body.is_empty());
        let query = request
            .url
            .query_pairs()
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(query.get("row_offset").unwrap(), "2");
        assert_eq!(query.get(TARGET_KEY).unwrap(), "cluster-1");
        assert_eq!(request.headers.get("x-databricks-org-id").unwrap(), "123");
    }
    let downloads = storage.received_requests().await.unwrap();
    assert_eq!(downloads.len(), 2);
    assert!(!downloads
        .iter()
        .any(|request| request.url.path() == "/expired"));
    let fresh_request = downloads
        .iter()
        .find(|request| request.url.path() == "/fresh")
        .unwrap();
    assert_eq!(fresh_request.url.query(), Some("sig=new%2Furl"));
    assert_eq!(
        fresh_request.headers.get("x-storage-required").unwrap(),
        "exact"
    );
    assert!(fresh_request.headers.get("authorization").is_none());
    assert!(fresh_request.headers.get("x-databricks-org-id").is_none());
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.method.as_str() == "POST"
                && request.url.path() == "/api/2.0/sql/statements")
            .count(),
        1,
        "no SQL replay"
    );
}

#[tokio::test]
async fn download_disabled_rejects_pure_external_page_without_storage_access() {
    let server = server().await;
    let storage = storage_server().await;
    let session = open(&server, false).await;
    let mut body = inline(vec![Some(1)], "ARROW_BATCH", false);
    body["result"] = json!({"external_links":[{"external_link":format!("{}/never",storage.uri()),
        "expiration":"2099-01-01T00:00:00Z","chunk_index":0,"row_offset":0,"row_count":1,"byte_count":1}]});
    execute_body(&server, body).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT external");
    let error = statement
        .execute()
        .await
        .err()
        .expect("download disabled must fail");
    assert_eq!(error.code, ErrorCode::DataLoss);
    assert_eq!(error.sql_state.as_deref(), Some("HY000"));
    assert!(storage.received_requests().await.unwrap().is_empty());
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn malformed_columnar_payloads_fail_without_empty_success() {
    for vectors in [
        json!([]),
        json!([{"i64_values":{"values":[1]},"string_values":{"values":["1"]}}]),
        json!([{"future_values":{"values":[1]}}]),
        json!([{"i64_values":{"values":["not an integer"]}}]),
    ] {
        let server = server().await;
        let session = open(&server, false).await;
        execute_body(
            &server,
            json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},
            "manifest":{"format":"COLUMN_BASED_SET","schema":{"column_count":1,"columns":[
                {"name":"value","type_name":"BIGINT","type_text":"BIGINT","position":0}]}},
            "result":{"columnar_data":{"columns":vectors}}}),
        )
        .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT malformed");
        let error = statement
            .execute()
            .await
            .err()
            .expect("malformed result must fail");
        assert_eq!(error.code, ErrorCode::DataLoss);
        assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn storage_listener_cannot_recycle_a_retired_sea_endpoint() {
    let retired_api = server().await;
    let retired_uri = retired_api.uri();
    let session = open(&retired_api, false).await;
    execute_body(&retired_api, inline(vec![Some(7)], "ARROW_BATCH", false)).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT retired_endpoint");
    let executed = statement.execute().await.unwrap();
    drop(retired_api);

    // Deliver real kernel cleanup only after the old API fixture is retired.
    let storage = storage_server().await;
    let close_execution = executed.close().await;
    let close_statement = statement.close().await;
    let close_session = session.close().await;
    let received = storage.received_requests().await.unwrap();
    assert!(
        received.is_empty(),
        "retired_api={retired_uri}; storage={}; requests={received:?}",
        storage.uri()
    );
    assert_ne!(retired_uri, storage.uri());
    close_execution.unwrap();
    close_statement.unwrap();
    close_session.unwrap();
}

#[test]
fn target_paths_are_strict_and_errors_do_not_echo_input() {
    for path in [
        "o/123/cluster-1",
        "/o/123/cluster-1",
        "sql/protocolv1/o/123/cluster-1",
        "/sql/protocolv1/o/123/cluster-1",
    ] {
        let config = ConnectionConfig::from_http_path("example.invalid", path).unwrap();
        assert!(config.warehouse_id.is_empty());
        assert_eq!(config.org_id.as_deref(), Some("123"));
    }
    for path in [
        "/o//secret",
        "/o/123/",
        "/o/123/secret/extra",
        "/o/123/secret?o=456",
        "/o/123/secret#fragment",
        "/cliservice",
        "/o/123/cliservice",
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
    let error = Session::builder()
        .http_path("example.invalid", "/o/123/sensitive/extra")
        .open()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(error.sql_state.as_deref(), Some("HY009"));
    assert!(!error.message.contains("sensitive"));
}

#[tokio::test]
async fn oversized_apc_sql_is_hy090_before_dispatch() {
    let server = server().await;
    let session = open(&server, true).await;
    let mut statement = session.statement();
    statement.spec().sql("x".repeat(16 * 1024 * 1024 + 1));
    let error = statement
        .execute()
        .await
        .err()
        .expect("oversized SQL must fail locally");
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(error.sql_state.as_deref(), Some("HY090"));
    assert!(!server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|request| {
            request.method.as_str() == "POST" && request.url.path() == "/api/2.0/sql/statements"
        }));
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn actual_inline_batches_ignore_deprecated_totals() {
    for format in ["ARROW_BATCH", "ARROW_STREAM"] {
        for compressed in [false, true] {
            for total in [None, Some(0), Some(99)] {
                let server = server().await;
                let session = open(&server, false).await;
                let mut body = inline(vec![Some(7), None, Some(9)], format, compressed);
                if let Some(total) = total {
                    body["manifest"]["total_chunk_count"] = json!(total);
                    body["manifest"]["total_row_count"] = json!(total);
                }
                execute_body(&server, body).await;
                let mut statement = session.statement();
                statement.spec().sql("SELECT value").row_limit(Some(3));
                let mut executed = statement.execute().await.unwrap();
                let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap()
                else {
                    panic!("expected Arrow batch")
                };
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(values.len(), 3, "{format} {compressed} {total:?}");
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
                    .find(|r| {
                        r.url.path() == "/api/2.0/sql/sessions" && r.method.as_str() == "POST"
                    })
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
                    .find(|r| {
                        r.url.path() == "/api/2.0/sql/statements" && r.method.as_str() == "POST"
                    })
                    .unwrap();
                let body: Value = execute.body_json().unwrap();
                assert_eq!(body["format"], "ARROW_BATCH");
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
                assert!(!requests
                    .iter()
                    .any(|r| r.url.path().contains("/warehouses/")
                        || r.url.path().ends_with("/status")));
            }
        }
    }
}

#[tokio::test]
async fn optional_native_row_count_is_checked_only_when_present() {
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
        let result = statement.execute().await;
        if row_count.is_some_and(|count| count != 3) {
            let error = result.err().expect("supplied inconsistent count must fail");
            assert_eq!(error.code, ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        } else {
            let mut executed = result.expect("omitted or correct count must preserve decoded rows");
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
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn arrow_stream_counts_and_initial_positions_match_decoded_rows() {
    for values in [vec![Some(7), None, Some(9)], vec![]] {
        let actual = values.len() as i64;
        for (row_count, row_offset, chunk_index, valid) in [
            (None, None, None, true),
            (Some(actual), Some(0), Some(0), true),
            (Some(actual + 1), Some(0), Some(0), false),
            (Some(0), Some(0), Some(0), actual == 0),
            (Some(-1), Some(0), Some(0), false),
            (Some(actual), Some(1), Some(0), false),
            (Some(actual), Some(-1), Some(0), false),
            (Some(actual), Some(0), Some(1), false),
            (Some(actual), Some(0), Some(-1), false),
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
            let result = statement.execute().await;
            if valid {
                let mut executed = result.expect("matching or omitted metadata must preserve rows");
                let ResultBatch::Arrow(batch) = executed.next_batch().await.unwrap().unwrap()
                else {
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
            } else {
                let error = result
                    .err()
                    .expect("inconsistent supplied metadata must not yield a cursor");
                assert_eq!(error.code, ErrorCode::DataLoss);
                assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            }
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn decoded_zero_rows_and_genuine_resultless_are_distinct() {
    for body in [
        inline(vec![], "ARROW_BATCH", false),
        json!({"statement_id":"raw-statement","status":{"state":"CLOSED"}}),
        json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}}}),
        json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"result":{"data_array":[],"row_count":0,"row_offset":0,"chunk_index":0}}),
        json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}},"result":{"row_count":0,"row_offset":0,"chunk_index":0}}),
    ] {
        let expected_columns = usize::from(body["result"].get("arrow_batches").is_some());
        let server = server().await;
        let session = open(&server, true).await;
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("unbound statement");
        let mut executed = statement.execute().await.unwrap();
        assert_eq!(executed.schema().fields().len(), expected_columns);
        assert_eq!(executed.num_modified_rows(), None);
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
async fn resultless_initial_metadata_is_validated_before_empty_success() {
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
            let error = statement
                .execute()
                .await
                .err()
                .expect("invalid initial metadata must not return an empty cursor");
            assert_eq!(error.code, ErrorCode::DataLoss, "{field}={value}");
            assert_eq!(error.sql_state.as_deref(), Some("HY000"), "{field}={value}");
            statement.close().await.unwrap();
            session.close().await.unwrap();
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
        for wait in [false, true] {
            let server = server().await;
            let session = open(&server, true).await;
            // A synchronous rejection can omit statement_id because no statement opened.
            execute_body(&server, json!({"status":{"state":state, "sql_state":"42P01", "error":{"error_code":"TABLE_OR_VIEW_NOT_FOUND","message":"missing table"}, "display_message":"server terminal detail"}})).await;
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
async fn supplied_empty_apc_arrow_schema_is_rejected_even_when_resultless() {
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
            let error = statement
                .execute()
                .await
                .err()
                .expect("supplied empty physical schema must not yield a cursor");
            assert_eq!(error.code, ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn unfinished_and_malformed_results_fail_before_cursor_success() {
    let good = inline(vec![Some(1)], "ARROW_BATCH", false);
    let storage = storage_server().await;
    let mut cases = Vec::new();
    for (field, value) in [
        ("arrow_schema", Value::Null),
        ("arrow_schema", json!("")),
        ("arrow_schema", json!("not-base64")),
        ("arrow_schema", json!(STANDARD.encode(b"not IPC"))),
        ("format", json!("UNKNOWN")),
        ("schema", json!({"column_count":0,"columns":[]})),
    ] {
        let mut body = good.clone();
        body["manifest"][field] = value;
        cases.push((body, "HY000"));
    }
    for (field, value) in [
        ("next_chunk_internal_link", json!("/next")),
        (
            "external_links",
            json!([{"external_link":format!("{}/signed?secret=private", storage.uri()), "expiration":"2099-01-01T00:00:00Z","chunk_index":0,"row_offset":0,"row_count":1,"byte_count":1}]),
        ),
    ] {
        let mut body = good.clone();
        body["result"][field] = value;
        cases.push((body, "HY000"));
    }
    cases.push((
        json!({"statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
        "manifest":{"format":"ARROW_BATCH"}}),
        "HY000",
    ));
    for manifest in [
        None,
        Some(json!({"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}})),
    ] {
        let mut body = json!({"status":{"state":"SUCCEEDED"},"result":{"data_array":[["x"]]}});
        if let Some(manifest) = manifest {
            body["manifest"] = manifest;
        }
        cases.push((body, "HY000"));
    }
    let mut multiple = good.clone();
    multiple["result"]["arrow_batches"]
        .as_array_mut()
        .unwrap()
        .push(good["result"]["arrow_batches"][0].clone());
    cases.push((multiple, "HY000"));
    let mut schema_only = inline(vec![Some(1)], "ARROW_STREAM", false);
    schema_only["result"]["attachment"] = schema_only["manifest"]["arrow_schema"].clone();
    cases.push((schema_only, "HY000"));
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
async fn unsupported_bindings_and_catalogs_reject_before_any_statement_dispatch() {
    let server = server().await;
    let session = open(&server, true).await;
    // Native arrays stay unavailable even at V10, and binary has no APC scalar form.
    for (native, value) in [
        (false, TypedValue::Binary(vec![1, 2])),
        (true, TypedValue::Int64(1)),
        (true, TypedValue::Binary(vec![1, 2])),
    ] {
        {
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
    // Raw typed bindings, as the C ABI binder sends them, reject binary and complex types
    // even with parameterized type text.
    for param_type in [
        "BINARY",
        "binary",
        "VARBINARY",
        "ARRAY<INT>",
        "MAP<STRING,INT>",
        "STRUCT<a:INT>",
        "VARIANT",
        "GEOGRAPHY",
        "GEOMETRY",
        " gEoMeTrY (3857) ",
    ] {
        let mut statement = session.statement();
        statement.spec().sql("INSERT INTO t VALUES (?)").param_raw(
            None,
            param_type,
            Some("x".into()),
        );
        let error = statement.execute().await.err().unwrap();
        assert_eq!(error.sql_state.as_deref(), Some("HYC00"), "{param_type}");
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
async fn scalar_parameters_need_the_current_sessions_v8_negotiation() {
    // `session_version` is a different counter and never grants the capability.
    for (negotiated, session_version, allowed) in [
        (None, None, false),
        (None, Some(99), false),
        (Some(42247), Some(99), false),
        (Some(42248), None, true),
        (Some(42250), Some(99), true),
    ] {
        let server = server_negotiating(negotiated, session_version).await;
        let session = open(&server, false).await;
        execute_body(&server, inline(vec![Some(7)], "ARROW_BATCH", false)).await;
        for submit in [false, true] {
            let mut statement = session.statement();
            statement.spec().sql("SELECT ?, ?, ?, ?, ?, ?, ?, ?");
            for (index, value) in [
                TypedValue::Int64(5),
                TypedValue::Null,
                TypedValue::Variant(r#"{"k":[1,null,"x"]}"#.into()),
                TypedValue::Geography {
                    wkt: "POINT(1 2)".into(),
                    srid: Some(4326),
                    wkb: None,
                },
                TypedValue::Geometry {
                    wkt: "LINESTRING(0 0,1 1)".into(),
                    srid: Some(3857),
                    wkb: None,
                },
                TypedValue::Interval("INTERVAL '1' DAY".into()),
                TypedValue::Decimal {
                    value: "-123.4567".into(),
                    precision: 12,
                    scale: 4,
                },
                TypedValue::TimestampNtz(
                    chrono::NaiveDate::from_ymd_opt(2026, 5, 7)
                        .unwrap()
                        .and_hms_micro_opt(12, 0, 0, 123_456)
                        .unwrap(),
                ),
            ]
            .into_iter()
            .enumerate()
            {
                statement.spec().param(index + 1, value).unwrap();
            }
            if !allowed {
                let error = if submit {
                    statement.submit().await.err().unwrap()
                } else {
                    statement.execute().await.err().unwrap()
                };
                assert_eq!(error.sql_state.as_deref(), Some("HYC00"), "{error:?}");
            } else if submit {
                let executed = statement.submit().await.unwrap();
                executed.close().await.unwrap();
            } else {
                let executed = statement.execute().await.unwrap();
                executed.close().await.unwrap();
            }
            statement.close().await.unwrap();
        }
        let bodies: Vec<Value> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect();
        if !allowed {
            assert!(bodies.is_empty(), "{negotiated:?} dispatched {bodies:?}");
        } else {
            assert_eq!(bodies.len(), 2);
            for body in &bodies {
                assert_eq!(
                    body["parameters"],
                    json!([
                        {"ordinal":1,"type":"BIGINT","value":"5"},
                        {"ordinal":2,"type":"STRING","value":null},
                        {"ordinal":3,"type":"STRING","value":r#"{"k":[1,null,"x"]}"#},
                        {"ordinal":4,"type":"STRING","value":"POINT(1 2)"},
                        {"ordinal":5,"type":"STRING","value":"LINESTRING(0 0,1 1)"},
                        {"ordinal":6,"type":"INTERVAL","value":"INTERVAL '1' DAY"},
                        {"ordinal":7,"type":"DECIMAL(12,4)","value":"-123.4567"},
                        {"ordinal":8,"type":"TIMESTAMP_NTZ","value":"2026-05-07 12:00:00.123456"}
                    ])
                );
                assert!(body.get("parameter_sets").is_none());
                assert!(body.get("warehouse_id").is_none());
            }
        }
        session.close().await.unwrap();
    }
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

#[test]
fn c_abi_reports_frozen_target_locally_and_checks_nulls() {
    use databricks_sql_kernel::c_abi::session::*;
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::CString;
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
            assert_eq!(
                runtime.block_on(server.received_requests()).unwrap().len(),
                before + 1
            );
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
    }
}
