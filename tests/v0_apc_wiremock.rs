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

//! Public Rust APC routing and fail-closed fixtures, not live ODBC admission proof.

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use base64::{engine::general_purpose::STANDARD, Engine};
use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, DirectStatement, ErrorCode, ExecutedStatementHandle, HttpConfig,
    Identifier, LikePattern, Result, ResultBatch, ResultConfig, ResultStream, Session, Statement,
    StatementStatus, TypedValue,
};
use serde_json::{json, Value};
use std::io::Write;
use std::sync::Arc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TARGET_KEY: &str = "backend_compute.all_purpose_cluster_compute.cluster_id";

async fn storage_server() -> MockServer {
    // Isolate storage listeners from delayed SEA cleanup.
    MockServer::builder().start().await
}

async fn server() -> MockServer {
    server_negotiating(Some(42250), None).await
}

async fn server_negotiating(negotiated: Option<i64>, session_version: Option<i64>) -> MockServer {
    // Isolate late cleanup from other tests.
    let server = MockServer::builder().start().await;
    let mut session = json!({"session_id":"raw-session"});
    if let Some(version) = negotiated {
        session["negotiated_protocol_version"] = json!(version);
    }
    if let Some(version) = session_version {
        session["session_version"] = json!({"version_id":version});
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
    open_with_http(server, download, HttpConfig::default()).await
}

async fn open_with_http(server: &MockServer, download: bool, http: HttpConfig) -> Session {
    let mut results = ResultConfig::default();
    results.cloudfetch_enabled = download;
    open_with_results(server, http, results).await
}

async fn open_with_results(
    server: &MockServer,
    http: HttpConfig,
    results: ResultConfig,
) -> Session {
    let session = Session::builder()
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
        .session_conf([("TIMEZONE".into(), "UTC".into())].into())
        .open()
        .await
        .unwrap();
    assert!(session.is_all_purpose_cluster());
    session
}

fn download_opt_out() -> Value {
    json!({
        "TIMEZONE": "UTC",
        "spark.thriftserver.cloudfetch.enabled": "false",
        "spark.thriftserver.cloudStoreBasedRowSet.enabled": "false",
    })
}

fn inline(values: Vec<Option<i64>>, format: &str, compressed: bool) -> Value {
    let schema = Schema::new(vec![Field::new("value", DataType::Int64, true)]);
    inline_with_schema(values, format, compressed, Arc::new(schema))
}

fn inline_with_schema(
    values: Vec<Option<i64>>,
    format: &str,
    compressed: bool,
    schema: Arc<Schema>,
) -> Value {
    let rows = values.len();
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
    let mut stream = Vec::new();
    let schema_length;
    {
        let mut writer = StreamWriter::try_new(&mut stream, &schema).unwrap();
        schema_length = writer.get_ref().len();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let schema_bytes = STANDARD.encode(&stream[..schema_length]);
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
            "arrow_schema":schema_bytes,
            "schema":{"column_count":1,"columns":[{"name":"value","type_name":"BIGINT","type_text":"BIGINT","position":0}]},
            "result_compression":if compressed { "LZ4_FRAME" } else { "NONE" }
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

async fn finish(statement: Statement, session: Session) {
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

async fn chunk_page(server: &MockServer, index: i64, body: Value) {
    Mock::given(method("GET"))
        .and(path(format!(
            "/api/2.0/sql/statements/raw-statement/result/chunks/{index}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(server)
        .await;
}

async fn values(stream: &mut ResultStream) -> Vec<Option<i64>> {
    let schema = stream.schema();
    let mut rows = Vec::new();
    while let Some(ResultBatch::Arrow(batch)) = stream.next_batch().await.unwrap() {
        assert_eq!(batch.schema(), schema);
        rows.extend(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter(),
        );
    }
    rows
}

fn assert_target(request: &wiremock::Request, row_offset: Option<&str>) {
    assert!(request.body.is_empty());
    assert_eq!(request.headers.get("x-databricks-org-id").unwrap(), "123");
    let query = request.url.query_pairs().collect::<Vec<_>>();
    assert_eq!(query.iter().filter(|(k, _)| k == TARGET_KEY).count(), 1);
    assert!(query
        .iter()
        .any(|(k, v)| k == TARGET_KEY && v == "cluster-1"));
    if let Some(offset) = row_offset {
        assert!(query.iter().any(|(k, v)| k == "row_offset" && v == offset));
    }
}

#[tokio::test]
async fn paged_native_batches_and_first_fetch_use_exact_targeted_cursors() {
    for (manifest_only, compressed, first_chunk) in [
        (false, false, 0),
        (false, true, 0),
        (true, false, 0),
        (true, true, 0),
        (true, false, 2),
    ] {
        let server = server().await;
        let session = open(&server, false).await;
        let positional = Arc::new(Schema::new(vec![Field::new(
            "col_0",
            DataType::Int64,
            true,
        )
        .with_metadata([("wire-only".into(), "metadata".into())].into())]));
        let mut first = inline_with_schema(
            vec![Some(7), None],
            "ARROW_BATCH",
            compressed,
            positional.clone(),
        );
        let extra = inline_with_schema(vec![Some(9)], "ARROW_BATCH", compressed, positional);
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
            if first_chunk != 0 {
                terminal["result"] = json!({"next_chunk_index":first_chunk});
            }
            let mut page = first["result"].clone();
            page["chunk_index"] = json!(first_chunk);
            page["manifest"] = first["manifest"].clone();
            // The first fetch may supply logical columns.
            terminal["manifest"]["schema"] = json!({"column_count":1});
            chunk_page(&server, first_chunk, page).await;
        }
        execute_body(&server, terminal).await;
        let mut zero = inline(vec![], "ARROW_STREAM", compressed);
        zero["result"]["chunk_index"] = json!(7);
        zero["result"]["row_offset"] = json!(3);
        zero["result"]["next_chunk_index"] = json!(13);
        // Format changes need not repeat schemas or codec.
        zero["result"]["manifest"] = json!({"format":zero["manifest"]["format"],
                "schema":{"column_count":1}});
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/statements/raw-statement/result/chunks/7",
            ))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .with_priority(1)
            .expect(1)
            .mount(&server)
            .await;
        chunk_page(&server, 7, zero["result"].clone()).await;
        let mut last = inline(vec![Some(11)], "ARROW_BATCH", compressed);
        last["result"]["chunk_index"] = json!(13);
        last["result"]["row_offset"] = json!(3);
        last["result"]["next_chunk_index"] = json!(21);
        chunk_page(
            &server,
            21,
            json!({"chunk_index":21,"row_offset":4,"row_count":0}),
        )
        .await;
        chunk_page(&server, 13, last["result"].clone()).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT value");
        let mut executed = statement.execute().await.unwrap();
        let schema = executed.schema();
        assert_eq!(schema.field(0).name(), "value");
        for key in ["databricks.type_name", "databricks.type_text"] {
            assert_eq!(schema.field(0).metadata().get(key).unwrap(), "BIGINT");
        }
        assert_eq!(
            values(executed.result_stream_mut()).await,
            vec![Some(7), None, Some(9), Some(11)]
        );
        executed.close().await.unwrap();
        finish(statement, session).await;
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.method.as_str() == "POST"
                    && r.url.path() == "/api/2.0/sql/statements")
                .count(),
            1
        );
        for request in requests.iter().filter(|r| r.method.as_str() == "POST") {
            let body = request.body_json::<Value>().unwrap();
            assert_eq!(
                body["backend_compute"],
                json!({"all_purpose_cluster_compute":{"cluster_id":"cluster-1"}})
            );
            assert!(body.get("warehouse_id").is_none());
            if request.url.path().ends_with("/sessions") {
                assert_eq!(body["session_confs"], download_opt_out());
            } else {
                assert_eq!(body["format"], "ARROW_BATCH");
                assert_eq!(body["disposition"], "INLINE_OR_EXTERNAL_LINKS");
                assert_eq!(body["session_id"], "raw-session");
                assert!(body.get("wait_timeout").is_none());
            }
        }
        for request in requests.iter().filter(|r| r.method.as_str() == "GET") {
            assert_target(
                request,
                Some(match request.url.path().rsplit('/').next().unwrap() {
                    "0" | "2" => "0",
                    "21" => "4",
                    _ => "3",
                }),
            );
        }
    }
}

#[tokio::test]
async fn external_streams_preserve_signed_urls_headers_and_final_link_paging() {
    for (compressed, manifest_only) in [(false, false), (false, true), (true, false), (true, true)]
    {
        let server = server().await;
        let storage = storage_server().await;
        let session = open(&server, true).await;
        let mut body = inline(vec![Some(1), None], "ARROW_BATCH", compressed);
        let mut links = Vec::new();
        for (index, values) in [vec![Some(1), None], vec![Some(3)], vec![Some(4), Some(5)]]
            .into_iter()
            .enumerate()
        {
            let stream = inline_with_schema(
                values.clone(),
                "ARROW_STREAM",
                compressed,
                Arc::new(Schema::new(vec![Field::new(
                    "col_0",
                    DataType::Int64,
                    true,
                )
                .with_metadata([("wire".into(), index.to_string())].into())])),
            );
            let bytes = STANDARD
                .decode(stream["result"]["attachment"].as_str().unwrap())
                .unwrap();
            let url = format!("{}/chunk{index}?sig=a%2Fb%3D&x=1%2B2", storage.uri());
            links.push(external_link(
                &url,
                [0, 1, 13][index],
                [0, 2, 3][index],
                values.len() as i64,
                bytes.len(),
                Some([1, 7, 21][index]),
            ));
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
            body["manifest"].as_object_mut().unwrap().retain(|key, _| {
                !["total_chunk_count", "total_row_count", "chunks"].contains(&key.as_str())
            });
            body.as_object_mut().unwrap().remove("result");
            for (index, page) in [
                (0, json!({"next_chunk_index":3})),
                (
                    3,
                    json!({"next_chunk_internal_link":"/api/2.0/sql/statements/raw-statement/result/chunks/5"}),
                ),
                (5, initial),
            ] {
                chunk_page(&server, index, page).await;
            }
        }
        let final_page = json!({
            "manifest": {"format": "ARROW_BATCH", "schema": body["manifest"]["schema"].clone()},
            "external_links": [links[2].clone()]
        });
        execute_body(&server, body).await;
        let continuation = if compressed {
            json!({"next_chunk_internal_link":"/api/2.0/sql/statements/raw-statement/result/chunks/13"})
        } else {
            json!({"external_links":[],"next_chunk_index":13})
        };
        for (index, page) in [(7, continuation), (21, json!({"external_links":[]}))] {
            chunk_page(&server, index, page).await;
        }
        chunk_page(&server, 13, final_page).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT external_values");
        let mut executed = statement.execute().await.unwrap();
        let schema = executed.schema();
        assert_eq!(schema.field(0).name(), "value");
        for key in ["databricks.type_name", "databricks.type_text"] {
            assert_eq!(schema.field(0).metadata().get(key).unwrap(), "BIGINT");
        }
        assert_eq!(
            values(executed.result_stream_mut()).await,
            vec![Some(1), None, Some(3), Some(4), Some(5)]
        );
        executed.close().await.unwrap();
        finish(statement, session).await;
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
            assert_target(
                request,
                Some(
                    if ["/0", "/3", "/5"]
                        .iter()
                        .any(|s| request.url.path().ends_with(s))
                    {
                        "0"
                    } else if request.url.path().ends_with("/21") {
                        "5"
                    } else {
                        "3"
                    },
                ),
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
    assert_eq!(
        values(executed.result_stream_mut()).await,
        vec![Some(1), None, Some(3)]
    );
    executed.close().await.unwrap();
    finish(statement, session).await;
    let requests = server.received_requests().await.unwrap();
    let fetches = requests
        .iter()
        .filter(|request| request.method.as_str() == "GET")
        .collect::<Vec<_>>();
    assert_eq!(fetches.len(), 2, "discovery and refresh only");
    for request in fetches {
        assert_eq!(request.url.path(), route);
        assert_target(request, Some("2"));
    }
    let downloads = storage.received_requests().await.unwrap();
    assert_eq!(downloads.len(), 2);
    assert!(!downloads
        .iter()
        .any(|request| request.url.path() == "/expired"));
}

#[tokio::test]
async fn nonadvancing_apc_pages_fail_instead_of_looping() {
    for (kind, indices) in [
        ("inline", &[7, 3][..]),
        ("external", &[7, 3]),
        ("empty_external", &[7, 3]),
        ("COLUMN_BASED_SET", &[7]),
        ("FUTURE_FORMAT", &[7]),
    ] {
        for &next in indices {
            let server = server().await;
            let storage = storage_server().await;
            let session = open(&server, true).await;
            let bytes = external_stream_bytes(vec![Some(1)], false);
            let mut body = inline(vec![Some(1)], "ARROW_STREAM", false);
            body["result"]["next_chunk_index"] = json!(7);
            let mut page = body["result"].clone();
            page["next_chunk_index"] = json!(next);
            if kind != "inline" {
                let mut link = external_link(
                    &format!("{}/chunk", storage.uri()),
                    0,
                    0,
                    1,
                    bytes.len(),
                    Some(7),
                );
                body["result"] = json!({"external_links":[link.clone()]});
                link["chunk_index"] = json!(7);
                link["next_chunk_index"] = json!(next);
                page = if kind == "external" {
                    json!({"external_links":[link]})
                } else if kind == "empty_external" {
                    json!({"external_links":[],"next_chunk_index":next})
                } else {
                    json!({"manifest":{"format":kind,"schema":{"column_count":0}}})
                };
                Mock::given(method("GET"))
                    .and(path("/chunk"))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
                    .mount(&storage)
                    .await;
            }
            execute_body(&server, body).await;
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/7",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(page))
                .expect(1..)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let mut executed = statement.execute().await.unwrap();
            let error = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    match executed.next_batch().await {
                        Ok(Some(_)) => {}
                        Ok(None) => panic!("nonadvancing page must fail"),
                        Err(error) => break error,
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("continuation must not hang: {kind}, next={next}"));
            if kind.ends_with("SET") || kind.ends_with("FORMAT") {
                assert_eq!(
                    error.sql_state.as_deref(),
                    Some(if kind == "COLUMN_BASED_SET" {
                        "HYC00"
                    } else {
                        "HY000"
                    }),
                    "{error:?}"
                );
            } else {
                assert!(
                    error.message.contains(if kind == "inline" {
                        "non-monotonic"
                    } else {
                        "did not advance"
                    }),
                    "{error:?}"
                );
            }
            executed.close().await.unwrap();
            finish(statement, session).await;
        }
    }
}

#[tokio::test]
async fn download_disabled_rejects_pure_external_page_without_storage_access() {
    for stage in ["initial", "first_fetch", "continuation"] {
        let server = server().await;
        let storage = storage_server().await;
        let session = open(&server, false).await;
        let mut body = inline(vec![Some(1)], "ARROW_BATCH", false);
        let index = if stage == "continuation" { 7 } else { 0 };
        let external = json!({"external_links":[external_link(
            &format!("{}/never",storage.uri()), index, i64::from(index != 0), 1, 1, None)]});
        match stage {
            "initial" => body["result"] = external,
            _ => {
                if stage == "first_fetch" {
                    body.as_object_mut().unwrap().remove("result");
                } else {
                    body["result"]["next_chunk_index"] = json!(index);
                }
                chunk_page(&server, index, external).await;
            }
        }
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT external");
        let error = match statement.execute().await {
            Err(error) => error,
            Ok(mut executed) => {
                assert_eq!(stage, "continuation");
                assert!(executed.next_batch().await.unwrap().is_some());
                let error = executed
                    .next_batch()
                    .await
                    .expect_err("external page must fail, not EOF");
                assert_eq!(executed.next_batch().await.unwrap_err().code, error.code);
                executed.close().await.unwrap();
                error
            }
        };
        assert_eq!(error.code, ErrorCode::DataLoss);
        assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        assert!(storage.received_requests().await.unwrap().is_empty());
        finish(statement, session).await;
        let requests = server.received_requests().await.unwrap();
        let create = requests
            .iter()
            .find(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/sessions"))
            .unwrap()
            .body_json::<Value>()
            .unwrap();
        assert_eq!(create["session_confs"], download_opt_out());
    }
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
async fn ambiguous_apc_configuration_is_rejected_before_network_access() {
    // Isolate late cleanup from the no-network assertion.
    let server = MockServer::builder().start().await;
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
async fn live_zero_row_shapes_preserve_schema_and_stop_fetching() {
    for (asynchronous, external) in [(false, false), (true, false), (false, true)] {
        let server = server().await;
        let storage = storage_server().await;
        let session = open(&server, external).await;
        let mut body = inline(vec![], "ARROW_BATCH", false);
        let empty = json!({"chunk_index":0,"row_offset":0,"row_count":0});
        body["status"]["state"] = json!(if asynchronous { "SUCCEEDED" } else { "CLOSED" });
        if asynchronous {
            body.as_object_mut().unwrap().remove("result");
        } else {
            body["result"] = empty.clone();
        }
        if external {
            let mut bytes = STANDARD
                .decode(body["manifest"]["arrow_schema"].as_str().unwrap())
                .unwrap();
            bytes.extend_from_slice(&[255, 255, 255, 255, 0, 0, 0, 0]); // EOS, no record batches.
            body["result"] = json!({"external_links":[external_link(
                &format!("{}/empty", storage.uri()), 0, 0, 0, bytes.len(), None)]});
            Mock::given(method("GET"))
                .and(path("/empty"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
                .expect(1)
                .mount(&storage)
                .await;
        }
        execute_body(&server, body).await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/statements/raw-statement/result/chunks/0",
            ))
            .respond_with(if asynchronous {
                ResponseTemplate::new(200).set_body_json(empty)
            } else {
                ResponseTemplate::new(400)
                    .set_body_json(json!({"message":"Invalid OperationHandle"}))
            })
            .expect(u64::from(asynchronous))
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT value WHERE false");
        if asynchronous {
            let owner = statement.submit().await.unwrap();
            assert!(matches!(
                owner.status().await.unwrap(),
                StatementStatus::Succeeded
            ));
            let mut stream = owner.fetch_result().await.unwrap();
            assert_eq!(stream.schema().field(0).name(), "value");
            assert_eq!(stream.schema().field(0).data_type(), &DataType::Int64);
            assert!(stream.next_batch().await.unwrap().is_none());
            owner.close().await.unwrap();
        } else {
            let mut executed = statement.execute().await.unwrap();
            assert_eq!(executed.schema().field(0).name(), "value");
            assert_eq!(executed.schema().field(0).data_type(), &DataType::Int64);
            assert!(values(executed.result_stream_mut()).await.is_empty());
            executed.close().await.unwrap();
        }
        finish(statement, session).await;
    }
}

#[tokio::test]
async fn resultless_commands_do_not_fetch() {
    for body in [
        json!({"status":{"state":"CLOSED"}}),
        json!({"status":{"state":"CLOSED","num_modified_rows":17}}),
        json!({"status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_BATCH","schema":{"column_count":0,"columns":[]}}}),
    ] {
        let server = server().await;
        let session = open(&server, true).await;
        let mut body = body;
        body["statement_id"] = json!("raw-statement");
        let count = body["status"]["num_modified_rows"].as_i64();
        execute_body(&server, body).await;
        let mut statement = session.statement();
        statement.spec().sql("resultless command");
        let mut executed = statement.execute().await.unwrap();
        assert!(executed.schema().fields().is_empty());
        assert_eq!(executed.num_modified_rows(), count);
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        finish(statement, session).await;
        assert!(!server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|r| r.method.as_str() == "GET"));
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
    finish(statement, session).await;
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
async fn status_internal_link_uses_requested_id_when_response_omits_it() {
    let server = server().await;
    let session = open(&server, false).await;
    execute_body(
        &server,
        json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
    )
    .await;
    let mut terminal = inline(vec![Some(42)], "ARROW_BATCH", false);
    let page = terminal["result"].take();
    terminal.as_object_mut().unwrap().remove("statement_id");
    terminal["result"] = json!({"next_chunk_internal_link":"/api/2.0/sql/statements/raw-statement/result/chunks/0?row_offset=0"});
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/raw-statement"))
        .respond_with(ResponseTemplate::new(200).set_body_json(terminal))
        .expect(1)
        .mount(&server)
        .await;
    chunk_page(&server, 0, page).await;
    let mut statement = session.statement();
    statement.spec().sql("SELECT 42");
    let owner = statement.submit().await.unwrap();
    assert!(matches!(
        owner.status().await.unwrap(),
        StatementStatus::Succeeded
    ));
    let mut stream = owner.fetch_result().await.unwrap();
    assert!(stream.next_batch().await.unwrap().is_some());
    assert!(stream.next_batch().await.unwrap().is_none());
    owner.close().await.unwrap();
    finish(statement, session).await;
}

#[tokio::test]
async fn unfinished_and_malformed_results_fail_before_cursor_success() {
    let good = inline(vec![Some(1)], "ARROW_BATCH", false);
    let mut cases = Vec::new();
    for (field, value) in [
        ("arrow_schema", Value::Null),
        ("arrow_schema", json!(STANDARD.encode(b"not IPC"))),
    ] {
        let mut body = good.clone();
        body["manifest"][field] = value;
        cases.push((body, "HY000"));
    }
    let mut empty = good.clone();
    empty["manifest"]["arrow_schema"] = Value::Null;
    empty["result"] = json!({"chunk_index":0,"row_offset":0,"row_count":0});
    cases.push((empty, "HY000"));
    let mut invalid_link = good.clone();
    invalid_link["result"]["next_chunk_internal_link"] = json!("/next");
    cases.push((invalid_link, "HY000"));
    for (format, state) in [("COLUMN_BASED_SET", "HYC00"), ("FUTURE_FORMAT", "HY000")] {
        let mut unsupported = good.clone();
        unsupported["manifest"]["format"] = json!(format);
        cases.push((unsupported, state));
    }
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
        finish(statement, session).await;
    }
}

#[tokio::test]
async fn rejected_apc_payload_closes_the_opened_statement() {
    for delivery in ["data_array", "invalid_attachment", "invalid_batch"] {
        for entrypoint in ["execute", "submit", "execute_direct"] {
            let server = server().await;
            let session = open(&server, false).await;
            let result = if delivery == "invalid_attachment" {
                json!({"attachment":"not-base64 secret"})
            } else if delivery == "invalid_batch" {
                json!({"arrow_batches":[{"batch":"not-base64 secret"}]})
            } else {
                json!({"data_array":[["x"]]})
            };
            execute_body(
                &server,
                json!({
                    "statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
                    "result":result
                }),
            )
            .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT value");
            let error = match entrypoint {
                "submit" => statement.submit().await.err(),
                "execute_direct" => statement.execute_direct().await.err(),
                _ => statement.execute().await.err(),
            }
            .expect("rejected payload must fail");
            let (code, sql_state) = if delivery.starts_with("invalid_") {
                (ErrorCode::DataLoss, "HY000")
            } else {
                (ErrorCode::InvalidArgument, "HYC00")
            };
            assert_eq!(error.code, code);
            assert_eq!(error.sql_state.as_deref(), Some(sql_state));
            assert_eq!(error.query_id.as_deref(), Some("raw-statement"));
            assert!(!error.message.contains("secret"));
            statement.close().await.unwrap();
            let requests = server.received_requests().await.unwrap();
            let closes: Vec<_> = requests
                .iter()
                .filter(|request| {
                    request.method.as_str() == "DELETE"
                        && request.url.path() == "/api/2.0/sql/statements/raw-statement"
                })
                .collect();
            assert_eq!(closes.len(), 1, "{delivery}, {entrypoint}");
            assert!(closes[0]
                .url
                .query_pairs()
                .any(|(key, value)| { key == TARGET_KEY && value == "cluster-1" }));
            assert!(!requests.iter().any(|r| r.method.as_str() == "GET"));
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn unsupported_bindings_and_catalogs_reject_before_any_statement_dispatch() {
    let server = server().await;
    let session = open(&server, true).await;
    for native in [false, true] {
        for named in [false, true] {
            let mut statement = session.statement();
            if named {
                statement
                    .spec()
                    .sql("INSERT INTO t VALUES (:value)")
                    .param_named("value", TypedValue::Binary(vec![1, 2]))
                    .unwrap();
            } else {
                statement
                    .spec()
                    .sql("INSERT INTO t VALUES (?)")
                    .param(1, TypedValue::Binary(vec![1, 2]))
                    .unwrap();
            }
            if native {
                statement.spec().add_parameter_set();
            }
            for error in [
                statement.execute().await.err(),
                statement.submit().await.err(),
                statement.execute_direct().await.err(),
            ] {
                assert_eq!(error.unwrap().sql_state.as_deref(), Some("HYC00"));
            }
        }
    }
    for param_type in [
        "BINARY",
        "binary",
        "VARBINARY(20)",
        "ARRAY<INT>",
        " MAP <STRING,INT>",
        "STRUCT<a:INT>",
        "VARIANT",
        "GEOGRAPHY",
        " gEoMeTrY (3857) ",
    ] {
        for value in [None, Some("x".into())] {
            let mut statement = session.statement();
            statement
                .spec()
                .sql("INSERT INTO t VALUES (?)")
                .param_raw(None, param_type, value);
            for error in [
                statement.execute().await.err(),
                statement.submit().await.err(),
                statement.execute_direct().await.err(),
            ] {
                assert_eq!(error.unwrap().sql_state.as_deref(), Some("HYC00"));
            }
            statement.close().await.unwrap();
        }
    }
    let metadata = session.metadata();
    let remote_calls = [
        metadata.list_catalogs().await,
        metadata
            .primary_keys(None, None, Identifier::new("t").unwrap())
            .await,
        metadata.functions(None, None, None).await,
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
        // Key path without a namespace lookup.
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
async fn apc_result_is_take_once_across_owner_and_derived_readers() {
    for (pending, closed, mode) in [
        (false, true, "owner"),
        (false, false, "reader"),
        (true, true, "reader"),
        (true, false, "owner"),
        (true, false, "concurrent"),
        (true, false, "dml"),
        (true, false, "decode"),
        (true, true, "decode"),
    ] {
        let server = server().await;
        let session = open(&server, false).await;
        let mut terminal = inline(vec![Some(42)], "ARROW_BATCH", false);
        if mode == "dml" {
            terminal["manifest"]["schema"]["columns"][0]["name"] = json!("num_affected_rows");
        }
        if mode == "decode" {
            terminal["result"]["arrow_batches"][0]["batch"] = json!("!");
        }
        if closed {
            terminal["status"]["state"] = json!("CLOSED");
        }
        if !closed {
            let page = terminal.as_object_mut().unwrap().remove("result").unwrap();
            // APC chunks are forward-only; forbid an empty second read.
            chunk_page(&server, 0, page).await;
        }
        if pending {
            execute_body(
                &server,
                json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
            )
            .await;
            Mock::given(method("GET"))
                .and(path("/api/2.0/sql/statements/raw-statement"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(terminal.clone())
                        .set_delay(std::time::Duration::from_millis(50)),
                )
                .up_to_n_times(1)
                .with_priority(1)
                .expect(1)
                .mount(&server)
                .await;
            terminal["result"] = json!({"chunk_index":0,"row_offset":0,"row_count":0});
            Mock::given(method("GET"))
                .and(path("/api/2.0/sql/statements/raw-statement"))
                .respond_with(ResponseTemplate::new(200).set_body_json(terminal))
                .expect(0)
                .mount(&server)
                .await;
        } else {
            execute_body(&server, terminal).await;
        }
        let mut statement = session.statement();
        statement.spec().sql(if mode == "dml" {
            "UPDATE t SET x=42"
        } else {
            "SELECT 42"
        });
        let owner = statement.submit().await.unwrap();
        let early = owner.reader().unwrap();
        if mode != "concurrent" && !(mode == "decode" && closed) {
            assert!(matches!(
                owner.status().await.unwrap(),
                StatementStatus::Succeeded | StatementStatus::Closed
            ));
        }
        assert_eq!(owner.num_modified_rows(), None);
        let result = if mode == "concurrent" {
            let (first, second) = tokio::join!(owner.fetch_result(), early.await_result());
            assert!(second
                .err()
                .unwrap()
                .message
                .contains("APC result was already read"));
            first
        } else if mode == "reader" {
            early.await_result().await
        } else {
            owner.fetch_result().await
        };
        assert_eq!(owner.num_modified_rows(), (mode == "dml").then_some(42));
        if mode == "decode" {
            let error = result.err().unwrap();
            assert_eq!(error.code, ErrorCode::DataLoss);
            assert_eq!(error.sql_state.as_deref(), Some("HY000"));
        } else {
            let mut stream = result.unwrap();
            assert_eq!(values(&mut stream).await, vec![Some(42)]);
            assert!(stream.next_batch().await.unwrap().is_none());
        }
        let late = owner.reader().unwrap();
        for result in [
            owner.await_result().await,
            early.fetch_result().await,
            late.await_result().await,
        ] {
            let error = result
                .err()
                .expect("second read must not silently return empty");
            assert_eq!(
                error.code,
                databricks_sql_kernel::Error::invalid_state().code
            );
            assert!(error.message.contains("APC result was already read"));
        }
        if !(mode == "decode" && closed) {
            assert!(matches!(
                owner.status().await.unwrap(),
                StatementStatus::Succeeded | StatementStatus::Closed
            ));
        }
        owner.close().await.unwrap();
        assert_eq!(
            late.fetch_result().await.err().unwrap().code,
            ErrorCode::InvalidStatementHandle
        );
        finish(statement, session).await;
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.method.as_str() == "GET")
                .count(),
            usize::from(pending) + usize::from(!closed)
        );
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
    finish(statement, session).await;
    let requests = server.received_requests().await.unwrap();
    for request in requests
        .iter()
        .filter(|r| matches!(r.method.as_str(), "GET" | "DELETE"))
    {
        assert_target(request, (request.method.as_str() == "GET").then_some("0"));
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
async fn scalars_require_the_current_sessions_v8_negotiation_on_every_dispatch_path() {
    use databricks_sql_kernel::DirectStatement;

    // Opening an unsupported session after supported ones must not inherit capability.
    for (negotiated, session_version, allowed) in [
        (Some(42248), None, true),
        (Some(42249), Some(1), true),
        (Some(42250), Some(99999), true),
        (None, Some(99999), false),
        (Some(42247), Some(99999), false),
        (None, None, false),
    ] {
        let server = server_negotiating(negotiated, session_version).await;
        let session = open(&server, false).await;
        execute_body(&server, inline(vec![Some(7)], "ARROW_BATCH", false)).await;
        for dispatch in 0..3 {
            let mut statement = session.statement();
            statement.spec().sql("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?");
            for (index, value) in [
                TypedValue::Int64(i64::MIN),
                TypedValue::Null,
                TypedValue::String("雪' ; SELECT ? -- not SQL".into()),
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
                // Existing string-backed conversions are not native complex inputs.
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
                TypedValue::Bool(true),
                TypedValue::Float64(1.25),
            ]
            .into_iter()
            .enumerate()
            {
                statement.spec().param(index + 1, value).unwrap();
            }
            let result = match dispatch {
                0 => statement.execute().await,
                1 => match statement.submit().await {
                    Ok(pending) => {
                        assert!(
                            allowed,
                            "unsupported negotiation dispatched a bound statement"
                        );
                        assert!(pending
                            .await_result()
                            .await
                            .unwrap()
                            .next_batch()
                            .await
                            .unwrap()
                            .is_some());
                        pending.close().await.unwrap();
                        statement.close().await.unwrap();
                        continue;
                    }
                    Err(error) => Err(error),
                },
                _ => match statement.execute_direct().await {
                    Ok(DirectStatement::Completed(executed)) => Ok(executed),
                    Ok(DirectStatement::Running(_)) => panic!("terminal fixture must be ready"),
                    Err(error) => Err(error),
                },
            };
            if allowed {
                let mut executed = result.unwrap();
                assert!(executed.next_batch().await.unwrap().is_some());
                executed.close().await.unwrap();
            } else {
                assert_eq!(result.err().unwrap().sql_state.as_deref(), Some("HYC00"));
            }
            statement.close().await.unwrap();
        }
        // Missing/old negotiation never prevents unbound execution.
        let mut unbound = session.statement();
        unbound.spec().sql("SELECT 7");
        unbound.execute().await.unwrap().close().await.unwrap();
        unbound.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let bodies: Vec<Value> = requests
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .map(|r| r.body_json().unwrap())
            .collect();
        assert_eq!(bodies.len(), if allowed { 4 } else { 1 }, "{negotiated:?}");
        for (index, body) in bodies[..bodies.len() - 1].iter().enumerate() {
            assert_eq!(body["statement"], "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?");
            assert_eq!(
                body["parameters"],
                json!([
                    {"ordinal":1,"type":"BIGINT","value":i64::MIN.to_string()},
                    {"ordinal":2,"type":"STRING","value":null},
                    {"ordinal":3,"type":"STRING","value":"雪' ; SELECT ? -- not SQL"},
                    {"ordinal":4,"type":"DECIMAL(12,4)","value":"-123.4567"},
                    {"ordinal":5,"type":"TIMESTAMP_NTZ","value":"2026-05-07 12:00:00.123456"},
                    {"ordinal":6,"type":"STRING","value":r#"{"k":[1,null,"x"]}"#},
                    {"ordinal":7,"type":"STRING","value":"POINT(1 2)"},
                    {"ordinal":8,"type":"STRING","value":"LINESTRING(0 0,1 1)"},
                    {"ordinal":9,"type":"BOOLEAN","value":"true"},
                    {"ordinal":10,"type":"DOUBLE","value":"1.25"}
                ])
            );
            assert!(body.get("parameter_sets").is_none());
            assert!(body.get("warehouse_id").is_none());
            assert_eq!(
                body["backend_compute"],
                json!({"all_purpose_cluster_compute":{"cluster_id":"cluster-1"}})
            );
            if index == 1 {
                assert_eq!(body["wait_timeout"], "0s");
            } else {
                assert!(body.get("wait_timeout").is_none());
            }
        }
        session.close().await.unwrap();
    }
}

#[test]
fn c_abi_sequential_raw_bindings_continue_after_failure_without_replay() {
    use databricks_sql_kernel::c_abi::error::{kernel_get_last_error, KernelError};
    use databricks_sql_kernel::c_abi::session::*;
    use databricks_sql_kernel::c_abi::statement::*;
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::{CStr, CString};
    use wiremock::matchers::body_partial_json;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(server_negotiating(Some(42248), None));
    runtime.block_on(async {
        for (value, response) in [
            ("1", json!({"statement_id":"first", "status":{"state":"CLOSED", "num_modified_rows":2}})),
            ("2", json!({"statement_id":"failed", "status":{"state":"FAILED", "sql_state":"22003", "error":{"error_code":"NUMERIC_VALUE_OUT_OF_RANGE", "message":"middle set failed"}}})),
            ("3", json!({"statement_id":"last", "status":{"state":"CLOSED", "num_modified_rows":7}})),
        ] {
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/statements"))
                .and(body_partial_json(json!({"parameters":[
                    {"ordinal":1,"type":"DECIMAL(18,4)","value":value},
                    {"ordinal":2,"type":"VOID","value":null}
                ]})))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .expect(1)
                .mount(&server).await;
        }
    });
    unsafe {
        let mut config = std::ptr::null_mut();
        assert_eq!(
            kernel_session_config_new(&mut config),
            KernelStatusCode::Success
        );
        let host = CString::new(server.uri()).unwrap();
        let path = CString::new("/o/123/cluster-1").unwrap();
        let token = CString::new("test-token").unwrap();
        assert_eq!(
            kernel_session_config_set_http_path(config, host.as_ptr(), path.as_ptr()),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_session_config_set_auth_pat(config, token.as_ptr()),
            KernelStatusCode::Success
        );
        let mut session = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success
        );
        let mut statement = std::ptr::null_mut();
        assert_eq!(
            kernel_session_new_statement(session, &mut statement),
            KernelStatusCode::Success
        );
        let sql = CString::new("INSERT INTO t VALUES (?, ?)").unwrap();
        let decimal = CString::new("DECIMAL(18,4)").unwrap();
        let void = CString::new("VOID").unwrap();
        for (value, count) in [("1", Some(2)), ("2", None), ("3", Some(7))] {
            // The driver invokes one scalar execution per active array row.
            // Reset raw bindings on the reused statement before binding the next row.
            assert_eq!(
                kernel_statement_set_sql(statement, sql.as_ptr()),
                KernelStatusCode::Success
            );
            let value = CString::new(value).unwrap();
            assert_eq!(
                kernel_statement_bind_parameter(
                    statement,
                    std::ptr::null(),
                    decimal.as_ptr(),
                    value.as_ptr()
                ),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_statement_bind_parameter(
                    statement,
                    std::ptr::null(),
                    void.as_ptr(),
                    std::ptr::null()
                ),
                KernelStatusCode::Success
            );
            let mut executed = std::ptr::null_mut();
            let status = kernel_statement_execute(statement, &mut executed);
            if let Some(count) = count {
                assert_eq!(status, KernelStatusCode::Success);
                // Each execution exposes its own count, never a sum across rows.
                assert_eq!(kernel_executed_statement_num_modified_rows(executed), count);
                assert_eq!(
                    kernel_executed_statement_close(executed),
                    KernelStatusCode::Success
                );
            } else {
                assert_ne!(status, KernelStatusCode::Success);
                assert!(executed.is_null());
                let mut error = std::mem::MaybeUninit::<KernelError>::uninit();
                assert!(kernel_get_last_error(error.as_mut_ptr()));
                assert_eq!(
                    CStr::from_ptr(error.assume_init().sql_state)
                        .to_str()
                        .unwrap(),
                    "22003"
                );
            }
        }
        assert_eq!(kernel_statement_close(statement), KernelStatusCode::Success);
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
    }
    let requests = runtime.block_on(server.received_requests()).unwrap();
    let bodies: Vec<Value> = requests
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
        .map(|r| r.body_json().unwrap())
        .collect();
    assert_eq!(
        bodies.len(),
        3,
        "no eager describe, native batch, or failed-row replay"
    );
    for body in bodies {
        assert_eq!(body["statement"], "INSERT INTO t VALUES (?, ?)");
        assert!(body.get("parameter_sets").is_none());
        assert!(body.get("warehouse_id").is_none());
    }
}

#[tokio::test]
async fn named_typed_and_raw_scalars_preserve_names_types_and_nulls() {
    let server = server_negotiating(Some(42248), None).await;
    let session = open(&server, false).await;
    execute_body(&server, inline(vec![Some(7)], "ARROW_BATCH", false)).await;
    for raw in [false, true] {
        let mut statement = session.statement();
        statement.spec().sql("SELECT :Amount, :optional");
        if raw {
            statement.spec().param_raw(
                Some("Amount".into()),
                "DECIMAL(18,4)",
                Some("-123.4567".into()),
            );
            statement
                .spec()
                .param_raw(Some("optional".into()), "VOID", None);
        } else {
            statement
                .spec()
                .param_named(
                    "Amount",
                    TypedValue::Decimal {
                        value: "-123.4567".into(),
                        precision: 18,
                        scale: 4,
                    },
                )
                .unwrap();
            statement
                .spec()
                .param_named("optional", TypedValue::Null)
                .unwrap();
        }
        statement.execute().await.unwrap().close().await.unwrap();
        statement.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let body = requests
            .iter()
            .rev()
            .find(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .unwrap()
            .body_json::<Value>()
            .unwrap();
        let mut parameters = body["parameters"].as_array().unwrap().clone();
        parameters.sort_by_key(|p| p["name"].as_str().unwrap().to_owned());
        assert_eq!(
            parameters,
            vec![
                json!({"name":"Amount","type":"DECIMAL(18,4)","value":"-123.4567"}),
                json!({"name":"optional","type":if raw { "VOID" } else { "STRING" },"value":null}),
            ]
        );
        assert!(body.get("parameter_sets").is_none());
    }
    session.close().await.unwrap();
}

async fn fixture(version: Option<i64>, apc: bool, response: Value) -> (MockServer, Session) {
    let server = MockServer::builder().start().await;
    // FAST versions must never grant protocol capability, including when high.
    let mut session = json!({"session_id":"batch-session", "session_version":{"version_id":99999}});
    if let Some(version) = version {
        session["negotiated_protocol_version"] = json!(version);
    }
    Mock::given(method("POST"))
        .and(path(if apc {
            "/api/2.0/sql/sessions"
        } else {
            "/api/2.0/sql/warehouses/test-wh/sessions"
        }))
        .respond_with(ResponseTemplate::new(200).set_body_json(session))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    let http_path = if apc {
        "/sql/protocolv1/o/123/cluster-1"
    } else {
        "/sql/1.0/warehouses/test-wh"
    };
    let session = Session::builder()
        .connection(ConnectionConfig::from_http_path(server.uri(), http_path).unwrap())
        .auth(AuthConfig::Pat {
            token: "test-token".into(),
            identity_federation_client_id: None,
        })
        .open()
        .await
        .unwrap();
    (server, session)
}

fn count_response(counts: Vec<i64>, repeats: Option<Vec<i64>>) -> Value {
    let rows = counts.len();
    let mut fields = vec![Field::new("num_affected_rows", DataType::Int64, false)];
    let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(Int64Array::from(counts))];
    if let Some(repeats) = repeats {
        fields.push(Field::new("repeat", DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(repeats)));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut stream = Vec::new();
    let schema_length;
    {
        let mut writer = StreamWriter::try_new(&mut stream, &schema).unwrap();
        schema_length = writer.get_ref().len();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let columns: Vec<Value> = schema.fields().iter().enumerate().map(|(position, field)| {
        json!({"name":field.name(), "type_name":"BIGINT", "type_text":"BIGINT", "position":position})
    }).collect();
    json!({
        "statement_id":"batch-statement", "status":{"state":"SUCCEEDED"},
        "manifest":{"format":"ARROW_BATCH", "arrow_schema":STANDARD.encode(&stream[..schema_length]),
            "schema":{"column_count":columns.len(), "columns":columns}},
        "result":{"chunk_index":0, "row_offset":0, "row_count":rows,
            "arrow_batches":[{"batch":STANDARD.encode(&stream[schema_length..stream.len()-8]), "row_count":rows}]}
    })
}

fn bind_three_sets(statement: &mut Statement) {
    statement.spec().sql("INSERT INTO t VALUES (?)");
    for value in 1..=3 {
        statement.spec().param(1, TypedValue::Int64(value)).unwrap();
        statement.spec().add_parameter_set();
    }
}

async fn execute_count(statement: &mut Statement, mode: u8) -> Result<Option<i64>> {
    match mode {
        0 => {
            let executed = statement.execute().await?;
            let count = executed.num_modified_rows();
            executed.close().await?;
            Ok(count)
        }
        1 => {
            let executed = statement.submit().await?;
            let count = executed
                .await_result()
                .await
                .map(|_| executed.num_modified_rows());
            executed.close().await?;
            count
        }
        _ => match statement.execute_direct().await? {
            DirectStatement::Completed(executed) => {
                let count = executed.num_modified_rows();
                executed.close().await?;
                Ok(count)
            }
            DirectStatement::Running(_) => panic!("fixture completes in the initial response"),
        },
    }
}

async fn statement_bodies(server: &MockServer) -> Vec<Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
        .map(|r| r.body_json().unwrap())
        .collect()
}

#[tokio::test]
async fn native_sets_require_current_session_v10_in_all_execution_modes() {
    // Unsupported sessions opened later cannot inherit an earlier capability.
    for version in [
        Some(42251),
        Some(42250),
        Some(42249),
        Some(42248),
        Some(42247),
        None,
    ] {
        for mode in 0..3 {
            let (server, session) =
                fixture(version, true, count_response(vec![2], Some(vec![3]))).await;
            let mut statement = session.statement();
            bind_three_sets(&mut statement);
            let result = execute_count(&mut statement, mode).await;
            let bodies = statement_bodies(&server).await;
            if version.is_some_and(|v| v >= 42250) {
                assert_eq!(result.unwrap(), Some(6), "{version:?}, mode={mode}");
                assert_eq!(bodies.len(), 1);
                assert!(bodies[0].get("parameters").is_none());
                assert_eq!(
                    bodies[0]["parameter_sets"],
                    json!([
                        {"parameters":[{"ordinal":0,"type":"BIGINT","value":"1"}]},
                        {"parameters":[{"ordinal":0,"type":"BIGINT","value":"2"}]},
                        {"parameters":[{"ordinal":0,"type":"BIGINT","value":"3"}]}
                    ])
                );
                assert_eq!(bodies[0]["session_id"], "batch-session");
                assert_eq!(
                    bodies[0]["backend_compute"],
                    json!({"all_purpose_cluster_compute":{"cluster_id":"cluster-1"}})
                );
                assert!(bodies[0].get("warehouse_id").is_none());
                assert_eq!(bodies[0]["format"], "ARROW_BATCH");
                if mode == 1 {
                    assert_eq!(bodies[0]["wait_timeout"], "0s");
                } else {
                    assert!(bodies[0].get("wait_timeout").is_none());
                }
            } else {
                assert_eq!(result.unwrap_err().sql_state.as_deref(), Some("HYC00"));
                assert!(bodies.is_empty(), "{version:?}, mode={mode}");
            }
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn native_bindings_preserve_types_nulls_names_and_zero_based_ordinals() {
    for style in 0..4 {
        let (server, session) =
            fixture(Some(42250), true, count_response(vec![1], Some(vec![2]))).await;
        let mut statement = session.statement();
        let sql = if style < 2 {
            "INSERT INTO t VALUES (?, ?)"
        } else {
            "INSERT INTO t VALUES (:Amount, :text)"
        };
        statement.spec().sql(sql).row_limit(Some(1));
        let decimal = TypedValue::Decimal {
            value: "-9007199254740993.4567".into(),
            precision: 38,
            scale: 4,
        };
        let text = TypedValue::String("雪' ; SELECT ? -- not SQL".into());
        for nulls in [false, true] {
            for (index, (name, value, wire_type, wire_value)) in [
                (
                    "Amount",
                    decimal.clone(),
                    "DECIMAL(38,4)",
                    "-9007199254740993.4567",
                ),
                ("text", text.clone(), "STRING", "雪' ; SELECT ? -- not SQL"),
            ]
            .into_iter()
            .enumerate()
            {
                let value = if nulls { TypedValue::Null } else { value };
                match style {
                    0 => {
                        statement.spec().param(index + 1, value).unwrap();
                    }
                    2 => {
                        statement.spec().param_named(name, value).unwrap();
                    }
                    _ => {
                        statement.spec().param_raw(
                            (style == 3).then(|| name.to_owned()),
                            if nulls { "VOID" } else { wire_type },
                            (!nulls).then(|| wire_value.to_owned()),
                        );
                    }
                }
            }
            statement.spec().add_parameter_set();
        }
        assert_eq!(execute_count(&mut statement, 0).await.unwrap(), Some(2));
        let bodies = statement_bodies(&server).await;
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["statement"], sql);
        assert!(bodies[0].get("parameters").is_none());
        assert!(bodies[0].get("row_limit").is_none());
        assert_eq!(bodies[0]["parameter_sets"].as_array().unwrap().len(), 2);
        for (row, set) in bodies[0]["parameter_sets"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            let mut params = set["parameters"].as_array().unwrap().clone();
            assert_eq!(params.len(), 2);
            params.sort_by_key(|p| p["name"].as_str().unwrap_or("").to_owned());
            for (index, param) in params.iter().enumerate() {
                let mut expected = json!({
                    "type":if row == 1 { "VOID" } else if index == 0 { "DECIMAL(38,4)" } else { "STRING" },
                    "value":if row == 1 { Value::Null } else { json!(if index == 0 { "-9007199254740993.4567" } else { "雪' ; SELECT ? -- not SQL" }) }
                });
                if style < 2 {
                    expected["ordinal"] = json!(index);
                } else {
                    expected["name"] = json!(if index == 0 { "Amount" } else { "text" });
                }
                assert_eq!(*param, expected, "style={style}, row={row}");
            }
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn every_native_set_is_preflighted_before_any_dispatch() {
    for bad_type in [
        "typed binary",
        "BINARY",
        "VARBINARY(20)",
        "ARRAY<INT>",
        " MAP <STRING,INT>",
        "STRUCT<a:INT>",
        "VARIANT",
        "GEOGRAPHY",
        " gEoMeTrY (3857) ",
        "mixed styles",
    ] {
        for named in [false, true] {
            for mode in 0..3 {
                let (server, session) =
                    fixture(Some(42250), true, count_response(vec![1], Some(vec![5]))).await;
                let mut statement = session.statement();
                bind_three_sets(&mut statement);
                if bad_type == "typed binary" {
                    if named {
                        statement
                            .spec()
                            .param_named("p", TypedValue::Binary(vec![1, 2]))
                            .unwrap();
                    } else {
                        statement
                            .spec()
                            .param(1, TypedValue::Binary(vec![1, 2]))
                            .unwrap();
                    }
                } else if bad_type == "mixed styles" {
                    statement.spec().param(1, TypedValue::Int64(4)).unwrap();
                    statement
                        .spec()
                        .param_named("p", TypedValue::Int64(4))
                        .unwrap();
                } else {
                    // Both null and non-null unsupported wire types are rejected.
                    statement.spec().param_raw(
                        named.then(|| "p".into()),
                        bad_type,
                        (!named).then(|| "unsupported".into()),
                    );
                }
                statement.spec().add_parameter_set();
                statement.spec().param(1, TypedValue::Int64(5)).unwrap();
                statement.spec().add_parameter_set();
                let error = execute_count(&mut statement, mode).await.unwrap_err();
                if bad_type == "mixed styles" {
                    assert_eq!(error.code, ErrorCode::InvalidArgument);
                } else {
                    assert_eq!(error.sql_state.as_deref(), Some("HYC00"), "{bad_type}");
                }
                assert!(
                    statement_bodies(&server).await.is_empty(),
                    "{bad_type}, mode={mode}"
                );
                statement.close().await.unwrap();
                session.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn native_counts_are_aggregates_or_unknown_without_rejecting_success() {
    for (body, expected) in [
        (count_response(vec![1, 2, 3], None), Some(6)),
        (count_response(vec![1], Some(vec![2])), None),
        (
            json!({"statement_id":"batch-statement", "status":{"state":"CLOSED"}}),
            None,
        ),
    ] {
        for mode in 0..3 {
            let (server, session) = fixture(Some(42250), true, body.clone()).await;
            let mut statement = session.statement();
            bind_three_sets(&mut statement);
            assert_eq!(
                execute_count(&mut statement, mode).await.unwrap(),
                expected,
                "mode={mode}"
            );
            assert_eq!(statement_bodies(&server).await.len(), 1);
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn native_batches_that_finish_after_polling_keep_counts_and_never_replay() {
    for failed in [false, true] {
        for mode in 0..3 {
            let (server, session) = fixture(
                Some(42250),
                true,
                json!({"statement_id":"batch-statement", "status":{"state":"RUNNING"}}),
            )
            .await;
            let terminal = if failed {
                json!({"statement_id":"batch-statement", "status":{"state":"FAILED", "sql_state":"42P02", "error":{"error_code":"UNBOUND_SQL_PARAMETER", "message":"unbound parameter"}}})
            } else {
                count_response(vec![2], Some(vec![3]))
            };
            Mock::given(method("GET"))
                .and(path("/api/2.0/sql/statements/batch-statement"))
                .respond_with(ResponseTemplate::new(200).set_body_json(terminal))
                .expect(1)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            bind_three_sets(&mut statement);
            let result = if mode == 0 {
                execute_count(&mut statement, 0).await
            } else {
                let pending = if mode == 1 {
                    statement.submit().await.unwrap()
                } else {
                    match statement.execute_direct().await.unwrap() {
                        DirectStatement::Running(pending) => pending,
                        DirectStatement::Completed(_) => panic!("fixture must start RUNNING"),
                    }
                };
                assert_eq!(statement_bodies(&server).await.len(), 1);
                let result = pending
                    .await_result()
                    .await
                    .map(|_| pending.num_modified_rows());
                pending.close().await.unwrap();
                result
            };
            if failed {
                let error = result.unwrap_err();
                assert_eq!(error.sql_state.as_deref(), Some("42P02"));
                assert_eq!(error.error_code.as_deref(), Some("UNBOUND_SQL_PARAMETER"));
                assert!(!error.retryable);
            } else {
                assert_eq!(result.unwrap(), Some(6));
            }
            assert_eq!(statement_bodies(&server).await.len(), 1);
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn dispatched_native_rejection_preserves_diagnostics_without_replay() {
    for mode in 0..3 {
        let body = json!({"statement_id":"batch-statement", "status":{"state":"FAILED", "sql_state":"42P02", "error":{"error_code":"UNBOUND_SQL_PARAMETER", "message":"unbound parameter"}}});
        let (server, session) = fixture(Some(42250), true, body).await;
        let mut statement = session.statement();
        bind_three_sets(&mut statement);
        let error = execute_count(&mut statement, mode).await.unwrap_err();
        assert_eq!(error.sql_state.as_deref(), Some("42P02"));
        assert_eq!(error.error_code.as_deref(), Some("UNBOUND_SQL_PARAMETER"));
        assert_eq!(error.query_id.as_deref(), Some("batch-statement"));
        assert!(!error.retryable);
        let bodies = statement_bodies(&server).await;
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].get("parameters").is_none());
        assert_eq!(bodies[0]["parameter_sets"].as_array().unwrap().len(), 3);
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn warehouse_native_sets_keep_their_existing_negotiation_behavior() {
    let body = json!({"statement_id":"batch-statement", "status":{"state":"CLOSED"}});
    let (server, session) = fixture(None, false, body).await;
    let mut statement = session.statement();
    bind_three_sets(&mut statement);
    assert_eq!(execute_count(&mut statement, 0).await.unwrap(), None);
    let bodies = statement_bodies(&server).await;
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["warehouse_id"], "test-wh");
    assert!(bodies[0].get("backend_compute").is_none());
    assert!(bodies[0].get("parameters").is_none());
    assert_eq!(bodies[0]["parameter_sets"].as_array().unwrap().len(), 3);
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[test]
fn c_abi_capability_matches_dispatch_and_is_a_local_session_scoped_read() {
    use databricks_sql_kernel::c_abi::error::{kernel_get_last_error, KernelError};
    use databricks_sql_kernel::c_abi::session::*;
    use databricks_sql_kernel::c_abi::statement::*;
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::{CStr, CString};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (version, apc, expected) in [
        (Some(42250), true, true),
        (Some(42251), true, true),
        (Some(42249), true, false),
        (Some(42248), true, false),
        (Some(42247), true, false),
        (None, true, false),
        (None, false, true),
    ] {
        let (server, rust_session) = runtime.block_on(fixture(
            version,
            apc,
            json!({"statement_id":"batch-statement", "status":{"state":"CLOSED"}}),
        ));
        unsafe {
            let mut config = std::ptr::null_mut();
            assert_eq!(
                kernel_session_config_new(&mut config),
                KernelStatusCode::Success
            );
            let host = CString::new(server.uri()).unwrap();
            let http_path = CString::new(if apc {
                "/o/123/cluster-1"
            } else {
                "/sql/1.0/warehouses/test-wh"
            })
            .unwrap();
            let token = CString::new("test-token").unwrap();
            assert_eq!(
                kernel_session_config_set_http_path(config, host.as_ptr(), http_path.as_ptr()),
                KernelStatusCode::Success
            );
            assert_eq!(
                kernel_session_config_set_auth_pat(config, token.as_ptr()),
                KernelStatusCode::Success
            );
            let mut session = std::ptr::null_mut();
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::Success
            );
            let before = runtime.block_on(server.received_requests()).unwrap().len();
            let mut supported = !expected;
            for _ in 0..2 {
                assert_eq!(
                    kernel_session_supports_native_parameter_sets(session, &mut supported),
                    KernelStatusCode::Success
                );
                assert_eq!(supported, expected);
            }
            assert_eq!(
                runtime.block_on(server.received_requests()).unwrap().len(),
                before
            );
            assert_eq!(
                kernel_session_supports_native_parameter_sets(session, std::ptr::null_mut()),
                KernelStatusCode::InvalidArgument
            );
            assert_eq!(
                kernel_session_supports_native_parameter_sets(std::ptr::null(), &mut supported),
                KernelStatusCode::InvalidArgument
            );
            assert_eq!(supported, expected);
            let mut error = std::mem::MaybeUninit::<KernelError>::uninit();
            assert!(kernel_get_last_error(error.as_mut_ptr()));
            assert_eq!(
                error.assume_init_ref().code,
                KernelStatusCode::InvalidArgument as i32
            );
            assert_eq!(
                kernel_session_supports_native_parameter_sets(session, &mut supported),
                KernelStatusCode::Success
            );
            assert_eq!(supported, expected);
            assert!(!kernel_get_last_error(error.as_mut_ptr()));
            assert_eq!(
                runtime.block_on(server.received_requests()).unwrap().len(),
                before,
                "null guards and error clearing are local too"
            );
            let mut statement = std::ptr::null_mut();
            assert_eq!(
                kernel_session_new_statement(session, &mut statement),
                KernelStatusCode::Success
            );
            let sql = CString::new("INSERT INTO t VALUES (?)").unwrap();
            let int_type = CString::new("BIGINT").unwrap();
            assert_eq!(
                kernel_statement_set_sql(statement, sql.as_ptr()),
                KernelStatusCode::Success
            );
            for value in ["1", "2"] {
                let value = CString::new(value).unwrap();
                assert_eq!(
                    kernel_statement_bind_parameter(
                        statement,
                        std::ptr::null(),
                        int_type.as_ptr(),
                        value.as_ptr()
                    ),
                    KernelStatusCode::Success
                );
                assert_eq!(
                    kernel_statement_add_parameter_set(statement),
                    KernelStatusCode::Success
                );
            }
            let mut executed = std::ptr::null_mut();
            let status = kernel_statement_execute(statement, &mut executed);
            if expected {
                assert_eq!(status, KernelStatusCode::Success);
                assert_eq!(kernel_executed_statement_num_modified_rows(executed), -1);
                assert_eq!(
                    kernel_executed_statement_close(executed),
                    KernelStatusCode::Success
                );
            } else {
                assert_eq!(status, KernelStatusCode::InvalidArgument);
                assert!(executed.is_null());
                assert!(kernel_get_last_error(error.as_mut_ptr()));
                let sql_state = error.assume_init_ref().sql_state;
                assert!(!sql_state.is_null());
                assert_eq!(CStr::from_ptr(sql_state).to_str().unwrap(), "HYC00");
            }
            assert_eq!(
                runtime.block_on(statement_bodies(&server)).len(),
                usize::from(expected)
            );
            assert_eq!(kernel_statement_close(statement), KernelStatusCode::Success);
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
        runtime.block_on(rust_session.close()).unwrap();
    }
}
