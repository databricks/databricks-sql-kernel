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
    open_with_timezone(server, http, results, Some("UTC")).await
}

async fn open_with_timezone(
    server: &MockServer,
    http: HttpConfig,
    results: ResultConfig,
    timezone: Option<&str>,
) -> Session {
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
        .session_conf(
            timezone
                .into_iter()
                .map(|zone| ("TIMEZONE".into(), zone.into()))
                .collect(),
        )
        .open()
        .await
        .unwrap()
}

fn inline(values: Vec<Option<i64>>, format: &str, compressed: bool) -> Value {
    inline_with_schema(
        values,
        format,
        compressed,
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )])),
    )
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
            let positional = Arc::new(Schema::new(vec![Field::new(
                "col_0",
                DataType::Int64,
                true,
            )
            .with_metadata(std::collections::HashMap::from([(
                "wire-only".into(),
                "metadata".into(),
            )]))]));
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
                let mut page = first["result"].clone();
                page["manifest"] = first["manifest"].clone();
                // Logical columns may arrive only with the first targeted page.
                terminal["manifest"]["schema"] = json!({"column_count":1});
                Mock::given(method("GET"))
                    .and(path(
                        "/api/2.0/sql/statements/raw-statement/result/chunks/0",
                    ))
                    .respond_with(ResponseTemplate::new(200).set_body_json(page))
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
            // A page can update its format without repeating the codec or schemas.
            zero["result"]["manifest"] = json!({"format":zero["manifest"]["format"],
                "schema":{"column_count":1}});
            Mock::given(method("GET"))
                .and(path(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/7",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(zero["result"].clone()))
                .expect(1)
                .mount(&server)
                .await;
            let mut last = inline(vec![Some(11)], "ARROW_BATCH", compressed);
            if columnar {
                // A nonempty columnar page can reuse the logical columns from
                // the initial Arrow manifest without echoing any manifest.
                last["result"] =
                    json!({"columnar_data":{"columns":[{"i64_values":{"values":[11]}}]}});
            }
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
            let schema = executed.schema();
            assert_eq!(schema.field(0).name(), "value");
            for key in ["databricks.type_name", "databricks.type_text"] {
                assert_eq!(schema.field(0).metadata().get(key).unwrap(), "BIGINT");
            }
            let mut rows = Vec::new();
            while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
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
async fn columnar_timestamps_use_session_timezone_on_initial_and_continuation_pages() {
    use arrow_array::TimestampMicrosecondArray;

    for (timezone, wall_time, utc_time) in [
        (
            "UTC+05:30",
            "2026-12-17 12:34:56.123456",
            "2026-12-17T07:04:56.123456Z",
        ),
        (
            "America/Los_Angeles",
            "2026-12-17 12:34:56.123456",
            "2026-12-17T20:34:56.123456Z",
        ),
        (
            "America/Los_Angeles",
            "2026-07-17 12:34:56.123456",
            "2026-07-17T19:34:56.123456Z",
        ),
    ] {
        let server = server().await;
        let session = open_with_timezone(
            &server,
            HttpConfig::default(),
            ResultConfig::default(),
            Some(timezone),
        )
        .await;
        let mut body = json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},
            "manifest":{"schema":{"columns":[
                {"name":"instant","type_name":"TIMESTAMP","type_text":"TIMESTAMP","position":0},
                {"name":"wall","type_name":"TIMESTAMP_NTZ","type_text":"TIMESTAMP_NTZ","position":1}]}},
            "result":{"columnar_data":{"columns":[
                {"string_values":{"values":[wall_time,"ignored"]},"null_mask":STANDARD.encode([2])},
                {"string_values":{"values":[wall_time,"ignored"]},"null_mask":STANDARD.encode([2])}]}}});
        let last = body["result"].clone();
        body["result"]["next_chunk_index"] = json!(7);
        execute_body(&server, body).await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/statements/raw-statement/result/chunks/7",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(last))
            .expect(1)
            .mount(&server)
            .await;
        let expected = chrono::DateTime::parse_from_rfc3339(utc_time)
            .unwrap()
            .timestamp_micros();
        let naive = chrono::NaiveDateTime::parse_from_str(wall_time, "%Y-%m-%d %H:%M:%S%.f")
            .unwrap()
            .and_utc()
            .timestamp_micros();
        let mut statement = session.statement();
        statement.spec().sql("SELECT timestamp_vectors");
        let mut executed = statement.execute().await.unwrap();
        for _ in 0..2 {
            let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
                panic!("expected timestamp page")
            };
            for (column, value) in [(0, expected), (1, naive)] {
                let values = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                assert_eq!(
                    values.value(0),
                    value,
                    "{timezone}, {wall_time}, column {column}"
                );
                assert!(values.is_null(1));
            }
            assert_eq!(
                batch.column(0).data_type(),
                &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("Etc/UTC".into()))
            );
            assert_eq!(
                batch.column(1).data_type(),
                &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None)
            );
        }
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn columnar_timestamps_without_a_configured_zone_do_not_assume_utc() {
    use arrow_array::TimestampMicrosecondArray;

    for (type_name, is_null) in [
        ("TIMESTAMP", false),
        ("TIMESTAMP_NTZ", false),
        ("TIMESTAMP", true),
    ] {
        let server = server().await;
        let session = open_with_timezone(
            &server,
            HttpConfig::default(),
            ResultConfig::default(),
            None,
        )
        .await;
        execute_body(
            &server,
            json!({
                "statement_id":"raw-statement", "status":{"state":"SUCCEEDED"},
                "manifest":{"schema":{"columns":[
                    {"name":"t", "type_name":type_name, "type_text":type_name, "position":0}]}},
                "result":{"columnar_data":{"columns":[{
                    "string_values":{"values":["1970-01-01 00:00:00"]},
                    "null_mask":STANDARD.encode([u8::from(is_null)])}]}}
            }),
        )
        .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT timestamp_value");
        let result = statement.execute().await;
        if type_name == "TIMESTAMP" && !is_null {
            let error = result.err().expect("the server's default zone is unknown");
            assert_eq!(error.code, ErrorCode::InvalidArgument);
            assert_eq!(error.sql_state.as_deref(), Some("HYC00"));
            assert!(error.message.contains("session time zone"));
        } else {
            let mut executed = result.unwrap();
            let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
                panic!("expected timestamp batch")
            };
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            assert_eq!(values.is_null(0), is_null);
            if !is_null {
                assert_eq!(values.value(0), 0);
            }
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn columnar_timestamps_do_not_guess_the_zone_after_session_sql_changes() {
    use arrow_array::TimestampMicrosecondArray;
    use wiremock::matchers::body_partial_json;

    for (sql, state) in [
        "SET TIME ZONE 'America/Los_Angeles'",
        "set timezone = America/Los_Angeles",
        "SET spark.sql.session.timeZone=America/Los_Angeles",
        "/* config */ SET/* comment */TIME ZONE LOCAL",
        "/* outer /* inner */ still comment */ SET TIME ZONE LOCAL",
        "RESET",
        "EXECUTE IMMEDIATE 'SET TIME ZONE LOCAL'",
        r"SELECT r'\'; SET TIME ZONE LOCAL",
        r#"SELECT R"\"; RESET"#,
    ]
    .into_iter()
    .map(|sql| (sql, "SUCCEEDED"))
    .chain(
        ["PENDING", "RUNNING", "FAILED", "CANCELED"]
            .map(|state| ("SET TIME ZONE 'America/Los_Angeles'", state)),
    ) {
        let server = server().await;
        let mut results = ResultConfig::default();
        results.cloudfetch_enabled = false;
        // Hold the continuation until after the session change, so prefetch
        // cannot accidentally make the cursor's timezone snapshot test pass.
        results.inline_max_chunks_in_memory = 1;
        let session = open_with_results(&server, HttpConfig::default(), results).await;
        let body = json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},
            "manifest":{"schema":{"columns":[
                {"name":"instant","type_name":"TIMESTAMP","type_text":"TIMESTAMP","position":0}]}},
            "result":{"columnar_data":{"columns":[
                {"string_values":{"values":["1970-01-01 00:00:00"]}}]},"next_chunk_index":7}});
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/statements/raw-statement/result/chunks/7",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "columnar_data":{"columns":[{"string_values":{"values":["1970-01-01 00:00:00"]}}]}
            })))
            .mount(&server)
            .await;
        execute_body(&server, body).await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_partial_json(json!({"statement":sql})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id":"set-zone","status":{"state":state}
            })))
            .with_priority(1)
            .expect(1)
            .mount(&server)
            .await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT timestamp_value");
        let mut original = statement.execute().await.unwrap();
        let mut change = session.statement();
        change.spec().sql(sql);
        let pending_change = if state == "SUCCEEDED" {
            change.execute().await.unwrap().close().await.unwrap();
            None
        } else {
            // Submission alone makes the zone unknown. Do not wait for success
            // or close the handle before checking a later statement's decoding.
            Some(change.submit().await.unwrap())
        };
        assert!(!server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|request| request.method.as_str() == "GET"));
        // Existing cursors keep their decoding context; future statements must
        // not silently reuse it after SQL can have changed the server's zone.
        for _ in 0..2 {
            let Some(ResultBatch::Arrow(batch)) = original.next_batch().await.unwrap() else {
                panic!("expected original timestamp page")
            };
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(0),
                0
            );
        }
        assert!(original.next_batch().await.unwrap().is_none());
        original.close().await.unwrap();
        let error = statement
            .execute()
            .await
            .err()
            .expect("unknown zone must fail");
        assert_eq!(
            error.code,
            ErrorCode::InvalidArgument,
            "{sql} ({state}): {error}"
        );
        assert_eq!(error.sql_state.as_deref(), Some("HYC00"));
        assert!(error.message.contains("session time zone"));
        assert!(!server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|request| request.method.as_str() == "GET"
                && request.url.path() == "/api/2.0/sql/statements/set-zone"));
        if let Some(pending_change) = pending_change {
            pending_change.close().await.unwrap();
        }
        change.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
    }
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
                let stream = inline_with_schema(
                    values.clone(),
                    "ARROW_STREAM",
                    compressed,
                    Arc::new(Schema::new(vec![Field::new(
                        "col_0",
                        DataType::Int64,
                        true,
                    )
                    .with_metadata(std::collections::HashMap::from([(
                        "wire".into(),
                        index.to_string(),
                    )]))])),
                );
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
                    .respond_with(ResponseTemplate::new(200).set_body_json({
                        let mut page = initial;
                        page["manifest"] = body["manifest"].clone();
                        body["manifest"]["schema"] = json!({"column_count":1});
                        page
                    }))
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
                        .set_body_json(json!({"manifest":{"format":"FUTURE_ARROW_FORMAT"},
                            "external_links":[links[2].clone()]})),
                )
                .expect(1)
                .mount(&server)
                .await;
            let mut statement = session.statement();
            statement.spec().sql("SELECT external_values");
            let mut executed = statement.execute().await.unwrap();
            let schema = executed.schema();
            assert_eq!(schema.field(0).name(), "value");
            for key in ["databricks.type_name", "databricks.type_text"] {
                assert_eq!(schema.field(0).metadata().get(key).unwrap(), "BIGINT");
            }
            let mut rows = Vec::new();
            while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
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
        for (decoded_rows, declared_rows, schema_only) in [
            (0, 0, true),
            (0, 1, true),
            (0, 0, false),
            (2, 2, false),
            (2, 1, false),
            (1, 2, false),
        ] {
            let server = server().await;
            let storage = storage_server().await;
            let session = open(&server, true).await;
            let bytes = if schema_only {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    true,
                )]));
                let mut bytes = Vec::new();
                StreamWriter::try_new(&mut bytes, &schema)
                    .unwrap()
                    .finish()
                    .unwrap();
                if compressed {
                    let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                    encoder.write_all(&bytes).unwrap();
                    bytes = encoder.finish().unwrap();
                }
                bytes
            } else {
                external_stream_bytes(vec![Some(7); decoded_rows], compressed)
            };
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
                let schema = executed.schema();
                assert_eq!(schema.field(0).name(), "value");
                assert_eq!(schema.field(0).data_type(), &DataType::Int64);
                let mut rows = 0;
                while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
                    assert_eq!(batch.schema(), schema);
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
async fn external_pages_need_only_the_final_links_continuation() {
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
        let mut executed = result.unwrap();
        let mut rows = 0;
        while let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 2, "only the final link's continuation is needed");
        executed.close().await.unwrap();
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
                Mock::given(method("GET"))
                    .and(path(format!(
                        "/api/2.0/sql/statements/raw-statement/result/chunks/{index}"
                    )))
                    .respond_with(ResponseTemplate::new(200).set_body_json(external))
                    .expect(1)
                    .mount(&server)
                    .await;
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
        statement.close().await.unwrap();
        session.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let create = requests
            .iter()
            .find(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/sessions"))
            .unwrap()
            .body_json::<Value>()
            .unwrap();
        assert_eq!(create["session_confs"]["can_cloud_download"], "false");
    }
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

#[tokio::test]
async fn apc_compression_uses_existing_session_and_statement_options() {
    for enabled in [false, true] {
        let server = server().await;
        let mut results = ResultConfig::default();
        results.lz4_compression_enabled = enabled;
        let session = open_with_results(&server, HttpConfig::default(), results).await;
        execute_body(&server, inline(vec![Some(42)], "ARROW_BATCH", true)).await;
        let mut statement = session.statement();
        for option in [None, Some(!enabled), Some(enabled)] {
            statement.spec().sql("SELECT 42").lz4_compression(option);
            let mut executed = statement.execute().await.unwrap();
            assert!(executed.next_batch().await.unwrap().is_some());
            assert!(executed.next_batch().await.unwrap().is_none());
            executed.close().await.unwrap();
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let codecs = requests
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/statements"))
            .map(|r| {
                r.body_json::<Value>().unwrap()["result_compression"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        let codec = |enabled| if enabled { "LZ4_FRAME" } else { "NONE" };
        assert_eq!(
            codecs,
            vec![codec(enabled), codec(!enabled), codec(enabled)]
        );
    }
}

/// R17/AC17 fixture proof, not a measurement of an admitted live server.
#[tokio::test]
async fn three_status_only_running_polls_then_terminal_pages_deliver_once_with_fetch_retries() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for asynchronous in [false, true] {
        let server = server().await;
        let mut http = HttpConfig::default();
        http.retry_min_wait = std::time::Duration::from_millis(1);
        http.retry_max_wait = std::time::Duration::from_millis(1);
        let session = open_with_http(&server, false, http).await;
        execute_body(
            &server,
            json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}}),
        )
        .await;
        let mut terminal = inline(vec![Some(1), None], "ARROW_BATCH", true);
        let mut first = terminal["result"].take();
        first["next_chunk_internal_link"] =
            json!("/api/2.0/sql/statements/raw-statement/result/chunks/7?row_offset=2");
        terminal["result"] = json!({"next_chunk_index":0,
            "next_chunk_internal_link":"/api/2.0/sql/statements/raw-statement/result/chunks/0?row_offset=0"});
        terminal["manifest"]["total_chunk_count"] = json!(0);
        terminal["manifest"]["total_row_count"] = json!(0);
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/raw-statement"))
            .respond_with(move |_: &wiremock::Request| {
                let response = if count.fetch_add(1, Ordering::SeqCst) < 3 {
                    let running =
                        json!({"statement_id":"raw-statement","status":{"state":"RUNNING"}});
                    assert!(running.get("result").is_none(), "zero result-payload bytes");
                    running
                } else {
                    terminal.clone()
                };
                ResponseTemplate::new(200).set_body_json(response)
            })
            .expect(4)
            .mount(&server)
            .await;
        let mut last = inline(vec![Some(3), Some(4)], "ARROW_BATCH", true)["result"].take();
        last["chunk_index"] = json!(7);
        last["row_offset"] = json!(2);
        for (index, data) in [(0, first), (7, last)] {
            Mock::given(method("GET"))
                .and(path(format!(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/{index}"
                )))
                .respond_with(ResponseTemplate::new(503))
                .up_to_n_times(1)
                .with_priority(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(format!(
                    "/api/2.0/sql/statements/raw-statement/result/chunks/{index}"
                )))
                .respond_with(ResponseTemplate::new(200).set_body_json(data))
                .with_priority(2)
                .expect(1)
                .mount(&server)
                .await;
        }
        let mut statement = session.statement();
        statement.spec().sql("SELECT large_result");
        let pending = if asynchronous {
            Some(statement.submit().await.unwrap())
        } else {
            None
        };
        let mut sync_owner = None;
        let mut async_stream = None;
        let executed = if let Some(pending) = pending.as_ref() {
            for _ in 0..3 {
                assert!(matches!(
                    pending.status().await.unwrap(),
                    StatementStatus::Running
                ));
            }
            assert!(matches!(
                pending.status().await.unwrap(),
                StatementStatus::Succeeded
            ));
            async_stream.insert(pending.fetch_result().await.unwrap())
        } else {
            sync_owner
                .insert(statement.execute().await.unwrap())
                .result_stream_mut()
        };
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
        assert_eq!(rows, vec![Some(1), None, Some(3), Some(4)]);
        assert_eq!(polls.load(Ordering::SeqCst), 4);
        assert!(executed.next_batch().await.unwrap().is_none());
        if let Some(stream) = async_stream {
            stream.close();
        }
        if let Some(pending) = pending {
            pending.close().await.unwrap();
        }
        if let Some(owner) = sync_owner {
            owner.close().await.unwrap();
        }
        statement.close().await.unwrap();
        session.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let submits = requests
            .iter()
            .filter(|r| r.method.as_str() == "POST" && r.url.path() == "/api/2.0/sql/statements")
            .collect::<Vec<_>>();
        assert_eq!(submits.len(), 1, "fetch retry must not replay SQL");
        let submit: Value = submits[0].body_json().unwrap();
        if asynchronous {
            assert_eq!(submit["wait_timeout"], "0s");
        } else {
            assert!(submit.get("wait_timeout").is_none());
        }
        for request in requests.iter().filter(|r| r.method.as_str() == "GET") {
            assert!(request.body.is_empty());
            assert_eq!(request.headers.get("x-databricks-org-id").unwrap(), "123");
            let pairs = request.url.query_pairs().collect::<Vec<_>>();
            assert_eq!(pairs.iter().filter(|(key, _)| key == TARGET_KEY).count(), 1);
            assert!(pairs
                .iter()
                .any(|(key, value)| key == TARGET_KEY && value == "cluster-1"));
            assert!(pairs.iter().any(|(key, value)| key == "row_offset"
                && value
                    == if request.url.path().ends_with("/7") {
                        "2"
                    } else {
                        "0"
                    }));
        }
        for index in [0, 7] {
            let retry = requests
                .iter()
                .filter(|r| r.url.path().ends_with(&format!("/chunks/{index}")))
                .collect::<Vec<_>>();
            assert_eq!(retry.len(), 2);
            assert_eq!(retry[0].url, retry[1].url);
            assert_eq!(retry[0].body, retry[1].body);
        }
    }
}

#[tokio::test]
async fn ordinary_values_match_across_columnar_and_compressed_arrow_formats() {
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int16Array, Int32Array, Int8Array, StringArray, TimestampMicrosecondArray,
    };
    let timestamp = 86_400_123_456_i64;
    let specs: Vec<(&str, &str, Value, ArrayRef)> = vec![
        (
            "BOOLEAN",
            "bool_values",
            json!(true),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(true)])),
        ),
        (
            "TINYINT",
            "byte_values",
            json!(-128),
            Arc::new(Int8Array::from(vec![Some(-128), None, Some(-128)])),
        ),
        (
            "SMALLINT",
            "i16_values",
            json!(-32768),
            Arc::new(Int16Array::from(vec![Some(-32768), None, Some(-32768)])),
        ),
        (
            "INT",
            "i32_values",
            json!(i32::MAX),
            Arc::new(Int32Array::from(vec![Some(i32::MAX), None, Some(i32::MAX)])),
        ),
        (
            "BIGINT",
            "i64_values",
            json!(i64::MIN.to_string()),
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MIN)])),
        ),
        (
            "FLOAT",
            "double_values",
            json!(1.25),
            Arc::new(Float32Array::from(vec![Some(1.25), None, Some(1.25)])),
        ),
        (
            "DOUBLE",
            "double_values",
            json!(-5.5),
            Arc::new(Float64Array::from(vec![Some(-5.5), None, Some(-5.5)])),
        ),
        (
            "STRING",
            "string_values",
            json!("snow ☃\u{0000}"),
            Arc::new(StringArray::from(vec![
                Some("snow ☃\u{0000}"),
                None,
                Some("snow ☃\u{0000}"),
            ])),
        ),
        (
            "BINARY",
            "binary_values",
            json!(STANDARD.encode([0, 255, 127])),
            Arc::new(BinaryArray::from(vec![
                Some(&[0, 255, 127][..]),
                None,
                Some(&[0, 255, 127][..]),
            ])),
        ),
        (
            "DATE",
            "string_values",
            json!("1970-01-02"),
            Arc::new(Date32Array::from(vec![Some(1), None, Some(1)])),
        ),
        (
            "TIMESTAMP",
            "string_values",
            json!("1970-01-02 00:00:00.123456"),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(timestamp), None, Some(timestamp)])
                    .with_timezone("Etc/UTC"),
            ),
        ),
        (
            "TIMESTAMP_NTZ",
            "string_values",
            json!("1970-01-02 00:00:00.123456"),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(timestamp),
                None,
                Some(timestamp),
            ])),
        ),
        (
            "DECIMAL(20,2)",
            "string_values",
            json!("1234567890123456.78"),
            Arc::new(
                Decimal128Array::from(vec![
                    Some(123456789012345678),
                    None,
                    Some(123456789012345678),
                ])
                .with_precision_and_scale(20, 2)
                .unwrap(),
            ),
        ),
        (
            "ARRAY<INT>",
            "string_values",
            json!("[1,null,2]"),
            Arc::new(StringArray::from(vec![
                Some("[1,null,2]"),
                None,
                Some("[1,null,2]"),
            ])),
        ),
        (
            "STRUCT<x:INT>",
            "string_values",
            json!("{\"x\":7}"),
            Arc::new(StringArray::from(vec![
                Some("{\"x\":7}"),
                None,
                Some("{\"x\":7}"),
            ])),
        ),
        (
            "MAP<STRING,INT>",
            "string_values",
            json!("{\"k\":1}"),
            Arc::new(StringArray::from(vec![
                Some("{\"k\":1}"),
                None,
                Some("{\"k\":1}"),
            ])),
        ),
    ];
    let fields = specs
        .iter()
        .enumerate()
        .map(|(i, (_, _, _, array))| Field::new(format!("c{i}"), array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let expected = RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        specs.iter().map(|(_, _, _, array)| array.clone()).collect(),
    )
    .unwrap();
    let columns = specs
        .iter()
        .enumerate()
        .map(|(i, (kind, _, _, _))| {
            let name = kind.split(['(', '<']).next().unwrap();
            let mut column =
                json!({"name":format!("c{i}"),"type_name":name,"type_text":kind,"position":i});
            if name == "DECIMAL" {
                // Qualifiers win over unqualified/default type text.
                column["type_text"] = json!("DECIMAL");
                column["type_precision"] = json!(20);
                column["type_scale"] = json!(2);
            }
            column
        })
        .collect::<Vec<_>>();
    let mut schema_bytes = Vec::new();
    StreamWriter::try_new(&mut schema_bytes, &expected.schema())
        .unwrap()
        .finish()
        .unwrap();
    let schema_len = schema_bytes.len() - 8;
    let mut stream = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut stream, &expected.schema()).unwrap();
        writer.write(&expected).unwrap();
        writer.finish().unwrap();
    }
    for (format, compressed) in [
        ("COLUMN_BASED_SET", false),
        ("ARROW_BATCH", false),
        ("ARROW_BATCH", true),
        ("ARROW_STREAM", true),
    ] {
        let server = server().await;
        let session = open(&server, false).await;
        let mut manifest = json!({"format":format,"schema":{"column_count":specs.len(),"columns":columns},"result_compression":if compressed {"LZ4_FRAME"} else {"NONE"}});
        let result = if format == "COLUMN_BASED_SET" {
            let vectors = specs.iter().map(|(_,arm,value,_)| json!({(*arm):{"values":[value, {"ignored":"null placeholder"}, value]},"null_mask":STANDARD.encode([2])})).collect::<Vec<_>>();
            json!({"row_count":3,"columnar_data":{"columns":vectors}})
        } else {
            manifest["arrow_schema"] = json!(STANDARD.encode(&schema_bytes));
            let mut bytes = if format == "ARROW_BATCH" {
                stream[schema_len..stream.len() - 8].to_vec()
            } else {
                stream.clone()
            };
            if compressed {
                let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                encoder.write_all(&bytes).unwrap();
                bytes = encoder.finish().unwrap();
            }
            if format == "ARROW_BATCH" {
                json!({"row_count":3,"arrow_batches":[{"row_count":3,"batch":STANDARD.encode(bytes)}]})
            } else {
                json!({"row_count":3,"attachment":STANDARD.encode(bytes)})
            }
        };
        execute_body(&server, json!({"statement_id":"raw-statement","status":{"state":"SUCCEEDED"},"manifest":manifest,"result":result})).await;
        let mut statement = session.statement();
        statement.spec().sql("SELECT ordinary_types");
        let mut executed = statement.execute().await.unwrap();
        let Some(ResultBatch::Arrow(batch)) = executed.next_batch().await.unwrap() else {
            panic!("expected data")
        };
        for (i, array) in batch.columns().iter().enumerate() {
            assert_eq!(
                array.to_data(),
                expected.column(i).to_data(),
                "{format}/{compressed} column {i}"
            );
        }
        assert_eq!(
            batch
                .schema()
                .field(12)
                .metadata()
                .get("databricks.type_precision")
                .map(String::as_str),
            Some("20")
        );
        assert!(executed.next_batch().await.unwrap().is_none());
        executed.close().await.unwrap();
        statement.close().await.unwrap();
        session.close().await.unwrap();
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
async fn deferred_builder_path_errors_preserve_structural_diagnostics() {
    // A pooled API listener can receive cleanup from its previous owner.
    let server = MockServer::builder().start().await;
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
    // Keep the no-network assertion independent of delayed cleanup in other tests.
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
            assert_eq!(body["result_compression"], "LZ4_FRAME");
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
    let storage = storage_server().await;
    let mut cases = Vec::new();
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

#[tokio::test]
async fn unsupported_bindings_and_catalogs_reject_before_any_statement_dispatch() {
    let server = server().await;
    let session = open(&server, true).await;
    // Even V10 does not enable native arrays in P4.
    for (native, value) in [
        (false, TypedValue::Binary(vec![1, 2])),
        (true, TypedValue::Int64(1)),
        (true, TypedValue::Binary(vec![1, 2])),
    ] {
        for named in [false, true] {
            let mut statement = session.statement();
            statement.spec().sql(if named {
                "INSERT INTO t VALUES (:value)"
            } else {
                "INSERT INTO t VALUES (?)"
            });
            if named {
                statement
                    .spec()
                    .param_named("value", value.clone())
                    .unwrap();
            } else {
                statement.spec().param(1, value.clone()).unwrap();
            }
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
            for dispatch in 0..3 {
                let error = match dispatch {
                    0 => statement.execute().await.err().unwrap(),
                    1 => statement.submit().await.err().unwrap(),
                    _ => statement.execute_direct().await.err().unwrap(),
                };
                assert_eq!(
                    error.sql_state.as_deref(),
                    Some("HYC00"),
                    "{param_type}: {error:?}"
                );
            }
            statement.close().await.unwrap();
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
    let server = runtime.block_on(server_negotiating(Some(42247), Some(99999)));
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
