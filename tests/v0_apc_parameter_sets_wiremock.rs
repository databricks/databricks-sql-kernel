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

//! Explicit native parameter sets through the existing public kernel API.
//! Driver opt-in, INSERT eligibility and ODBC array outcomes are caller policy.

use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, DirectStatement, ErrorCode, ExecutedStatementHandle, Result,
    Session, Statement, TypedValue,
};
use serde_json::{json, Value};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn fixture(version: Option<i64>, apc: bool, response: Value) -> (MockServer, Session) {
    let server = MockServer::start().await;
    // A high session-version counter is not a negotiated protocol capability.
    let mut session = json!({"session_id":"batch-session", "session_version":{"version_id":99}});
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
    let mut schema = vec![
        json!({"name":"num_affected_rows", "type_name":"BIGINT", "type_text":"BIGINT", "position":0}),
    ];
    let rows = counts.len();
    let mut columns = vec![json!({"i64_values":{"values":counts}})];
    if let Some(repeats) = repeats {
        schema.push(
            json!({"name":"repeat", "type_name":"BIGINT", "type_text":"BIGINT", "position":1}),
        );
        columns.push(json!({"i64_values":{"values":repeats}}));
    }
    json!({
        "statement_id":"batch-statement", "status":{"state":"SUCCEEDED"},
        "manifest":{"format":"COLUMN_BASED_SET", "schema":{"column_count":schema.len(), "columns":schema}},
        "result":{"chunk_index":0, "row_offset":0, "row_count":rows, "columnar_data":{"columns":columns}}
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
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect()
}

#[tokio::test]
async fn native_sets_require_current_session_v10_in_all_execution_modes() {
    for version in [None, Some(42247), Some(42248), Some(42249), Some(42250)] {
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
                assert_eq!(bodies[0]["parameter_sets"].as_array().unwrap().len(), 3);
                assert_eq!(bodies[0]["session_id"], "batch-session");
                assert_eq!(
                    bodies[0]["backend_compute"]["all_purpose_cluster_compute"]["cluster_id"],
                    "cluster-1"
                );
                assert!(bodies[0].get("warehouse_id").is_none());
                assert_eq!(bodies[0]["format"], "ARROW_BATCH");
                if mode == 1 {
                    assert_eq!(bodies[0]["wait_timeout"], "0s");
                } else {
                    assert!(bodies[0].get("wait_timeout").is_none());
                }
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.sql_state.as_deref(), Some("HYC00"));
                assert!(bodies.is_empty(), "{version:?}, mode={mode}");
            }
            statement.close().await.unwrap();
            session.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn raw_native_sets_preserve_zero_based_ordinals_values_and_nulls() {
    let (server, session) =
        fixture(Some(42250), true, count_response(vec![1], Some(vec![2]))).await;
    let mut statement = session.statement();
    statement
        .spec()
        .sql("INSERT INTO t VALUES (?, ?)")
        .row_limit(Some(1));
    for (number, text) in [
        (Some("9007199254740993"), Some("a'b \"c\" é")),
        (None, None),
    ] {
        statement.spec().param_raw(
            None,
            if number.is_some() { "BIGINT" } else { "VOID" },
            number.map(str::to_owned),
        );
        statement.spec().param_raw(
            None,
            if text.is_some() { "STRING" } else { "VOID" },
            text.map(str::to_owned),
        );
        statement.spec().add_parameter_set();
    }
    assert_eq!(execute_count(&mut statement, 0).await.unwrap(), Some(2));
    let bodies = statement_bodies(&server).await;
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].get("parameters").is_none());
    assert!(bodies[0].get("row_limit").is_none());
    assert_eq!(
        bodies[0]["parameter_sets"],
        json!([
            {"parameters":[{"ordinal":0,"type":"BIGINT","value":"9007199254740993"},{"ordinal":1,"type":"STRING","value":"a'b \"c\" é"}]},
            {"parameters":[{"ordinal":0,"type":"VOID","value":null},{"ordinal":1,"type":"VOID","value":null}]}
        ])
    );
    statement.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn every_native_set_is_preflighted_before_any_dispatch() {
    for bad_type in [
        "typed binary",
        "BINARY",
        "ARRAY<INT>",
        "MAP<STRING,INT>",
        "STRUCT<a:INT>",
        "mixed styles",
    ] {
        for mode in 0..3 {
            let (server, session) =
                fixture(Some(42250), true, count_response(vec![1], Some(vec![4]))).await;
            let mut statement = session.statement();
            bind_three_sets(&mut statement);
            if bad_type == "typed binary" {
                statement
                    .spec()
                    .param(1, TypedValue::Binary(vec![1, 2]))
                    .unwrap();
            } else if bad_type == "mixed styles" {
                statement.spec().param(1, TypedValue::Int64(4)).unwrap();
                statement
                    .spec()
                    .param_named("p", TypedValue::Int64(4))
                    .unwrap();
            } else {
                statement
                    .spec()
                    .param_raw(None, bad_type, Some("not supported".into()));
            }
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

#[tokio::test]
async fn native_counts_are_faithful_aggregates_or_unknown() {
    let cases = [
        (vec![2], Some(vec![3]), Some(6)),
        (vec![1, 2, 3], None, Some(6)),
        (vec![-2], Some(vec![3]), None),
        (vec![i64::MAX], Some(vec![3]), None),
        (vec![1], Some(vec![2]), None),
        (vec![1], Some(vec![0]), None),
    ];
    for (counts, repeats, expected) in cases {
        for mode in 0..3 {
            let (server, session) = fixture(
                Some(42250),
                true,
                count_response(counts.clone(), repeats.clone()),
            )
            .await;
            let mut statement = session.statement();
            bind_three_sets(&mut statement);
            assert_eq!(
                execute_count(&mut statement, mode).await.unwrap(),
                expected,
                "{counts:?}, {repeats:?}, mode={mode}"
            );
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
