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

//! Native parameter sets through public Rust and C entry points. These fixtures
//! establish client behavior, not live admission or server atomicity. Driver
//! opt-in, INSERT eligibility, ignored rows and array outcomes remain ODBC policy.

use databricks_sql_kernel::{
    AuthConfig, ConnectionConfig, DirectStatement, ErrorCode, ExecutedStatementHandle, Result,
    Session, Statement, TypedValue,
};
use serde_json::{json, Value};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn fixture(version: Option<i64>, apc: bool, response: Value) -> (MockServer, Session) {
    let server = MockServer::start().await;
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
        .map(|r| r.body_json().unwrap())
        .collect()
}

#[tokio::test]
async fn native_sets_require_current_session_v10_in_all_execution_modes() {
    // Unsupported sessions opened later cannot inherit an earlier capability.
    for version in [Some(42251), Some(42250), Some(42249), Some(42248), None] {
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
    use databricks_sql_kernel::c_abi::session::*;
    use databricks_sql_kernel::c_abi::statement::*;
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::CString;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (version, apc, expected) in [
        (Some(42250), true, true),
        (Some(42251), true, true),
        (Some(42249), true, false),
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
