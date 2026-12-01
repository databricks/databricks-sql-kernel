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

use databricks_sql_kernel::{AuthConfig, ExecutedAsyncStatement, LoggingConfig, Session};
use serde_json::json;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

static LOG_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn close_log_path() -> std::path::PathBuf {
    static DIRECTORY: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    DIRECTORY
        .get_or_init(|| tempfile::tempdir().unwrap())
        .path()
        .join("close.log")
}

#[tokio::test]
async fn background_close_failures_preserve_origin_and_session_lifecycle() {
    let _guard = LOG_TEST_LOCK.lock().await;
    let log_path = close_log_path();
    for (index, (drained, close_session, realtime, session_finishes_first)) in [
        (true, false, false, false),
        (true, true, false, false),
        (true, true, true, false),
        (false, false, false, false),
        (false, false, true, false),
        (false, true, false, false),
        (false, true, true, false),
        (true, true, false, true),
        (false, true, true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let offset = std::fs::read(&log_path).map_or(0, |contents| contents.len());
        let server = MockServer::start().await;
        let statement_id = format!("stmt-close-error-{index}");
        let session_path = if realtime {
            "/api/2.0/sql/warehouses/test_wh/sessions/sess-test"
        } else {
            "/api/2.0/sql/sessions/sess-test"
        };
        let statement_path = if realtime {
            format!("{session_path}/statements")
        } else {
            "/api/2.0/sql/statements".into()
        };
        let mut created =
            ResponseTemplate::new(200).set_body_json(json!({"session_id": "sess-test"}));
        if realtime {
            created = created.insert_header("x-databricks-rt-session", "true");
        }
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/test_wh/sessions"))
            .respond_with(created)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(session_path))
            .respond_with(ResponseTemplate::new(200).set_delay(
                if close_session && !session_finishes_first {
                    Duration::from_secs(2)
                } else {
                    Duration::ZERO
                },
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(&statement_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": statement_id,
                "status": {"state": "PENDING"}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("{statement_path}/{statement_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": statement_id,
                "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "format": "ARROW_STREAM",
                    "schema": {"column_count": 0, "columns": []},
                    "total_chunk_count": 0, "total_row_count": 0
                }
            })))
            .mount(&server)
            .await;
        let delete_path = format!("{statement_path}/{statement_id}");
        Mock::given(method("DELETE"))
            .and(path(&delete_path))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(json!({"error_code": "BAD_REQUEST", "message": "rejected"}))
                    .set_delay(Duration::from_millis(400)),
            )
            .expect(1)
            .mount(&server)
            .await;
        let mut logging = LoggingConfig::default();
        logging.filter = Some("databricks::sql::kernel=debug".into());
        logging.file = Some(log_path.clone());
        let session = Session::builder()
            .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
            .auth(AuthConfig::Pat {
                token: "dapi_test_token".into(),
                identity_federation_client_id: None,
            })
            .logging(logging)
            .open()
            .await
            .unwrap();
        let mut statement = session.statement();
        statement.spec().sql("SELECT 1");
        let mut owner = statement.submit().await.unwrap();
        if drained {
            let mut stream = owner.await_result().await.unwrap();
            assert!(stream.next_batch().await.unwrap().is_none());
            tokio::time::timeout(
                Duration::from_millis(150),
                ExecutedAsyncStatement::close(&mut owner),
            )
            .await
            .expect("drained close must return before the rejected DELETE")
            .unwrap();
        }
        drop(owner);
        drop(statement);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let requests = server.received_requests().await.unwrap();
                if requests.iter().any(|request| {
                    request.method.as_str() == "DELETE" && request.url.path() == delete_path
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("statement DELETE must begin");
        let (session, closing) = if close_session {
            let closing = tokio::spawn(session.close());
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let requests = server.received_requests().await.unwrap();
                    if requests.iter().any(|request| {
                        request.method.as_str() == "DELETE" && request.url.path() == session_path
                    }) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("session DELETE must be in flight");
            if session_finishes_first {
                closing.await.unwrap().unwrap();
                (None, None)
            } else {
                (None, Some(closing))
            }
        } else {
            (Some(session), None)
        };
        let expected_message = if drained {
            "background close_statement after drained async close failed"
        } else {
            "fire-and-forget close_statement on ExecutedAsyncStatement::Drop failed"
        };
        let captured = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let contents = std::fs::read_to_string(&log_path).unwrap();
                let captured = &contents[offset..];
                if captured.contains(expected_message) {
                    break captured.to_owned();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cleanup must report its origin at the expected level");
        let warnings = captured
            .lines()
            .filter(|line| line.contains(" WARN "))
            .count();
        assert_eq!(warnings, if close_session { 0 } else { 1 }, "{captured}");
        assert!(!captured.contains(" ERROR "), "{captured}");
        assert!(
            !captured.contains("Drop fallback close will run"),
            "{captured}"
        );
        if close_session {
            assert!(captured
                .lines()
                .any(|line| line.contains(" DEBUG ") && line.contains(expected_message)));
        }
        if let Some(session) = session {
            session.close().await.unwrap();
        }
        if let Some(closing) = closing {
            assert!(
                !closing.is_finished(),
                "statement failure must be classified before session close finishes"
            );
            closing.await.unwrap().unwrap();
        }
        server.verify().await;
    }
}

#[tokio::test]
async fn dropping_async_owner_skips_cleanup_only_after_session_delete_succeeds() {
    use databricks_sql_kernel::ErrorCode;

    let _guard = LOG_TEST_LOCK.lock().await;
    for (realtime, deleted_before_drop) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        for drained in [false, true] {
            let server = MockServer::start().await;
            let session_path = if realtime {
                "/api/2.0/sql/warehouses/test_wh/sessions/sess-test"
            } else {
                "/api/2.0/sql/sessions/sess-test"
            };
            let statement_path = if realtime {
                format!("{session_path}/statements")
            } else {
                "/api/2.0/sql/statements".into()
            };
            let mut created =
                ResponseTemplate::new(200).set_body_json(json!({"session_id": "sess-test"}));
            if realtime {
                created = created.insert_header("x-databricks-rt-session", "true");
            }
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/warehouses/test_wh/sessions"))
                .respond_with(created)
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path(session_path))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(&statement_path))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": "stmt-drop", "status": {"state": "PENDING"}
                })))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(format!("{statement_path}/stmt-drop")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": "stmt-drop", "status": {"state": "SUCCEEDED"},
                    "manifest": {
                        "format": "ARROW_STREAM", "schema": {"column_count": 0, "columns": []},
                        "total_chunk_count": 0, "total_row_count": 0
                    }
                })))
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path(format!("{statement_path}/stmt-drop")))
                .respond_with(ResponseTemplate::new(200))
                .expect(if deleted_before_drop { 0 } else { 1 })
                .mount(&server)
                .await;
            let session = Session::builder()
                .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
                .auth(AuthConfig::Pat {
                    token: "dapi_test_token".into(),
                    identity_federation_client_id: None,
                })
                .open()
                .await
                .unwrap();
            let mut statement = session.statement();
            statement.spec().sql("SELECT 1");
            let owner = statement.submit().await.unwrap();
            let reader = owner.reader().unwrap();
            if drained {
                let mut stream = owner.await_result().await.unwrap();
                assert!(stream.next_batch().await.unwrap().is_none());
            }
            let closing = tokio::spawn(session.close());
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if server
                        .received_requests()
                        .await
                        .unwrap()
                        .iter()
                        .any(|request| {
                            request.method.as_str() == "DELETE"
                                && request.url.path() == session_path
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("session DELETE must be in flight");
            let closing = if deleted_before_drop {
                closing.await.unwrap().unwrap();
                None
            } else {
                Some(closing)
            };
            let runtime = tokio::runtime::Handle::current();
            let tasks_before_drop = runtime.metrics().num_alive_tasks();
            drop(owner);
            if deleted_before_drop {
                assert_eq!(
                    runtime.metrics().num_alive_tasks(),
                    tasks_before_drop,
                    "owner Drop must not spawn a redundant statement cleanup"
                );
            } else {
                assert_eq!(
                    runtime.metrics().num_alive_tasks(),
                    tasks_before_drop + 1,
                    "owner Drop must spawn cleanup while session DELETE is in flight"
                );
            }
            assert_eq!(
                reader.status().await.unwrap_err().code,
                ErrorCode::InvalidStatementHandle
            );
            drop(reader);
            drop(statement);
            if let Some(closing) = closing {
                closing.await.unwrap().unwrap();
            }
            server.verify().await;
        }
    }
}

mod retry_budget_regressions {
    use databricks_sql_kernel::{
        AuthConfig, ExecutedAsyncStatement, LoggingConfig, Session, StatementStatus,
    };
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};
    use wiremock::matchers::{method, path, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn unsuccessful_session_close_restores_statement_failure_warnings() {
        let _guard = super::LOG_TEST_LOCK.lock().await;
        let log_path = super::close_log_path();
        for cancelled in [false, true] {
            for drained in [false, true] {
                let server = MockServer::start().await;
                for (request_method, request_path, response) in [
                    (
                        "POST",
                        "/api/2.0/sql/warehouses/test_wh/sessions",
                        ResponseTemplate::new(200).set_body_json(json!({"session_id": "sess-test"})),
                    ),
                    (
                        "DELETE",
                        "/api/2.0/sql/sessions/sess-test",
                        ResponseTemplate::new(if cancelled { 200 } else { 400 })
                            .set_delay(if cancelled { Duration::from_secs(2) } else { Duration::ZERO }),
                    ),
                    (
                        "POST",
                        "/api/2.0/sql/statements",
                        ResponseTemplate::new(200).set_body_json(json!({
                            "statement_id": "stmt-log-reset", "status": {"state": "PENDING"}
                        })),
                    ),
                    (
                        "GET",
                        "/api/2.0/sql/statements/stmt-log-reset",
                        ResponseTemplate::new(200).set_body_json(json!({
                            "statement_id": "stmt-log-reset", "status": {"state": "SUCCEEDED"},
                            "manifest": {
                                "format": "ARROW_STREAM", "schema": {"column_count": 0, "columns": []},
                                "total_chunk_count": 0, "total_row_count": 0
                            }
                        })),
                    ),
                    (
                        "DELETE",
                        "/api/2.0/sql/statements/stmt-log-reset",
                        ResponseTemplate::new(400).set_delay(Duration::from_millis(100)),
                    ),
                ] {
                    Mock::given(method(request_method))
                        .and(path(request_path))
                        .respond_with(response)
                        .mount(&server)
                        .await;
                }
                let mut logging = LoggingConfig::default();
                logging.filter = Some("databricks::sql::kernel=debug".into());
                logging.file = Some(log_path.clone());
                let session = Session::builder()
                    .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
                    .auth(AuthConfig::Pat {
                        token: "dapi_test_token".into(),
                        identity_federation_client_id: None,
                    })
                    .logging(logging)
                    .open()
                    .await
                    .unwrap();
                let mut statement = session.statement();
                if cancelled {
                    let closing = tokio::spawn(session.close());
                    tokio::time::timeout(Duration::from_secs(1), async {
                        loop {
                            if server
                                .received_requests()
                                .await
                                .unwrap()
                                .iter()
                                .any(|request| {
                                    request.method.as_str() == "DELETE"
                                        && request.url.path() == "/api/2.0/sql/sessions/sess-test"
                                })
                            {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("session close must be in flight before cancellation");
                    closing.abort();
                    assert!(closing.await.unwrap_err().is_cancelled());
                } else {
                    session.close().await.unwrap();
                }
                let offset = std::fs::read(&log_path).map_or(0, |contents| contents.len());
                statement.spec().sql("SELECT 1");
                let mut owner = statement.submit().await.unwrap();
                if drained {
                    let mut stream = owner.await_result().await.unwrap();
                    assert!(stream.next_batch().await.unwrap().is_none());
                    ExecutedAsyncStatement::close(&mut owner).await.unwrap();
                }
                drop(owner);
                let statement = if cancelled {
                    Some(statement)
                } else {
                    drop(statement);
                    None
                };
                let message = if drained {
                    "background close_statement after drained async close failed"
                } else {
                    "fire-and-forget close_statement on ExecutedAsyncStatement::Drop failed"
                };
                let line = tokio::time::timeout(Duration::from_secs(1), async {
                    loop {
                        let contents = std::fs::read_to_string(&log_path).unwrap();
                        if let Some(line) = contents[offset..]
                            .lines()
                            .find(|line| line.contains(message))
                        {
                            break line.to_owned();
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("later statement failure must be logged");
                assert!(
                    line.contains(" WARN "),
                    "cancelled={cancelled}, drained={drained}: {line}"
                );
                drop(statement);
                if cancelled {
                    let deleted_message = format!(
                        "Deleted session at {}/api/2.0/sql/sessions/sess-test",
                        server.uri()
                    );
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            let contents = std::fs::read_to_string(&log_path).unwrap();
                            if contents[offset..].contains(&deleted_message) {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .expect("fallback session cleanup must finish before mock reuse");
                }
            }
        }
    }

    #[tokio::test]
    async fn awaited_close_failure_does_not_promise_a_drop_retry() {
        let _guard = super::LOG_TEST_LOCK.lock().await;
        let log_path = super::close_log_path();
        let offset = std::fs::read(&log_path).map_or(0, |contents| contents.len());
        let server = MockServer::start().await;
        for (request_method, request_path, response) in [
            (
                "POST",
                "/api/2.0/sql/warehouses/test_wh/sessions",
                ResponseTemplate::new(200).set_body_json(json!({"session_id": "sess-test"})),
            ),
            (
                "DELETE",
                "/api/2.0/sql/sessions/sess-test",
                ResponseTemplate::new(200),
            ),
            (
                "POST",
                "/api/2.0/sql/statements",
                ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": "stmt-awaited", "status": {"state": "PENDING"}
                })),
            ),
            (
                "DELETE",
                "/api/2.0/sql/statements/stmt-awaited",
                ResponseTemplate::new(400).set_body_json(json!({"message": "rejected"})),
            ),
        ] {
            Mock::given(method(request_method))
                .and(path(request_path))
                .respond_with(response)
                .mount(&server)
                .await;
        }
        let mut logging = LoggingConfig::default();
        logging.filter = Some("databricks::sql::kernel=debug".into());
        logging.file = Some(log_path.clone());
        let session = Session::builder()
            .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
            .auth(AuthConfig::Pat {
                token: "dapi_test_token".into(),
                identity_federation_client_id: None,
            })
            .logging(logging)
            .open()
            .await
            .unwrap();
        let mut statement = session.statement();
        statement.spec().sql("SELECT 1");
        let mut owner = statement.submit().await.unwrap();
        assert!(ExecutedAsyncStatement::close(&mut owner).await.is_err());
        let captured = std::fs::read_to_string(log_path).unwrap();
        let captured = &captured[offset..];
        assert!(captured.contains("close_statement failed after HTTP retries; surfacing to caller"));
        assert!(
            !captured.contains("Drop fallback close will run"),
            "{captured}"
        );
        session.close().await.unwrap();
        drop(owner);
    }

    #[tokio::test]
    async fn small_retry_budget_still_closes_drained_statement() {
        let _guard = super::LOG_TEST_LOCK.lock().await;
        let log_path = super::close_log_path();
        let mut failures = Vec::new();
        for (budget, delete_delay) in [
            (Duration::ZERO, Duration::from_millis(50)),
            (Duration::from_secs(1), Duration::from_millis(1500)),
        ] {
            let offset = std::fs::read(&log_path).map_or(0, |contents| contents.len());
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/warehouses/test_wh/sessions"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({"session_id": "sess-test"})),
                )
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path("/api/2.0/sql/sessions/sess-test"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/statements"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    json!({"statement_id": "stmt-b", "status": {"state": "PENDING"}}),
                ))
                .mount(&server)
                .await;
            let closed_at: Arc<Mutex<HashMap<String, Instant>>> = Arc::default();
            let state = Arc::clone(&closed_at);
            Mock::given(method("GET"))
                .and(path_regex("^/api/2.0/sql/statements/stmt-b$"))
                .respond_with(move |_: &wiremock::Request| {
                    let closed = state.lock().unwrap().get("stmt-b").is_some_and(|closed_at| Instant::now() >= *closed_at);
                    ResponseTemplate::new(200).set_body_json(json!({
                        "statement_id": "stmt-b",
                        "status": {"state": if closed { "CLOSED" } else { "SUCCEEDED" }},
                        "manifest": {"format": "ARROW_STREAM", "schema": {"column_count": 0, "columns": []},
                                     "total_chunk_count": 0, "total_row_count": 0}
                    }))
                })
                .mount(&server)
                .await;
            let state = Arc::clone(&closed_at);
            Mock::given(method("DELETE"))
                .and(path("/api/2.0/sql/statements/stmt-b"))
                .respond_with(move |_: &wiremock::Request| {
                    state
                        .lock()
                        .unwrap()
                        .insert("stmt-b".into(), Instant::now() + delete_delay);
                    ResponseTemplate::new(200)
                        .set_body_json(json!({}))
                        .set_delay(delete_delay)
                })
                .mount(&server)
                .await;
            let mut http = databricks_sql_kernel::HttpConfig::default();
            http.overall_timeout = budget;
            let mut logging = LoggingConfig::default();
            logging.filter = Some("databricks::sql::kernel=debug".into());
            logging.file = Some(log_path.clone());
            let session = Session::builder()
                .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
                .auth(AuthConfig::Pat {
                    token: "dapi_test_token".into(),
                    identity_federation_client_id: None,
                })
                .http(http)
                .logging(logging)
                .open()
                .await
                .unwrap();
            let mut statement = session.statement();
            statement.spec().sql("SELECT 1");
            let mut owner = statement.submit().await.unwrap();
            let mut stream = owner.await_result().await.unwrap();
            assert!(stream.next_batch().await.unwrap().is_none());
            ExecutedAsyncStatement::close(&mut owner).await.unwrap();
            drop(stream);
            drop(owner);
            drop(statement);
            let attached = tokio::time::timeout(
                delete_delay + Duration::from_secs(1),
                session.attach_async_statement("stmt-b"),
            )
            .await
            .expect("attach must wait for DELETE, not stop at the retry budget")
            .unwrap();
            let after = attached.status().await.unwrap();
            let contents = std::fs::read_to_string(&log_path).unwrap_or_default();
            let warns: Vec<_> = contents[offset..]
                .lines()
                .filter(|line| line.contains(" WARN "))
                .map(str::to_owned)
                .collect();
            session.close().await.unwrap();
            if !matches!(after, StatementStatus::Closed) || !warns.is_empty() {
                failures.push(format!(
                    "budget={budget:?}: status_after={after:?}, {} WARN line(s)",
                    warns.len()
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
