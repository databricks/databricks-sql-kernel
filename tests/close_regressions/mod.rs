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

use super::*;
use databricks_sql_kernel::{ExecutedAsyncStatement, HttpConfig};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Notify;

const SESSION_PATH: &str = "/api/2.0/sql/sessions/sess-test";
const STATEMENT_PATH: &str = "/api/2.0/sql/statements/stmt-cleanup";

struct DeleteGate {
    started: Arc<Notify>,
    release: Arc<Notify>,
    released: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl DeleteGate {
    async fn mount(server: &MockServer, target: &str, status: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = format!("http://{}", listener.local_addr().unwrap());
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let released = Arc::new(AtomicBool::new(false));
        let (seen, ready) = (Arc::clone(&started), Arc::clone(&release));
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert!(line.starts_with("DELETE "), "{line}");
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            seen.notify_one();
            ready.notified().await;
            socket
                .write_all(format!("HTTP/1.1 {status} Test\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}").as_bytes())
                .await
                .unwrap();
        });
        Mock::given(method("DELETE"))
            .and(path(target))
            .respond_with(ResponseTemplate::new(307).insert_header("Location", location))
            .with_priority(1)
            .expect(1)
            .mount(server)
            .await;
        Self {
            started,
            release,
            released,
            task,
        }
    }

    async fn started(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.started.notified())
            .await
            .expect("DELETE must reach its release gate");
    }

    fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.release.notify_one();
    }
}

impl Drop for DeleteGate {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Cleanup {
    server: MockServer,
    log: tempfile::NamedTempFile,
    _logging: tracing::subscriber::DefaultGuard,
}

impl Cleanup {
    async fn open(budget: Duration) -> (Self, Session) {
        let server = MockServer::start().await;
        mount_create_session(&server).await;
        mount_delete_session(&server).await;
        mount_submit(&server, pending_body("stmt-cleanup")).await;
        let mut http = HttpConfig::default();
        http.overall_timeout = budget;
        http.request_timeout = budget.max(Duration::from_secs(3));
        http.retry_max_retries = 0;
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter("databricks::sql::kernel=debug")
            .with_ansi(false)
            .with_writer(log.reopen().unwrap())
            .finish();
        let logging = tracing::subscriber::set_default(subscriber);
        let session = Session::builder()
            .http_path(server.uri(), "/sql/1.0/warehouses/test_wh")
            .auth(AuthConfig::Pat {
                token: "test-token".into(),
                identity_federation_client_id: None,
            })
            .http(http)
            .open()
            .await
            .unwrap();
        (
            Self {
                server,
                log,
                _logging: logging,
            },
            session,
        )
    }

    async fn session_delete(&self, status: u16, delay: Duration) {
        Mock::given(method("DELETE"))
            .and(path(SESSION_PATH))
            .respond_with(ResponseTemplate::new(status).set_delay(delay))
            .with_priority(1)
            .expect(1)
            .mount(&self.server)
            .await;
    }

    async fn statement(&self, status: u16, delay: Duration) {
        let closed_at = Arc::new(Mutex::new(None::<Instant>));
        let state = Arc::clone(&closed_at);
        Mock::given(method("DELETE"))
            .and(path(STATEMENT_PATH))
            .respond_with(move |_: &wiremock::Request| {
                if status == 200 {
                    *state.lock().unwrap() = Some(Instant::now() + delay);
                }
                ResponseTemplate::new(status).set_delay(delay)
            })
            .mount(&self.server)
            .await;
        let mut body: serde_json::Value = serde_json::from_str(&succeeded_inline_body(
            "stmt-cleanup",
            &int64_batch("n", vec![]),
        ))
        .unwrap();
        body["manifest"]["total_chunk_count"] = json!(0);
        let body = body.to_string();
        Mock::given(method("GET"))
            .and(path(STATEMENT_PATH))
            .respond_with(move |_: &wiremock::Request| {
                let closed = closed_at
                    .lock()
                    .unwrap()
                    .is_some_and(|instant| Instant::now() >= instant);
                ResponseTemplate::new(200).set_body_string(if closed {
                    closed_body("stmt-cleanup")
                } else {
                    body.clone()
                })
            })
            .mount(&self.server)
            .await;
    }

    async fn held_statement(&self, status: u16, not_found: bool) -> DeleteGate {
        let gate = DeleteGate::mount(&self.server, STATEMENT_PATH, status).await;
        let released = Arc::clone(&gate.released);
        let mut body: serde_json::Value = serde_json::from_str(&succeeded_inline_body(
            "stmt-cleanup",
            &int64_batch("n", vec![]),
        ))
        .unwrap();
        body["manifest"]["total_chunk_count"] = json!(0);
        let body = body.to_string();
        Mock::given(method("GET"))
            .and(path(STATEMENT_PATH))
            .respond_with(move |_: &wiremock::Request| {
                if status == 200 && released.load(Ordering::Acquire) {
                    if not_found {
                        ResponseTemplate::new(404).set_body_json(json!({
                            "error_code": "STATEMENT_NOT_FOUND", "message": "closed"
                        }))
                    } else {
                        ResponseTemplate::new(200).set_body_string(closed_body("stmt-cleanup"))
                    }
                } else {
                    ResponseTemplate::new(200).set_body_string(body.clone())
                }
            })
            .mount(&self.server)
            .await;
        gate
    }

    async fn deletes(&self, target: &str) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|request| request.method.as_str() == "DELETE" && request.url.path() == target)
            .count()
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(self.log.path()).unwrap()
    }

    async fn failure_log(&self) -> String {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let logs = self.logs();
                if logs.contains("close_statement")
                    && logs.contains("failed")
                    && logs.contains("stmt-cleanup")
                {
                    break logs;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background failure must be logged")
    }
}

async fn submit(
    session: &Session,
    drained: bool,
) -> (databricks_sql_kernel::Statement, ExecutedAsyncStatement) {
    let mut statement = session.statement();
    statement.spec().sql("SELECT 1");
    let owner = statement.submit().await.unwrap();
    if drained {
        let mut stream = owner.await_result().await.unwrap();
        assert!(stream.next_batch().await.unwrap().is_none());
    }
    (statement, owner)
}

#[tokio::test]
async fn background_failure_warns_only_while_session_open() {
    for drained in [false, true] {
        for closing in [false, true] {
            let (fixture, session) = Cleanup::open(Duration::from_secs(3)).await;
            let session_delete = DeleteGate::mount(&fixture.server, SESSION_PATH, 200).await;
            let statement_delete = fixture.held_statement(400, false).await;
            let (_statement, mut owner) = submit(&session, drained).await;
            if drained {
                ExecutedAsyncStatement::close(&mut owner).await.unwrap();
            }
            drop(owner);
            statement_delete.started().await;
            let (open, closing) = if closing {
                let task = tokio::spawn(session.close());
                session_delete.started().await;
                (None, Some(task))
            } else {
                (Some(session), None)
            };
            statement_delete.release();
            let logs = fixture.failure_log().await;
            assert_eq!(
                logs.lines().filter(|line| line.contains(" WARN ")).count(),
                usize::from(closing.is_none()),
                "{logs}"
            );
            assert!(
                !logs.contains(" ERROR ") && !logs.contains("surfacing to caller"),
                "{logs}"
            );
            let origin = if drained {
                "after drained async close"
            } else {
                "ExecutedAsyncStatement::Drop"
            };
            assert!(logs.contains(origin), "{logs}");
            if let Some(task) = closing {
                assert!(
                    !task.is_finished(),
                    "failure must log during DeleteSession, not after it"
                );
                assert!(
                    logs.lines().any(|line| line.contains(" DEBUG ")
                        && line.contains(origin)
                        && line.contains("failed")),
                    "{logs}"
                );
                session_delete.release();
                task.await.unwrap().unwrap();
            }
            if let Some(session) = open {
                session_delete.release();
                session.close().await.unwrap();
            }
            fixture.server.verify().await;
        }
    }
}

#[tokio::test]
async fn closed_session_skips_drop_and_drained_cleanup() {
    for status in [200, 400] {
        for drained in [false, true] {
            let (fixture, session) = Cleanup::open(Duration::from_secs(3)).await;
            fixture.session_delete(status, Duration::ZERO).await;
            fixture.statement(200, Duration::ZERO).await;
            Mock::given(method("DELETE"))
                .and(path(STATEMENT_PATH))
                .respond_with(ResponseTemplate::new(200))
                .with_priority(1)
                .expect(0)
                .mount(&fixture.server)
                .await;
            let (_statement, mut owner) = submit(&session, drained).await;
            let observer = session
                .attach_async_statement("stmt-cleanup")
                .await
                .unwrap();
            session.close().await.unwrap();
            let offset = fixture.logs().len();
            if drained {
                ExecutedAsyncStatement::close(&mut owner).await.unwrap();
            }
            drop(owner);
            assert_eq!(observer.status().await.unwrap().as_str(), "Succeeded");
            let logs = fixture.logs();
            assert!(
                !logs[offset..].contains(" WARN ") && !logs[offset..].contains(" ERROR "),
                "{logs}"
            );
            fixture.server.verify().await;
        }
    }
}

#[tokio::test]
async fn attach_and_owner_and_attached_status_wait_for_cleanup() {
    for status in [200, 400] {
        let (fixture, session) = Cleanup::open(Duration::from_secs(60)).await;
        fixture.session_delete(200, Duration::ZERO).await;
        let delete = fixture.held_statement(status, false).await;
        mount_status_once(
            &fixture.server,
            "stmt-unrelated",
            running_body("stmt-unrelated"),
        )
        .await;
        let unrelated = session
            .attach_async_statement("stmt-unrelated")
            .await
            .unwrap();
        let (_statement, mut owner) = submit(&session, true).await;
        let observer = session
            .attach_async_statement("stmt-cleanup")
            .await
            .unwrap();
        let (_duplicate_statement, mut duplicate) = submit(&session, true).await;
        ExecutedAsyncStatement::close(&mut owner).await.unwrap();
        ExecutedAsyncStatement::close(&mut duplicate).await.unwrap();
        delete.started().await;
        let mut attaching = Box::pin(session.attach_async_statement("stmt-cleanup"));
        let mut owner_status = Box::pin(owner.status());
        let mut observer_status = Box::pin(observer.status());
        let independent_reads = async {
            session
                .attach_async_statement("stmt-unrelated")
                .await
                .unwrap();
            assert!(matches!(
                unrelated.status().await.unwrap(),
                StatementStatus::Running
            ));
            let mut awaited = observer.await_result().await.unwrap();
            assert!(awaited.next_batch().await.unwrap().is_none());
            let mut fetched = observer.fetch_result().await.unwrap();
            assert!(fetched.next_batch().await.unwrap().is_none());
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                biased;
                _ = &mut attaching => panic!("attach itself must wait for DELETE"),
                _ = &mut owner_status => panic!("owner status must wait for DELETE"),
                _ = &mut observer_status => panic!("attached status must wait for DELETE"),
                _ = independent_reads => {}
            }
        })
        .await
        .expect("unrelated ids and already-attached result reads must finish while DELETE is held");
        assert!(!delete.released.load(Ordering::Acquire));
        delete.release();
        let (attached, owner_status, observer_status) =
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(attaching, owner_status, observer_status)
            })
            .await
            .unwrap();
        let attached = attached.unwrap();
        for observed in [
            owner_status.unwrap(),
            observer_status.unwrap(),
            attached.status().await.unwrap(),
        ] {
            assert_eq!(
                observed.as_str(),
                if status == 200 { "Closed" } else { "Succeeded" }
            );
        }
        assert_eq!(
            fixture.deletes(STATEMENT_PATH).await,
            1,
            "duplicate handles must share one DELETE"
        );
        session.close().await.unwrap();
        fixture.server.verify().await;
    }
}

#[tokio::test]
async fn drained_owner_result_reads_wait_for_cleanup() {
    for fetch in [false, true] {
        let (fixture, session) = Cleanup::open(Duration::from_secs(60)).await;
        let delete = fixture.held_statement(200, true).await;
        let (_statement, mut owner) = submit(&session, true).await;
        ExecutedAsyncStatement::close(&mut owner).await.unwrap();
        delete.started().await;
        let mut result = Box::pin(async {
            if fetch {
                owner.fetch_result().await
            } else {
                owner.await_result().await
            }
        });
        mount_status_once(&fixture.server, "stmt-probe", running_body("stmt-probe")).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                biased;
                _ = &mut result => panic!("closed owner's result read must wait for DELETE"),
                probe = session.attach_async_statement("stmt-probe") => { probe.unwrap(); }
            }
        })
        .await
        .expect("unrelated probe must finish while owner result read waits");
        delete.release();
        let error = tokio::time::timeout(Duration::from_secs(10), result)
            .await
            .unwrap()
            .err()
            .expect("fresh status after drained close");
        assert_eq!(error.code, ErrorCode::NotFound);
        assert_eq!(fixture.deletes(STATEMENT_PATH).await, 1);
        session.close().await.unwrap();
        fixture.server.verify().await;
    }
}

#[tokio::test]
async fn drop_cleanup_does_not_delay_attach_or_status() {
    for drained in [false, true] {
        let (fixture, session) = Cleanup::open(Duration::from_secs(60)).await;
        let delete = fixture.held_statement(200, false).await;
        let (_statement, owner) = submit(&session, drained).await;
        drop(owner);
        delete.started().await;
        tokio::time::timeout(Duration::from_secs(10), async {
            let attached = session
                .attach_async_statement("stmt-cleanup")
                .await
                .unwrap();
            assert_eq!(attached.status().await.unwrap().as_str(), "Succeeded");
        })
        .await
        .expect("Drop cleanup must not delay same-id observers");
        assert!(!delete.released.load(Ordering::Acquire));
        delete.release();
        session.close().await.unwrap();
        fixture.server.verify().await;
    }
}

#[tokio::test]
async fn small_retry_budget_does_not_cap_background_delete() {
    for (budget, delay) in [
        (Duration::ZERO, Duration::from_millis(50)),
        (Duration::from_secs(1), Duration::from_millis(1200)),
    ] {
        let (fixture, session) = Cleanup::open(budget).await;
        fixture.session_delete(200, Duration::ZERO).await;
        fixture.statement(200, delay).await;
        let (_statement, mut owner) = submit(&session, true).await;
        tokio::time::timeout(
            Duration::from_millis(30),
            ExecutedAsyncStatement::close(&mut owner),
        )
        .await
        .expect("drained close must detach")
        .unwrap();
        assert!(matches!(
            owner.status().await.unwrap(),
            StatementStatus::Closed
        ));
        let logs = fixture.logs();
        assert!(
            !logs.contains(" WARN ") && !logs.contains(" ERROR "),
            "{logs}"
        );
        session.close().await.unwrap();
        fixture.server.verify().await;
    }
}
