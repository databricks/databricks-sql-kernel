use super::*;
use databricks_sql_kernel::{ExecutedAsyncStatement, HttpConfig};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SESSION_PATH: &str = "/api/2.0/sql/sessions/sess-test";
const STATEMENT_PATH: &str = "/api/2.0/sql/statements/stmt-cleanup";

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
        http.request_timeout = Duration::from_secs(3);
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

    async fn deletes(&self, target: &str) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|request| request.method.as_str() == "DELETE" && request.url.path() == target)
            .count()
    }

    async fn wait_for_delete(&self, session: bool) {
        let target = if session {
            SESSION_PATH
        } else {
            STATEMENT_PATH
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.deletes(target).await == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("DELETE must start");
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
            fixture
                .session_delete(200, Duration::from_millis(700))
                .await;
            fixture.statement(400, Duration::from_millis(250)).await;
            let (_statement, mut owner) = submit(&session, drained).await;
            if drained {
                ExecutedAsyncStatement::close(&mut owner).await.unwrap();
            }
            drop(owner);
            fixture.wait_for_delete(false).await;
            let (open, closing) = if closing {
                let task = tokio::spawn(session.close());
                fixture.wait_for_delete(true).await;
                (None, Some(task))
            } else {
                (Some(session), None)
            };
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
                    logs.lines()
                        .any(|line| line.contains(" DEBUG ") && line.contains("failed")),
                    "{logs}"
                );
                task.await.unwrap().unwrap();
            }
            if let Some(session) = open {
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
            let (_statement, mut owner) = submit(&session, drained).await;
            session.close().await.unwrap();
            let offset = fixture.logs().len();
            if drained {
                ExecutedAsyncStatement::close(&mut owner).await.unwrap();
            }
            drop(owner);
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(
                fixture.deletes(STATEMENT_PATH).await,
                0,
                "closed session must not send DELETE"
            );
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
        let (fixture, session) = Cleanup::open(Duration::from_secs(3)).await;
        fixture.session_delete(200, Duration::ZERO).await;
        fixture.statement(status, Duration::from_millis(250)).await;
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
        fixture.wait_for_delete(false).await;
        tokio::time::timeout(Duration::from_millis(20), async {
            session
                .attach_async_statement("stmt-unrelated")
                .await
                .unwrap();
            assert!(matches!(
                unrelated.status().await.unwrap(),
                StatementStatus::Running
            ));
        })
        .await
        .expect("an unrelated id must not wait for DELETE");
        tokio::time::timeout(Duration::from_millis(20), async {
            let mut awaited = observer.await_result().await.unwrap();
            assert!(awaited.next_batch().await.unwrap().is_none());
            let mut fetched = observer.fetch_result().await.unwrap();
            assert!(fetched.next_batch().await.unwrap().is_none());
        })
        .await
        .expect("already-attached result reads must not wait for DELETE");
        let mut attaching = Box::pin(session.attach_async_statement("stmt-cleanup"));
        let mut owner_status = Box::pin(owner.status());
        let mut observer_status = Box::pin(observer.status());
        for (name, waiting) in [
            ("owner", &mut owner_status),
            ("attached", &mut observer_status),
        ] {
            assert!(
                tokio::time::timeout(Duration::from_millis(20), waiting)
                    .await
                    .is_err(),
                "{name} status must wait for DELETE"
            );
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut attaching)
                .await
                .is_err(),
            "attach itself must wait for DELETE"
        );
        let (attached, owner_status, observer_status) =
            tokio::time::timeout(Duration::from_secs(2), async {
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
