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

//! Host HTTP sender tests: every request class reaches the sender, request and
//! response fidelity, retries by error kind, and per-session telemetry.

use super::*;
use crate::auth::PersonalAccessToken;
use crate::client::http::{DatabricksHttpClient, HttpClientConfig};
use crate::client::retry::{build_retry_configs, RequestType, RetryConfig};
use crate::config::{AuthConfig, ConnectionConfig, HttpConfig, TelemetryConfig};
use crate::session::Session;
use crate::telemetry::DriverSystemConfiguration;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

type Handler =
    dyn Fn(&HostHttpRequest) -> std::result::Result<HostHttpResponse, HostHttpError> + Send + Sync;

/// A test sender that records every request and answers with `handler`.
pub(crate) struct Recorder {
    seen: Mutex<Vec<HostHttpRequest>>,
    handler: Box<Handler>,
}

impl Recorder {
    pub(crate) fn new(
        handler: impl Fn(&HostHttpRequest) -> std::result::Result<HostHttpResponse, HostHttpError>
            + Send
            + Sync
            + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            handler: Box::new(handler),
        })
    }

    pub(crate) fn requests(&self) -> Vec<HostHttpRequest> {
        self.seen.lock().unwrap().clone()
    }

    pub(crate) fn sender(self: &Arc<Self>) -> HostSender {
        HostSender::new(Arc::clone(self) as Arc<dyn HostHttpSender>)
    }

    /// `METHOD path` of every request so far.
    pub(crate) fn routes(&self) -> Vec<String> {
        self.requests()
            .iter()
            .map(|r| format!("{} {}", r.method, path_of(&r.url)))
            .collect()
    }
}

impl HostHttpSender for Recorder {
    fn send(
        &self,
        request: &HostHttpRequest,
    ) -> std::result::Result<HostHttpResponse, HostHttpError> {
        self.seen.lock().unwrap().push(request.clone());
        (self.handler)(request)
    }
}

/// A request built without a `reqwest::Client`, which on `tls-rustls` needs a
/// process-wide crypto provider that only some other tests install.
pub(crate) fn bare_request(method: reqwest::Method, url: &str) -> reqwest::Request {
    reqwest::Request::new(method, url.parse().expect("test URL"))
}

pub(crate) fn path_of(url: &str) -> String {
    reqwest::Url::parse(url)
        .map(|u| u.path().to_string())
        .unwrap_or_default()
}

pub(crate) fn header<'a>(request: &'a HostHttpRequest, name: &str) -> Option<&'a [u8]> {
    request
        .headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_slice())
}

pub(crate) fn respond(
    status: i32,
    headers: &[(&str, &str)],
    body: impl Into<Vec<u8>>,
) -> std::result::Result<HostHttpResponse, HostHttpError> {
    Ok(HostHttpResponse {
        status,
        headers: headers
            .iter()
            .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect(),
        body: body.into(),
        ..Default::default()
    })
}

pub(crate) fn json(
    status: i32,
    value: serde_json::Value,
) -> std::result::Result<HostHttpResponse, HostHttpError> {
    respond(
        status,
        &[("content-type", "application/json")],
        value.to_string(),
    )
}

fn arrow_ipc_one_row() -> Vec<u8> {
    use arrow_array::{Int64Array, RecordBatch};
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![42_i64])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let mut buf = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    buf
}

/// A canned workspace at `host`: OIDC discovery and token, feature flags,
/// sessions, one statement whose result is one external link, that chunk, and
/// telemetry. Anything else is a 404.
pub(crate) fn canned_workspace(
    host: String,
    session_id: &'static str,
) -> impl Fn(&HostHttpRequest) -> std::result::Result<HostHttpResponse, HostHttpError> + Send + Sync
{
    let chunk = arrow_ipc_one_row();
    move |request| {
        let path = path_of(&request.url);
        match (request.method.as_str(), path.as_str()) {
            ("GET", "/oidc/.well-known/oauth-authorization-server") => json(
                200,
                serde_json::json!({
                    "authorization_endpoint": format!("{host}/oidc/v1/authorize"),
                    "token_endpoint": format!("{host}/oidc/v1/token"),
                }),
            ),
            ("POST", "/oidc/v1/token") => json(
                200,
                serde_json::json!({
                    "access_token": "fake-access-token",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                }),
            ),
            ("GET", p) if p.starts_with("/api/2.0/connector-service/feature-flags/") => json(
                200,
                serde_json::json!({"flags": [{"name": "example.flag", "value": "true"}], "ttl_seconds": 300}),
            ),
            ("POST", "/api/2.0/sql/warehouses/wh/sessions") => {
                json(200, serde_json::json!({"session_id": session_id}))
            }
            ("POST", "/api/2.0/sql/statements") => json(
                200,
                serde_json::json!({
                    "statement_id": "stmt-host",
                    "status": {"state": "SUCCEEDED"},
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "schema": {"column_count": 1, "columns": [{
                            "name": "id", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0,
                        }]},
                        "total_chunk_count": 1,
                        "total_row_count": 1,
                        "total_byte_count": chunk.len(),
                        "truncated": false,
                    },
                    "result": {"external_links": [{
                        "external_link": format!("{host}/cloudfetch/stmt-host/0?sig=presigned"),
                        "expiration": "2099-01-01T00:00:00.000Z",
                        "chunk_index": 0,
                        "row_offset": 0,
                        "row_count": 1,
                        "byte_count": chunk.len(),
                    }]},
                }),
            ),
            ("GET", "/cloudfetch/stmt-host/0") => respond(200, &[], chunk.clone()),
            ("DELETE", _) => json(200, serde_json::json!({})),
            ("POST", "/telemetry-ext") => json(200, serde_json::json!({"numProtoSuccess": 1})),
            _ => respond(
                404,
                &[],
                format!("no canned response for {} {path}", request.method),
            ),
        }
    }
}

/// A loopback listener that counts the connections anything opens to it. The
/// session host points here, so a request that bypassed the sender would be
/// counted.
async fn counting_listener() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("https://{}", listener.local_addr().unwrap());
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    let task = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            drop(socket);
        }
    });
    (host, accepted, task)
}

fn sender_http_config(sender: HostSender) -> HttpConfig {
    HttpConfig {
        host_sender: Some(sender),
        ..HttpConfig::default()
    }
}

/// Poll until `routes` contains `route`, for requests sent in the background.
async fn wait_for_route(recorder: &Recorder, route: &str) {
    for _ in 0..100 {
        if recorder.routes().iter().any(|r| r == route) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{route} never reached the sender: {:?}", recorder.routes());
}

/// AC-1: OAuth discovery and token, feature flags, SQL API, CloudFetch and
/// telemetry all reach the host sender, and the kernel's own client opens no
/// connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_sender_carries_every_request_class() {
    let (host, accepted, listener) = counting_listener().await;
    let recorder = Recorder::new(canned_workspace(host.clone(), "sess-host"));
    let session = Session::builder()
        .connection(ConnectionConfig::from_http_path(&host, "/sql/1.0/warehouses/wh").unwrap())
        .auth(
            AuthConfig::oauth_m2m(
                Some("client-id".into()),
                Some("client-secret".into()),
                None,
                None,
                None,
            )
            .unwrap(),
        )
        .http(sender_http_config(recorder.sender()))
        .telemetry(TelemetryConfig {
            enabled: Some(true),
            ..TelemetryConfig::default()
        })
        .driver_system_configuration(DriverSystemConfiguration {
            driver_name: Some("databricks-sql-go".into()),
            driver_version: Some("1.2.3".into()),
            ..DriverSystemConfiguration::default()
        })
        .open()
        .await
        .expect("session opens through the host sender");

    let mut statement = session.statement();
    statement.spec().sql("SELECT id FROM range(1)");
    let mut executed = statement.execute().await.expect("execute");
    let mut rows = 0;
    while let Some(batch) = executed
        .result_stream_mut()
        .next_batch()
        .await
        .expect("batch")
    {
        let crate::ResultBatch::Arrow(batch) = batch;
        rows += batch.num_rows();
    }
    assert_eq!(rows, 1, "the CloudFetch chunk came through the sender");
    executed.close().await.expect("close statement");
    session.close().await.expect("close session");
    wait_for_route(&recorder, "POST /telemetry-ext").await;

    let routes = recorder.routes();
    for route in [
        "GET /oidc/.well-known/oauth-authorization-server",
        "POST /oidc/v1/token",
        "GET /api/2.0/connector-service/feature-flags/GOLANG/1.2.3",
        "POST /api/2.0/sql/warehouses/wh/sessions",
        "POST /api/2.0/sql/statements",
        "GET /cloudfetch/stmt-host/0",
        "POST /telemetry-ext",
    ] {
        assert!(
            routes.iter().any(|r| r == route),
            "{route} missing: {routes:?}"
        );
    }
    assert!(
        routes.iter().any(|r| r.starts_with("DELETE ")),
        "session or statement close missing: {routes:?}"
    );
    // The presigned query reaches the transport intact.
    assert!(recorder
        .requests()
        .iter()
        .any(|r| r.url.ends_with("/cloudfetch/stmt-host/0?sig=presigned")));
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "the kernel's own client must open no connection"
    );
    listener.abort();
}

fn fast_retry(max_retries: u32) -> HashMap<crate::client::retry::RequestCategory, RetryConfig> {
    build_retry_configs(
        &RetryConfig {
            min_wait: Duration::from_millis(1),
            max_wait: Duration::from_millis(5),
            overall_timeout: Duration::from_secs(10),
            max_retries,
            override_retryable_codes: None,
        },
        &HashMap::new(),
    )
}

fn client(
    config: HttpClientConfig,
    sender: Option<HostSender>,
    max_retries: u32,
) -> DatabricksHttpClient {
    let client = DatabricksHttpClient::new(config, fast_retry(max_retries))
        .unwrap()
        .with_host_sender(sender);
    client.set_auth_provider(Arc::new(PersonalAccessToken::new("test-token")));
    client
}

fn post(client: &DatabricksHttpClient, url: &str) -> reqwest::Request {
    client
        .inner()
        .post(url)
        .header("content-type", "application/json")
        .body(r#"{"statement":"SELECT 1"}"#)
        .build()
        .unwrap()
}

/// AC-2: the host request carries what the kernel's own client would put on
/// the wire (custom, auth and org-id headers, the effective User-Agent), the
/// exact body, and a finite deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_request_carries_headers_body_and_deadline() {
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    let config = HttpClientConfig {
        org_id: Some("1234".into()),
        read_timeout: Duration::from_secs(7),
        custom_headers: vec![
            ("X-Custom".into(), "yes".into()),
            ("User-Agent".into(), "GoDriver/1.0".into()),
        ],
        ..HttpClientConfig::default()
    };
    let recorder = Recorder::new(|_| json(200, serde_json::json!({})));
    let host = client(config.clone(), Some(recorder.sender()), 0);
    let direct = client(config, None, 0);
    let url = format!("{}/api/2.0/sql/statements?x=1", server.uri());

    host.execute(post(&host, &url), RequestType::ExecuteStatement)
        .await
        .unwrap();
    direct
        .execute(post(&direct, &url), RequestType::ExecuteStatement)
        .await
        .unwrap();

    let sent = &recorder.requests()[0];
    assert_eq!(sent.method, "POST");
    assert_eq!(sent.url, url, "full URL, query included");
    assert_eq!(sent.body, br#"{"statement":"SELECT 1"}"#);
    // The client deadline when the request has none of its own.
    assert_host_deadline(sent.timeout, Duration::from_secs(7));
    // Header for header what reqwest sent, except what the transport adds itself.
    let wire = &server.received_requests().await.unwrap()[0];
    let mut expected: Vec<(String, Vec<u8>)> = wire
        .headers
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "host" | "content-length"))
        .map(|(name, value)| (name.as_str().to_string(), value.as_bytes().to_vec()))
        .collect();
    let mut got = sent.headers.clone();
    expected.sort();
    got.sort();
    assert_eq!(got, expected);
    assert_eq!(header(sent, "user-agent"), Some(&b"GoDriver/1.0"[..]));
    assert_eq!(header(sent, "x-custom"), Some(&b"yes"[..]));
    assert_eq!(
        header(sent, "authorization"),
        Some(&b"Bearer test-token"[..])
    );
    assert_eq!(header(sent, "x-databricks-org-id"), Some(&b"1234"[..]));

    // A per-request timeout wins over the client deadline.
    let mut request = post(&host, &url);
    *request.timeout_mut() = Some(Duration::from_millis(1500));
    host.execute(request, RequestType::CloudFetchDownload)
        .await
        .unwrap();
    assert_host_deadline(recorder.requests()[1].timeout, Duration::from_millis(1500));

    // With SEA compression on, the kernel adds no Accept-Encoding of its own:
    // the transport negotiates compression and returns a decoded body.
    let recorder = Recorder::new(|_| json(200, serde_json::json!({})));
    let compressed = client(
        HttpClientConfig {
            sea_response_compression_enabled: true,
            ..HttpClientConfig::default()
        },
        Some(recorder.sender()),
        0,
    );
    compressed
        .execute(post(&compressed, &url), RequestType::ExecuteStatement)
        .await
        .unwrap();
    assert_eq!(header(&recorder.requests()[0], "accept-encoding"), None);
}

/// AC-2: status, headers and body reach existing callers; Retry-After and SEA
/// error bodies are read from the synthesized response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_response_round_trips_to_callers() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let recorder = Recorder::new(
        move |request| match counter.fetch_add(1, Ordering::SeqCst) {
            0 => respond(503, &[("retry-after", "0")], "busy"),
            1 => respond(
                200,
                &[
                    ("content-type", "application/json"),
                    ("x-extra", "a"),
                    ("x-extra", "b"),
                ],
                format!(r#"{{"statement_id":"s1","echo":{}}}"#, request.body.len()),
            ),
            _ => json(
                400,
                serde_json::json!({"error_code": "BAD_REQUEST", "message": "nope [SQLSTATE: 42000]"}),
            ),
        },
    );
    let http = client(HttpClientConfig::default(), Some(recorder.sender()), 3);
    let url = "https://unused.invalid/api/2.0/sql/statements";

    // 503 with Retry-After is retried even for a non-idempotent request.
    let response = http
        .execute(post(&http, url), RequestType::ExecuteStatement)
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let extra: Vec<_> = response.headers().get_all("x-extra").iter().collect();
    assert_eq!(extra, ["a", "b"]);
    assert_eq!(response.content_length(), Some(31));
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["statement_id"], "s1");
    assert_eq!(
        body["echo"], 24,
        "the 24-byte request body reached the host"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let error = http
        .execute(post(&http, url), RequestType::ExecuteStatement)
        .await
        .unwrap_err();
    assert_eq!(error.http_status, Some(400));
    assert_eq!(error.error_code.as_deref(), Some("BAD_REQUEST"));
    assert_eq!(error.sql_state.as_deref(), Some("42000"));
    assert_eq!(calls.load(Ordering::SeqCst), 3, "a 400 is not retried");
}

/// AC-2: an out-of-range status, an invalid header or an encoded body fails the
/// request once, without retry, with a clear error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_response_rejects_invalid_status_headers_and_encoding() {
    let cases: Vec<(&str, HostHttpResponse, &str)> = vec![
        (
            "status 0",
            HostHttpResponse {
                status: 0,
                ..Default::default()
            },
            "no status was set",
        ),
        (
            "status 99",
            HostHttpResponse {
                status: 99,
                ..Default::default()
            },
            "outside 100-599",
        ),
        (
            "status 600",
            HostHttpResponse {
                status: 600,
                ..Default::default()
            },
            "outside 100-599",
        ),
        (
            "header name",
            HostHttpResponse {
                status: 200,
                headers: vec![(b"bad name".to_vec(), b"x".to_vec())],
                ..Default::default()
            },
            "invalid header name",
        ),
        (
            "CR LF value",
            HostHttpResponse {
                status: 200,
                headers: vec![(b"x-a".to_vec(), b"a\r\nX-Injected: 1".to_vec())],
                ..Default::default()
            },
            "invalid value for header x-a",
        ),
        (
            "NUL value",
            HostHttpResponse {
                status: 200,
                headers: vec![(b"x-a".to_vec(), b"a\0b".to_vec())],
                ..Default::default()
            },
            "invalid value for header x-a",
        ),
        (
            "gzip body",
            HostHttpResponse {
                status: 200,
                headers: vec![(b"Content-Encoding".to_vec(), b"gzip".to_vec())],
                body: vec![1, 2],
                ..Default::default()
            },
            "Content-Encoding \"gzip\"",
        ),
        (
            "latched invalid",
            HostHttpResponse {
                status: 200,
                body: b"partial".to_vec(),
                invalid: Some("a body write had NULL data".to_string()),
                ..Default::default()
            },
            "a body write had NULL data",
        ),
    ];
    for (name, response, expected) in cases {
        let recorder = Recorder::new(move |_| Ok(response.clone()));
        let http = client(HttpClientConfig::default(), Some(recorder.sender()), 3);
        let request = http
            .inner()
            .get("https://unused.invalid/x")
            .build()
            .unwrap();
        let error = http
            .execute(request, RequestType::GetStatementStatus)
            .await
            .unwrap_err();
        assert!(
            error
                .message
                .contains("custom HTTP transport returned an invalid response")
                && error.message.contains(expected),
            "{name}: {}",
            error.message
        );
        assert!(
            !error.message.contains("X-Injected"),
            "{name}: value echoed"
        );
        assert!(!error.retryable, "{name}");
        assert_eq!(recorder.requests().len(), 1, "{name}: not retried");
    }

    // `identity` is not an encoding.
    let recorder = Recorder::new(|_| respond(200, &[("content-encoding", "identity")], "ok"));
    let http = client(HttpClientConfig::default(), Some(recorder.sender()), 0);
    let request = http
        .inner()
        .get("https://unused.invalid/x")
        .build()
        .unwrap();
    let response = http
        .execute(request, RequestType::GetStatementStatus)
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), "ok");
}

/// AC-3: host error kinds follow the reqwest rules. Connect is retried for
/// every request, timeout and other for idempotent ones only, TLS never (and
/// is reported as not retryable). The sender is called once per attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_sender_retry_matrix() {
    use HostErrorKind::*;
    // (kind, request type, attempts expected with max_retries = 2)
    let cases = [
        (Connect, RequestType::GetStatementStatus, 3),
        (Connect, RequestType::ExecuteStatement, 3),
        (Timeout, RequestType::GetStatementStatus, 3),
        (Timeout, RequestType::ExecuteStatement, 1),
        (Other, RequestType::GetStatementStatus, 3),
        (Other, RequestType::ExecuteStatement, 1),
        (Tls, RequestType::GetStatementStatus, 1),
        (Tls, RequestType::ExecuteStatement, 1),
        (Permanent, RequestType::GetStatementStatus, 1),
        (Permanent, RequestType::ExecuteStatement, 1),
    ];
    for (kind, request_type, attempts) in cases {
        let recorder = Recorder::new(move |_| {
            Err(HostHttpError {
                kind,
                message: "probe failure".into(),
            })
        });
        let http = client(HttpClientConfig::default(), Some(recorder.sender()), 2);
        let request = http
            .inner()
            .get("https://unused.invalid/x")
            .build()
            .unwrap();
        let error = http.execute(request, request_type).await.unwrap_err();
        assert_eq!(
            recorder.requests().len(),
            attempts,
            "{kind:?} {request_type:?}"
        );
        assert_eq!(error.code, crate::ErrorCode::NetworkError, "{kind:?}");
        assert_eq!(
            error.retryable,
            !matches!(kind, Tls | Permanent),
            "{kind:?} {request_type:?}"
        );
        assert!(
            error.message.contains("custom HTTP transport")
                && error.message.contains("probe failure")
                && error
                    .message
                    .contains(&format!("after {attempts} attempts")),
            "{kind:?}: {}",
            error.message
        );
    }
}

/// AC-3: status retries through the host sender match the kernel's own
/// client for the same server answers (retryable 5xx, 429 with Retry-After,
/// non-retryable 4xx, exhausted budget).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_sender_status_retries_match_reqwest() {
    /// Statuses served in order (with an optional Retry-After), the request
    /// type, and the final status (`Ok`) or the error's status (`Err`).
    type Case = (
        Vec<(u16, Option<&'static str>)>,
        RequestType,
        std::result::Result<u16, u16>,
    );
    let cases: Vec<Case> = vec![
        (
            vec![(503, None), (200, None)],
            RequestType::GetStatementStatus,
            Ok(200),
        ),
        (
            vec![(503, None), (200, None)],
            RequestType::ExecuteStatement,
            Err(503),
        ),
        (
            vec![(503, Some("0")), (200, None)],
            RequestType::ExecuteStatement,
            Ok(200),
        ),
        (
            vec![(429, Some("0")), (200, None)],
            RequestType::ExecuteStatement,
            Ok(200),
        ),
        (
            vec![(400, None), (200, None)],
            RequestType::GetStatementStatus,
            Err(400),
        ),
        (
            vec![(500, None), (500, None), (500, None), (200, None)],
            RequestType::GetStatementStatus,
            Err(500),
        ),
    ];
    for (statuses, request_type, expected) in cases {
        let mut attempts = Vec::new();
        for use_sender in [false, true] {
            let served = Arc::new(AtomicUsize::new(0));
            let statuses = statuses.clone();
            let server = wiremock::MockServer::start().await;
            let counter = Arc::clone(&served);
            let answers = statuses.clone();
            wiremock::Mock::given(wiremock::matchers::any())
                .respond_with(move |_: &wiremock::Request| {
                    let (status, retry_after) = answers[counter
                        .fetch_add(1, Ordering::SeqCst)
                        .min(answers.len() - 1)];
                    let mut response =
                        wiremock::ResponseTemplate::new(status).set_body_string("{}");
                    if let Some(value) = retry_after {
                        response = response.insert_header("retry-after", value);
                    }
                    response
                })
                .mount(&server)
                .await;
            let recorder = Recorder::new(forward_to_server);
            let sender = use_sender.then(|| recorder.sender());
            let http = client(HttpClientConfig::default(), sender, 2);
            let request = http
                .inner()
                .get(format!("{}/x", server.uri()))
                .build()
                .unwrap();
            let outcome = match http.execute(request, request_type).await {
                Ok(response) => Ok(response.status().as_u16()),
                Err(error) => Err(error.http_status.unwrap_or_default()),
            };
            assert_eq!(
                outcome, expected,
                "{statuses:?} {request_type:?} sender={use_sender}"
            );
            if use_sender {
                assert_eq!(recorder.requests().len(), served.load(Ordering::SeqCst));
            }
            attempts.push(served.load(Ordering::SeqCst));
        }
        assert_eq!(
            attempts[0], attempts[1],
            "{statuses:?} {request_type:?}: same attempt count"
        );
    }
}

/// Performs a host request against a real (loopback) server, so the kernel's
/// retry loop runs over a host sender exactly as over its own client.
fn forward_to_server(
    request: &HostHttpRequest,
) -> std::result::Result<HostHttpResponse, HostHttpError> {
    let request = request.clone();
    tokio::runtime::Handle::current().block_on(async move {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut builder = client
            .request(request.method.parse().unwrap(), &request.url)
            .timeout(request.timeout)
            .body(request.body);
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        let response = builder.send().await.map_err(|e| HostHttpError {
            kind: if e.is_connect() {
                HostErrorKind::Connect
            } else {
                HostErrorKind::Other
            },
            message: e.to_string(),
        })?;
        let status = i32::from(response.status().as_u16());
        let headers = response
            .headers()
            .iter()
            .map(|(n, v)| (n.as_str().as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect();
        let body = response.bytes().await.unwrap().to_vec();
        Ok(HostHttpResponse {
            status,
            headers,
            body,
            ..Default::default()
        })
    })
}

/// A host that does not return by the request's deadline fails the attempt as a
/// timeout shortly after it, so a hung transport cannot block a session forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_call_past_its_deadline_times_out() {
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let inside = Arc::clone(&gate);
    let recorder = Recorder::new(move |_| {
        let (released, ready) = &*inside;
        let guard = released.lock().unwrap();
        // Stands in for a hung transport; released at the end of the test.
        drop(
            ready
                .wait_timeout_while(guard, Duration::from_secs(30), |released| !*released)
                .unwrap(),
        );
        respond(200, &[], "too late")
    });
    let mut request = bare_request(reqwest::Method::GET, "https://hung.invalid/");
    *request.timeout_mut() = Some(Duration::from_millis(500));
    let started = std::time::Instant::now();
    let error = recorder
        .sender()
        .send_reqwest(request, "Agent/1", Duration::from_secs(60))
        .await
        .unwrap_err();
    let waited = started.elapsed();
    let (released, ready) = &*gate;
    *released.lock().unwrap() = true;
    ready.notify_all();
    assert!(error.is_timeout(), "{error}");
    assert!(
        error
            .to_string()
            .contains("did not return by the request deadline"),
        "{error}"
    );
    assert!(waited < Duration::from_secs(10), "waited {waited:?}");
    assert_eq!(recorder.requests().len(), 1);
}

#[tokio::test]
async fn timeout_too_large_for_instant_is_unbounded() {
    let recorder = Recorder::new(|request| {
        assert_eq!(request.timeout, Duration::MAX);
        respond(200, &[], "ok")
    });
    let mut request = bare_request(reqwest::Method::GET, "https://long-timeout.invalid/");
    *request.timeout_mut() = Some(Duration::MAX);

    let response = recorder
        .sender()
        .send_reqwest(request, "Agent/1", Duration::from_secs(60))
        .await
        .unwrap();

    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(recorder.requests()[0].timeout, Duration::MAX);
}

/// The host is given the time left until the deadline when its call starts,
/// and is not called at all once the deadline has passed.
#[test]
fn host_call_gets_the_time_left_at_its_start() {
    let request = HostHttpRequest {
        method: "GET".to_string(),
        url: "https://queued.invalid/".to_string(),
        headers: Vec::new(),
        body: Vec::new(),
        timeout: Duration::from_secs(10),
    };
    let queued = std::time::Instant::now();
    let deadline = queued + request.timeout;
    let started = starting_at(
        request.clone(),
        Some(deadline),
        queued + Duration::from_secs(4),
    )
    .unwrap();
    assert_eq!(started.timeout, Duration::from_secs(6));
    let error = starting_at(request, Some(deadline), deadline).unwrap_err();
    assert_eq!(error.kind, HostErrorKind::Timeout);
    assert!(error.message.contains("before the callback could start"));
}

/// `{:?}` of a request or response never prints header values, bodies or the
/// URL's query.
#[test]
fn debug_output_has_no_credentials() {
    let request = HostHttpRequest {
        method: "POST".to_string(),
        url: "https://idp.invalid/token?sig=QUERYSECRET".to_string(),
        headers: vec![("Authorization".to_string(), b"Bearer HEADERSECRET".to_vec())],
        body: b"client_secret=BODYSECRET".to_vec(),
        timeout: Duration::from_secs(5),
    };
    let response = HostHttpResponse {
        status: 200,
        headers: vec![(b"Set-Cookie".to_vec(), b"COOKIESECRET".to_vec())],
        body: b"{\"access_token\":\"TOKENSECRET\"}".to_vec(),
        invalid: None,
    };
    let text = format!("{request:?} {response:?}");
    assert!(!text.contains("SECRET"), "{text}");
    for shown in [
        "POST",
        "https://idp.invalid/token",
        "Authorization",
        "Set-Cookie",
        "200",
    ] {
        assert!(text.contains(shown), "{shown} missing from {text}");
    }
}

#[test]
fn urls_in_host_error_text_lose_user_info_and_query() {
    for (text, want) in [
        ("plain text", "plain text"),
        (
            "Get \"https://u:p@s3.invalid:8443/b/k?X-Amz-Signature=abc&x=1\": EOF",
            "Get \"https://s3.invalid:8443/b/k\": EOF",
        ),
        (
            "a http://h.invalid?sig=1 b https://h2.invalid/p#frag c",
            "a http://h.invalid b https://h2.invalid/p c",
        ),
        ("ends with ://", "ends with ://"),
    ] {
        assert_eq!(redact_urls(text), want);
    }
}

/// A streamed request body cannot be handed to the host in one piece. The
/// request fails instead of being sent with an empty body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_request_body_is_not_sent_empty() {
    let recorder = Recorder::new(|_| respond(200, &[], "ok"));
    let body = reqwest::Body::wrap_stream(futures::stream::once(async {
        Ok::<_, std::io::Error>("streamed payload")
    }));
    let mut request = bare_request(reqwest::Method::PUT, "https://stream.invalid/");
    *request.body_mut() = Some(body);
    let error = recorder
        .sender()
        .send_reqwest(request, "Agent/1", Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("the request body is streamed"),
        "{error}"
    );
    assert!(recorder.requests().is_empty(), "nothing reaches the host");
}

/// AC-6: a session with a host sender never shares the per-host telemetry
/// client. Its telemetry goes through its own sender, and a plain session to the
/// same host keeps its own client, in either open order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_with_host_sender_bypasses_shared_client() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    for sender_first in [true, false] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/wh/sessions"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string(r#"{"session_id":"sess-plain"}"#),
            )
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/telemetry-ext"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        let host = server.uri();
        let recorder = Recorder::new(canned_workspace(host.clone(), "sess-sender"));
        let telemetry = TelemetryConfig {
            enabled: Some(true),
            ..TelemetryConfig::default()
        };
        let open = |http: HttpConfig| {
            Session::builder()
                .connection(
                    ConnectionConfig::from_http_path(&host, "/sql/1.0/warehouses/wh").unwrap(),
                )
                .auth(AuthConfig::Pat {
                    token: "dapi-test".into(),
                    identity_federation_client_id: None,
                })
                .http(http)
                .telemetry(telemetry.clone())
                .open()
        };
        let (with_sender, plain) = if sender_first {
            let a = open(sender_http_config(recorder.sender())).await.unwrap();
            let b = open(HttpConfig::default()).await.unwrap();
            (a, b)
        } else {
            let b = open(HttpConfig::default()).await.unwrap();
            let a = open(sender_http_config(recorder.sender())).await.unwrap();
            (a, b)
        };
        with_sender.close().await.unwrap();
        plain.close().await.unwrap();
        wait_for_route(&recorder, "POST /telemetry-ext").await;

        let through_sender: Vec<String> = recorder
            .requests()
            .iter()
            .filter(|r| path_of(&r.url) == "/telemetry-ext")
            .map(|r| String::from_utf8_lossy(&r.body).into_owned())
            .collect();
        assert!(through_sender
            .iter()
            .all(|b| b.contains("sess-sender") && !b.contains("sess-plain")));
        let mut through_server = Vec::new();
        for _ in 0..100 {
            through_server = server
                .received_requests()
                .await
                .unwrap()
                .into_iter()
                .filter(|r| r.url.path() == "/telemetry-ext")
                .map(|r| String::from_utf8_lossy(&r.body).into_owned())
                .collect();
            if !through_server.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !through_server.is_empty(),
            "the plain session's telemetry reached its server"
        );
        assert!(
            through_server
                .iter()
                .all(|b| b.contains("sess-plain") && !b.contains("sess-sender")),
            "sender_first={sender_first}: {through_server:?}"
        );
    }
}

/// AC-6: each host-sender session has its own telemetry circuit breaker. A
/// transport whose telemetry fails opens only its own breaker; a second
/// host-sender session to the same host still exports through its transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_breaker_is_per_host_sender_session() {
    // A host no other test uses, so the global breaker registry starts empty
    // for it: before the fix both sessions resolved one shared breaker here.
    let host = "https://breaker-isolation.invalid".to_string();
    let workspace = canned_workspace(host.clone(), "sess-failing");
    let failing = Recorder::new(move |request| {
        if path_of(&request.url) == "/telemetry-ext" {
            // TLS failures are never retried: one failed export per batch.
            Err(HostHttpError {
                kind: HostErrorKind::Tls,
                message: "probe telemetry transport is down".into(),
            })
        } else {
            workspace(request)
        }
    });
    let healthy = Recorder::new(canned_workspace(host.clone(), "sess-healthy"));
    let telemetry = TelemetryConfig {
        enabled: Some(true),
        circuit_breaker_enabled: true,
        circuit_breaker_threshold: 1,
        circuit_breaker_timeout: Duration::from_secs(600),
        ..TelemetryConfig::default()
    };
    let open = |sender: HostSender| {
        Session::builder()
            .connection(ConnectionConfig::from_http_path(&host, "/sql/1.0/warehouses/wh").unwrap())
            .auth(AuthConfig::Pat {
                token: "dapi-test".into(),
                identity_federation_client_id: None,
            })
            .http(sender_http_config(sender))
            .telemetry(telemetry.clone())
            .open()
    };

    let first = open(failing.sender()).await.unwrap();
    first.close().await.unwrap();
    wait_for_route(&failing, "POST /telemetry-ext").await;
    // The failure is recorded after the sender returns; let it land.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = open(healthy.sender()).await.unwrap();
    second.close().await.unwrap();
    wait_for_route(&healthy, "POST /telemetry-ext").await;
    let bodies: Vec<String> = healthy
        .requests()
        .iter()
        .filter(|r| path_of(&r.url) == "/telemetry-ext")
        .map(|r| String::from_utf8_lossy(&r.body).into_owned())
        .collect();
    assert!(
        bodies
            .iter()
            .all(|b| b.contains("sess-healthy") && !b.contains("sess-failing")),
        "{bodies:?}"
    );
}
