// Copyright (c) 2026 Databricks, Inc.
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use databricks_sql_kernel::auth::oauth::FederationProvider;
use databricks_sql_kernel::auth::AuthProvider;
use databricks_sql_kernel::client::http::{DatabricksHttpClient, HttpClientConfig};
use databricks_sql_kernel::client::retry::{build_retry_configs, RetryConfig};
use databricks_sql_kernel::config::TokenProvider;
use databricks_sql_kernel::{AuthConfig, ConnectionConfig, Error, HttpConfig, Session};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const SESSION: &str = "/api/2.0/sql/warehouses/test_wh/sessions";

fn jwt(issuer: &str, subject: &str) -> String {
    let payload =
        URL_SAFE_NO_PAD.encode(serde_json::json!({"iss": issuer, "sub": subject}).to_string());
    format!("e30.{payload}.fake")
}

fn client() -> Arc<DatabricksHttpClient> {
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    Arc::new(
        DatabricksHttpClient::new(
            HttpClientConfig::default(),
            build_retry_configs(&retry, &HashMap::new()),
        )
        .unwrap(),
    )
}

fn exchange_response(value: &str) -> serde_json::Value {
    serde_json::json!({"access_token": value, "token_type": "Bearer", "expires_in": 3600})
}

fn form(request: &Request) -> HashMap<String, String> {
    let body = std::str::from_utf8(&request.body).unwrap();
    reqwest::Url::parse(&format!("http://example.invalid/?{body}"))
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

struct Host {
    token: String,
    calls: Arc<AtomicUsize>,
}
#[async_trait::async_trait]
impl TokenProvider for Host {
    async fn token(&self) -> databricks_sql_kernel::Result<String> {
        Ok(self.token.clone())
    }
    async fn headers(&self) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![
            ("aUtHoRiZaTiOn".into(), format!("bEaReR {}", self.token)),
            ("X-Extra".into(), "preserved".into()),
        ])
    }
}

#[tokio::test]
async fn external_opt_in_forms_preflight_and_workspace_headers() {
    for enabled in [false, true] {
        for client_id in [None, Some(""), Some("client-123")] {
            for kind in ["opaque", "same", "foreign"] {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path("/oidc/v1/token"))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .set_body_json(exchange_response("workspace-token")),
                    )
                    .mount(&server)
                    .await;
                Mock::given(method("POST"))
                    .and(path(SESSION))
                    .respond_with(ResponseTemplate::new(200).set_body_json(
                        serde_json::json!({"session_id":"sess", "warehouse_id":"test_wh"}),
                    ))
                    .mount(&server)
                    .await;
                Mock::given(method("DELETE"))
                    .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                    .mount(&server)
                    .await;
                let token = match kind {
                    "opaque" => "opaque-token".to_string(),
                    "same" => jwt(&format!("{}/oidc", server.uri()), "same"),
                    _ => jwt("https://idp.invalid", "foreign"),
                };
                let calls = Arc::new(AtomicUsize::new(0));
                let provider = Box::new(Host {
                    token: token.clone(),
                    calls: Arc::clone(&calls),
                });
                let auth = if enabled {
                    AuthConfig::ExternalFederation {
                        provider,
                        identity_federation_client_id: client_id.map(str::to_string),
                    }
                } else {
                    AuthConfig::External(provider)
                };
                let mut http = HttpConfig::default();
                http.retry_max_retries = 0;
                let session = Session::builder()
                    .connection(
                        ConnectionConfig::from_http_path(
                            server.uri(),
                            "/sql/1.0/warehouses/test_wh",
                        )
                        .unwrap(),
                    )
                    .auth(auth)
                    .http(http)
                    .open()
                    .await
                    .unwrap();
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    1,
                    "preflight headers are reused by session open"
                );
                session.close().await.unwrap();
                let requests = server.received_requests().await.unwrap();
                let exchanges: Vec<_> = requests
                    .iter()
                    .filter(|r| r.url.path() == "/oidc/v1/token")
                    .collect();
                let should_exchange = enabled && kind == "foreign";
                assert_eq!(exchanges.len(), usize::from(should_exchange));
                if should_exchange {
                    let fields = form(exchanges[0]);
                    assert_eq!(
                        fields.get("grant_type").map(String::as_str),
                        Some("urn:ietf:params:oauth:grant-type:jwt-bearer")
                    );
                    assert_eq!(fields.get("assertion"), Some(&token));
                    assert_eq!(fields.get("scope").map(String::as_str), Some("sql"));
                    let normalized_id = client_id.filter(|id| !id.is_empty());
                    assert_eq!(
                        fields
                            .get("identity_federation_client_id")
                            .map(String::as_str),
                        normalized_id
                    );
                    assert_eq!(
                        fields
                            .get("return_original_token_if_authenticated")
                            .map(String::as_str),
                        if normalized_id.is_none() {
                            Some("true")
                        } else {
                            None
                        }
                    );
                }
                let open = requests
                    .iter()
                    .find(|r| r.url.path() == SESSION && r.method.as_str() == "POST")
                    .unwrap();
                let expected = if should_exchange {
                    "workspace-token"
                } else {
                    &token
                };
                assert_eq!(
                    open.headers.get("authorization").unwrap().to_str().unwrap(),
                    format!("bEaReR {expected}")
                );
                assert_eq!(
                    open.headers.get("x-extra").unwrap().to_str().unwrap(),
                    "preserved"
                );
                assert_eq!(calls.load(Ordering::SeqCst), 2);
            }
        }
    }
}

#[derive(Debug)]
struct Sequence {
    calls: AtomicUsize,
    tokens: Vec<String>,
    fail: bool,
}
#[async_trait::async_trait]
impl AuthProvider for Sequence {
    fn get_auth_header(&self) -> databricks_sql_kernel::Result<String> {
        unreachable!()
    }
    async fn request_headers_async(&self) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(Error::unauthenticated().message("provider refused"));
        }
        Ok(vec![
            (
                "authorization".into(),
                format!("bearer {}", self.tokens[n % self.tokens.len()]),
            ),
            ("x-extra".into(), "kept".into()),
        ])
    }
}

#[tokio::test]
async fn multiple_spaces_between_bearer_and_jwt_are_not_sent_in_assertion() {
    #[derive(Debug)]
    struct Spaced(String);
    #[async_trait::async_trait]
    impl AuthProvider for Spaced {
        fn get_auth_header(&self) -> databricks_sql_kernel::Result<String> {
            unreachable!()
        }
        async fn request_headers_async(
            &self,
        ) -> databricks_sql_kernel::Result<Vec<(String, String)>> {
            Ok(vec![(
                "aUtHoRiZaTiOn".into(),
                format!("bEaReR   {}", self.0),
            )])
        }
    }
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(exchange_response("exchanged")))
        .expect(1)
        .mount(&server)
        .await;
    let source = jwt("https://idp.invalid", "spaced");
    let http = client();
    let provider =
        FederationProvider::new(Arc::new(Spaced(source.clone())), &server.uri(), None, &http)
            .await
            .unwrap();
    assert_eq!(
        provider.request_headers_async().await.unwrap()[0].1,
        "bEaReR exchanged"
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(form(&requests[0]).get("assertion"), Some(&source));
}

#[test]
fn synchronous_call_rejects_a_captured_current_thread_runtime() {
    use databricks_sql_kernel::auth::PersonalAccessToken;
    use databricks_sql_kernel::ErrorCode;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let http = client();
    let inner = Arc::new(PersonalAccessToken::new(jwt("https://idp.invalid", "sync")));
    let provider = rt
        .block_on(FederationProvider::new(
            inner,
            "http://127.0.0.1:9",
            None,
            &http,
        ))
        .unwrap();
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        done.send(provider.get_auth_header()).unwrap();
    });
    let error = result
        .recv_timeout(Duration::from_secs(2))
        .expect("sync call must not hang")
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn legacy_federation_defers_exchange_until_first_request() {
    use databricks_sql_kernel::auth::PersonalAccessToken;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(exchange_response("deferred")))
        .expect(1)
        .mount(&server)
        .await;
    let source = jwt("https://idp.invalid", "legacy");
    let inner = Arc::new(PersonalAccessToken::new(&source));
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    provider.preflight().await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(
        provider.request_headers_async().await.unwrap()[0].1,
        "Bearer deferred"
    );
}

#[tokio::test]
async fn concurrent_distinct_sources_never_share_an_exchange() {
    let server = MockServer::start().await;
    let a = jwt("https://idp.invalid", "a");
    let b = jwt("https://idp.invalid", "b");
    let a_for_server = a.clone();
    let b_for_server = b.clone();
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(move |r: &Request| {
            let assertion = form(r).remove("assertion").unwrap();
            let answer = if assertion == a_for_server {
                "exchanged-a"
            } else if assertion == b_for_server {
                "exchanged-b"
            } else {
                panic!("unexpected assertion")
            };
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(150))
                .set_body_json(exchange_response(answer))
        })
        .expect(2)
        .mount(&server)
        .await;
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![a, b],
        fail: false,
    });
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        provider.request_headers_async(),
        provider.request_headers_async()
    );
    assert_eq!(a.unwrap()[0].1, "bearer exchanged-a");
    assert_eq!(b.unwrap()[0].1, "bearer exchanged-b");
    let (a, b) = tokio::join!(
        provider.request_headers_async(),
        provider.request_headers_async()
    );
    assert_eq!(a.unwrap()[0].1, "bearer exchanged-a");
    assert_eq!(b.unwrap()[0].1, "bearer exchanged-b");
}

#[tokio::test]
async fn same_source_concurrent_requests_share_one_exchange() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(100))
                .set_body_json(exchange_response("coalesced")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![jwt("https://idp.invalid", "one")],
        fail: false,
    });
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        provider.request_headers_async(),
        provider.request_headers_async()
    );
    assert_eq!(a.unwrap()[0].1, "bearer coalesced");
    assert_eq!(b.unwrap()[0].1, "bearer coalesced");
}

#[tokio::test]
async fn failed_exchange_is_cached_but_provider_error_fails_fast() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(400).set_body_string("{}"))
        .expect(1)
        .mount(&server)
        .await;
    let token = jwt("https://idp.invalid", "fallback");
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![token.clone()],
        fail: false,
    });
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            provider.request_headers_async().await.unwrap()[0].1,
            format!("bearer {token}")
        );
    }
    let fail = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![],
        fail: true,
    });
    let provider = FederationProvider::new(fail, &server.uri(), None, &http)
        .await
        .unwrap();
    assert!(provider.request_headers_async().await.is_err());
}

#[tokio::test]
async fn short_lived_exchanges_are_used_but_not_reused() {
    let server = MockServer::start().await;
    let body =
        serde_json::json!({"access_token":"short-lived", "token_type":"Bearer", "expires_in":30});
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(2)
        .mount(&server)
        .await;
    let token = jwt("https://idp.invalid", "short");
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![token],
        fail: false,
    });
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            provider.request_headers_async().await.unwrap()[0].1,
            "bearer short-lived"
        );
    }
}

#[tokio::test]
async fn cancelled_leader_releases_waiter() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    async fn read_body(socket: &mut TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let mut buffer = [0; 2048];
        loop {
            let n = socket.read(&mut buffer).await.unwrap();
            assert!(n > 0, "connection ended before the request");
            request.extend_from_slice(&buffer[..n]);
            assert!(request.len() < 65536, "request exceeds test limit");
            if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&request[..end]).unwrap();
                assert!(head.starts_with("POST /oidc/v1/token "));
                let length: usize = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .unwrap()
                    .1
                    .trim()
                    .parse()
                    .unwrap();
                let start = end + 4;
                if request.len() >= start + length {
                    return request[start..start + length].to_vec();
                }
            }
        }
    }

    struct ReleaseGate(Option<oneshot::Sender<()>>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            if let Some(release) = self.0.take() {
                let _ = release.send(());
            }
        }
    }

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(exchange_response("exchanged")))
        .expect(2)
        .mount(&server)
        .await;
    // The local relay forwards both requests to wiremock, but holds the first
    // response until the test releases it. The second response is immediate.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, first_request) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let endpoint = format!("{}/oidc/v1/token", server.uri());
    let relay = tokio::spawn(async move {
        let upstream = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut started = Some(started);
        let mut gate = Some(release_rx);
        let mut handlers = Vec::new();
        for index in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let upstream = upstream.clone();
            let endpoint = endpoint.clone();
            let first = if index == 0 {
                started.take().zip(gate.take())
            } else {
                None
            };
            handlers.push(tokio::spawn(async move {
                let body = read_body(&mut socket).await;
                let response = upstream.post(endpoint)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .body(body).send().await.unwrap();
                assert!(response.status().is_success());
                let body = response.bytes().await.unwrap();
                if let Some((started, gate)) = first {
                    let _ = started.send(());
                    let _ = gate.await;
                }
                let head = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            }));
        }
        for handler in handlers {
            handler.await.unwrap();
        }
    });
    let release = ReleaseGate(Some(release_tx));
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![jwt("https://idp.invalid", "one")],
        fail: false,
    });
    let http = client();
    let provider = Arc::new(
        FederationProvider::new(inner.clone(), &format!("http://{address}"), None, &http)
            .await
            .unwrap(),
    );
    let leader = tokio::spawn({
        let provider = provider.clone();
        async move { provider.request_headers_async().await }
    });
    tokio::time::timeout(Duration::from_secs(5), first_request)
        .await
        .unwrap()
        .unwrap();
    let waiter = tokio::spawn({
        let provider = provider.clone();
        async move { provider.request_headers_async().await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while inner.calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!leader.is_finished(), "leader response is still gated");
    let aborted_at = std::time::Instant::now();
    leader.abort();
    let outcome = tokio::time::timeout(Duration::from_secs(1), waiter).await;
    let elapsed = aborted_at.elapsed();
    drop(release);
    let headers = outcome
        .expect("waiter must finish promptly")
        .unwrap()
        .unwrap();
    assert!(elapsed < Duration::from_secs(1));
    assert_eq!(headers[0].1, "bearer exchanged");
    tokio::time::timeout(Duration::from_secs(5), relay)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn federation_exchange_uses_configured_proxy() {
    let proxy = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(exchange_response("via-proxy")))
        .expect(1)
        .mount(&proxy)
        .await;
    let mut config = HttpClientConfig::default();
    config.proxy.url = Some(proxy.uri());
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    let http = Arc::new(
        DatabricksHttpClient::new(config, build_retry_configs(&retry, &HashMap::new())).unwrap(),
    );
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![jwt("https://idp.invalid", "proxy")],
        fail: false,
    });
    let provider =
        FederationProvider::new(inner, "http://unresolvable-workspace.invalid", None, &http)
            .await
            .unwrap();
    assert_eq!(
        provider.request_headers_async().await.unwrap()[0].1,
        "bearer via-proxy"
    );
}

#[tokio::test]
async fn federation_exchange_uses_configured_custom_ca() {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;

    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Federation test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let server_cert = CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![server_cert.der().clone()],
        PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut stream = TlsAcceptor::from(Arc::new(tls))
            .accept(socket)
            .await
            .unwrap();
        let mut bytes = vec![0u8; 8192];
        let n = stream.read(&mut bytes).await.unwrap();
        let request = String::from_utf8_lossy(&bytes[..n]);
        assert!(request.starts_with("POST /oidc/v1/token "));
        let body = exchange_response("via-ca").to_string();
        let reply = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
        stream.write_all(reply.as_bytes()).await.unwrap();
    });
    let mut config = HttpClientConfig::default();
    config.tls.trusted_certificate_pem = Some(ca_cert.pem().into_bytes());
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    let http = Arc::new(
        DatabricksHttpClient::new(config, build_retry_configs(&retry, &HashMap::new())).unwrap(),
    );
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![jwt("https://idp.invalid", "ca")],
        fail: false,
    });
    let provider = FederationProvider::new(inner, &format!("https://{address}"), None, &http)
        .await
        .unwrap();
    let result = match tokio::time::timeout(
        Duration::from_secs(5),
        provider.request_headers_async(),
    )
    .await
    {
        Ok(result) => result.unwrap(),
        Err(_) => {
            task.abort();
            panic!("federation exchange did not complete");
        }
    };
    let served = tokio::time::timeout(Duration::from_secs(5), &mut task).await;
    if served.is_err() {
        task.abort();
    }
    served
        .expect("TLS server did not receive an exchange")
        .unwrap();
    assert_eq!(result[0].1, "bearer via-ca");
}

#[test]
fn c_external_setters_enable_federation() {
    use databricks_sql_kernel::c_abi::session::{
        kernel_auth_headers_add, kernel_session_close, kernel_session_config_new,
        kernel_session_config_set_auth_external,
        kernel_session_config_set_auth_external_federation,
        kernel_session_config_set_auth_external_with_context, kernel_session_config_set_http_path,
        kernel_session_open, kernel_session_t, KernelAuthHeaders, KernelSessionConfig,
    };
    use databricks_sql_kernel::c_abi::KernelStatusCode;
    use std::ffi::{c_void, CString};

    struct Probe {
        token: CString,
        calls: AtomicUsize,
        releases: AtomicUsize,
    }
    unsafe extern "C" fn provide(data: *mut c_void, headers: *mut KernelAuthHeaders) -> i32 {
        let probe = &*(data as *const Probe);
        probe.calls.fetch_add(1, Ordering::SeqCst);
        let name = CString::new("Authorization").unwrap();
        i32::from(
            kernel_auth_headers_add(headers, name.as_ptr(), probe.token.as_ptr())
                != KernelStatusCode::Success,
        )
    }
    unsafe extern "C" fn provide_context(
        data: *mut c_void,
        _: u64,
        headers: *mut KernelAuthHeaders,
    ) -> i32 {
        provide(data, headers)
    }
    unsafe extern "C" fn release(data: *mut c_void) {
        let probe = Arc::from_raw(data as *const Probe);
        probe.releases.fetch_add(1, Ordering::SeqCst);
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    for context in [false, true] {
        for client_id in [None, Some("client-123")] {
            let server = rt.block_on(async {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path("/oidc/v1/token"))
                    .respond_with(
                        ResponseTemplate::new(200).set_body_json(exchange_response("via-c")),
                    )
                    .mount(&server)
                    .await;
                Mock::given(method("POST"))
                    .and(path(SESSION))
                    .respond_with(ResponseTemplate::new(200).set_body_json(
                        serde_json::json!({"session_id":"sess", "warehouse_id":"test_wh"}),
                    ))
                    .mount(&server)
                    .await;
                Mock::given(method("DELETE"))
                    .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                    .mount(&server)
                    .await;
                server
            });
            let source = jwt("https://idp.invalid", "c");
            let probe = Arc::new(Probe {
                token: CString::new(format!("Bearer {source}")).unwrap(),
                calls: AtomicUsize::new(0),
                releases: AtomicUsize::new(0),
            });
            unsafe {
                let mut config: *mut KernelSessionConfig = std::ptr::null_mut();
                assert_eq!(
                    kernel_session_config_new(&mut config),
                    KernelStatusCode::Success
                );
                let host = CString::new(server.uri()).unwrap();
                let path = CString::new("/sql/1.0/warehouses/test_wh").unwrap();
                assert_eq!(
                    kernel_session_config_set_http_path(config, host.as_ptr(), path.as_ptr()),
                    KernelStatusCode::Success
                );
                let user_data = Arc::into_raw(probe.clone()) as *mut c_void;
                let status = if context {
                    kernel_session_config_set_auth_external_with_context(
                        config,
                        Some(provide_context),
                        Some(release),
                        user_data,
                    )
                } else {
                    kernel_session_config_set_auth_external(
                        config,
                        Some(provide),
                        Some(release),
                        user_data,
                    )
                };
                assert_eq!(status, KernelStatusCode::Success);
                let id = client_id.map(|s| CString::new(s).unwrap());
                assert_eq!(
                    kernel_session_config_set_auth_external_federation(
                        config,
                        id.as_ref().map_or(std::ptr::null(), |s| s.as_ptr())
                    ),
                    KernelStatusCode::Success
                );
                let mut session: *mut kernel_session_t = std::ptr::null_mut();
                assert_eq!(
                    kernel_session_open(config, &mut session),
                    KernelStatusCode::Success
                );
                assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
                assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
            }
            let requests = rt.block_on(server.received_requests()).unwrap();
            let exchange = requests
                .iter()
                .find(|r| r.url.path() == "/oidc/v1/token")
                .unwrap();
            let fields = form(exchange);
            assert_eq!(fields.get("assertion"), Some(&source));
            assert_eq!(
                fields
                    .get("identity_federation_client_id")
                    .map(String::as_str),
                client_id
            );
            let open = requests
                .iter()
                .find(|r| r.method.as_str() == "POST" && r.url.path() == SESSION)
                .unwrap();
            assert_eq!(
                open.headers.get("authorization").unwrap().to_str().unwrap(),
                "Bearer via-c"
            );
        }
    }
}

#[tokio::test]
async fn invalid_exchange_response_uses_cached_fallback_without_exposing_secret() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(exchange_response("fake-secret\r\n")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let token = jwt("https://idp.invalid", "invalid");
    let inner = Arc::new(Sequence {
        calls: AtomicUsize::new(0),
        tokens: vec![token.clone()],
        fail: false,
    });
    let http = client();
    let provider = FederationProvider::new(inner, &server.uri(), None, &http)
        .await
        .unwrap();
    for _ in 0..2 {
        let headers = provider.request_headers_async().await.unwrap();
        assert_eq!(headers[0].1, format!("bearer {token}"));
        assert!(!format!("{headers:?} {provider:?}").contains("fake-secret"));
    }
}
