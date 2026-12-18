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

//! The relay against a stub proxy that tunnels to a TLS origin, with a
//! counting `NegotiateTokenCallback`.

use super::*;
use crate::auth::PersonalAccessToken;
use crate::client::http::{DatabricksHttpClient, HttpClientConfig};
use crate::client::retry::RequestType;
use crate::config::{AuthConfig, NegotiateTokenCallback, ProxyAuth, ProxyConfig};
use crate::kernel_error::ErrorCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Default)]
struct Seen {
    /// The `Proxy-Authorization` of each `CONNECT` the proxy received.
    connects: Vec<Option<String>>,
    /// Header names of every request the origin received.
    origin_headers: Vec<String>,
    /// `<method> <path>` of every request the origin received.
    requests: Vec<String>,
}

struct StubProxy {
    url: String,
    seen: Arc<Mutex<Seen>>,
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (n, v) = line.split_once(':')?;
        n.eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

async fn read_raw_head<S: AsyncRead + Unpin>(stream: &mut S) -> Option<String> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).await.ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    Some(String::from_utf8_lossy(&head).into_owned())
}

/// Answers every request with 200; with `gate`, each answer waits until
/// that many requests are in flight, so concurrent requests need separate
/// tunnels.
async fn serve_origin<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    seen: Arc<Mutex<Seen>>,
    gate: Option<Arc<tokio::sync::Barrier>>,
) {
    while let Some(head) = read_raw_head(&mut stream).await {
        {
            let mut seen = seen.lock().unwrap();
            seen.requests.push(
                head.lines()
                    .next()
                    .unwrap_or_default()
                    .rsplit_once(' ')
                    .map(|(line, _)| line.to_string())
                    .unwrap_or_default(),
            );
            seen.origin_headers.extend(
                head.lines()
                    .skip(1)
                    .filter_map(|l| l.split_once(':').map(|(n, _)| n.to_ascii_lowercase())),
            );
        }
        if let Some(gate) = &gate {
            let _ = tokio::time::timeout(Duration::from_secs(10), gate.wait()).await;
        }
        if stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .is_err()
        {
            return;
        }
    }
}

fn tls_acceptor() -> tokio_rustls::TlsAcceptor {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["origin.test".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
    .unwrap();
    tokio_rustls::TlsAcceptor::from(Arc::new(tls))
}

impl StubProxy {
    /// `status`: the answer to every `CONNECT`; 200 tunnels to a TLS origin.
    async fn start(status: u16, gate: Option<Arc<tokio::sync::Barrier>>) -> Self {
        let acceptor = tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let state = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (acceptor, seen, gate) = (acceptor.clone(), state.clone(), gate.clone());
                tokio::spawn(async move {
                    let Some(head) = read_raw_head(&mut socket).await else {
                        seen.lock().unwrap().connects.push(None);
                        return;
                    };
                    let auth = header(&head, "proxy-authorization").map(str::to_string);
                    seen.lock().unwrap().connects.push(auth);
                    if status != 200 {
                        let reply = format!(
                            "HTTP/1.1 {status} Rejected\r\nProxy-Authenticate: Negotiate\r\n\
                             Proxy-Authenticate: Basic realm=\"stub\"\r\nContent-Length: 0\r\n\r\n"
                        );
                        let _ = socket.write_all(reply.as_bytes()).await;
                        return;
                    }
                    let established = b"HTTP/1.1 200 Connection established\r\n\r\n";
                    if socket.write_all(established).await.is_ok() {
                        if let Ok(tls) = acceptor.accept(socket).await {
                            serve_origin(tls, seen, gate).await;
                        }
                    }
                });
            }
        });
        Self { url, seen }
    }
}

/// Yields `tok-1`, `tok-2`, ... and counts its calls.
fn counting_source(calls: &Arc<AtomicUsize>) -> NegotiateSource {
    let calls = calls.clone();
    let callback = NegotiateTokenCallback::new(move || {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(format!("tok-{n}").into_bytes())
    });
    NegotiateSource::Callback(callback)
}

fn negotiate(token: &str) -> String {
    format!(
        "Negotiate {}",
        base64::engine::general_purpose::STANDARD.encode(token)
    )
}

async fn relay_for(proxy: &StubProxy, calls: &Arc<AtomicUsize>) -> Arc<ProxyRelay> {
    ProxyRelay::start(
        &tokio::runtime::Handle::current(),
        counting_source(calls),
        &proxy.url,
        Duration::from_secs(30),
    )
    .await
    .unwrap()
}

fn client_config(relay: &ProxyRelay) -> HttpClientConfig {
    let mut config = HttpClientConfig {
        proxy: relay.proxy_config(None),
        ..HttpClientConfig::default()
    };
    config.tls.allow_self_signed = Some(true);
    config.tls.allow_hostname_mismatch = Some(true);
    config
}

fn client(relay: &ProxyRelay) -> DatabricksHttpClient {
    let client = DatabricksHttpClient::with_default_retry(client_config(relay)).unwrap();
    client.set_auth_provider(Arc::new(PersonalAccessToken::new("pat".to_string())));
    client
}

async fn get(client: &DatabricksHttpClient, url: &str) -> crate::kernel_error::Result<u16> {
    let request = client.inner().get(url).build().unwrap();
    let response = client
        .execute(request, RequestType::GetStatementStatus)
        .await?;
    Ok(response.status().as_u16())
}

/// A directly reachable origin that counts connections: any direct
/// (non-proxied) attempt would land here.
async fn direct_origin() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/direct", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    tokio::spawn(async move {
        while listener.accept().await.is_ok() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    (url, hits)
}

/// Send `head` to the relay and return its response head.
async fn raw_request(relay: &ProxyRelay, head: &str) -> String {
    let mut socket = TcpStream::connect(("127.0.0.1", relay.port)).await.unwrap();
    socket.write_all(head.as_bytes()).await.unwrap();
    read_raw_head(&mut socket).await.unwrap_or_default()
}

#[tokio::test]
async fn concurrent_requests_open_two_tunnels_with_two_tokens() {
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let proxy = StubProxy::start(200, Some(gate)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let client = client(&relay);
    let (a, b) = tokio::join!(
        get(&client, "https://origin.test/a"),
        get(&client, "https://origin.test/b")
    );
    assert_eq!((a.unwrap(), b.unwrap()), (200, 200));
    let seen = proxy.seen.lock().unwrap();
    let mut tokens = seen.connects.clone();
    tokens.sort();
    assert_eq!(
        tokens,
        vec![Some(negotiate("tok-1")), Some(negotiate("tok-2"))]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn token_reaches_the_proxy_on_connect_and_never_the_server() {
    let proxy = StubProxy::start(200, None).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let client = client(&relay);
    for _ in 0..2 {
        assert_eq!(get(&client, "https://origin.test/x").await.unwrap(), 200);
    }
    let seen = proxy.seen.lock().unwrap();
    // One pooled tunnel, its token only on the CONNECT; the relay
    // credential never reaches the proxy.
    assert_eq!(seen.connects, vec![Some(negotiate("tok-1"))]);
    assert_eq!(seen.requests, vec!["GET /x", "GET /x"]);
    assert!(seen.origin_headers.contains(&"authorization".to_string()));
    assert!(!seen
        .origin_headers
        .contains(&"proxy-authorization".to_string()));
}

#[tokio::test]
async fn proxy_407_fails_the_request_after_one_connect() {
    let proxy = StubProxy::start(407, None).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let client = client(&relay);
    let error = get(&client, &origin).await.unwrap_err();
    assert!(
        error.message.contains("proxy authorization required"),
        "{}",
        error.message
    );
    assert!(!error.retryable);
    // No retry, no Basic, no direct connection.
    let seen = proxy.seen.lock().unwrap();
    assert_eq!(seen.connects, vec![Some(negotiate("tok-1"))]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failing_token_fails_session_open_without_connect() {
    let proxy = StubProxy::start(200, None).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let callback = NegotiateTokenCallback::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        Err("no Kerberos credentials".to_string())
    });
    let host = origin.trim_end_matches("/direct").to_string();
    let error = crate::Session::builder()
        .http_path(host, "/sql/1.0/warehouses/test_wh")
        .auth(AuthConfig::Pat {
            token: "dapi_test_token".into(),
            identity_federation_client_id: None,
        })
        .proxy(ProxyConfig {
            url: Some(proxy.url.clone()),
            auth: ProxyAuth::NegotiateCallback(callback),
            ..ProxyConfig::default()
        })
        .open()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unauthenticated, "{}", error.message);
    assert!(
        error.message.contains("no Kerberos credentials"),
        "{}",
        error.message
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(proxy.seen.lock().unwrap().connects.is_empty());
    assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn relay_rejects_requests_without_its_credential_and_non_connect() {
    let proxy = StubProxy::start(200, None).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let credential = match relay.proxy_config(None) {
        HttpProxyConfig {
            username: Some(user),
            password: Some(password),
            ..
        } => base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}")),
        other => panic!("relay config without a credential: {other:?}"),
    };
    let connect = "CONNECT origin.test:443 HTTP/1.1\r\nHost: origin.test:443\r\n";
    for (head, status) in [
        (format!("{connect}\r\n"), "407"),
        (
            format!("{connect}Proxy-Authorization: Basic d3Jvbmc6Y3JlZA==\r\n\r\n"),
            "407",
        ),
        (
            format!("{connect}Proxy-Authorization: Negotiate dG9r\r\n\r\n"),
            "407",
        ),
        (
            format!(
                "GET http://origin.test/ HTTP/1.1\r\nHost: origin.test\r\n\
                 Proxy-Authorization: Basic {credential}\r\n\r\n"
            ),
            "405",
        ),
    ] {
        let response = raw_request(&relay, &head).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status} ")),
            "{head:?} -> {response:?}"
        );
    }
    // Nothing was forwarded and no token was created.
    assert!(proxy.seen.lock().unwrap().connects.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Dropped with its session, the relay stops listening.
    let port = relay.port;
    drop(relay);
    let mut stopped = false;
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(stopped, "the relay still accepts connections after drop");
}

#[tokio::test]
async fn volume_get_goes_through_the_relay_with_its_own_token() {
    let proxy = StubProxy::start(200, None).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let session_client = client(&relay);
    assert_eq!(
        get(&session_client, "https://origin.test/sql")
            .await
            .unwrap(),
        200
    );
    // The Volume transfer client, built from the session config.
    let storage = DatabricksHttpClient::storage_client(&client_config(&relay), None, None).unwrap();
    let response = storage
        .get("https://origin.test/volume?X-Amz-Signature=sig")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let seen = proxy.seen.lock().unwrap();
    assert_eq!(
        seen.connects,
        vec![Some(negotiate("tok-1")), Some(negotiate("tok-2"))]
    );
    assert_eq!(
        seen.requests,
        vec!["GET /sql", "GET /volume?X-Amz-Signature=sig"]
    );
    assert!(!seen
        .origin_headers
        .contains(&"proxy-authorization".to_string()));
}

#[tokio::test]
async fn bypass_hosts_connect_directly() {
    let proxy = StubProxy::start(200, None).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay_for(&proxy, &calls).await;
    let mut config = client_config(&relay);
    config.proxy = relay.proxy_config(Some("127.0.0.1".to_string()));
    let client = DatabricksHttpClient::with_default_retry(config).unwrap();
    // The origin closes each connection at once; only where it went matters.
    let _ = client.inner().get(&origin).send().await;
    assert_eq!(direct_hits.load(Ordering::SeqCst), 1);
    assert!(proxy.seen.lock().unwrap().connects.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn idle_client_connection_is_closed() {
    let proxy = StubProxy::start(200, None).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = ProxyRelay::start(
        &tokio::runtime::Handle::current(),
        counting_source(&calls),
        &proxy.url,
        Duration::from_millis(200),
    )
    .await
    .unwrap();
    let mut socket = TcpStream::connect(("127.0.0.1", relay.port)).await.unwrap();
    let mut byte = [0_u8; 1];
    let bytes_read = tokio::time::timeout(Duration::from_secs(5), socket.read(&mut byte))
        .await
        .expect("the relay must close idle connections within its connect timeout")
        .unwrap();
    assert_eq!(bytes_read, 0);
}

#[tokio::test]
async fn stalled_proxy_handshake_times_out() {
    // Accepts every connection and never answers.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = ProxyRelay::start(
        &tokio::runtime::Handle::current(),
        counting_source(&calls),
        &url,
        Duration::from_millis(200),
    )
    .await
    .unwrap();
    let credential = base64::engine::general_purpose::STANDARD
        .encode(format!("{RELAY_USER}:{}", relay.password));
    let connect = format!(
        "CONNECT origin.test:443 HTTP/1.1\r\nHost: origin.test:443\r\n\
         Proxy-Authorization: Basic {credential}\r\n\r\n"
    );
    let response = tokio::time::timeout(Duration::from_secs(5), raw_request(&relay, &connect))
        .await
        .expect("the relay must answer within its connect timeout");
    assert!(response.starts_with("HTTP/1.1 504 "), "{response:?}");
}
