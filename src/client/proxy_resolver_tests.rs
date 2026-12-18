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

//! Proxy resolver tests. Every listener is a loopback [`Fixture`] that serves
//! plain HTTP, TLS (a generated certificate), HTTP-proxy CONNECT and
//! absolute-form requests, and SOCKS5, terminating all of them itself, so a
//! request is seen only by the listener it was routed to. `.test` names
//! resolve to 127.0.0.1 through [`TestDns`], which records every lookup.

use super::*;
use crate::auth::PersonalAccessToken;
use crate::client::http::{DatabricksHttpClient, HttpClientConfig};
use crate::client::retry::{build_retry_configs, RequestType, RetryConfig};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

/// Name resolution for tests: `.test` names (a trailing dot allowed) are
/// 127.0.0.1, anything else fails. Every lookup is recorded. Sentinel lookups
/// are answered by [`RouteDns`], which can be held at a gate.
#[derive(Default)]
pub(crate) struct TestDns {
    lookups: Mutex<Vec<String>>,
    sentinel_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

impl TestDns {
    fn looked_up(&self, name: &str) -> bool {
        self.lookups.lock().unwrap().iter().any(|n| n == name)
    }

    /// Hold every later sentinel lookup until the returned gate gets a permit
    /// for it, so a refused connection's request stays in flight.
    fn hold_sentinel_lookups(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.sentinel_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    pub(super) fn sentinel_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.sentinel_gate.lock().unwrap().clone()
    }
}

/// A host resolver that refuses `host` with `reason` and connects to anything
/// else directly.
pub(crate) struct RefuseHost {
    pub(crate) host: &'static str,
    pub(crate) reason: &'static str,
}

impl ResolveProxy for RefuseHost {
    fn resolve(&self, destination: &str) -> ProxyDecision {
        match Url::parse(destination) {
            Ok(url) if url.host_str() != Some(self.host) => ProxyDecision::Direct,
            _ => ProxyDecision::Refuse(self.reason.to_string()),
        }
    }
}

impl reqwest::dns::Resolve for TestDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        self.lookups.lock().unwrap().push(host.clone());
        Box::pin(async move {
            if host.trim_end_matches('.').ends_with(".test") {
                let addrs: reqwest::dns::Addrs =
                    Box::new(std::iter::once(SocketAddr::from(([127, 0, 0, 1], 0))));
                Ok(addrs)
            } else {
                Err(format!("TestDns: unknown host {host}").into())
            }
        })
    }
}

/// HTTPS names the fixtures' certificate covers.
const TLS_NAMES: &[&str] = &[
    "direct.test",
    "proxied.test",
    "creds.test",
    "socks.test",
    "refused.test",
    "badscheme.test",
    "ftp.test",
    "malformed.test",
    "nohost.test",
    "empty.test",
    "panics.test",
    "flip.test",
    "w.dbx.test",
    "storage.test",
    "127.0.0.1",
];

pub(crate) struct Tls {
    acceptor: TlsAcceptor,
    pub(crate) ca_pem: String,
}

pub(crate) fn tls() -> Arc<Tls> {
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "proxy resolver test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let names = TLS_NAMES.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    let server_cert = CertificateParams::new(names)
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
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
    Arc::new(Tls {
        acceptor: TlsAcceptor::from(Arc::new(config)),
        ca_pem: ca_cert.pem(),
    })
}

#[derive(Default)]
struct Log {
    connections: usize,
    events: Vec<String>,
}

/// A loopback listener. Events: `http <host><path> auth=<bool>` /
/// `https <host><path> auth=<bool>` for origin-form requests (`auth`: a
/// `Proxy-Authorization` header was sent), `proxy <absolute URI> auth=<bool>` and
/// `connect <authority> auth=<bool>` for HTTP-proxy requests, and
/// `socks <host>:<port> user=<user>` for SOCKS5 handshakes.
#[derive(Clone)]
pub(crate) struct Fixture {
    pub(crate) port: u16,
    log: Arc<Mutex<Log>>,
}

impl Fixture {
    pub(crate) async fn start(tls: Arc<Tls>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = Arc::new(Mutex::new(Log::default()));
        let shared = log.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                shared.lock().unwrap().connections += 1;
                tokio::spawn(serve(stream, shared.clone(), tls.clone()));
            }
        });
        Self { port, log }
    }

    pub(crate) fn connections(&self) -> usize {
        self.log.lock().unwrap().connections
    }

    pub(crate) fn events(&self) -> Vec<String> {
        self.log.lock().unwrap().events.clone()
    }

    pub(crate) fn count(&self, needle: &str) -> usize {
        self.events().iter().filter(|e| e.contains(needle)).count()
    }
}

async fn serve(stream: TcpStream, log: Arc<Mutex<Log>>, tls: Arc<Tls>) {
    let mut first = [0u8; 1];
    if stream.peek(&mut first).await.unwrap_or(0) == 0 {
        return;
    }
    match first[0] {
        5 => {
            if let Some(stream) = socks(stream, &log).await {
                Box::pin(serve(stream, log, tls)).await;
            }
        }
        0x16 => {
            if let Ok(stream) = tls.acceptor.accept(stream).await {
                http(stream, &log, "https").await;
            }
        }
        _ => {
            if let Some(stream) = http(stream, &log, "http").await {
                Box::pin(serve(stream, log, tls)).await;
            }
        }
    }
}

/// A SOCKS5 server: accepts no authentication or RFC 1929 credentials, then
/// hands the stream back to be served as the tunnel's far end.
async fn socks(mut s: TcpStream, log: &Mutex<Log>) -> Option<TcpStream> {
    let mut greeting = [0u8; 2];
    s.read_exact(&mut greeting).await.ok()?;
    let mut methods = vec![0; greeting[1] as usize];
    s.read_exact(&mut methods).await.ok()?;
    let (mut user, mut pass) = (String::from("-"), String::from("-"));
    if methods.contains(&2) {
        s.write_all(&[5, 2]).await.ok()?;
        let mut version_and_len = [0u8; 2];
        s.read_exact(&mut version_and_len).await.ok()?;
        let mut name = vec![0; version_and_len[1] as usize];
        s.read_exact(&mut name).await.ok()?;
        let mut password = vec![0; s.read_u8().await.ok()? as usize];
        s.read_exact(&mut password).await.ok()?;
        user = String::from_utf8_lossy(&name).into_owned();
        pass = String::from_utf8_lossy(&password).into_owned();
        s.write_all(&[1, 0]).await.ok()?;
    } else {
        s.write_all(&[5, 0]).await.ok()?;
    }
    let mut request = [0u8; 4];
    s.read_exact(&mut request).await.ok()?;
    let target = match request[3] {
        3 => {
            let mut name = vec![0; s.read_u8().await.ok()? as usize];
            s.read_exact(&mut name).await.ok()?;
            String::from_utf8_lossy(&name).into_owned()
        }
        1 => {
            let mut ip = [0u8; 4];
            s.read_exact(&mut ip).await.ok()?;
            std::net::Ipv4Addr::from(ip).to_string()
        }
        _ => return None,
    };
    let port = s.read_u16().await.ok()?;
    log.lock()
        .unwrap()
        .events
        .push(format!("socks {target}:{port} user={user} pass={pass}"));
    s.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await.ok()?;
    Some(s)
}

/// An HTTP/1.1 keep-alive server. `/redir?to=<url>` answers 302 to `<url>`,
/// `/chunk` 200 with a one-row Arrow IPC stream (a CloudFetch chunk),
/// anything else 200 with a CreateSession-shaped JSON body. A CONNECT is answered 200 and the stream is handed
/// back to be served as the tunnel's far end.
async fn http<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    log: &Mutex<Log>,
    scheme: &str,
) -> Option<S> {
    loop {
        let head = read_head(&mut s).await?;
        let line = head.lines().next().unwrap_or_default().to_string();
        let mut parts = line.split(' ');
        let (method, target) = (parts.next()?, parts.next()?.to_string());
        let credentials = header(&head, "proxy-authorization");
        let auth = credentials.is_some();
        if let Some(value) = credentials {
            log.lock()
                .unwrap()
                .events
                .push(format!("credentials {value}"));
        }
        if method == "CONNECT" {
            log.lock()
                .unwrap()
                .events
                .push(format!("connect {target} auth={auth}"));
            s.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.ok()?;
            return Some(s);
        }
        let length: usize = header(&head, "content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0; length];
        s.read_exact(&mut body).await.ok()?;
        let path = match target.strip_prefix("http://") {
            Some(rest) => {
                log.lock()
                    .unwrap()
                    .events
                    .push(format!("proxy {target} auth={auth}"));
                rest.find('/').map_or("/", |i| &rest[i..]).to_string()
            }
            None => {
                let host = header(&head, "host").unwrap_or_default();
                log.lock()
                    .unwrap()
                    .events
                    .push(format!("{scheme} {host}{target} auth={auth}"));
                target.clone()
            }
        };
        let (kind, body) = match path.strip_prefix("/redir?to=") {
            Some(location) => {
                let head = format!(
                    "HTTP/1.1 302 Found\r\nlocation: {location}\r\ncontent-length: 0\r\n\r\n"
                );
                s.write_all(head.as_bytes()).await.ok()?;
                continue;
            }
            None if path == "/chunk" => ("application/octet-stream", arrow_chunk()),
            None => (
                "application/json",
                br#"{"session_id":"sess-resolver"}"#.to_vec(),
            ),
        };
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: {kind}\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), &body].concat()).await.ok()?;
    }
}

/// A one-row Arrow IPC stream, as a CloudFetch chunk carries.
fn arrow_chunk() -> Vec<u8> {
    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    bytes
}

async fn read_head<S: AsyncRead + Unpin>(s: &mut S) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(s.read_u8().await.ok()?);
    }
    Some(String::from_utf8_lossy(&head).into_owned())
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

/// A host resolver answering by destination host, recording every call.
/// `flip.test` gets the scripted answers in order.
struct Rules {
    proxy: u16,
    socks: u16,
    calls: Arc<Mutex<Vec<String>>>,
    script: Arc<Mutex<VecDeque<ProxyDecision>>>,
}

impl ResolveProxy for Rules {
    fn resolve(&self, destination: &str) -> ProxyDecision {
        self.calls.lock().unwrap().push(destination.to_string());
        let host = Url::parse(destination)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_default();
        let (proxy, socks) = (self.proxy, self.socks);
        let route = |url: String| ProxyDecision::Proxy(url);
        match host.as_str() {
            "direct.test" | "upper.test" | "trail.test." => ProxyDecision::Direct,
            "proxied.test" => route(format!("http://127.0.0.1:{proxy}")),
            "creds.test" => route(format!("http://user:fake-secret@127.0.0.1:{proxy}")),
            "socks.test" => route(format!("socks5h://127.0.0.1:{socks}")),
            "socks-creds.test" => route(format!("socks5h://suser:fake-secret@127.0.0.1:{socks}")),
            // Percent-encoded user info: `us@er` / `p:ss wd` and `s@user` / `p:w`.
            "creds-enc.test" => route(format!("http://us%40er:p%3Ass%20wd@127.0.0.1:{proxy}")),
            "socks-enc.test" => route(format!("socks5h://s%40user:p%3Aw@127.0.0.1:{socks}")),
            "long.test" => ProxyDecision::Refuse("x".repeat(5000)),
            "badscheme.test" => route("socks4x://127.0.0.1:1".into()),
            "ftp.test" => route(format!("ftp://127.0.0.1:{proxy}")),
            "malformed.test" => route("http://bad host:1".into()),
            "nohost.test" => route("http://".into()),
            "empty.test" => route(String::new()),
            "panics.test" => panic!("host resolver panicked"),
            "flip.test" => self
                .script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| ProxyDecision::Refuse("script exhausted".into())),
            _ => ProxyDecision::Refuse("denied by policy".into()),
        }
    }
}

/// Answers that must fail closed, with the reason the error carries.
const FAIL_CLOSED: &[(&str, &str)] = &[
    ("refused.test", "denied by policy"),
    ("badscheme.test", "not a usable proxy URL"),
    ("ftp.test", "not a usable proxy URL"),
    ("malformed.test", "not a usable proxy URL"),
    ("nohost.test", "not a usable proxy URL"),
    ("empty.test", "not a usable proxy URL"),
    ("panics.test", "the proxy resolver panicked"),
];

struct Harness {
    client: Arc<DatabricksHttpClient>,
    calls: Arc<Mutex<Vec<String>>>,
    script: Arc<Mutex<VecDeque<ProxyDecision>>>,
    dns: Arc<TestDns>,
    direct: Fixture,
    proxy: Fixture,
    socks: Fixture,
}

impl Harness {
    async fn start(retry: RetryConfig) -> Self {
        let tls = tls();
        let (direct, proxy, socks) = (
            Fixture::start(tls.clone()).await,
            Fixture::start(tls.clone()).await,
            Fixture::start(tls.clone()).await,
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let dns = Arc::new(TestDns::default());
        let script = Arc::default();
        let rules = Rules {
            proxy: proxy.port,
            socks: socks.port,
            calls: calls.clone(),
            script: Arc::clone(&script),
        };
        let mut config = HttpClientConfig::default();
        config.tls.trusted_certificate_pem = Some(tls.ca_pem.clone().into_bytes());
        let client = Arc::new(
            DatabricksHttpClient::with_proxy_resolver(
                config,
                build_retry_configs(&retry, &HashMap::new()),
                None,
                Some(ProxyResolver::with_test_dns(rules, dns.clone())),
            )
            .unwrap(),
        );
        client.set_auth_provider(Arc::new(PersonalAccessToken::new("fake-token")));
        Self {
            client,
            calls,
            script,
            dns,
            direct,
            proxy,
            socks,
        }
    }

    async fn fast() -> Self {
        Self::start(RetryConfig {
            min_wait: Duration::from_millis(1),
            max_wait: Duration::from_millis(1),
            ..RetryConfig::default()
        })
        .await
    }

    fn url(&self, scheme: &str, host: &str, path: &str) -> String {
        format!("{scheme}://{host}:{}{path}", self.direct.port)
    }

    async fn get(&self, url: &str) -> crate::Result<u16> {
        let request = self.client.inner().get(url).build().unwrap();
        self.client
            .execute_without_auth(request, RequestType::GetStatementStatus)
            .await
            .map(|r| r.status().as_u16())
    }

    fn calls_for(&self, destination: &str) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|c| c.as_str() == destination).count()
    }

    /// Wait until the resolver has been asked about `destination` `n` times.
    async fn wait_for_calls(&self, destination: &str, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.calls_for(destination) < n {
            assert!(Instant::now() < deadline, "{:?}", self.calls);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn connections(&self) -> (usize, usize, usize) {
        (
            self.direct.connections(),
            self.proxy.connections(),
            self.socks.connections(),
        )
    }
}

/// The spike table (decisions D2): refused, unusable and panicking answers
/// fail with no connection to the destination, the proxy or the SOCKS
/// listener and no lookup of the destination, for http and https.
#[tokio::test]
async fn refused_and_invalid_answers_fail_closed() {
    let h = Harness::fast().await;
    for (host, reason) in FAIL_CLOSED {
        for scheme in ["http", "https"] {
            let before = h.connections();
            let error = h.get(&h.url(scheme, host, "/")).await.unwrap_err();
            let case = format!("{scheme}://{host}: {error}");
            assert_eq!(h.connections(), before, "{case}");
            assert!(!h.dns.looked_up(host), "{case}");
            assert!(!error.retryable, "{case}");
            let origin = format!("{scheme}://{host}:{}", h.direct.port);
            assert!(
                error
                    .message
                    .contains(&format!("the proxy resolver refused {origin}: ")),
                "{case}"
            );
            assert!(error.message.contains(reason), "{case}");
            for leaked in [
                "fake-secret",
                "socks4x",
                "bad host",
                "ftp://",
                SENTINEL_DOMAIN,
            ] {
                assert!(!error.message.contains(leaked), "{leaked}: {case}");
            }
        }
    }
    assert_eq!(h.connections(), (0, 0, 0));
}

/// Regression guard for the hazard the adapter exists for: reqwest's own
/// `Proxy::custom` connects directly when the answer is unusable.
#[tokio::test]
async fn naive_custom_proxy_goes_direct_regression() {
    let h = Harness::fast().await;
    for answer in ["socks4x://127.0.0.1:1", "http://bad host:1", "http://"] {
        let naive = reqwest::Client::builder()
            .dns_resolver(Arc::new(TestDns::default()))
            .proxy(reqwest::Proxy::custom(move |_: &Url| {
                Some(answer.to_string())
            }))
            .build()
            .unwrap();
        let before = h.direct.connections();
        let response = naive.get(h.url("http", "hazard.test", "/")).send().await;
        assert!(response.is_ok(), "{answer}: {response:?}");
        assert_eq!(h.direct.connections(), before + 1, "{answer} went direct");
    }
}

/// A refusal is decided once and not retried: one resolver call, one attempt,
/// no backoff, for an idempotent request.
#[tokio::test]
async fn refusal_is_not_retried() {
    let h = Harness::start(RetryConfig {
        min_wait: Duration::from_millis(500),
        max_wait: Duration::from_millis(500),
        max_retries: 5,
        ..RetryConfig::default()
    })
    .await;
    let started = Instant::now();
    let url = h.url("https", "refused.test", "/api/2.0/sql/statements/s1");
    let error = h.get(&url).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(500), "{error}");
    assert!(!error.retryable, "{error}");
    let destination = format!("https://refused.test:{}/", h.direct.port);
    assert_eq!(h.calls_for(&destination), 1);
    // A plain-http destination is decided once too, although reqwest also asks
    // while it prepares the request. A second attempt would first wait 500 ms.
    let error = h
        .get(&h.url("http", "refused.test", "/"))
        .await
        .unwrap_err();
    assert!(!error.retryable, "{error}");
    let destination = format!("http://refused.test:{}/", h.direct.port);
    assert_eq!(h.calls_for(&destination), 1, "{:?}", h.calls);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(h.connections(), (0, 0, 0));
}

/// Every client entry point follows the answer: SEA (`execute`), OAuth and
/// CloudFetch (`execute_without_auth`), feature flags (`send_once`), U2M and
/// other `inner()` users, Volume transfers (`storage_client`) and the Azure
/// redirect probe (`first_redirect_location`). Telemetry uses `execute`.
#[tokio::test]
async fn resolver_routes_every_request_class() {
    let h = Harness::fast().await;
    let storage =
        DatabricksHttpClient::storage_client(h.client.config(), None, h.client.proxy_resolver())
            .unwrap();
    for host in ["direct.test", "proxied.test", "socks.test"] {
        let url = |path: &str| h.url("https", host, path);
        let sea = h
            .client
            .inner()
            .post(url("/sea"))
            .body("{}")
            .build()
            .unwrap();
        h.client
            .execute(sea, RequestType::ExecuteStatement)
            .await
            .unwrap();
        let oauth = h.client.inner().get(url("/oauth")).build().unwrap();
        h.client
            .execute_without_auth(oauth, RequestType::AuthDiscovery)
            .await
            .unwrap();
        let flags = h.client.inner().get(url("/flags")).build().unwrap();
        h.client.send_once(flags).await.unwrap();
        h.client.inner().get(url("/u2m")).send().await.unwrap();
        storage
            .put(url("/volume"))
            .body("data")
            .send()
            .await
            .unwrap();
        h.client
            .first_redirect_location(&url("/probe"))
            .await
            .unwrap();

        let (seen, others) = match host {
            "direct.test" => (&h.direct, [&h.proxy, &h.socks]),
            "proxied.test" => (&h.proxy, [&h.direct, &h.socks]),
            _ => (&h.socks, [&h.direct, &h.proxy]),
        };
        for path in ["/sea", "/oauth", "/flags", "/u2m", "/volume", "/probe"] {
            let event = format!("https {host}:{}{path}", h.direct.port);
            assert_eq!(seen.count(&event), 1, "{event}: {:?}", seen.events());
            for other in others {
                assert_eq!(other.count(host), 0, "{host}: {:?}", other.events());
            }
        }
    }
    let port = h.direct.port;
    assert!(
        h.proxy
            .count(&format!("connect proxied.test:{port} auth=false"))
            >= 1
    );
    assert!(h.socks.count(&format!("socks socks.test:{port} user=-")) >= 1);
}

/// Codex R10: CloudFetch chunks are fetched by the production downloader
/// (`ChunkDownloader::download`, given the session's client as
/// `reader::ResultReaderFactory` does), and each storage host follows its
/// answer: only the selected listener sees the download. A refused storage
/// host fails closed, once, without a retry.
#[tokio::test]
async fn cloudfetch_download_follows_the_answer() {
    use crate::reader::cloudfetch::ChunkDownloader;
    use crate::types::cloudfetch::CloudFetchLink;
    use crate::types::sea::CompressionCodec;
    let h = Harness::fast().await;
    let port = h.direct.port;
    let downloader = ChunkDownloader::new(Arc::clone(&h.client), CompressionCodec::None, 0.0);
    let link = |host: &str| CloudFetchLink {
        url: h.url("https", host, "/chunk"),
        chunk_index: 0,
        row_offset: 0,
        row_count: 1,
        byte_count: 0,
        expiration: chrono::Utc::now() + chrono::Duration::hours(1),
        http_headers: HashMap::new(),
        next_chunk_index: None,
    };
    for host in ["direct.test", "proxied.test", "socks.test"] {
        let batches = downloader
            .download(&link(host), Some(Duration::from_secs(10)))
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let (seen, others) = match host {
            "direct.test" => (&h.direct, [&h.proxy, &h.socks]),
            "proxied.test" => (&h.proxy, [&h.direct, &h.socks]),
            _ => (&h.socks, [&h.direct, &h.proxy]),
        };
        let event = format!("https {host}:{port}/chunk auth=false");
        assert_eq!(seen.count(&event), 1, "{event}: {:?}", seen.events());
        for other in others {
            assert_eq!(other.count(host), 0, "{host}: {:?}", other.events());
        }
    }
    assert_eq!(
        h.proxy
            .count(&format!("connect proxied.test:{port} auth=false")),
        1
    );
    assert_eq!(h.socks.count(&format!("socks socks.test:{port} user=-")), 1);
    assert!(!h.dns.looked_up("proxied.test") && !h.dns.looked_up("socks.test"));

    let before = h.connections();
    let error = downloader
        .download(&link("refused.test"), None)
        .await
        .unwrap_err();
    assert!(!error.retryable, "{error}");
    let expected =
        format!("the proxy resolver refused https://refused.test:{port}: denied by policy");
    assert!(error.message.contains(&expected), "{error}");
    assert_eq!(h.connections(), before);
    assert!(!h.dns.looked_up("refused.test"));
    assert_eq!(h.calls_for(&format!("https://refused.test:{port}/")), 1);
}

/// With a resolver set, the proxy environment variables are not read. Runs in
/// a child process so the variables do not leak into other tests.
#[test]
fn resolver_ignores_proxy_env() {
    let dead = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let dead = format!("http://{dead}");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "client::proxy_resolver::tests::resolver_ignores_proxy_env_child",
            "--nocapture",
        ])
        .env("KERNEL_PROXY_RESOLVER_ENV_CHILD", "1")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
        child.env(name, &dead).env(name.to_lowercase(), &dead);
    }
    let output = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn resolver_ignores_proxy_env_child() {
    if std::env::var_os("KERNEL_PROXY_RESOLVER_ENV_CHILD").is_none() {
        return;
    }
    assert!(std::env::var("ALL_PROXY")
        .unwrap()
        .starts_with("http://127.0.0.1:"));
    let h = Harness::fast().await;
    for scheme in ["http", "https"] {
        assert_eq!(
            h.get(&h.url(scheme, "direct.test", "/env")).await.unwrap(),
            200
        );
        assert_eq!(
            h.get(&h.url(scheme, "proxied.test", "/env")).await.unwrap(),
            200
        );
    }
    let port = h.direct.port;
    assert_eq!(h.direct.count("direct.test"), 2, "{:?}", h.direct.events());
    assert_eq!(h.direct.count("proxied.test"), 0);
    assert_eq!(
        h.proxy
            .count(&format!("proxy http://proxied.test:{port}/env")),
        1
    );
    assert_eq!(h.proxy.count(&format!("connect proxied.test:{port}")), 1);
}

/// Two hosts on one IP:port with different answers, interleaved, never share
/// a connection or a route. Each destination is asked once and its pooled
/// connection is reused.
#[tokio::test]
async fn pooled_connection_keeps_its_route() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    for scheme in ["http", "https"] {
        for _ in 0..3 {
            h.get(&h.url(scheme, "direct.test", "/pool")).await.unwrap();
            h.get(&h.url(scheme, "proxied.test", "/pool"))
                .await
                .unwrap();
        }
    }
    assert_eq!(h.direct.count("direct.test"), 6, "{:?}", h.direct.events());
    assert_eq!(h.direct.count("proxied.test"), 0, "{:?}", h.direct.events());
    assert_eq!(
        h.proxy.count("proxied.test"),
        3 + 1 + 3,
        "{:?}",
        h.proxy.events()
    );
    assert_eq!(h.proxy.count("direct.test"), 0);
    assert_eq!(h.calls_for(&format!("https://direct.test:{port}/")), 1);
    assert_eq!(h.calls_for(&format!("https://proxied.test:{port}/")), 1);
    // One plain-http and one TLS connection to the direct listener.
    assert_eq!(h.direct.connections(), 2);
}

/// A redirect to another host is resolved again, both ways.
#[tokio::test]
async fn redirect_is_resolved_again() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    let to_proxied = h.url("http", "proxied.test", "/after");
    h.get(&h.url("http", "direct.test", &format!("/redir?to={to_proxied}")))
        .await
        .unwrap();
    assert_eq!(
        h.direct.count("http direct.test"),
        1,
        "{:?}",
        h.direct.events()
    );
    assert_eq!(
        h.proxy
            .count(&format!("proxy http://proxied.test:{port}/after")),
        1
    );

    let to_direct = h.url("http", "direct.test", "/back");
    h.get(&h.url("http", "proxied.test", &format!("/redir?to={to_direct}")))
        .await
        .unwrap();
    assert_eq!(h.proxy.count("/redir"), 1, "{:?}", h.proxy.events());
    assert_eq!(h.direct.count(&format!("http direct.test:{port}/back")), 1);
    assert_eq!(h.direct.count("http proxied.test"), 0);
    assert!(h.calls_for(&format!("http://proxied.test:{port}/")) >= 1);
}

/// A plain-http redirect to https on the same host and port would keep the
/// `Proxy-Authorization` header reqwest added for the first hop, so it is not
/// followed: nothing is sent for the second hop.
#[tokio::test]
async fn redirect_leaving_http_on_the_same_host_and_port_is_refused() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    let to_https = h.url("https", "creds.test", "/after");
    let error = h
        .get(&h.url("http", "creds.test", &format!("/redir?to={to_https}")))
        .await
        .unwrap_err();
    assert!(error.message.contains("redirect"), "{error:?}");
    assert_eq!(h.proxy.count("/redir"), 1, "{:?}", h.proxy.events());
    assert_eq!(h.proxy.count(&format!("connect creds.test:{port}")), 0);
    assert_eq!(h.direct.connections(), 0);
    assert_eq!(h.calls_for(&format!("https://creds.test:{port}/")), 0);

    // The same redirect to another host is followed and resolved again.
    let to_direct = h.url("https", "direct.test", "/after");
    h.get(&h.url("http", "creds.test", &format!("/redir?to={to_direct}")))
        .await
        .unwrap();
    assert_eq!(h.calls_for(&format!("https://direct.test:{port}/")), 1);
}

/// Userinfo in an answer is sent as `Proxy-Authorization` on absolute-form
/// requests and CONNECT, and as RFC 1929 credentials to a SOCKS5 proxy.
#[tokio::test]
async fn proxy_credentials_from_answer() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    h.get(&h.url("http", "creds.test", "/c")).await.unwrap();
    h.get(&h.url("https", "creds.test", "/c")).await.unwrap();
    assert_eq!(
        h.proxy
            .count(&format!("proxy http://creds.test:{port}/c auth=true")),
        1
    );
    assert_eq!(
        h.proxy
            .count(&format!("connect creds.test:{port} auth=true")),
        1
    );
    // The exact credential, not only its presence: Basic base64("user:fake-secret").
    assert_eq!(
        h.proxy.count("credentials Basic dXNlcjpmYWtlLXNlY3JldA=="),
        2,
        "{:?}",
        h.proxy.events()
    );
    h.get(&h.url("http", "socks-creds.test", "/c"))
        .await
        .unwrap();
    assert_eq!(
        h.socks.count(&format!(
            "socks socks-creds.test:{port} user=suser pass=fake-secret"
        )),
        1,
        "{:?}",
        h.socks.events()
    );
    assert_eq!(h.direct.connections(), 0);
}

/// Percent-encoded user info in an answer is decoded before it is sent.
#[tokio::test]
async fn proxy_credentials_are_percent_decoded() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    h.get(&h.url("http", "creds-enc.test", "/c")).await.unwrap();
    // Basic base64("us@er:p:ss wd").
    assert_eq!(
        h.proxy.count("credentials Basic dXNAZXI6cDpzcyB3ZA=="),
        1,
        "{:?}",
        h.proxy.events()
    );
    h.get(&h.url("http", "socks-enc.test", "/c")).await.unwrap();
    assert_eq!(
        h.socks
            .count(&format!("socks socks-enc.test:{port} user=s@user pass=p:w")),
        1,
        "{:?}",
        h.socks.events()
    );
}

/// The documented limit: a plain-http request redirected to a plain-http host
/// behind a proxy with credentials reaches that proxy without them, because
/// reqwest adds `Proxy-Authorization` only before the first hop.
#[tokio::test]
async fn redirect_to_a_credentialed_proxy_goes_without_credentials() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    let to_creds = h.url("http", "creds.test", "/after");
    h.get(&h.url("http", "direct.test", &format!("/redir?to={to_creds}")))
        .await
        .unwrap();
    assert_eq!(
        h.proxy
            .count(&format!("proxy http://creds.test:{port}/after auth=false")),
        1,
        "{:?}",
        h.proxy.events()
    );
    assert_eq!(h.proxy.count("credentials "), 0);
}

/// `{:?}` of a decision never prints the proxy credentials.
#[test]
fn decision_debug_hides_proxy_credentials() {
    let text = format!(
        "{:?} {:?} {:?}",
        ProxyDecision::Proxy("http://user:fake-secret@proxy.test:3128/x".into()),
        ProxyDecision::Direct,
        ProxyDecision::Refuse("no route".into()),
    );
    assert_eq!(
        text,
        r#"Proxy("http://proxy.test:3128/x") Direct Refuse("no route")"#
    );
}

/// User info that holds `/`, `?`, `#` or `@` is still never printed.
#[test]
fn decision_debug_hides_user_info_with_delimiters() {
    for password in ["pa/ss", "pa?ss", "pa#ss", "pa@ss", "p/a@s/s"] {
        let text = format!(
            "{:?}",
            ProxyDecision::Proxy(format!("http://user:{password}@proxy.test:3128"))
        );
        assert_eq!(text, r#"Proxy("http://proxy.test:3128")"#);
    }
}

/// Every documented proxy scheme is accepted for http and https destinations
/// and routes to the proxy the host named.
#[test]
fn every_documented_proxy_scheme_is_accepted() {
    for scheme in crate::client::http::PROXY_URL_SCHEMES {
        let answer = format!("{scheme}://user:fake-secret@proxy.test:3128");
        let expected = Url::parse(&answer).unwrap();
        for destination in ["http://dest.test:80/", "https://dest.test:443/"] {
            let destination = Url::parse(destination).unwrap();
            assert_eq!(
                usable_proxy(&answer, &destination),
                Some(expected.clone()),
                "{scheme} answer for {destination}"
            );
        }
    }
}

/// A socks5h answer sends the host name to the proxy, which resolves it.
#[tokio::test]
async fn socks5h_answer_resolves_at_proxy() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    for scheme in ["http", "https"] {
        h.get(&h.url(scheme, "socks.test", "/s")).await.unwrap();
    }
    assert_eq!(h.socks.count(&format!("socks socks.test:{port} user=-")), 2);
    assert!(!h.dns.looked_up("socks.test"));
    assert_eq!(h.direct.connections(), 0);
}

/// The resolver sees lower-cased hosts, with a trailing dot kept.
#[tokio::test]
async fn resolver_sees_normalized_host() {
    let h = Harness::fast().await;
    let port = h.direct.port;
    h.get(&format!("http://UPPER.Test:{port}/n")).await.unwrap();
    h.get(&format!("http://trail.test.:{port}/n"))
        .await
        .unwrap();
    assert!(
        h.calls_for(&format!("http://upper.test:{port}/")) >= 1,
        "{:?}",
        h.calls
    );
    assert!(
        h.calls_for(&format!("http://trail.test.:{port}/")) >= 1,
        "{:?}",
        h.calls
    );
    assert_eq!(h.direct.count("/n"), 2);
}

/// Decision D6: racing first requests to one destination share one call to
/// the host and its answer, for https and plain http. The host would answer
/// each call differently, but only the first answer is used: a refusal fails
/// every request with its own reason, once, without a retry, and no request
/// is served over another connection (refused requests are held at their
/// sentinel lookups until all have been sent). A first direct answer is not
/// replaced by a later refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_requests_share_the_cached_answer() {
    for scheme in ["https", "http"] {
        let h = Arc::new(
            Harness::start(RetryConfig {
                min_wait: Duration::from_millis(500),
                max_wait: Duration::from_millis(500),
                max_retries: 5,
                ..RetryConfig::default()
            })
            .await,
        );
        let port = h.direct.port;
        h.script.lock().unwrap().extend([
            ProxyDecision::Refuse("reason A".into()),
            ProxyDecision::Direct,
            ProxyDecision::Refuse("reason C".into()),
        ]);
        let gate = h.dns.hold_sentinel_lookups();
        let url = h.url(scheme, "flip.test", "/flip");
        let destination = format!("{scheme}://flip.test:{port}/");
        let spawn_get = || {
            let (h, url) = (Arc::clone(&h), url.clone());
            tokio::spawn(async move { h.get(&url).await })
        };
        let started = Instant::now();
        let first = spawn_get();
        h.wait_for_calls(&destination, 1).await;
        let rest: Vec<_> = (0..7).map(|_| spawn_get()).collect();
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.add_permits(64);
        for request in std::iter::once(first).chain(rest) {
            let error = request.await.unwrap().unwrap_err();
            assert!(!error.retryable, "{scheme}: {error}");
            let expected =
                format!("the proxy resolver refused {scheme}://flip.test:{port}: reason A");
            assert!(error.message.contains(&expected), "{scheme}: {error}");
            assert!(!error.message.contains("reason C"), "{scheme}: {error}");
        }
        assert!(started.elapsed() < Duration::from_millis(500), "{scheme}");
        assert_eq!(h.calls_for(&destination), 1, "{scheme}: {:?}", h.calls);
        assert_eq!(h.connections(), (0, 0, 0), "{scheme}");
        assert!(!h.dns.looked_up("flip.test"), "{scheme}");

        // A first direct answer stays: a later refusal is never asked for.
        let h = Arc::new(Harness::fast().await);
        h.script
            .lock()
            .unwrap()
            .extend([ProxyDecision::Direct, ProxyDecision::Refuse("late".into())]);
        let url = h.url(scheme, "flip.test", "/flip");
        let requests: Vec<_> = (0..8)
            .map(|_| {
                let (h, url) = (Arc::clone(&h), url.clone());
                tokio::spawn(async move { h.get(&url).await })
            })
            .collect();
        for request in requests {
            assert_eq!(request.await.unwrap().unwrap(), 200, "{scheme}");
        }
        let destination = format!("{scheme}://flip.test:{}/", h.direct.port);
        assert_eq!(h.calls_for(&destination), 1, "{scheme}: {:?}", h.calls);
        assert_eq!(h.direct.count("flip.test"), 8, "{scheme}");
        assert_eq!((h.proxy.connections(), h.socks.connections()), (0, 0));
    }
}

/// Each refusal's sentinel name carries that decision itself, so any number
/// of later decisions leaves it intact (codex R4): there is no table to evict
/// from. A destination asked again gets its cached sentinel. A long reason is
/// cut at a character boundary; a name the kernel never produced still fails
/// as a refusal.
#[tokio::test]
async fn each_sentinel_carries_its_own_decision() {
    struct Scripted(Mutex<VecDeque<ProxyDecision>>);
    impl ResolveProxy for Scripted {
        fn resolve(&self, _: &str) -> ProxyDecision {
            self.0.lock().unwrap().pop_front().unwrap()
        }
    }
    let long = "\u{e9}".repeat(MAX_REASON);
    let mut answers = VecDeque::from([
        ProxyDecision::Refuse("first".into()),
        ProxyDecision::Direct,
        ProxyDecision::Refuse("second".into()),
        ProxyDecision::Refuse(long),
    ]);
    answers.extend((0..4096).map(|i| ProxyDecision::Refuse(format!("filler {i}"))));
    let resolver = ProxyResolver::new(Scripted(Mutex::new(answers)));
    let dns = resolver.route_dns();
    let lookup = |name: &str| {
        let failed = dns.resolve(name.parse().unwrap());
        async move {
            let error = failed.await.err().expect("a sentinel never resolves");
            refusal(error.as_ref()).expect("the lookup error is a refusal")
        }
    };
    let destination = |i: usize| Url::parse(&format!("https://h{i}.test/x")).unwrap();
    let first = resolver.route(&destination(0)).unwrap();
    assert_eq!(resolver.route(&destination(1)), None);
    let second = resolver.route(&destination(2)).unwrap();
    let cut = resolver.route(&destination(3)).unwrap();
    assert_ne!(first, second);
    // Every later decision is made before the first lookups run.
    for i in 0..4096 {
        resolver.route(&destination(100 + i)).unwrap();
    }
    // The script is exhausted (another call would panic and refuse with a
    // different reason): repeats are served from the cache.
    assert_eq!(resolver.route(&destination(0)).as_ref(), Some(&first));
    assert_eq!(resolver.route(&destination(1)), None);
    for (proxy, host, reason) in [
        (&first, "h0.test", "first".to_string()),
        (&second, "h2.test", "second".to_string()),
        (
            &cut,
            "h3.test",
            format!("{}...", "\u{e9}".repeat(MAX_REASON / 2)),
        ),
    ] {
        let name = proxy.host_str().unwrap();
        assert!(name.ends_with(SENTINEL_DOMAIN), "{name}");
        assert!(name.split('.').all(|label| label.len() <= 63), "{name}");
        let error = lookup(name).await;
        assert_eq!(
            error.message,
            format!("the proxy resolver refused https://{host}:443: {reason}")
        );
        assert!(!error.retryable);
    }
    for forged in [
        format!("bogus.{SENTINEL_DOMAIN}"),
        format!("616263.{SENTINEL_DOMAIN}"),
        format!("6.{SENTINEL_DOMAIN}"),
        format!("x{SENTINEL_DOMAIN}"),
        // Well-formed (origin, NUL, reason in hex) but without this resolver's
        // label, as a server could put in a redirect: never decoded.
        format!("6576696c00696e6a6563746564.{SENTINEL_DOMAIN}"),
        format!("6576696c00696e6a6563746564.0000000000000000.{SENTINEL_DOMAIN}"),
    ] {
        let error = lookup(&forged).await;
        assert!(!error.retryable, "{forged}");
        assert_eq!(
            error.message,
            "the proxy resolver refused a destination: the proxy resolver refused the connection",
            "{forged}"
        );
    }
}

/// A long refusal reason survives the whole request path: reqwest, the
/// hyper-util matcher and the connector carry the long sentinel name to
/// [`RouteDns`] intact, for http and https.
#[tokio::test]
async fn long_refusal_reason_reaches_the_error() {
    let h = Harness::fast().await;
    for scheme in ["http", "https"] {
        let error = h.get(&h.url(scheme, "long.test", "/")).await.unwrap_err();
        let expected = format!(
            "the proxy resolver refused {scheme}://long.test:{}: {}...",
            h.direct.port,
            "x".repeat(MAX_REASON)
        );
        assert!(error.message.contains(&expected), "{error}");
        assert!(!error.retryable);
    }
    assert_eq!(h.connections(), (0, 0, 0));
}

/// Decision D6 (and codex R7): a destination's route is decided once per
/// session, so for plain http the `Proxy-Authorization` header reqwest adds
/// while preparing a request and the connection that carries it (new or
/// pooled) come from one decision. Later, different answers from the host are
/// not asked for: a credentialed proxy's header never reaches the origin or
/// another proxy, and a refusal is not undone by a later direct answer, for
/// https and plain http.
#[tokio::test]
async fn route_is_decided_once_per_destination() {
    let fresh = |answers: Vec<ProxyDecision>| async move {
        let h = Harness::fast().await;
        h.script.lock().unwrap().extend(answers);
        h
    };
    let creds =
        |port: u16| ProxyDecision::Proxy(format!("http://user:fake-secret@127.0.0.1:{port}"));

    // First answer: a credentialed proxy. A later direct or other-proxy answer
    // would send the header to the origin or to that proxy.
    let h = fresh(Vec::new()).await;
    let (port, socks) = (h.direct.port, h.socks.port);
    h.script.lock().unwrap().extend([
        creds(h.proxy.port),
        ProxyDecision::Direct,
        ProxyDecision::Proxy(format!("http://other:fake-secret@127.0.0.1:{socks}")),
    ]);
    for _ in 0..3 {
        assert_eq!(
            h.get(&h.url("http", "flip.test", "/one")).await.unwrap(),
            200
        );
    }
    let event = format!("proxy http://flip.test:{port}/one auth=true");
    assert_eq!(h.proxy.count(&event), 3, "{:?}", h.proxy.events());
    assert_eq!((h.direct.connections(), h.socks.connections()), (0, 0));
    assert_eq!(
        h.calls_for(&format!("http://flip.test:{port}/")),
        1,
        "{:?}",
        h.calls
    );

    // First answer: direct. A later credentialed answer would put its header
    // on the pooled direct connection to the origin.
    let h = fresh(Vec::new()).await;
    let port = h.direct.port;
    h.script
        .lock()
        .unwrap()
        .extend([ProxyDecision::Direct, creds(h.proxy.port)]);
    for _ in 0..3 {
        assert_eq!(
            h.get(&h.url("http", "flip.test", "/two")).await.unwrap(),
            200
        );
    }
    let event = format!("http flip.test:{port}/two auth=false");
    assert_eq!(h.direct.count(&event), 3, "{:?}", h.direct.events());
    assert_eq!(h.direct.count("auth=true"), 0, "{:?}", h.direct.events());
    assert_eq!((h.proxy.connections(), h.socks.connections()), (0, 0));
    assert_eq!(
        h.calls_for(&format!("http://flip.test:{port}/")),
        1,
        "{:?}",
        h.calls
    );

    // https, first answer a credentialed proxy: one CONNECT with the
    // credentials, every request through that tunnel, later answers unused.
    let h = fresh(Vec::new()).await;
    let port = h.direct.port;
    h.script
        .lock()
        .unwrap()
        .extend([creds(h.proxy.port), ProxyDecision::Direct]);
    for _ in 0..3 {
        assert_eq!(
            h.get(&h.url("https", "flip.test", "/four")).await.unwrap(),
            200
        );
    }
    let connect = format!("connect flip.test:{port} auth=true");
    assert_eq!(h.proxy.count(&connect), 1, "{:?}", h.proxy.events());
    let event = format!("https flip.test:{port}/four");
    assert_eq!(h.proxy.count(&event), 3, "{:?}", h.proxy.events());
    assert_eq!((h.direct.connections(), h.socks.connections()), (0, 0));
    assert_eq!(h.calls_for(&format!("https://flip.test:{port}/")), 1);

    // First answer: a refusal. It stays for every later request.
    for scheme in ["http", "https"] {
        let h = fresh(vec![
            ProxyDecision::Refuse("first".into()),
            ProxyDecision::Direct,
        ])
        .await;
        let port = h.direct.port;
        for _ in 0..2 {
            let error = h
                .get(&h.url(scheme, "flip.test", "/three"))
                .await
                .unwrap_err();
            let expected = format!("the proxy resolver refused {scheme}://flip.test:{port}: first");
            assert!(error.message.contains(&expected), "{error}");
            assert!(!error.retryable);
        }
        assert_eq!(h.connections(), (0, 0, 0), "{scheme}");
        assert_eq!(
            h.calls_for(&format!("{scheme}://flip.test:{port}/")),
            1,
            "{scheme}: {:?}",
            h.calls
        );
    }
}

/// Claude R3 / D6: racing first requests to one destination make one call to
/// the host and all use its answer, even though the host would answer each
/// call differently, for https and plain http. Another path on the
/// destination gets the same route.
#[test]
fn racing_first_requests_get_one_answer() {
    struct Alternating(Arc<std::sync::atomic::AtomicUsize>);
    impl ResolveProxy for Alternating {
        fn resolve(&self, _: &str) -> ProxyDecision {
            // Slow enough that the other threads arrive while it answers.
            std::thread::sleep(Duration::from_millis(20));
            match self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) % 2 {
                0 => ProxyDecision::Proxy("http://user:fake-secret@127.0.0.1:1".into()),
                _ => ProxyDecision::Direct,
            }
        }
    }
    for scheme in ["http", "https"] {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resolver = ProxyResolver::new(Alternating(Arc::clone(&calls)));
        let destination = Url::parse(&format!("{scheme}://race.test:8080/")).unwrap();
        let barrier = std::sync::Barrier::new(8);
        let routes: Vec<Option<Url>> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        (0..50)
                            .map(|_| resolver.route(&destination))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect()
        });
        assert!(
            routes[0].is_some(),
            "{scheme}: the first answer is the proxy"
        );
        assert!(
            routes.iter().all(|route| route == &routes[0]),
            "{scheme}: {routes:?}"
        );
        let same = Url::parse(&format!("{scheme}://race.test:8080/other")).unwrap();
        assert_eq!(resolver.route(&same), routes[0], "{scheme}");
        // A different port is another destination, asked separately.
        let other = Url::parse(&format!("{scheme}://race.test:8081/")).unwrap();
        assert_eq!(resolver.route(&other), None, "{scheme}");
        // One call for each of the two destinations.
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "{scheme}"
        );
    }
}

/// A refusal names its origin with the scheme's default port filled in, so it
/// matches the destination the resolver was asked about.
#[test]
fn origin_fills_the_default_port() {
    let url = |s: &str| Url::parse(s).unwrap();
    assert_eq!(origin(&url("https://h.test/x?y")), "https://h.test:443");
    assert_eq!(origin(&url("https://h.test:443/")), "https://h.test:443");
    assert_eq!(origin(&url("http://h.test:8080/")), "http://h.test:8080");
}
