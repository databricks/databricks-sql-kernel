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

//! SOCKS proxy tests. A loopback SOCKS4/4a/5 fixture records what the proxy
//! saw (version, target, RFC 1929 outcome) and relays every CONNECT to
//! 127.0.0.1, so `*.socks.test` hosts are reachable only through the proxy.

use super::tls_tests::download_cloudfetch_chunk;
use super::*;
use crate::client::retry::build_retry_configs;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const PROXY_USER: &str = "proxy-user";
const PROXY_PASSWORD: &str = "p@ss:w/rd#?";
/// `PROXY_USER:PROXY_PASSWORD` as URL userinfo.
const ENCODED_USERINFO: &str = "proxy-user:p%40ss%3Aw%2Frd%23%3F";

#[derive(Clone, Debug, PartialEq)]
enum Target {
    Ip(IpAddr),
    Domain(String),
}

#[derive(Clone, Debug, PartialEq)]
enum Auth {
    None,
    Accepted(String),
    Rejected,
    NotOffered,
}

/// One SOCKS handshake. `target` is `None` when it ended at authentication.
#[derive(Clone, Debug)]
struct Event {
    version: u8,
    target: Option<Target>,
    port: u16,
    auth: Auth,
}

#[derive(Clone, Default)]
struct FixtureOptions {
    credentials: Option<(String, String)>,
    refuse_connect: bool,
}

struct SocksFixture {
    addr: SocketAddr,
    connections: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<Event>>>,
}

impl SocksFixture {
    async fn start(options: FixtureOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let (count, log) = (connections.clone(), events.clone());
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                let (log, options) = (log.clone(), options.clone());
                tokio::spawn(async move {
                    let _ = serve_socks(socket, &options, &log).await;
                });
            }
        });
        Self {
            addr,
            connections,
            events,
        }
    }

    async fn with_credentials() -> Self {
        Self::start(FixtureOptions {
            credentials: Some((PROXY_USER.to_string(), PROXY_PASSWORD.to_string())),
            ..Default::default()
        })
        .await
    }

    fn url(&self, scheme: &str) -> String {
        format!("{scheme}://{}", self.addr)
    }

    fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

async fn read_nul_terminated(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut bytes = Vec::new();
    loop {
        match stream.read_u8().await? {
            0 => return Ok(String::from_utf8_lossy(&bytes).into_owned()),
            byte if bytes.len() < 255 => bytes.push(byte),
            _ => return Err(std::io::ErrorKind::InvalidData.into()),
        }
    }
}

async fn read_string(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut bytes = vec![0; stream.read_u8().await? as usize];
    stream.read_exact(&mut bytes).await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

async fn serve_socks(
    mut client: TcpStream,
    options: &FixtureOptions,
    events: &Mutex<Vec<Event>>,
) -> std::io::Result<()> {
    let version = client.read_u8().await?;
    let record = |target, port, auth| {
        events.lock().unwrap().push(Event {
            version,
            target,
            port,
            auth,
        })
    };
    let (target, port, auth) = match version {
        4 => {
            let _command = client.read_u8().await?;
            let port = client.read_u16().await?;
            let mut ip = [0; 4];
            client.read_exact(&mut ip).await?;
            let _user_id = read_nul_terminated(&mut client).await?;
            // SOCKS4a: 0.0.0.x (x != 0) means a host name follows.
            let target = if ip[..3] == [0, 0, 0] && ip[3] != 0 {
                Target::Domain(read_nul_terminated(&mut client).await?)
            } else {
                Target::Ip(Ipv4Addr::from(ip).into())
            };
            (target, port, Auth::None)
        }
        5 => {
            let mut methods = vec![0; client.read_u8().await? as usize];
            client.read_exact(&mut methods).await?;
            let auth = match &options.credentials {
                None if methods.contains(&0) => {
                    client.write_all(&[5, 0]).await?;
                    Auth::None
                }
                Some((user, password)) if methods.contains(&2) => {
                    client.write_all(&[5, 2]).await?;
                    let _version = client.read_u8().await?;
                    let offered_user = read_string(&mut client).await?;
                    let offered_password = read_string(&mut client).await?;
                    if (&offered_user, &offered_password) != (user, password) {
                        client.write_all(&[1, 1]).await?;
                        record(None, 0, Auth::Rejected);
                        return Ok(());
                    }
                    client.write_all(&[1, 0]).await?;
                    Auth::Accepted(offered_user)
                }
                _ => {
                    client.write_all(&[5, 0xFF]).await?;
                    record(None, 0, Auth::NotOffered);
                    return Ok(());
                }
            };
            let mut header = [0; 4];
            client.read_exact(&mut header).await?;
            let target = match header[3] {
                1 => {
                    let mut ip = [0; 4];
                    client.read_exact(&mut ip).await?;
                    Target::Ip(Ipv4Addr::from(ip).into())
                }
                3 => Target::Domain(read_string(&mut client).await?),
                4 => {
                    let mut ip = [0; 16];
                    client.read_exact(&mut ip).await?;
                    Target::Ip(Ipv6Addr::from(ip).into())
                }
                _ => return Err(std::io::ErrorKind::InvalidData.into()),
            };
            (target, client.read_u16().await?, auth)
        }
        _ => return Ok(()),
    };
    record(Some(target), port, auth);

    let upstream = if options.refuse_connect {
        None
    } else {
        TcpStream::connect(("127.0.0.1", port)).await.ok()
    };
    let (granted, refused): (&[u8], &[u8]) = if version == 4 {
        (&[0, 90, 0, 0, 0, 0, 0, 0], &[0, 91, 0, 0, 0, 0, 0, 0])
    } else {
        (
            &[5, 0, 0, 1, 0, 0, 0, 0, 0, 0],
            &[5, 5, 0, 1, 0, 0, 0, 0, 0, 0],
        )
    };
    let Some(mut upstream) = upstream else {
        return client.write_all(refused).await;
    };
    client.write_all(granted).await?;
    tokio::io::copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}

/// The default retry policy with millisecond backoff, so failure cases
/// still make every attempt but finish quickly.
fn fast_retry() -> HashMap<RequestCategory, RetryConfig> {
    build_retry_configs(
        &RetryConfig {
            min_wait: Duration::from_millis(1),
            max_wait: Duration::from_millis(1),
            overall_timeout: Duration::from_secs(10),
            ..RetryConfig::default()
        },
        &HashMap::new(),
    )
}

fn max_attempts() -> usize {
    RetryConfig::default().max_retries as usize + 1
}

fn proxy(url: impl Into<String>) -> ProxyConfig {
    ProxyConfig {
        url: Some(url.into()),
        ..Default::default()
    }
}

fn client_with(proxy: ProxyConfig, ca_pem: Option<&str>) -> DatabricksHttpClient {
    let mut config = HttpClientConfig {
        proxy,
        ..HttpClientConfig::default()
    };
    config.tls.trusted_certificate_pem = ca_pem.map(|pem| pem.as_bytes().to_vec());
    DatabricksHttpClient::new(config, fast_retry()).unwrap()
}

async fn post_session(client: &DatabricksHttpClient, base: &str) -> Result<u16> {
    let request = client
        .inner()
        .post(format!("{base}/api/2.0/sql/sessions"))
        .build()
        .unwrap();
    client
        .execute_without_auth(request, RequestType::CreateSession)
        .await
        .map(|response| response.status().as_u16())
}

async fn session_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/sessions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"session_id": "s"})),
        )
        .mount(&server)
        .await;
    server
}

async fn requests(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

/// A loopback address with nothing listening on it.
fn closed_port() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn domain(name: &str) -> Option<Target> {
    Some(Target::Domain(name.to_string()))
}

fn assert_secret_free(error: &Error, secrets: &[&str]) {
    let text = format!("{error} {error:?}");
    for secret in secrets {
        assert!(!text.contains(secret), "{secret:?} leaked: {text}");
    }
}

#[tokio::test]
async fn socks_schemes_route_through_the_proxy_with_their_dns_mode() {
    let server = session_server().await;
    let port = server.address().port();
    // (scheme, URL host, SOCKS version, target the proxy sees; `None` = a
    // locally resolved loopback IP)
    let cases = [
        ("socks5", "localhost", 5, None),
        ("socks5h", "localhost", 5, domain("localhost")),
        ("socks4", "127.0.0.1", 4, None),
        ("socks4a", "localhost", 4, domain("localhost")),
        (
            "socks5h",
            "warehouse.socks.test",
            5,
            domain("warehouse.socks.test"),
        ),
        (
            "socks4a",
            "warehouse.socks.test",
            4,
            domain("warehouse.socks.test"),
        ),
    ];
    for (count, (scheme, host, version, target)) in cases.into_iter().enumerate() {
        let fixture = SocksFixture::start(FixtureOptions::default()).await;
        let client = client_with(proxy(fixture.url(scheme)), None);
        let status = post_session(&client, &format!("http://{host}:{port}"))
            .await
            .unwrap_or_else(|e| panic!("{scheme} {host}: {e}"));
        assert_eq!(status, 200, "{scheme} {host}");
        assert_eq!(requests(&server).await, count + 1, "{scheme} {host}");
        let events = fixture.events();
        assert_eq!(events.len(), 1, "{scheme} {host}: {events:?}");
        assert_eq!(events[0].version, version, "{scheme} {host}");
        assert_eq!(events[0].port, port, "{scheme} {host}");
        match target {
            Some(_) => assert_eq!(events[0].target, target, "{scheme} {host}"),
            None => assert!(
                matches!(events[0].target, Some(Target::Ip(ip)) if ip.is_loopback()),
                "{scheme} {host}: {events:?}"
            ),
        }
    }
}

#[tokio::test]
async fn socks5_credentials_use_rfc1929_and_are_never_dropped() {
    let server = session_server().await;
    let base = format!("http://warehouse.socks.test:{}", server.address().port());
    // (URL userinfo, explicit username/password, accepted by the proxy)
    type CredentialCase = (
        Option<&'static str>,
        Option<(&'static str, &'static str)>,
        bool,
    );
    let cases: [CredentialCase; 6] = [
        (None, Some((PROXY_USER, PROXY_PASSWORD)), true),
        (Some(ENCODED_USERINFO), None, true),
        // Explicit credentials beat URL userinfo.
        (
            Some("other-user:url-secret"),
            Some((PROXY_USER, PROXY_PASSWORD)),
            true,
        ),
        (None, Some((PROXY_USER, "wrong-secret")), false),
        (Some("proxy-user:wrong-secret"), None, false),
        (None, None, false),
    ];
    let mut accepted_count = 0;
    for (userinfo, explicit, accepted) in cases {
        let fixture = SocksFixture::with_credentials().await;
        let url = match userinfo {
            Some(userinfo) => format!("socks5h://{userinfo}@{}", fixture.addr),
            None => fixture.url("socks5h"),
        };
        let mut config = proxy(url);
        if let Some((user, password)) = explicit {
            config.username = Some(user.to_string());
            config.password = Some(password.to_string());
        }
        let client = client_with(config, None);
        let result = post_session(&client, &base).await;
        let events = fixture.events();
        let case = format!("{userinfo:?} {explicit:?}");
        if accepted {
            accepted_count += 1;
            assert_eq!(result.unwrap(), 200, "{case}");
            assert_eq!(events.len(), 1, "{case}: {events:?}");
            assert_eq!(events[0].auth, Auth::Accepted(PROXY_USER.into()), "{case}");
            assert_eq!(events[0].target, domain("warehouse.socks.test"), "{case}");
        } else {
            let error = result.unwrap_err();
            assert_secret_free(&error, &["wrong-secret", PROXY_USER]);
            let expected = if userinfo.is_none() && explicit.is_none() {
                Auth::NotOffered
            } else {
                Auth::Rejected
            };
            // One attempt that reached the proxy and stopped at
            // authentication: a rejection is not retried, so the same
            // credentials are never resent and nothing goes direct.
            assert_eq!(events.len(), 1, "{case}: {error}");
            assert_eq!(fixture.connections(), 1, "{case}");
            assert!(!error.retryable, "{case}: {error}");
            assert!(
                events
                    .iter()
                    .all(|e| e.auth == expected && e.target.is_none()),
                "{case}: {events:?}"
            );
        }
    }
    assert_eq!(requests(&server).await, accepted_count);
}

#[tokio::test]
async fn dead_proxy_fails_closed_within_the_retry_budget() {
    let server = session_server().await;
    let base = format!("http://localhost:{}", server.address().port());
    let dead = closed_port();
    for scheme in ["socks4", "socks4a", "socks5", "socks5h"] {
        let client = client_with(proxy(format!("{scheme}://user:dead-secret@{dead}")), None);
        let started = Instant::now();
        let error = post_session(&client, &base).await.unwrap_err();
        // The retry policy ends the loop: either every attempt fails, or the
        // 10 s overall timeout stops it first (a refused loopback connect takes
        // about 2 s on Windows). The slack covers one more connect attempt.
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{scheme}: {error}"
        );
        assert!(
            error
                .message
                .contains(&format!("after {} attempts", max_attempts()))
                || error.message.contains("retry timeout exceeded"),
            "{scheme}: {error}"
        );
        assert_secret_free(&error, &["dead-secret"]);
    }
    assert_eq!(requests(&server).await, 0, "no direct fallback");
}

#[tokio::test]
async fn refused_connect_fails_closed_after_retries() {
    let server = session_server().await;
    let base = format!("http://localhost:{}", server.address().port());
    for scheme in ["socks4a", "socks5h"] {
        let fixture = SocksFixture::start(FixtureOptions {
            refuse_connect: true,
            ..Default::default()
        })
        .await;
        let client = client_with(proxy(fixture.url(scheme)), None);
        let error = post_session(&client, &base).await.unwrap_err();
        let events = fixture.events();
        assert_eq!(events.len(), max_attempts(), "{scheme}: {error}");
        assert!(events.iter().all(|e| e.target == domain("localhost")));
        assert!(
            error
                .message
                .contains(&format!("after {} attempts", max_attempts())),
            "{scheme}: {error}"
        );
    }
    assert_eq!(requests(&server).await, 0, "no direct fallback");
}

#[tokio::test]
async fn bypass_hosts_go_direct_and_other_hosts_use_the_proxy() {
    let server = session_server().await;
    let port = server.address().port();
    let fixture = SocksFixture::start(FixtureOptions::default()).await;
    let mut config = proxy(fixture.url("socks5h"));
    config.bypass_hosts = Some("localhost, .bypass.test".to_string());
    let client = client_with(config, None);

    post_session(&client, &format!("http://localhost:{port}"))
        .await
        .unwrap();
    assert!(fixture.events().is_empty(), "{:?}", fixture.events());

    post_session(&client, &format!("http://warehouse.socks.test:{port}"))
        .await
        .unwrap();
    let events = fixture.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].target, domain("warehouse.socks.test"));
    assert_eq!(requests(&server).await, 2);
}

#[tokio::test]
async fn cloudfetch_external_link_downloads_through_the_tunnel() {
    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    use arrow_ipc::writer::StreamWriter;

    let expected =
        RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(vec![7])) as ArrayRef)])
            .unwrap();
    let mut ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &expected.schema()).unwrap();
        writer.write(&expected).unwrap();
        writer.finish().unwrap();
    }
    let storage = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/chunk.arrow"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(ipc))
        .mount(&storage)
        .await;
    let storage_port = storage.address().port();
    let link = format!("http://storage.socks.test:{storage_port}/chunk.arrow");
    let sea = session_server().await;
    let sea_port = sea.address().port();

    // The warehouse request and the CloudFetch download share one client.
    let fixture = SocksFixture::start(FixtureOptions::default()).await;
    let client = client_with(proxy(fixture.url("socks5h")), None);
    let status = post_session(&client, &format!("http://warehouse.socks.test:{sea_port}"))
        .await
        .unwrap();
    assert_eq!(status, 200);
    let batch = download_cloudfetch_chunk(client, link.clone())
        .await
        .unwrap()
        .expect("chunk yields a batch");
    assert_eq!(batch, expected);
    let targets: Vec<_> = fixture
        .events()
        .into_iter()
        .map(|e| (e.target, e.port))
        .collect();
    assert_eq!(
        targets,
        [
            (domain("warehouse.socks.test"), sea_port),
            (domain("storage.socks.test"), storage_port),
        ]
    );

    // A dead proxy fails the download without a direct storage request.
    let client = client_with(proxy(format!("socks5h://{}", closed_port())), None);
    assert!(download_cloudfetch_chunk(client, link).await.is_err());
    assert_eq!(storage.received_requests().await.unwrap().len(), 1);
}

struct TlsServer {
    addr: SocketAddr,
    ca_pem: String,
    requests: Arc<AtomicUsize>,
}

/// HTTPS server on 127.0.0.1 with a certificate for `names`, issued by a
/// fresh test CA (`ca_pem`).
async fn tls_server(names: &[&str]) -> TlsServer {
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "SOCKS test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    let server_cert = CertificateParams::new(names)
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
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let (acceptor, count) = (acceptor.clone(), count.clone());
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(socket).await else {
                    return;
                };
                let mut buffer = [0; 4096];
                if stream.read(&mut buffer).await.unwrap_or(0) > 0 {
                    count.fetch_add(1, Ordering::SeqCst);
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = stream.shutdown().await;
                }
            });
        }
    });
    TlsServer {
        addr,
        ca_pem: ca_cert.pem(),
        requests,
    }
}

#[tokio::test]
async fn tls_through_the_tunnel_verifies_the_target_hostname() {
    let server = tls_server(&["warehouse.socks.test", "localhost"]).await;
    let port = server.addr.port();
    // socks5 resolves `localhost` locally, yet TLS still checks the name.
    for (scheme, host) in [("socks5h", "warehouse.socks.test"), ("socks5", "localhost")] {
        let fixture = SocksFixture::start(FixtureOptions::default()).await;
        let client = client_with(proxy(fixture.url(scheme)), Some(&server.ca_pem));
        let status = post_session(&client, &format!("https://{host}:{port}"))
            .await
            .unwrap_or_else(|e| panic!("{scheme} {host}: {e}"));
        assert_eq!(status, 200);
        assert_eq!(fixture.events().len(), 1, "{scheme} {host}");
    }
    assert_eq!(server.requests.load(Ordering::SeqCst), 2);

    // A certificate for another host is rejected through the tunnel, once.
    let wrong = tls_server(&["wrong-host.invalid"]).await;
    let fixture = SocksFixture::start(FixtureOptions::default()).await;
    let client = client_with(proxy(fixture.url("socks5h")), Some(&wrong.ca_pem));
    let error = post_session(
        &client,
        &format!("https://warehouse.socks.test:{}", wrong.addr.port()),
    )
    .await
    .unwrap_err();
    assert_eq!(wrong.requests.load(Ordering::SeqCst), 0, "{error}");
    assert_eq!(fixture.events().len(), 1, "{error}");
    let message = error.message.to_ascii_lowercase();
    assert!(
        [
            "notvalidforname",
            "not valid for name",
            "hostname mismatch",
            "host name mismatch",
            "name does not match",
            "name mismatch",
        ]
        .iter()
        .any(|cause| message.contains(cause)),
        "expected a hostname-mismatch cause: {error}"
    );
}

const ENV_CHILD: &str = "client::http::socks_tests::env_proxy_child";
const PROXY_ENV_VARS: [&str; 9] = [
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
    "REQUEST_METHOD",
];

/// Requests `SOCKS_TEST_TARGETS` (space-separated `url=ok|err`) with proxy
/// env vars set. Run only by `env_proxies_*` in a child process, so those
/// vars never reach other tests in this binary.
#[tokio::test]
#[ignore = "child process of env_proxies_use_socks_with_no_proxy_and_explicit_precedence"]
async fn env_proxy_child() {
    let Ok(targets) = std::env::var("SOCKS_TEST_TARGETS") else {
        return;
    };
    let ca = std::env::var("SOCKS_TEST_CA").unwrap();
    let explicit = std::env::var("SOCKS_TEST_EXPLICIT_PROXY").ok();
    let config = explicit.map(proxy).unwrap_or_default();
    let client = client_with(config, Some(&ca));
    for target in targets.split(' ') {
        let (url, expected) = target.rsplit_once('=').unwrap();
        let result = post_session(&client, url).await;
        assert_eq!(result.is_ok(), expected == "ok", "{url}: {result:?}");
    }
}

struct EnvCase {
    name: &'static str,
    env: &'static [(&'static str, &'static str)],
    explicit: Option<&'static str>,
    credentials: bool,
    /// (`W` = warehouse.socks.test, `L` = localhost, expected success)
    targets: &'static [(&'static str, bool)],
    /// What the fixture must see, in order; `None` = a local IP.
    proxied: &'static [Option<&'static str>],
}

#[tokio::test]
async fn env_proxies_use_socks_with_no_proxy_and_explicit_precedence() {
    const W: &str = "warehouse.socks.test";
    let cases = [
        EnvCase {
            name: "HTTPS_PROXY socks5h",
            env: &[("HTTPS_PROXY", "socks5h://{F}")],
            explicit: None,
            credentials: false,
            targets: &[("W", true)],
            proxied: &[Some(W)],
        },
        EnvCase {
            name: "ALL_PROXY socks5h",
            env: &[("ALL_PROXY", "socks5h://{F}")],
            explicit: None,
            credentials: false,
            targets: &[("W", true)],
            proxied: &[Some(W)],
        },
        EnvCase {
            name: "HTTPS_PROXY socks4a",
            env: &[("HTTPS_PROXY", "socks4a://{F}")],
            explicit: None,
            credentials: false,
            targets: &[("W", true)],
            proxied: &[Some(W)],
        },
        EnvCase {
            name: "HTTPS_PROXY socks5 resolves locally",
            env: &[("HTTPS_PROXY", "socks5://{F}")],
            explicit: None,
            credentials: false,
            targets: &[("L", true)],
            proxied: &[None],
        },
        EnvCase {
            name: "HTTPS_PROXY userinfo authenticates",
            env: &[("HTTPS_PROXY", "socks5h://{U}@{F}")],
            explicit: None,
            credentials: true,
            targets: &[("W", true)],
            proxied: &[Some(W)],
        },
        EnvCase {
            name: "NO_PROXY host goes direct",
            env: &[("HTTPS_PROXY", "socks5h://{F}"), ("NO_PROXY", "localhost")],
            explicit: None,
            credentials: false,
            targets: &[("L", true), ("W", true)],
            proxied: &[Some(W)],
        },
        EnvCase {
            name: "dead env proxy fails closed",
            env: &[("HTTPS_PROXY", "socks5h://{D}")],
            explicit: None,
            credentials: false,
            targets: &[("L", false)],
            proxied: &[],
        },
        EnvCase {
            name: "explicit proxy beats env",
            env: &[
                ("HTTPS_PROXY", "socks5h://{D}"),
                ("ALL_PROXY", "socks5h://{D}"),
            ],
            explicit: Some("socks5h://{F}"),
            credentials: false,
            targets: &[("W", true)],
            proxied: &[Some(W)],
        },
    ];

    let server = tls_server(&[W, "localhost"]).await;
    let port = server.addr.port();
    let dead = closed_port().to_string();
    let mut expected_requests = 0;
    for case in cases {
        let fixture = if case.credentials {
            SocksFixture::with_credentials().await
        } else {
            SocksFixture::start(FixtureOptions::default()).await
        };
        let fill = |value: &str| {
            value
                .replace("{F}", &fixture.addr.to_string())
                .replace("{D}", &dead)
                .replace("{U}", ENCODED_USERINFO)
        };
        let targets: Vec<String> = case
            .targets
            .iter()
            .map(|(host, ok)| {
                let host = if *host == "W" { W } else { "localhost" };
                format!("https://{host}:{port}={}", if *ok { "ok" } else { "err" })
            })
            .collect();
        expected_requests += case.targets.iter().filter(|(_, ok)| *ok).count();

        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args([ENV_CHILD, "--exact", "--ignored", "--test-threads=1"]);
        for var in PROXY_ENV_VARS {
            command.env_remove(var);
        }
        command
            .env("SOCKS_TEST_TARGETS", targets.join(" "))
            .env("SOCKS_TEST_CA", &server.ca_pem)
            .env_remove("SOCKS_TEST_EXPLICIT_PROXY");
        for (name, value) in case.env {
            command.env(name, fill(value));
        }
        if let Some(explicit) = case.explicit {
            command.env("SOCKS_TEST_EXPLICIT_PROXY", fill(explicit));
        }
        let output = tokio::task::spawn_blocking(move || command.output().unwrap())
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{}: child failed\n{stdout}\n{stderr}",
            case.name
        );

        let events = fixture.events();
        assert_eq!(
            events.len(),
            case.proxied.len(),
            "{}: {events:?}",
            case.name
        );
        for (event, expected) in events.iter().zip(case.proxied) {
            assert_eq!(event.port, port, "{}", case.name);
            match expected {
                Some(name) => assert_eq!(event.target, domain(name), "{}", case.name),
                None => assert!(
                    matches!(event.target, Some(Target::Ip(ip)) if ip.is_loopback()),
                    "{}: {events:?}",
                    case.name
                ),
            }
            if case.credentials {
                assert_eq!(
                    event.auth,
                    Auth::Accepted(PROXY_USER.into()),
                    "{}",
                    case.name
                );
            }
        }
        assert_eq!(
            server.requests.load(Ordering::SeqCst),
            expected_requests,
            "{}",
            case.name
        );
    }
}
