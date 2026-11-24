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

//! Negotiate proxy auth against a stub `CONNECT` proxy that, like a Kerberos
//! acceptor with a replay cache, rejects any token it has already seen
//! (`407 Negotiate, Basic`). The stub terminates the tunnel with its own TLS
//! origin. No KDC needed; `tests/proxy_negotiate_kdc.rs` covers real tokens.

use super::*;
use crate::auth::PersonalAccessToken;
use crate::config::{NegotiateTokenCallback, ProxyAuth};
use crate::kernel_error::ErrorCode;
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Default)]
struct Seen {
    /// (`Proxy-Authorization` of each CONNECT, status the proxy answered).
    connects: Vec<(Option<String>, u16)>,
    tokens: HashSet<String>,
    /// Header names of requests that came through a tunnel.
    origin_headers: Vec<String>,
    /// `<method> <path>` and header names of each tunnelled request.
    requests: Vec<(String, Vec<String>)>,
}

struct StubProxy {
    url: String,
    seen: Arc<Mutex<Seen>>,
}

async fn read_head<S: AsyncRead + Unpin>(stream: &mut S) -> Option<String> {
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

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (n, v) = line.split_once(':')?;
        n.eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

async fn serve_origin<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    seen: Arc<Mutex<Seen>>,
    delay: Duration,
) {
    while let Some(head) = read_head(&mut stream).await {
        let names = head
            .lines()
            .skip(1)
            .filter_map(|l| l.split_once(':').map(|(n, _)| n.to_ascii_lowercase()))
            .collect::<Vec<_>>();
        let mut line = head.lines().next().unwrap_or_default().split(' ');
        let (method, path) = (
            line.next().unwrap_or_default(),
            line.next().unwrap_or_default(),
        );
        let length = header(&head, "content-length").map_or(0, |v| v.parse().unwrap());
        let mut body = vec![0_u8; length];
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        {
            let mut seen = seen.lock().unwrap();
            seen.origin_headers.extend(names.clone());
            seen.requests.push((format!("{method} {path}"), names));
        }
        tokio::time::sleep(delay).await;
        if path == "/slowbody" {
            // Headers now, the body one more `delay` later.
            let head = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n";
            if stream.write_all(head).await.is_err() || stream.flush().await.is_err() {
                return;
            }
            tokio::time::sleep(delay).await;
            if stream.write_all(b"ok").await.is_err() {
                return;
            }
            continue;
        }
        let reply = match path {
            "/rbody" => "HTTP/1.1 307 Redirect\r\nLocation: https://other.test/slowbody\r\n\
                         Content-Length: 0\r\n\r\n"
                .to_string(),
            "/loop" => {
                "HTTP/1.1 302 Found\r\nLocation: /loop\r\nContent-Length: 0\r\n\r\n".to_string()
            }
            // `/r<status>` redirects to another origin, so another tunnel.
            redirect if redirect.starts_with("/r") => format!(
                "HTTP/1.1 {} Redirect\r\nLocation: https://other.test/final\r\n\
                 Content-Length: 0\r\n\r\n",
                &redirect[2..]
            ),
            "/oidc/v1/token" => {
                let token = r#"{"access_token":"at","token_type":"Bearer","expires_in":3600}"#;
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\n\r\n{token}",
                    token.len()
                )
            }
            _ => "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string(),
        };
        if stream.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
    }
}

fn tls_acceptor() -> tokio_rustls::TlsAcceptor {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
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
    /// `reject_all`: answer every CONNECT with 407. `delay`: origin latency.
    async fn start(reject_all: bool, delay: Duration) -> Self {
        let acceptor = tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let state = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (acceptor, seen) = (acceptor.clone(), state.clone());
                tokio::spawn(async move {
                    let Some(head) = read_head(&mut socket).await else {
                        return;
                    };
                    let auth = header(&head, "proxy-authorization").map(str::to_string);
                    let fresh = {
                        let mut seen = seen.lock().unwrap();
                        let token = auth.as_deref().and_then(|a| a.strip_prefix("Negotiate "));
                        let fresh =
                            !reject_all && token.is_some_and(|t| seen.tokens.insert(t.to_string()));
                        seen.connects.push((auth, if fresh { 200 } else { 407 }));
                        fresh
                    };
                    if !fresh {
                        let reply = "HTTP/1.1 407 Proxy Authentication Required\r\n\
                                     Proxy-Authenticate: Negotiate\r\n\
                                     Proxy-Authenticate: Basic realm=\"stub\"\r\n\
                                     Content-Length: 0\r\n\r\n";
                        let _ = socket.write_all(reply.as_bytes()).await;
                        return;
                    }
                    let established = b"HTTP/1.1 200 Connection established\r\n\r\n";
                    if socket.write_all(established).await.is_ok() {
                        if let Ok(tls) = acceptor.accept(socket).await {
                            serve_origin(tls, seen, delay).await;
                        }
                    }
                });
            }
        });
        Self { url, seen }
    }
}

/// A directly reachable origin that counts connections: any direct
/// (non-proxied) attempt would land here.
async fn direct_origin() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/probe", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    tokio::spawn(async move {
        while listener.accept().await.is_ok() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    (url, hits)
}

/// Client whose token callback yields `tok-1`, `tok-2`, ... (or fails).
fn client(proxy: &StubProxy, calls: &Arc<AtomicUsize>, fail: bool) -> Result<DatabricksHttpClient> {
    slow_token_client(proxy, calls, fail, Duration::ZERO)
}

/// As [`client`], but every token after the first takes `slow` to create.
fn slow_token_client(
    proxy: &StubProxy,
    calls: &Arc<AtomicUsize>,
    fail: bool,
    slow: Duration,
) -> Result<DatabricksHttpClient> {
    let calls = calls.clone();
    let callback = NegotiateTokenCallback::new(move || {
        let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
        if fail {
            return Err("no Kerberos credentials".to_string());
        }
        if n > 1 {
            std::thread::sleep(slow);
        }
        Ok(format!("tok-{n}").into_bytes())
    });
    let mut config = HttpClientConfig::default();
    config.proxy.url = Some(proxy.url.clone());
    config.proxy.auth = ProxyAuth::NegotiateCallback(callback);
    config.tls.allow_self_signed = Some(true);
    config.tls.allow_hostname_mismatch = Some(true);
    let client = DatabricksHttpClient::with_default_retry(config)?;
    client.set_auth_provider(Arc::new(PersonalAccessToken::new("pat".to_string())));
    Ok(client)
}

async fn get(client: &DatabricksHttpClient, url: &str) -> Result<u16> {
    let request = client.inner().get(url).build().unwrap();
    let response = client
        .execute(request, RequestType::GetStatementStatus)
        .await?;
    Ok(response.status().as_u16())
}

fn assert_negotiate_only(seen: &Seen) {
    for (auth, _) in &seen.connects {
        let auth = auth.as_deref().unwrap_or_default();
        assert!(
            auth.starts_with("Negotiate "),
            "non-Negotiate CONNECT: {auth:?}"
        );
    }
    assert!(
        !seen
            .origin_headers
            .iter()
            .any(|h| h == "proxy-authorization"),
        "Proxy-Authorization reached the origin"
    );
}

#[tokio::test]
async fn negotiate_token_is_preemptive_and_only_on_connect() {
    let proxy = StubProxy::start(false, Duration::ZERO).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let client = client(&proxy, &calls, false).unwrap();
    for _ in 0..3 {
        assert_eq!(get(&client, &origin).await.unwrap(), 200);
    }
    let seen = proxy.seen.lock().unwrap();
    // One token at client build, one tunnel reused by the pool.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen.connects,
        vec![(Some("Negotiate dG9rLTE=".to_string()), 200)]
    );
    assert!(seen.origin_headers.iter().any(|h| h == "authorization"));
    assert_negotiate_only(&seen);
    assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn negotiate_survives_a_replay_cache_across_tunnels() {
    let proxy = StubProxy::start(false, Duration::from_millis(200)).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));

    // Sequential sessions: each client build mints its own token.
    for _ in 0..6 {
        let client = client(&proxy, &calls, false).unwrap();
        assert_eq!(get(&client, &origin).await.unwrap(), 200);
    }
    // Concurrent tunnels within one client: every new tunnel after the first
    // replays the client's token, gets 407 and retries once with a new one.
    let client = client(&proxy, &calls, false).unwrap();
    let results = futures::future::join_all((0..6).map(|_| get(&client, &origin))).await;
    for result in results {
        assert_eq!(result.unwrap(), 200);
    }
    // A second wave goes through the promoted rebuilt client the same way.
    let results = futures::future::join_all((0..6).map(|_| get(&client, &origin))).await;
    assert!(results.into_iter().all(|r| r.unwrap() == 200));

    let seen = proxy.seen.lock().unwrap();
    assert_negotiate_only(&seen);
    let rejected = seen.connects.iter().filter(|(_, s)| *s == 407).count();
    let accepted = seen.connects.len() - rejected;
    // At least 4 concurrent tunnels beyond the 6 sequential sessions, and
    // every token was used for exactly one accepted tunnel: 7 preemptive
    // ones plus one regenerated token per 407 (so at most one 407 each).
    assert!(accepted >= 6 + 4, "accepted {accepted}");
    assert_eq!(
        accepted,
        7 + rejected,
        "accepted {accepted}, rejected {rejected}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), accepted);
    assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
    // Each of the 7 clients loaded its TLS setup once; its rebuilds reused it.
    assert_eq!(tls_loads(&proxy.url), 7, "{rejected} rebuilds");
}

/// How many clients behind `proxy_url` loaded a [`ReusableTls`].
fn tls_loads(proxy_url: &str) -> usize {
    let loads = TLS_LOADS.lock().unwrap();
    loads
        .iter()
        .filter(|u| u.as_deref() == Some(proxy_url))
        .count()
}

#[tokio::test]
async fn negotiate_second_407_fails_closed_without_downgrade() {
    let proxy = StubProxy::start(true, Duration::ZERO).await;
    let (origin, direct_hits) = direct_origin().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let client = client(&proxy, &calls, false).unwrap();
    let err = get(&client, &origin).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated, "{}", err.message);
    assert!(!err.retryable);
    assert!(err.message.contains("407"), "{}", err.message);
    assert!(
        !err.message.contains("dG9r"),
        "token bytes in error: {}",
        err.message
    );
    let seen = proxy.seen.lock().unwrap();
    // Preemptive token, one regenerated token, then stop: no Basic, no
    // direct connection, no generic retries.
    assert_eq!(seen.connects.len(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_negotiate_only(&seen);
    assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn negotiate_token_failure_fails_before_any_io() {
    let proxy = StubProxy::start(false, Duration::ZERO).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let err = client(&proxy, &calls, true).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated);
    assert!(
        err.message.contains("no Kerberos credentials"),
        "{}",
        err.message
    );
    assert!(proxy.seen.lock().unwrap().connects.is_empty());
}

/// A slow first token (session open) or redirect-probe token is created off
/// the async workers: on a single-threaded runtime an unrelated timer still
/// fires while the callback blocks, and the failure still fails closed.
#[tokio::test(flavor = "current_thread")]
async fn negotiate_slow_token_does_not_block_async_workers() {
    // (case, the token call that is slow and then fails)
    let cases = [("session open", 1), ("redirect probe", 2)];
    for (case, slow_call) in cases {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let ticked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ticked_during_token = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let callback = {
            let (calls, ticked) = (calls.clone(), ticked.clone());
            let during = ticked_during_token.clone();
            NegotiateTokenCallback::new(move || {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if n != slow_call {
                    return Ok(format!("tok-{n}").into_bytes());
                }
                std::thread::sleep(Duration::from_millis(500));
                during.store(ticked.load(Ordering::SeqCst), Ordering::SeqCst);
                Err("no Kerberos credentials".to_string())
            })
        };
        let proxy_config = crate::config::ProxyConfig {
            url: Some(proxy.url.clone()),
            auth: ProxyAuth::NegotiateCallback(callback),
            ..Default::default()
        };
        // The probe case builds its client (fast first token) up front.
        let probe_client = (case == "redirect probe").then(|| {
            let mut config = HttpClientConfig::default();
            config.proxy.url = proxy_config.url.clone();
            config.proxy.auth = proxy_config.auth.clone();
            DatabricksHttpClient::with_default_retry(config).unwrap()
        });

        let ticker = {
            let ticked = ticked.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                ticked.store(true, Ordering::SeqCst);
            })
        };
        let err = match probe_client {
            None => crate::session::Session::builder()
                .connection(crate::config::ConnectionConfig::new(
                    "https://workspace.invalid",
                    "test_wh",
                ))
                .auth(crate::config::AuthConfig::Pat {
                    token: "dapi-test".to_string(),
                    identity_federation_client_id: None,
                })
                .proxy(proxy_config)
                .open()
                .await
                .map(|_| ())
                .unwrap_err(),
            Some(client) => client
                .first_redirect_location("https://workspace.invalid/aad/auth")
                .await
                .unwrap_err(),
        };
        ticker.await.unwrap();

        assert!(
            ticked_during_token.load(Ordering::SeqCst),
            "{case}: the timer could not fire while the token was created"
        );
        assert_eq!(calls.load(Ordering::SeqCst), slow_call, "{case}");
        assert_eq!(
            err.code,
            ErrorCode::Unauthenticated,
            "{case}: {}",
            err.message
        );
        assert!(
            err.message.contains("no Kerberos credentials"),
            "{case}: {}",
            err.message
        );
        assert!(proxy.seen.lock().unwrap().connects.is_empty(), "{case}");
    }
}

/// The CONNECTs of a request whose second tunnel replayed the first token.
/// (`tok-1` accepted, `tok-1` replayed, `tok-2` accepted.)
fn one_replay_407() -> Vec<(Option<String>, u16)> {
    let tok = |n: &str| Some(format!("Negotiate {n}"));
    vec![
        (tok("dG9rLTE="), 200),
        (tok("dG9rLTE="), 407),
        (tok("dG9rLTI="), 200),
    ]
}

#[tokio::test]
async fn negotiate_redirect_retries_only_the_failed_hop() {
    // A cross-origin redirect opens a second tunnel, which replays the
    // spent token: only that hop is retried, the origin request is not.
    let cases = [
        ("POST", "/r307", "POST /final"),
        ("POST", "/r308", "POST /final"),
        ("POST", "/r302", "GET /final"),
        ("GET", "/r303", "GET /final"),
    ];
    for (verb, path, final_hop) in cases {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let (_, direct_hits) = direct_origin().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let client = client(&proxy, &calls, false).unwrap();
        let request = client
            .inner()
            .request(verb.parse().unwrap(), format!("https://origin.test{path}"))
            .body("{}")
            .build()
            .unwrap();
        let response = client
            .execute(request, RequestType::ExecuteStatement)
            .await
            .unwrap_or_else(|e| panic!("{path}: {e}"));
        assert_eq!(response.status().as_u16(), 200, "{path}");

        let seen = proxy.seen.lock().unwrap();
        let hops = seen
            .requests
            .iter()
            .map(|(r, _)| r.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            hops,
            [format!("{verb} {path}").as_str(), final_hop],
            "{path}"
        );
        // Cross-origin hop: reqwest's rule drops the bearer token.
        assert!(seen.requests[0].1.iter().any(|h| h == "authorization"));
        assert!(!seen.requests[1].1.iter().any(|h| h == "authorization"));
        assert_eq!(seen.connects, one_replay_407(), "{path}");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "{path}");
        assert_negotiate_only(&seen);
        assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn negotiate_redirects_stop_after_ten_hops() {
    let proxy = StubProxy::start(false, Duration::ZERO).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let client = client(&proxy, &calls, false).unwrap();
    let err = get(&client, "https://origin.test/loop").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NetworkError, "{}", err.message);
    assert!(
        err.message.contains("too many redirects"),
        "{}",
        err.message
    );
    let seen = proxy.seen.lock().unwrap();
    // The original request plus 10 redirects, as reqwest's default policy.
    assert_eq!(seen.requests.len(), 11);
    assert_eq!(seen.connects.len(), 1, "same origin: one tunnel");
}

#[tokio::test]
async fn negotiate_deadline_spans_redirects_token_and_body() {
    // One request timeout covers every hop, the fresh-token rebuild after
    // the cross-origin hop's 407, and the final body (as reqwest does for
    // the redirects it follows itself). Each case would succeed if every
    // hop restarted the timeout.
    let ms = Duration::from_millis;
    let cases = [
        // (name, path, origin delay, token delay, timeout, origin hops)
        ("delayed redirect", "/r307", ms(500), ms(0), ms(800), 2),
        ("delayed body", "/rbody", ms(400), ms(0), ms(1000), 2),
        ("slow fresh token", "/r307", ms(0), ms(1500), ms(500), 1),
    ];
    for (name, path, delay, slow, timeout, hops) in cases {
        let proxy = StubProxy::start(false, delay).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let client = slow_token_client(&proxy, &calls, false, slow).unwrap();
        let request = client
            .inner()
            .post(format!("https://origin.test{path}"))
            .body("{}")
            .timeout(timeout)
            .build()
            .unwrap();
        let started = tokio::time::Instant::now();
        let outcome = match client.send_once(request).await {
            Ok(Ok(response)) => response.bytes().await.map(|_| ()).map_err(|e| {
                assert!(e.is_timeout(), "{name}: {e}");
                "body timed out".to_string()
            }),
            Ok(Err(e)) => {
                assert!(e.is_timeout(), "{name}: {e}");
                Err("hop timed out".to_string())
            }
            Err(e) => {
                assert_eq!(e.code, ErrorCode::Timeout, "{name}: {}", e.message);
                assert!(e.message.contains("fresh token"), "{name}: {}", e.message);
                Err("token timed out".to_string())
            }
        };
        let elapsed = started.elapsed();
        assert!(outcome.is_err(), "{name}: completed in {elapsed:?}");
        assert!(elapsed < timeout + ms(300), "{name}: took {elapsed:?}");
        let seen = proxy.seen.lock().unwrap();
        assert_eq!(seen.requests.len(), hops, "{name}: {:?}", seen.requests);
        assert_eq!(seen.connects[..2], one_replay_407()[..2], "{name}");
        assert_negotiate_only(&seen);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn negotiate_u2m_token_requests_regenerate_on_a_new_tunnel() {
    use crate::auth::oauth::u2m::send_token_request;
    use oauth2::basic::BasicClient;
    use oauth2::{AuthUrl, AuthorizationCode, ClientId, RefreshToken, TokenResponse, TokenUrl};

    // The token endpoint is another origin, so each grant opens a new tunnel
    // after the client's token was spent on the first one.
    let cases = ["refresh", "code"];
    for grant in cases {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let client = client(&proxy, &calls, false).unwrap();
        assert_eq!(
            get(&client, "https://origin.test/probe").await.unwrap(),
            200
        );

        let oauth = BasicClient::new(ClientId::new("databricks-sql-connector".to_string()))
            .set_auth_uri(AuthUrl::new("https://idp.test/oidc/v1/authorize".to_string()).unwrap())
            .set_token_uri(TokenUrl::new("https://idp.test/oidc/v1/token".to_string()).unwrap());
        let send = |request| send_token_request(&client, request);
        let token = match grant {
            "refresh" => oauth
                .exchange_refresh_token(&RefreshToken::new("rt".to_string()))
                .request_async(&send)
                .await
                .map(|t| t.access_token().secret().clone()),
            _ => oauth
                .exchange_code(AuthorizationCode::new("code".to_string()))
                .request_async(&send)
                .await
                .map(|t| t.access_token().secret().clone()),
        };
        assert_eq!(token.unwrap_or_else(|e| panic!("{grant}: {e:?}")), "at");

        let seen = proxy.seen.lock().unwrap();
        assert_eq!(seen.connects, one_replay_407(), "{grant}");
        let hops = seen
            .requests
            .iter()
            .map(|(r, _)| r.as_str())
            .collect::<Vec<_>>();
        assert_eq!(hops, ["GET /probe", "POST /oidc/v1/token"], "{grant}");
        assert_negotiate_only(&seen);
    }
}

/// Records each ClientHello (SNI, ALPN, cipher suites, signature schemes).
#[derive(Debug)]
struct HelloRecorder {
    key: Arc<rustls::sign::CertifiedKey>,
    seen: Arc<Mutex<TlsSeen>>,
}

impl rustls::server::ResolvesServerCert for HelloRecorder {
    fn resolve(
        &self,
        hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        let alpn = hello
            .alpn()
            .map(|a| a.map(<[u8]>::to_vec).collect::<Vec<_>>());
        self.seen.lock().unwrap().hellos.push(format!(
            "sni {:?} alpn {alpn:?} suites {:?} schemes {:?}",
            hello.server_name(),
            hello.cipher_suites(),
            hello.signature_schemes()
        ));
        Some(self.key.clone())
    }
}

/// What a TLS origin behind a CONNECT proxy saw.
#[derive(Default, Debug, PartialEq)]
struct TlsSeen {
    hellos: Vec<String>,
    /// Protocol version and whether a client certificate was presented.
    sessions: Vec<String>,
    connects: Vec<(Option<String>, u16)>,
}

/// A CONNECT proxy that accepts unauthenticated CONNECTs (`Default`) and
/// fresh Negotiate tokens, except `tok-1` when `spend_first` (so the client
/// rebuilds), in front of a TLS origin with `cert` that asks for an optional
/// client certificate from `ca`.
async fn tls_probe_proxy(
    cert: &rcgen::Certificate,
    key: &rcgen::KeyPair,
    ca: &rcgen::Certificate,
    spend_first: bool,
) -> (String, Arc<Mutex<TlsSeen>>) {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let signer = provider
        .key_provider
        .load_private_key(rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into())
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .allow_unauthenticated()
    .build()
    .unwrap();
    let seen = Arc::new(Mutex::new(TlsSeen::default()));
    let server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(Arc::new(HelloRecorder {
            key: Arc::new(rustls::sign::CertifiedKey::new(
                vec![cert.der().clone()],
                signer,
            )),
            seen: seen.clone(),
        }));
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let state = seen.clone();
    let spent = spend_first.then(|| "dG9rLTE=".to_string());
    let tokens = Arc::new(Mutex::new(spent.into_iter().collect::<HashSet<_>>()));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (acceptor, seen, tokens) = (acceptor.clone(), state.clone(), tokens.clone());
            tokio::spawn(async move {
                let Some(head) = read_head(&mut socket).await else {
                    return;
                };
                let auth = header(&head, "proxy-authorization").map(str::to_string);
                let open = match auth.as_deref().and_then(|a| a.strip_prefix("Negotiate ")) {
                    Some(token) => tokens.lock().unwrap().insert(token.to_string()),
                    None => auth.is_none(),
                };
                seen.lock()
                    .unwrap()
                    .connects
                    .push((auth, if open { 200 } else { 407 }));
                if !open {
                    let reply = "HTTP/1.1 407 Proxy Authentication Required\r\n\
                                 Proxy-Authenticate: Negotiate\r\nContent-Length: 0\r\n\r\n";
                    let _ = socket.write_all(reply.as_bytes()).await;
                    return;
                }
                let _ = socket
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await;
                let Ok(tls) = acceptor.accept(socket).await else {
                    return;
                };
                let session = tls.get_ref().1;
                seen.lock().unwrap().sessions.push(format!(
                    "{:?} client cert {}",
                    session.protocol_version(),
                    session.peer_certificates().is_some()
                ));
                serve_origin(tls, Arc::new(Mutex::new(Seen::default())), Duration::ZERO).await;
            });
        }
    });
    (url, seen)
}

#[tokio::test]
async fn negotiate_rebuild_keeps_the_tls_behavior() {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};

    // Per TLS setting, a Default-auth client (reqwest's own TLS setup), a
    // Negotiate client and a Negotiate client rebuilt after a 407 (both on
    // the reused setup) get the same outcome, offer the same ClientHello,
    // negotiate the same version and present the same client certificate.
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    (ca_params.distinguished_name).push(rcgen::DnType::CommonName, "Negotiate test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let leaf = |name: &str, expired: bool| {
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        (params.distinguished_name).push(rcgen::DnType::CommonName, name);
        if expired {
            params.not_before = rcgen::date_time_ymd(2000, 1, 1);
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let key = KeyPair::generate().unwrap();
        (params.signed_by(&key, &issuer).unwrap(), key)
    };
    let self_signed = || {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
        (params.self_signed(&key).unwrap(), key)
    };
    let (client_cert, client_key) = leaf("client", false);
    let trust = TlsConfig {
        trusted_certificate_pem: Some(ca.pem().into_bytes()),
        ..TlsConfig::default()
    };
    let cases = [
        // (name, server certificate, client TLS config, succeeds)
        ("custom CA", leaf("127.0.0.1", false), trust.clone(), true),
        (
            "unknown CA",
            leaf("127.0.0.1", false),
            TlsConfig::default(),
            false,
        ),
        (
            "hostname mismatch",
            leaf("wrong.invalid", false),
            trust.clone(),
            false,
        ),
        (
            "hostname mismatch allowed",
            leaf("wrong.invalid", false),
            TlsConfig {
                allow_hostname_mismatch: Some(true),
                ..trust.clone()
            },
            true,
        ),
        ("expired", leaf("127.0.0.1", true), trust.clone(), false),
        ("self-signed", self_signed(), trust.clone(), false),
        (
            "self-signed allowed",
            self_signed(),
            TlsConfig {
                allow_self_signed: Some(true),
                ..TlsConfig::default()
            },
            true,
        ),
        (
            "mTLS identity",
            leaf("127.0.0.1", false),
            TlsConfig {
                client_cert_pem: Some(client_cert.pem().into_bytes()),
                client_key_pem: Some(client_key.serialize_pem().into_bytes()),
                ..trust.clone()
            },
            true,
        ),
    ];
    for (name, (cert, key), tls, succeeds) in cases {
        let mut runs = Vec::new();
        for via in ["default", "negotiate", "rebuilt"] {
            let (url, seen) = tls_probe_proxy(&cert, &key, &ca, via == "rebuilt").await;
            let mut config = HttpClientConfig::default();
            config.proxy.url = Some(url.clone());
            config.tls = tls.clone();
            if via != "default" {
                let calls = AtomicUsize::new(0);
                config.proxy.auth =
                    ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new(move || {
                        Ok(format!("tok-{}", calls.fetch_add(1, Ordering::SeqCst) + 1).into())
                    }));
            }
            let client = DatabricksHttpClient::with_default_retry(config).unwrap();
            let request = client
                .inner()
                .get("https://127.0.0.1/probe")
                .build()
                .unwrap();
            let outcome = match client.send_once(request).await.unwrap() {
                Ok(response) => Ok(response.status().as_u16()),
                // Digits masked: rustls's expiry error names the current second.
                Err(e) => Err(crate::client::error_chain(&e)
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(": ")
                    .replace(|c: char| c.is_ascii_digit(), "#")),
            };
            assert_eq!(outcome.is_ok(), succeeds, "{name} via {via}: {outcome:?}");
            let mut seen = std::mem::take(&mut *seen.lock().unwrap());
            let connects = std::mem::take(&mut seen.connects);
            let expected = match via {
                "default" => vec![(None, 200)],
                "negotiate" => vec![(Some("Negotiate dG9rLTE=".to_string()), 200)],
                _ => one_replay_407()[1..].to_vec(),
            };
            assert_eq!(connects, expected, "{name} via {via}");
            let loads = if via == "default" { 0 } else { 1 };
            assert_eq!(tls_loads(&url), loads, "{name} via {via}");
            assert!(!seen.hellos.is_empty(), "{name} via {via}");
            runs.push((via, outcome, seen));
        }
        let (_, outcome, seen) = &runs[0];
        for (via, other_outcome, other_seen) in &runs[1..] {
            assert_eq!(other_outcome, outcome, "{name}: {via} vs default");
            assert_eq!(other_seen, seen, "{name}: {via} vs default");
        }
        if name == "mTLS identity" {
            assert!(seen.sessions[0].ends_with("client cert true"), "{seen:?}");
        }
    }
}

/// The native-tls setup is reused only when OpenSSL reads the same custom
/// CA certificates as reqwest (which skips non-`CERTIFICATE` PEM labels).
#[cfg(feature = "tls-native")]
#[test]
fn reusable_tls_keeps_reqwest_setup_when_parsers_disagree() {
    let key = rcgen::KeyPair::generate().unwrap();
    let ca = rcgen::CertificateParams::new(vec!["ca.test".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap()
        .pem();
    let relabelled = ca.replace("CERTIFICATE-----", "X509 CERTIFICATE-----");
    let cases = [
        ("one certificate", ca.clone(), true),
        ("two certificates", format!("{ca}{ca}"), true),
        ("X509 CERTIFICATE label", format!("{ca}{relabelled}"), false),
    ];
    for (name, pem, reused) in cases {
        let config = TlsConfig {
            trusted_certificate_pem: Some(pem.into_bytes()),
            ..TlsConfig::default()
        };
        let tls = ReusableTls::load(&config, None).unwrap();
        assert_eq!(tls.is_some(), reused, "{name}");
    }
}

/// Real tokens: MIT KDC + squid `negotiate_kerberos_auth` (replay cache on)
/// from `ci/proxy/negotiate/start.sh`, in front of a local TLS origin.
#[cfg(feature = "proxy-negotiate")]
mod kdc {
    use super::*;
    use std::time::Instant;

    fn env(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| panic!("{name} not set: source the fixture env"))
    }

    fn log_len(path: &str) -> usize {
        std::fs::metadata(path).map_or(0, |m| m.len() as usize)
    }

    /// Lines squid appended to its access log after `from` bytes.
    fn log_since(path: &str, from: usize) -> Vec<String> {
        let log = std::fs::read_to_string(path).unwrap_or_default();
        log[from.min(log.len())..]
            .lines()
            .map(str::to_string)
            .collect()
    }

    async fn settled_log(path: &str, from: usize) -> Vec<String> {
        // squid writes the access log asynchronously.
        tokio::time::sleep(Duration::from_millis(500)).await;
        log_since(path, from)
    }

    fn kerberos(proxy_url: &str, host: Option<&str>, service: Option<&str>) -> HttpClientConfig {
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some(proxy_url.to_string());
        config.proxy.auth = ProxyAuth::Negotiate {
            service: service.map(str::to_string),
            host: host.map(str::to_string),
            realm: None,
        };
        config.tls.allow_self_signed = Some(true);
        config.tls.allow_hostname_mismatch = Some(true);
        config
    }

    fn build(config: HttpClientConfig) -> Result<DatabricksHttpClient> {
        let client = DatabricksHttpClient::with_default_retry(config)?;
        client.set_auth_provider(Arc::new(PersonalAccessToken::new("pat".to_string())));
        Ok(client)
    }

    /// Captures every log line at TRACE (kernel `tracing` plus reqwest /
    /// hyper `log` records) to prove no token bytes are logged.
    fn capture_logs() -> Arc<Mutex<Vec<u8>>> {
        #[derive(Clone)]
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Sink(buffer.clone());
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || sink.clone())
            .try_init()
            .expect("first subscriber in this test process");
        buffer
    }

    fn has_token_bytes(text: &str) -> bool {
        text.match_indices("Negotiate ").any(|(i, m)| {
            let rest = &text[i + m.len()..];
            rest.chars()
                .take_while(|c| c.is_ascii_alphanumeric() || "+/=".contains(*c))
                .count()
                >= 16
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the ci/proxy/negotiate fixture: source DIR/env"]
    async fn negotiate_through_kerberos_squid() {
        let logs = capture_logs();
        let dir = env("NEGOTIATE_FIXTURE_DIR");
        let proxy = env("NEGOTIATE_PROXY_URL");
        let access_log = env("NEGOTIATE_PROXY_ACCESS_LOG");
        let realm = env("NEGOTIATE_REALM");
        // The proxy listens on 127.0.0.1; its service principal is
        // HTTP/localhost, so an IP proxy URL needs the host override.
        let proxy_ip = proxy.replace("localhost", "127.0.0.1");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("https://{}/probe", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let (acceptor, state) = (tls_acceptor(), seen.clone());
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (acceptor, seen) = (acceptor.clone(), state.clone());
                tokio::spawn(async move {
                    if let Ok(tls) = acceptor.accept(socket).await {
                        serve_origin(tls, seen, Duration::from_millis(150)).await;
                    }
                });
            }
        });

        let ccache = |name: &str| format!("FILE:{dir}/ccache/{name}");
        let set_ccache = |name: &str| std::env::set_var("KRB5CCNAME", ccache(name));
        let principal = format!("user=alice@{realm}");

        // AC-1 / AC-8: default target HTTP/<proxy host>, and an override.
        let ok_cases = [
            ("default target", kerberos(&proxy, None, None)),
            (
                "host override",
                kerberos(&proxy_ip, Some("localhost"), Some("HTTP")),
            ),
        ];
        for (name, config) in ok_cases {
            set_ccache("valid");
            let from = log_len(&access_log);
            let client = build(config).unwrap();
            assert_eq!(get(&client, &origin).await.unwrap(), 200, "{name}");
            // squid logs a CONNECT when its tunnel closes.
            drop(client);
            let lines = settled_log(&access_log, from).await;
            assert!(!lines.is_empty(), "{name}: no CONNECT logged");
            for line in &lines {
                assert!(
                    line.contains("TCP_TUNNEL/200 CONNECT 127.0.0.1"),
                    "{name}: {line}"
                );
                assert!(line.contains(&principal), "{name}: {line}");
            }
        }

        // AC-2 / AC-3 / P-3: no ticket, expired ticket and unknown target
        // names fail closed in under a second with zero CONNECTs.
        let fail_cases = [
            (
                "no ticket",
                "missing",
                kerberos(&proxy, None, None),
                "credentials",
            ),
            (
                "expired ticket",
                "expired",
                kerberos(&proxy, None, None),
                "expired",
            ),
            (
                "unknown host",
                "valid",
                kerberos(&proxy_ip, None, None),
                "not found",
            ),
            (
                "unknown service",
                "valid",
                kerberos(&proxy, None, Some("nosuch")),
                "not found",
            ),
        ];
        for (name, cache, config, needle) in fail_cases {
            set_ccache(cache);
            let from = log_len(&access_log);
            let started = Instant::now();
            let err = build(config).unwrap_err();
            let elapsed = started.elapsed();
            eprintln!("{name}: {elapsed:?}: {}", err.message);
            assert_eq!(
                err.code,
                ErrorCode::Unauthenticated,
                "{name}: {}",
                err.message
            );
            assert!(
                err.message.to_lowercase().contains(needle),
                "{name}: {}",
                err.message
            );
            assert!(elapsed < Duration::from_secs(1), "{name}: took {elapsed:?}");
            assert!(
                settled_log(&access_log, from).await.is_empty(),
                "{name}: CONNECT sent"
            );
        }

        // AC-5: 6 sequential sessions, then concurrent tunnels in one client,
        // all through squid's replay cache; at most one 407 per tunnel.
        set_ccache("valid");
        let from = log_len(&access_log);
        for _ in 0..6 {
            let client = build(kerberos(&proxy, None, None)).unwrap();
            assert_eq!(get(&client, &origin).await.unwrap(), 200);
        }
        let client = build(kerberos(&proxy, None, None)).unwrap();
        for _ in 0..2 {
            let results = futures::future::join_all((0..6).map(|_| get(&client, &origin))).await;
            for result in results {
                assert_eq!(result.unwrap(), 200);
            }
        }
        drop(client);
        let lines = settled_log(&access_log, from).await;
        let accepted = lines
            .iter()
            .filter(|l| l.contains("TCP_TUNNEL/200"))
            .count();
        let rejected = lines.iter().filter(|l| l.contains("/407 CONNECT")).count();
        assert_eq!(accepted + rejected, lines.len(), "{lines:#?}");
        assert!(accepted >= 6 + 4, "{lines:#?}");
        // Every 407 was followed by one accepted fresh-token retry. (squid's
        // helper children may each accept a token another child has seen,
        // so not every reused token is rejected.)
        assert!(rejected + 7 <= accepted, "{lines:#?}");
        eprintln!("tunnels: {accepted} accepted, {rejected} rejected with 407");

        // AC-6: no Proxy-Authorization at the origin, no token in any log.
        assert!(!seen
            .lock()
            .unwrap()
            .origin_headers
            .iter()
            .any(|h| h == "proxy-authorization"));
        let logs = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
        assert!(
            logs.contains("Negotiate configured"),
            "trace capture is empty"
        );
        assert!(!has_token_bytes(&logs), "token bytes in logs");
        let squid_cache_log = std::fs::read_to_string(format!("{dir}/squid/cache.log")).unwrap();
        eprintln!(
            "replay rejections in squid cache.log (cumulative): {}",
            squid_cache_log.matches("Request is a replay").count()
        );
    }
}
