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

//! Loopback `CONNECT` relay for Negotiate proxy authentication.
//!
//! reqwest sends one static proxy header per client, so it cannot give each
//! proxy connection its own Kerberos token. With Negotiate, the session's
//! HTTP clients use this relay on `127.0.0.1` as their proxy, with a random
//! per-session Basic credential. For every `CONNECT` the relay creates a
//! fresh token on a blocking thread and forwards the `CONNECT` to the real
//! proxy with `Proxy-Authorization: Negotiate <token>` in place of the relay
//! credential. After a 2xx it copies bytes both ways; TLS stays end to end.
//! The relay never retries and has no timeout of its own: reqwest's connect
//! timeout bounds the caller's handshake. It stops, together with its
//! in-flight connections, when its session closes or it is dropped.

use super::http::ProxyConfig as HttpProxyConfig;
use super::proxy_negotiate::NegotiateSource;
use crate::kernel_error::{Error, Result};
use crate::klog::{debug, warn};
use base64::Engine;
use std::net::Ipv4Addr;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

/// Largest request or response head the relay reads.
const MAX_HEAD: usize = 64 * 1024;

/// User name of the relay credential; the password is random per session.
const RELAY_USER: &str = "databricks-kernel";

/// A running relay. Dropping it stops the listener and every connection it
/// is relaying.
pub(crate) struct ProxyRelay {
    port: u16,
    password: String,
    task: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for ProxyRelay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyRelay")
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

impl Drop for ProxyRelay {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Relay {
    source: NegotiateSource,
    /// `Basic <base64(user:password)>`, compared in constant time.
    credential: String,
    upstream_host: String,
    upstream_port: u16,
}

impl ProxyRelay {
    /// Listen on `127.0.0.1:0` and relay `CONNECT`s to `proxy_url`, an
    /// `http://` URL already validated by [`NegotiateSource::resolve`].
    pub(crate) async fn start(
        runtime: &tokio::runtime::Handle,
        source: NegotiateSource,
        proxy_url: &str,
    ) -> Result<Arc<Self>> {
        let url = reqwest::Url::parse(proxy_url).map_err(|e| {
            Error::invalid_argument().message(format!("Negotiate proxy URL is invalid: {e}"))
        })?;
        let Some(upstream_host) = url.host_str() else {
            return Err(Error::invalid_argument()
                .message("Negotiate proxy authentication requires a proxy URL with a host"));
        };
        // IPv6 literals keep their URL brackets in `host_str`.
        let upstream_host = upstream_host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let upstream_port = url.port_or_known_default().unwrap_or(80);

        let mut secret = [0_u8; 32];
        rand::fill(&mut secret);
        let password = hex::encode(secret);
        let credential = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{RELAY_USER}:{password}"))
        );

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .map_err(|e| {
                Error::network_error()
                    .message(format!("Negotiate proxy relay could not listen: {e}"))
            })?;
        let port = listener
            .local_addr()
            .map_err(|e| {
                Error::network_error().message(format!("Negotiate proxy relay has no port: {e}"))
            })?
            .port();
        let relay = Arc::new(Relay {
            source,
            credential,
            upstream_host,
            upstream_port,
        });
        let task = runtime.spawn(serve(listener, relay));
        debug!("Negotiate proxy relay listening on 127.0.0.1:{port}");
        Ok(Arc::new(Self {
            port,
            password,
            task,
        }))
    }

    /// Stop the listener and every connection it is relaying. Idempotent.
    pub(crate) fn stop(&self) {
        // The listener and the `JoinSet` of handlers live in this task, so
        // aborting it aborts every relayed connection too.
        self.task.abort();
    }

    /// The loopback port the relay listens on.
    #[cfg(test)]
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// The session's proxy settings: every client built from them goes
    /// through the relay, and `bypass_hosts` still connect directly.
    pub(crate) fn proxy_config(&self, bypass_hosts: Option<String>) -> HttpProxyConfig {
        HttpProxyConfig {
            url: Some(format!("http://127.0.0.1:{}", self.port)),
            username: Some(RELAY_USER.to_string()),
            password: Some(self.password.clone()),
            bypass_hosts,
        }
    }
}

async fn serve(listener: TcpListener, relay: Arc<Relay>) {
    let mut handlers = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let relay = Arc::clone(&relay);
                    handlers.spawn(async move { handle(stream, &relay).await });
                }
                Err(e) => {
                    // Such as running out of file descriptors; don't spin.
                    debug!("Negotiate proxy relay accept failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            },
            Some(_) = handlers.join_next(), if !handlers.is_empty() => {}
        }
    }
}

async fn handle(mut downstream: TcpStream, relay: &Relay) {
    let Some((head, early_data)) = read_head(&mut downstream).await else {
        return;
    };
    let Some(request) = Request::parse(&head) else {
        reply(&mut downstream, 400).await;
        return;
    };
    if request.method != "CONNECT" {
        reply(&mut downstream, 405).await;
        return;
    }
    if !request.has_credential(&relay.credential) {
        reply(&mut downstream, 407).await;
        return;
    }

    let source = relay.source.clone();
    let token = match tokio::task::spawn_blocking(move || source.header()).await {
        Ok(Ok(token)) => token,
        Ok(Err(e)) => {
            // The message names the Kerberos or callback reason, never token bytes.
            warn!(
                "Negotiate proxy relay: no token for CONNECT {}: {}",
                request.target, e.message
            );
            reply(&mut downstream, 407).await;
            return;
        }
        Err(e) => {
            warn!("Negotiate proxy relay: token task failed: {e}");
            reply(&mut downstream, 500).await;
            return;
        }
    };
    let Ok(token) = token.to_str() else {
        reply(&mut downstream, 500).await;
        return;
    };

    let mut upstream =
        match TcpStream::connect((relay.upstream_host.as_str(), relay.upstream_port)).await {
            Ok(upstream) => upstream,
            Err(e) => {
                warn!(
                    "Negotiate proxy relay: cannot connect to the proxy {}:{}: {e}",
                    relay.upstream_host, relay.upstream_port
                );
                reply(&mut downstream, 502).await;
                return;
            }
        };
    let forwarded = request.forward(token);
    if upstream.write_all(forwarded.as_bytes()).await.is_err() {
        reply(&mut downstream, 502).await;
        return;
    }
    let Some((response, tunnel_data)) = read_head(&mut upstream).await else {
        warn!(
            "Negotiate proxy relay: the proxy closed CONNECT {} without a response",
            request.target
        );
        reply(&mut downstream, 502).await;
        return;
    };
    let Some(status) = parse_status(&response) else {
        reply(&mut downstream, 502).await;
        return;
    };
    if !(200..300).contains(&status) {
        warn!(
            "Negotiate proxy relay: the proxy answered CONNECT {} with {status}",
            request.target
        );
        reply(&mut downstream, status).await;
        return;
    }
    if downstream
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    if (!tunnel_data.is_empty() && downstream.write_all(&tunnel_data).await.is_err())
        || (!early_data.is_empty() && upstream.write_all(&early_data).await.is_err())
    {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
}

/// A `CONNECT` request head: `<method> <target> <version>` and its headers.
struct Request<'a> {
    method: &'a str,
    target: &'a str,
    version: &'a str,
    headers: Vec<(&'a str, &'a str)>,
}

impl<'a> Request<'a> {
    fn parse(head: &'a str) -> Option<Self> {
        let mut lines = head.split("\r\n");
        let mut parts = lines.next()?.split(' ');
        let (method, target, version) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || !version.starts_with("HTTP/1.") {
            return None;
        }
        let headers = lines
            .filter(|line| !line.is_empty())
            .map(|line| {
                line.split_once(':')
                    .map(|(name, value)| (name.trim(), value.trim()))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            method,
            target,
            version,
            headers,
        })
    }

    fn has_credential(&self, credential: &str) -> bool {
        self.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("proxy-authorization")
                && constant_time_eq(value.as_bytes(), credential.as_bytes())
        })
    }

    /// The `CONNECT` with its original headers, with the relay credential
    /// replaced by the Negotiate token.
    fn forward(&self, token: &str) -> String {
        let mut head = format!("{} {} {}\r\n", self.method, self.target, self.version);
        for (name, value) in &self.headers {
            if !name.eq_ignore_ascii_case("proxy-authorization") {
                head.push_str(&format!("{name}: {value}\r\n"));
            }
        }
        head.push_str("Proxy-Authorization: ");
        head.push_str(token);
        head.push_str("\r\n\r\n");
        head
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0_u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Status code of a response head (`HTTP/1.x <code> ...`).
fn parse_status(head: &str) -> Option<u16> {
    let line = head.split("\r\n").next()?;
    let mut parts = line.split(' ');
    if !parts.next()?.starts_with("HTTP/1.") {
        return None;
    }
    parts
        .next()?
        .parse()
        .ok()
        .filter(|code| (100..600).contains(code))
}

/// Read up to the blank line ending a head. Returns the head (without the
/// blank line) and any bytes read past it, or `None` on EOF, an I/O error,
/// a head over [`MAX_HEAD`] or a head that is not UTF-8.
async fn read_head<S: AsyncRead + Unpin>(stream: &mut S) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 4096];
    loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        let searched_from = buf.len().saturating_sub(3);
        buf.extend_from_slice(&chunk[..n]);
        if let Some(end) = buf[searched_from..]
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|i| searched_from + i)
        {
            let rest = buf.split_off(end + 4);
            buf.truncate(end);
            return String::from_utf8(buf).ok().map(|head| (head, rest));
        }
        if buf.len() > MAX_HEAD {
            return None;
        }
    }
}

async fn reply(stream: &mut TcpStream, status: u16) {
    let reason = reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|s| s.canonical_reason())
        .unwrap_or("Error");
    let authenticate = if status == 407 {
        "Proxy-Authenticate: Basic realm=\"databricks-kernel\"\r\n"
    } else {
        ""
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\n{authenticate}Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
#[path = "proxy_relay_tests.rs"]
mod tests;
