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

//! HTTP requests performed by the host instead of the kernel's reqwest client.
//!
//! A host that owns the network path (the Go driver's `WithTransport`) registers
//! a [`HostHttpSender`]. The kernel still builds every request (retries, auth,
//! custom and routing headers, deadlines) and hands the finished request to the
//! sender in place of `reqwest::Client::execute`. The host returns the status,
//! headers and the whole decoded body, which the kernel wraps in a
//! `reqwest::Response` so callers are unchanged.

use crate::kernel_error::{Error, Result};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Why a host request failed. Decides the retry, like the matching reqwest error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostErrorKind {
    /// Anything else. Retried for idempotent requests only, like a reqwest request error.
    Other,
    /// The connection was never established. Retried for every request.
    Connect,
    /// The deadline passed. Retried for idempotent requests only.
    Timeout,
    /// TLS or certificate failure. Never retried.
    Tls,
    /// A failure that another attempt cannot fix, such as a host name that
    /// does not exist. Never retried, like the kernel's own client.
    Permanent,
}

impl HostErrorKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Other => "request",
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::Tls => "TLS",
            Self::Permanent => "permanent",
        }
    }
}

/// One request for the host to perform. Everything is owned, so the host can
/// read it on any thread.
#[derive(Clone)]
pub(crate) struct HostHttpRequest {
    pub(crate) method: String,
    pub(crate) url: String,
    /// Every header the kernel's own client would send, `User-Agent` included.
    pub(crate) headers: Vec<(String, Vec<u8>)>,
    pub(crate) body: Vec<u8>,
    /// Deadline for the whole request, response body included. Always finite.
    pub(crate) timeout: Duration,
}

/// `Debug` shows header names and sizes only: header values and bodies carry
/// credentials (Authorization, OAuth secrets and tokens), and the URL's query
/// can be a presigned signature.
impl fmt::Debug for HostHttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("HostHttpRequest")
            .field("method", &self.method)
            .field("url", &redact_urls(&self.url))
            .field("header_names", &names)
            .field("body_len", &self.body.len())
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// The host's answer: a status, headers and the whole decoded body.
#[derive(Clone, Default)]
pub(crate) struct HostHttpResponse {
    /// `0` when the host set no status.
    pub(crate) status: i32,
    pub(crate) headers: Vec<(Vec<u8>, Vec<u8>)>,
    pub(crate) body: Vec<u8>,
    /// Why the host's answer cannot be used (for example a body write with no
    /// data). Fails the request without a retry even if the host reports success.
    pub(crate) invalid: Option<String>,
}

/// `Debug` shows header names and sizes only, as for [`HostHttpRequest`].
impl fmt::Debug for HostHttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self
            .headers
            .iter()
            .map(|(name, _)| String::from_utf8_lossy(name))
            .collect();
        f.debug_struct("HostHttpResponse")
            .field("status", &self.status)
            .field("header_names", &names)
            .field("body_len", &self.body.len())
            .field("invalid", &self.invalid)
            .finish()
    }
}

/// How long past a request's deadline the kernel waits for the host to return
/// before it fails the attempt as a timeout.
const HOST_CALL_GRACE: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(5)
};

/// A request the host could not complete.
#[derive(Debug, Clone)]
pub(crate) struct HostHttpError {
    pub(crate) kind: HostErrorKind,
    pub(crate) message: String,
}

/// Performs HTTP requests for the kernel. Called on a blocking thread, possibly
/// from several threads at once.
pub(crate) trait HostHttpSender: Send + Sync {
    fn send(
        &self,
        request: &HostHttpRequest,
    ) -> std::result::Result<HostHttpResponse, HostHttpError>;
}

/// A shared [`HostHttpSender`] carried in the session's HTTP configuration.
#[derive(Clone)]
pub(crate) struct HostSender(Arc<dyn HostHttpSender>);

impl fmt::Debug for HostSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostSender(<host HTTP callback>)")
    }
}

/// Why one send failed: the kernel's own client, the host, or a host response
/// the kernel cannot accept.
#[derive(Debug)]
pub(crate) enum SendError {
    Reqwest(reqwest::Error),
    Host(HostHttpError),
    InvalidResponse(String),
}

impl SendError {
    pub(crate) fn is_timeout(&self) -> bool {
        match self {
            Self::Reqwest(e) => e.is_timeout(),
            Self::Host(e) => e.kind == HostErrorKind::Timeout,
            Self::InvalidResponse(_) => false,
        }
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reqwest(e) => e.fmt(f),
            Self::Host(e) => write!(
                f,
                "custom HTTP transport {} error: {}",
                e.kind.as_str(),
                e.message
            ),
            Self::InvalidResponse(message) => {
                write!(
                    f,
                    "custom HTTP transport returned an invalid response: {message}"
                )
            }
        }
    }
}

/// The error for a request path that the host sender cannot carry. Returned
/// before anything is sent, so the request never bypasses the host's transport.
pub(crate) fn unsupported_with_host_sender(message: &str) -> Error {
    Error::invalid_argument().message(message)
}

/// `request` as the host gets it when its call starts at `now`: with the time
/// left until `deadline` as its timeout, or a timeout error (and no call) when
/// the deadline has already passed.
fn starting_at(
    mut request: HostHttpRequest,
    deadline: Option<Instant>,
    now: Instant,
) -> std::result::Result<HostHttpRequest, HostHttpError> {
    let Some(deadline) = deadline else {
        return Ok(request);
    };
    let remaining = deadline.saturating_duration_since(now);
    if remaining.is_zero() {
        return Err(HostHttpError {
            kind: HostErrorKind::Timeout,
            message: "the request deadline passed before the callback could start".to_string(),
        });
    }
    request.timeout = remaining;
    Ok(request)
}

/// Test helper: the host was given `limit` less the time its call waited to
/// start, which is a moment on an idle test runtime.
#[cfg(test)]
pub(crate) fn assert_host_deadline(given: Duration, limit: Duration) {
    assert!(
        given <= limit && given > limit / 2,
        "the host got {given:?} of a {limit:?} deadline"
    );
}

/// `text` with the user info, query and fragment removed from every absolute
/// URL in it. A host's error text often repeats the request URL, and a
/// presigned URL's query is a credential.
pub(crate) fn redact_urls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        out.push_str(head);
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>'))
            .unwrap_or(tail.len());
        let url = &tail[..end];
        let kept = &url[..url.find(['?', '#']).unwrap_or(url.len())];
        let (authority, path) = kept.split_at(kept.find('/').unwrap_or(kept.len()));
        out.push_str(
            authority
                .rsplit_once('@')
                .map_or(authority, |(_, host)| host),
        );
        out.push_str(path);
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

impl HostSender {
    pub(crate) fn new(sender: Arc<dyn HostHttpSender>) -> Self {
        Self(sender)
    }

    /// Run the host call on the blocking pool, so a slow transport never holds an
    /// async worker that other requests need.
    ///
    /// The host is expected to honor the request's deadline. If it has not
    /// returned `HOST_CALL_GRACE` after it, the kernel stops waiting and fails the
    /// attempt as a timeout, so a hung host cannot hold a session open or a
    /// statement forever. The call itself cannot be interrupted: it keeps its
    /// blocking thread, and its share of the sender, until the host returns.
    async fn call(
        &self,
        request: HostHttpRequest,
    ) -> std::result::Result<HostHttpResponse, SendError> {
        let sender = Arc::clone(&self.0);
        // The deadline runs from here, not from when a blocking thread picks the
        // call up: time spent queued behind a busy pool comes out of what the
        // host is given. A timeout too large for `Instant` is effectively
        // unbounded; keep its original duration for the host.
        let deadline = Instant::now().checked_add(request.timeout);
        let wait_deadline = deadline.and_then(|deadline| deadline.checked_add(HOST_CALL_GRACE));
        // Aborted when this future stops waiting, on the timeout below or when
        // the caller drops it (a cancelled or timed-out statement). A call still
        // queued behind a busy blocking pool then never starts, so the host
        // cannot send a request the kernel already gave up on. A call that is
        // already running, or has finished, is not affected.
        struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);
        impl<T> Drop for AbortOnDrop<T> {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let mut task = AbortOnDrop(tokio::task::spawn_blocking(move || {
            sender.send(&starting_at(request, deadline, Instant::now())?)
        }));
        let joined = if let Some(wait_deadline) = wait_deadline {
            match tokio::time::timeout_at(wait_deadline.into(), &mut task.0).await {
                Ok(joined) => joined,
                Err(_) => {
                    return Err(SendError::Host(HostHttpError {
                        kind: HostErrorKind::Timeout,
                        message: "the callback did not return by the request deadline".to_string(),
                    }));
                }
            }
        } else {
            (&mut task.0).await
        };
        match joined {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => Err(SendError::Host(error)),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(SendError::Host(HostHttpError {
                kind: HostErrorKind::Other,
                message: format!("the callback did not finish: {e}"),
            })),
        }
    }

    /// Send a built reqwest request through the host. `user_agent` is the
    /// client-level header reqwest would add; `default_timeout` applies when the
    /// request has no per-request timeout.
    pub(crate) async fn send_reqwest(
        &self,
        request: reqwest::Request,
        user_agent: &str,
        default_timeout: Duration,
    ) -> std::result::Result<reqwest::Response, SendError> {
        let timeout = request.timeout().copied().unwrap_or(default_timeout);
        // The host gets the whole body at once. A streamed body has no bytes to
        // hand over, and sending it as empty would silently drop the payload.
        let body = match request.body() {
            None => Vec::new(),
            Some(body) => match body.as_bytes() {
                Some(bytes) => bytes.to_vec(),
                None => {
                    return Err(SendError::Host(HostHttpError {
                        kind: HostErrorKind::Other,
                        message: "the request body is streamed; a custom HTTP transport needs \
                                  a buffered body"
                            .to_string(),
                    }))
                }
            },
        };
        let headers = request
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str().to_string(), value.as_bytes().to_vec()));
        let host_request = HostHttpRequest {
            method: request.method().as_str().to_string(),
            url: request.url().as_str().to_string(),
            headers: with_client_headers(headers, user_agent),
            body,
            timeout,
        };
        let response = self.call(host_request).await?;
        into_http_response(response)
            .map(reqwest::Response::from)
            .map_err(SendError::InvalidResponse)
    }

    /// Send an `http` request (the oauth2 crate's client interface) through the host.
    pub(crate) async fn send_http(
        &self,
        request: http::Request<Vec<u8>>,
        user_agent: &str,
        timeout: Duration,
    ) -> Result<http::Response<Vec<u8>>> {
        let (parts, body) = request.into_parts();
        let headers = parts
            .headers
            .iter()
            .map(|(name, value)| (name.as_str().to_string(), value.as_bytes().to_vec()));
        let host_request = HostHttpRequest {
            method: parts.method.as_str().to_string(),
            url: parts.uri.to_string(),
            headers: with_client_headers(headers, user_agent),
            body,
            timeout,
        };
        let result = match self.call(host_request).await {
            Ok(response) => into_http_response(response).map_err(SendError::InvalidResponse),
            Err(e) => Err(e),
        };
        result.map_err(|e| {
            let error = if e.is_timeout() {
                Error::timeout()
            } else {
                Error::network_error()
            };
            error.message(e.to_string())
        })
    }
}

/// The request headers plus the client-level defaults reqwest adds when the
/// request has none (`User-Agent` and `Accept: */*`). No `Accept-Encoding` is
/// added: the host negotiates compression and returns a decoded body.
fn with_client_headers(
    headers: impl Iterator<Item = (String, Vec<u8>)>,
    user_agent: &str,
) -> Vec<(String, Vec<u8>)> {
    let mut headers: Vec<_> = headers.collect();
    for (name, value) in [("user-agent", user_agent), ("accept", "*/*")] {
        if !headers.iter().any(|(n, _)| n.eq_ignore_ascii_case(name)) {
            headers.push((name.to_string(), value.as_bytes().to_vec()));
        }
    }
    headers
}

/// Validate the host's answer and turn it into an `http::Response`. Rejects a
/// status outside 100-599, a header name or value that is not valid HTTP (CR,
/// LF and NUL included), and an encoded body.
fn into_http_response(
    response: HostHttpResponse,
) -> std::result::Result<http::Response<Vec<u8>>, String> {
    if let Some(reason) = response.invalid {
        return Err(reason);
    }
    let status = match u16::try_from(response.status) {
        Ok(status @ 100..=599) => status,
        _ if response.status == 0 => return Err("no status was set".to_string()),
        _ => return Err(format!("status {} is outside 100-599", response.status)),
    };
    let mut builder = http::Response::builder().status(status);
    let headers = builder
        .headers_mut()
        .ok_or_else(|| "the response could not be built".to_string())?;
    for (name, value) in response.headers {
        let name = http::HeaderName::from_bytes(&name)
            .map_err(|_| format!("invalid header name {:?}", String::from_utf8_lossy(&name)))?;
        let value = http::HeaderValue::from_bytes(&value)
            .map_err(|_| format!("invalid value for header {name}"))?;
        headers.append(name, value);
    }
    for value in headers.get_all(http::header::CONTENT_ENCODING) {
        let encoded = String::from_utf8_lossy(value.as_bytes())
            .split(',')
            .map(str::trim)
            .any(|coding| !coding.is_empty() && !coding.eq_ignore_ascii_case("identity"));
        if encoded {
            return Err(format!(
                "Content-Encoding {:?}; the transport must return the decoded body",
                String::from_utf8_lossy(value.as_bytes())
            ));
        }
    }
    builder
        .body(response.body)
        .map_err(|e| format!("the response could not be built: {e}"))
}

#[cfg(test)]
#[path = "host_http_tests.rs"]
pub(crate) mod tests;
