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

//! Per-destination proxy decisions made by the host (the C ABI's
//! `kernel_session_config_set_proxy_resolver`).
//!
//! The resolver is installed as one `reqwest::Proxy::custom` adapter on every
//! client `build_reqwest_client` makes, so it decides every connection of the
//! main client (SEA, CloudFetch, OAuth, telemetry, feature flags and every
//! redirect hop), the Volume storage client and the Azure redirect probe.
//!
//! It fails closed. reqwest turns a custom-proxy answer it cannot use into a
//! direct connection, so the adapter accepts a proxy only after the same
//! hyper-util matcher reqwest applies has accepted it. A refusal, an unusable
//! answer or a panic routes the connection to a proxy whose name under
//! [`SENTINEL_DOMAIN`] encodes that decision's origin and reason. The client's
//! name resolution ([`RouteDns`]) fails that name with the [`Refused`] decision
//! decoded from it, so the connection fails before a socket is opened or the
//! destination is looked up, and the request's error carries the origin and
//! reason of the decision. The lookup needs no table of refusals, so none can
//! be lost before it runs. [`refusal`] turns it into a non-retryable error.
//!
//! Each destination (scheme, host and port) is decided once per session
//! (owner decision D6): the first answer, direct, proxy or refusal, is cached
//! and used for every later connection and request to it, for https and plain
//! http alike. The host must give one answer per destination (the Go driver
//! reads its proxy environment once per process); a host whose answer changes
//! gets the first one. Racing first requests share one call to the host. So
//! every connection to a destination takes the same route: a pooled
//! connection can never carry a request whose destination was refused, and a
//! plain-http `Proxy-Authorization` header, which reqwest adds while preparing
//! each request, never reaches the origin or another proxy.
//!
//! reqwest adds that header once, before the first hop, and on a redirect
//! removes it only when the host or port changes. A plain-http redirect to
//! another scheme on the same host and port is a different destination with
//! its own route, so [`redirect_policy`] refuses it.
//!
//! One limit follows from the same reqwest behaviour: a plain-http request
//! that is redirected to a plain-http host whose answer is an http proxy with
//! credentials reaches that proxy without them, and the proxy answers 407.
//! The request fails; nothing is sent to a wrong route. https destinations
//! are not affected, because their credentials go on the CONNECT.

use crate::kernel_error::Error;
use crate::klog::warn;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::Url;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// The redirect policy of a client with a resolver: reqwest's default, plus
/// one refusal. reqwest keeps the request's sensitive headers, among them the
/// `Proxy-Authorization` it added for a plain-http destination's proxy, across
/// a redirect to the same host and port. When such a redirect leaves plain
/// http, the next hop is another destination and may take another route, so it
/// is not followed.
pub(crate) fn redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let next = attempt.url();
        let leaves_http_in_place = attempt.previous().last().is_some_and(|previous| {
            previous.scheme() == "http"
                && next.scheme() != "http"
                && previous.host_str() == next.host_str()
                && previous.port_or_known_default() == next.port_or_known_default()
        });
        if leaves_http_in_place {
            return attempt
                .error("refused a redirect from http to another scheme on the same host and port");
        }
        reqwest::redirect::Policy::default().redirect(attempt)
    })
}

/// The host's answer for one destination.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum ProxyDecision {
    /// Connect to the destination directly.
    Direct,
    /// Connect through this proxy URL (`http`, `https`, `socks4`, `socks4a`,
    /// `socks5` or `socks5h`).
    Proxy(String),
    /// Do not connect; the reason becomes part of the request's error.
    Refuse(String),
}

/// `Debug` never prints a proxy URL's user info, which holds the proxy
/// credentials.
impl std::fmt::Debug for ProxyDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct => f.write_str("Direct"),
            Self::Refuse(reason) => f.debug_tuple("Refuse").field(reason).finish(),
            Self::Proxy(url) => {
                let shown = match url.split_once("://") {
                    // User info may hold `/`, `?` or `#` in a malformed
                    // answer, so everything up to the last `@` is dropped.
                    Some((scheme, rest)) => {
                        let rest = rest.rsplit_once('@').map_or(rest, |(_, after)| after);
                        format!("{scheme}://{rest}")
                    }
                    None => "<not a URL>".to_string(),
                };
                f.debug_tuple("Proxy").field(&shown).finish()
            }
        }
    }
}

/// Decides the route for a destination given as `scheme://host[:port]/`. It
/// runs on the connect path, so it must be fast and must not block.
pub(crate) trait ResolveProxy: Send + Sync {
    fn resolve(&self, destination: &str) -> ProxyDecision;
}

/// Reserved (RFC 6761 `.invalid`) domain of the proxies refused connections
/// are sent to. The labels before it are the hex of the refusal's origin, a
/// NUL and its reason. Names under it never reach DNS.
pub(crate) const SENTINEL_DOMAIN: &str = "proxy-refused.kernel.invalid";

/// Longest reason a sentinel name carries, in bytes; a longer one is cut at a
/// character boundary and ends with `...`.
const MAX_REASON: usize = 1024;

/// A destination's refusal: its cached decision for the session. Its sentinel
/// lookup fails with it, so it is in the source chain of each refused
/// request's error.
#[derive(Clone, Debug)]
pub(crate) struct Refused {
    origin: String,
    reason: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the proxy resolver refused {}: {}",
            self.origin, self.reason
        )
    }
}

impl std::error::Error for Refused {}

/// The error for a request to a destination the host proxy resolver refused:
/// not retryable, naming the origin and reason of that destination's cached
/// decision.
/// `None` when `error` was not caused by a refusal.
pub(crate) fn refusal(error: &(dyn std::error::Error + 'static)) -> Option<Error> {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if let Some(refused) = error.downcast_ref::<Refused>() {
            return Some(
                Error::network_error()
                    .with_retryable(false)
                    .message(refused.to_string()),
            );
        }
        cause = error.source();
    }
    None
}

/// A host proxy resolver shared by every client of one session.
#[derive(Clone)]
pub(crate) struct ProxyResolver {
    inner: Arc<Inner>,
}

struct Inner {
    host: Box<dyn ResolveProxy>,
    /// The route of each destination, decided once (see the module docs). It
    /// holds one small entry per distinct origin for the session's lifetime and
    /// is never evicted (in practice the workspace host plus the few storage
    /// hosts CloudFetch uses).
    routes: Mutex<HashMap<String, Arc<OnceLock<Option<Url>>>>>,
    /// Random label in every sentinel name this resolver produces. A name
    /// under [`SENTINEL_DOMAIN`] without it (for example a redirect target a
    /// server made up) is never decoded, so it cannot put text in an error.
    nonce: String,
    /// Test-only name resolution, so `.test` hosts reach loopback listeners.
    #[cfg(test)]
    dns: Option<Arc<tests::TestDns>>,
}

impl std::fmt::Debug for ProxyResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProxyResolver")
    }
}

impl ProxyResolver {
    pub(crate) fn new(host: impl ResolveProxy + 'static) -> Self {
        Self {
            inner: Arc::new(Inner {
                host: Box::new(host),
                routes: Mutex::default(),
                nonce: new_nonce(),
                #[cfg(test)]
                dns: None,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_dns(
        host: impl ResolveProxy + 'static,
        dns: Arc<tests::TestDns>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                host: Box::new(host),
                routes: Mutex::default(),
                nonce: new_nonce(),
                dns: Some(dns),
            }),
        }
    }

    /// Route every connection of `builder`'s client through this resolver.
    /// Adding a proxy also turns off reqwest's proxy environment variables.
    pub(crate) fn install(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        let resolver = self.clone();
        builder
            .dns_resolver(Arc::new(self.route_dns()))
            .proxy(reqwest::Proxy::custom(move |destination: &Url| {
                resolver.route(destination)
            }))
    }

    /// Name resolution that fails this resolver's sentinel names with their
    /// refusal.
    fn route_dns(&self) -> RouteDns {
        RouteDns {
            nonce: self.inner.nonce.clone(),
            #[cfg(test)]
            dns: self.inner.dns.clone(),
        }
    }

    /// The proxy for `destination`; `None` connects directly. The host is
    /// asked once per destination; racing first requests wait for that one
    /// answer. Only that destination's slot is held while the host answers.
    fn route(&self, destination: &Url) -> Option<Url> {
        let slot = self
            .inner
            .routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(origin(destination))
            .or_default()
            .clone();
        slot.get_or_init(|| self.decide(destination)).clone()
    }

    /// Ask the host about `destination`.
    fn decide(&self, destination: &Url) -> Option<Url> {
        let decision = std::panic::catch_unwind(AssertUnwindSafe(|| {
            match self.inner.host.resolve(destination.as_str()) {
                ProxyDecision::Direct => Ok(None),
                ProxyDecision::Proxy(answer) => usable_proxy(&answer, destination)
                    .map(Some)
                    .ok_or_else(|| "the answer is not a usable proxy URL".to_string()),
                ProxyDecision::Refuse(reason) => Err(reason),
            }
        }))
        .unwrap_or_else(|_| Err("the proxy resolver panicked".to_string()));
        match decision {
            Ok(proxy) => proxy,
            Err(reason) => {
                let origin = origin(destination);
                warn!(%origin, %reason, "proxy resolver refused a destination");
                Some(sentinel(&Refused { origin, reason }, &self.inner.nonce))
            }
        }
    }
}

/// The proxy URL standing for `refused`: its name encodes the decision, which
/// [`refused`] decodes when [`RouteDns`] is asked for it.
fn sentinel(refused: &Refused, nonce: &str) -> Url {
    let mut reason = refused.reason.as_str();
    let mut cut = "";
    if reason.len() > MAX_REASON {
        let mut end = MAX_REASON;
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        reason = &reason[..end];
        cut = "...";
    }
    let payload = [
        refused.origin.as_bytes(),
        b"\0",
        reason.as_bytes(),
        cut.as_bytes(),
    ]
    .concat();
    let hex: String = payload.iter().map(|byte| format!("{byte:02x}")).collect();
    // DNS-sized labels; the name is never looked up, only decoded.
    let labels: Vec<&str> = hex
        .as_bytes()
        .chunks(60)
        .map(|label| std::str::from_utf8(label).expect("hex is ASCII"))
        .collect();
    // url parses host names without DNS length limits; should it ever reject
    // one, the refusal still fails closed, with the generic reason.
    Url::parse(&format!(
        "http://{}.{nonce}.{SENTINEL_DOMAIN}:9",
        labels.join(".")
    ))
    .or_else(|_| Url::parse(&format!("http://refused.{SENTINEL_DOMAIN}:9")))
    .expect("the fallback sentinel URL is valid")
}

/// A fresh sentinel label: 16 hex digits.
fn new_nonce() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// The refusal a sentinel name stands for. A name that does not decode, or
/// does not carry this resolver's `nonce` (never produced by [`sentinel`]),
/// still fails as a refusal, with a fixed text.
fn refused(name: &str, nonce: &str) -> Refused {
    decode(name, nonce).unwrap_or_else(|| Refused {
        origin: "a destination".to_string(),
        reason: "the proxy resolver refused the connection".to_string(),
    })
}

fn decode(name: &str, nonce: &str) -> Option<Refused> {
    let hex: String = name
        .strip_suffix(SENTINEL_DOMAIN)?
        .strip_suffix('.')?
        .strip_suffix(nonce)?
        .strip_suffix('.')?
        .split('.')
        .collect();
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    let nul = bytes.iter().position(|&byte| byte == 0)?;
    Some(Refused {
        origin: String::from_utf8(bytes[..nul].to_vec()).ok()?,
        reason: String::from_utf8(bytes[nul + 1..].to_vec()).ok()?,
    })
}

/// Name resolution for a client with a resolver. A sentinel name fails with
/// its [`Refused`] decision and never reaches DNS. Other names resolve as with
/// reqwest's default resolver: `getaddrinfo` on a blocking thread.
struct RouteDns {
    /// The sentinel label of the resolver this belongs to (see [`Inner`]).
    nonce: String,
    /// Test-only name resolution (see [`Inner`]).
    #[cfg(test)]
    dns: Option<Arc<tests::TestDns>>,
}

impl Resolve for RouteDns {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str();
        if host.ends_with(SENTINEL_DOMAIN) {
            let refused = refused(host, &self.nonce);
            #[cfg(test)]
            let gate = self.dns.as_ref().and_then(|d| d.sentinel_gate());
            return Box::pin(async move {
                #[cfg(test)]
                if let Some(gate) = gate {
                    let _permit = gate.acquire().await;
                }
                Err(refused.into())
            });
        }
        #[cfg(test)]
        if let Some(dns) = &self.dns {
            return dns.resolve(name);
        }
        let host = host.to_string();
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host, 0)).await?;
            Ok(Box::new(addrs) as Addrs)
        })
    }
}

/// `scheme://host:port`, with the scheme's default port filled in.
fn origin(url: &Url) -> String {
    format!(
        "{}://{}:{}",
        url.scheme(),
        url.host_str().unwrap_or_default(),
        url.port_or_known_default().unwrap_or_default()
    )
}

/// `answer` as a proxy URL, if reqwest will really use it for `destination`:
/// the hyper-util matcher reqwest builds for a custom proxy
/// (`reqwest::proxy::Custom::call`) must intercept the destination.
/// Otherwise reqwest would connect directly.
fn usable_proxy(answer: &str, destination: &Url) -> Option<Url> {
    let url = Url::parse(answer).ok()?;
    if !super::http::PROXY_URL_SCHEMES.contains(&url.scheme()) {
        return None;
    }
    url.host_str().filter(|host| !host.is_empty())?;
    let uri: http::Uri = destination.as_str().parse().ok()?;
    hyper_util::client::proxy::matcher::Matcher::builder()
        .all(String::from(url.clone()))
        .build()
        .intercept(&uri)?;
    Some(url)
}

#[cfg(test)]
#[path = "proxy_resolver_tests.rs"]
pub(crate) mod tests;
