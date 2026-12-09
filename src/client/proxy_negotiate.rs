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

//! `Proxy-Authorization: Negotiate` tokens for HTTP `CONNECT` proxies.

use crate::config::{NegotiateTokenCallback, ProxyAuth};
use crate::kernel_error::{Error, Result};
use base64::Engine;
use reqwest::header::HeaderValue;

/// Where Negotiate tokens come from. Never holds token bytes.
#[derive(Clone)]
pub(crate) enum NegotiateSource {
    /// Platform GSSAPI / SSPI for this target name.
    #[cfg(feature = "proxy-negotiate")]
    Kerberos {
        target: String,
    },
    Callback(NegotiateTokenCallback),
}

impl std::fmt::Debug for NegotiateSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(feature = "proxy-negotiate")]
            NegotiateSource::Kerberos { target } => write!(f, "Kerberos({target})"),
            NegotiateSource::Callback(_) => f.write_str("Callback"),
        }
    }
}

impl NegotiateSource {
    /// Validate a proxy configuration and resolve its Negotiate source.
    /// `Ok(None)` means [`ProxyAuth::Default`]. Does no I/O.
    pub(crate) fn resolve(
        url: Option<&str>,
        username: Option<&str>,
        password: Option<&str>,
        auth: &ProxyAuth,
    ) -> Result<Option<Self>> {
        let kerberos = match auth {
            ProxyAuth::Default => return Ok(None),
            ProxyAuth::Negotiate {
                service,
                host,
                realm,
            } => Some((service, host, realm)),
            ProxyAuth::NegotiateCallback(_) => None,
        };
        let invalid = |msg: &str| {
            Err(Error::invalid_argument().message(format!("Negotiate proxy authentication {msg}")))
        };
        let Some(url) = url else {
            return invalid("requires an explicit proxy URL (ProxyConfig.url)");
        };
        let parsed = match reqwest::Url::parse(url) {
            Ok(parsed) if matches!(parsed.scheme(), "http" | "https") => parsed,
            Ok(_) => return invalid("supports only http:// and https:// proxy URLs"),
            Err(e) => return invalid(&format!("has an invalid proxy URL: {e}")),
        };
        if username.is_some()
            || password.is_some()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return invalid("cannot be combined with Basic proxy credentials");
        }
        let Some((service, host, realm)) = kerberos else {
            let ProxyAuth::NegotiateCallback(callback) = auth else {
                unreachable!("only the callback variant has no Kerberos target")
            };
            return Ok(Some(NegotiateSource::Callback(callback.clone())));
        };
        let Some(proxy_host) = parsed.host_str() else {
            return invalid("requires a proxy URL with a host");
        };
        // IPv6 literals keep their URL brackets in `host_str`.
        let proxy_host = proxy_host.trim_start_matches('[').trim_end_matches(']');
        let target = target_name(service, host, realm, proxy_host)?;
        #[cfg(feature = "proxy-negotiate")]
        {
            Ok(Some(NegotiateSource::Kerberos { target }))
        }
        #[cfg(not(feature = "proxy-negotiate"))]
        {
            Err(Error::not_implemented().message(format!(
                "Negotiate proxy authentication (target {target}) is unsupported: the kernel was \
                 built without the `proxy-negotiate` cargo feature"
            )))
        }
    }

    /// Create a fresh `Negotiate <base64>` header value. Blocking: GSSAPI
    /// may contact the KDC and a callback may block.
    pub(crate) fn header(&self) -> Result<HeaderValue> {
        let token = match self {
            #[cfg(feature = "proxy-negotiate")]
            NegotiateSource::Kerberos { target } => kerberos_token(target)?,
            NegotiateSource::Callback(callback) => (callback.0)().map_err(|e| {
                Error::unauthenticated().message(format!(
                    "Negotiate proxy authentication failed: the token callback failed: {e}"
                ))
            })?,
        };
        if token.is_empty() {
            return Err(Error::unauthenticated().message(
                "Negotiate proxy authentication failed: the token source returned no token",
            ));
        }
        let encoded = base64::engine::general_purpose::STANDARD.encode(token);
        let mut value = HeaderValue::try_from(format!("Negotiate {encoded}")).map_err(|_| {
            Error::internal().message("Negotiate header is not a valid header value")
        })?;
        value.set_sensitive(true);
        Ok(value)
    }
}

/// `<service>/<host>[@<realm>]`; blank overrides fall back to the defaults
/// (`HTTP` and the proxy host).
fn target_name(
    service: &Option<String>,
    host: &Option<String>,
    realm: &Option<String>,
    proxy_host: &str,
) -> Result<String> {
    for (field, value) in [("service", service), ("host", host), ("realm", realm)] {
        if value.as_deref().is_some_and(|v| v.contains('\0')) {
            return Err(Error::invalid_argument().message(format!(
                "Negotiate proxy authentication {field} must not contain NUL bytes"
            )));
        }
    }
    let pick = |v: &Option<String>| {
        v.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let mut target = format!(
        "{}/{}",
        pick(service).unwrap_or_else(|| "HTTP".to_string()),
        pick(host).unwrap_or_else(|| proxy_host.to_string())
    );
    if let Some(realm) = pick(realm) {
        target.push('@');
        target.push_str(&realm);
    }
    Ok(target)
}

#[cfg(feature = "proxy-negotiate")]
fn kerberos_token(target: &str) -> Result<Vec<u8>> {
    platform_token(target).map_err(|e| {
        Error::unauthenticated().message(format!(
            "Negotiate proxy authentication failed: no Kerberos token for {target}: {e}"
        ))
    })
}

/// Linux: MIT GSSAPI, loaded at run time only when a token is needed, so the
/// binary does not depend on it. A raw Kerberos token, accepted under
/// `Negotiate` by MIT and Heimdal acceptors.
#[cfg(all(feature = "proxy-negotiate", target_os = "linux"))]
fn platform_token(target: &str) -> std::result::Result<Vec<u8>, String> {
    super::gssapi_runtime::initial_token(target)
}

/// Non-Linux platforms, linked through cross-krb5: macOS (GSS.framework),
/// Windows (SSPI), and system GSSAPI on other Unix (including BSDs, illumos
/// and Android). Every platform sends a raw Kerberos token. On Windows the
/// Kerberos package is requested directly, not SSPI's Negotiate package,
/// which may fall back to NTLM when no ticket is available.
/// Ambient credentials (`None` principal); no delegation.
#[cfg(all(
    feature = "proxy-negotiate",
    not(target_os = "linux"),
    any(unix, windows)
))]
fn platform_token(target: &str) -> std::result::Result<Vec<u8>, String> {
    let flags = cross_krb5::InitiateFlags::empty();
    let (_pending, token) =
        cross_krb5::ClientCtx::new(flags, None, target, None).map_err(|e| format!("{e:#}"))?;
    Ok(token.to_vec())
}

#[cfg(all(feature = "proxy-negotiate", not(any(unix, windows))))]
fn platform_token(_target: &str) -> std::result::Result<Vec<u8>, String> {
    Err("Kerberos is not supported on this platform".to_string())
}

/// Whether a request failed because the proxy answered `CONNECT` with 407.
pub(crate) fn is_proxy_auth_required(error: &reqwest::Error) -> bool {
    // hyper-util's `TunnelError::ProxyAuthRequired` is private; reqwest
    // reports it as "tunnel error: proxy authorization required".
    super::error_chain(error).any(|e| e.to_string().ends_with("proxy authorization required"))
}

/// Redirect hops reqwest's default policy follows.
const MAX_REDIRECTS: usize = 10;

/// The next request of a redirect chain, or `None` when `response` is final.
///
/// Negotiate clients follow no redirects, so the kernel follows them hop by
/// hop and can retry a proxy 407 at the hop whose `CONNECT` failed. This
/// mirrors reqwest's default policy (tower-http `FollowRedirect` with
/// reqwest's `TowerRedirectPolicy`): 301/302 turn POST into GET, 303 turns
/// anything but HEAD into GET (both drop the body and its headers),
/// 307/308 resend as is. A hop to another host or port drops
/// `Authorization`, `Cookie`, `Proxy-Authorization` and `WWW-Authenticate`;
/// at most 10 hops. `previous` collects the URLs already sent.
pub(crate) fn next_redirect(
    sent: &reqwest::Request,
    response: &reqwest::Response,
    previous: &mut Vec<reqwest::Url>,
) -> Result<Option<reqwest::Request>> {
    use reqwest::header::{
        AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, LOCATION,
        PROXY_AUTHORIZATION, REFERER, TRANSFER_ENCODING, WWW_AUTHENTICATE,
    };
    use reqwest::{Method, StatusCode};

    let mut method = sent.method().clone();
    let keep_body = match response.status() {
        StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND if method == Method::POST => {
            method = Method::GET;
            false
        }
        StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND => true,
        StatusCode::SEE_OTHER => {
            if method != Method::HEAD {
                method = Method::GET;
            }
            false
        }
        StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT => true,
        _ => return Ok(None),
    };
    let from = sent.url();
    let Some(next) = response
        .headers()
        .get(LOCATION)
        .and_then(|v| std::str::from_utf8(v.as_bytes()).ok())
        .and_then(|location| from.join(location).ok())
    else {
        return Ok(None);
    };
    let mut shown = from.clone();
    shown.set_query(None);
    previous.push(from.clone());
    if previous.len() > MAX_REDIRECTS {
        return Err(Error::network_error().message(format!(
            "error following redirect for url ({shown}): too many redirects"
        )));
    }
    if !matches!(next.scheme(), "http" | "https") {
        return Err(Error::network_error().message(format!(
            "error following redirect for url ({shown}): unsupported scheme {}",
            next.scheme()
        )));
    }

    let mut headers = sent.headers().clone();
    if !keep_body {
        for name in [
            CONTENT_TYPE,
            CONTENT_LENGTH,
            CONTENT_ENCODING,
            TRANSFER_ENCODING,
        ] {
            headers.remove(name);
        }
    }
    if next.host_str() != from.host_str()
        || next.port_or_known_default() != from.port_or_known_default()
    {
        for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, WWW_AUTHENTICATE] {
            headers.remove(name);
        }
        headers.remove("cookie2");
    }
    if !(next.scheme() == "http" && from.scheme() == "https") {
        let mut referer = from.clone();
        let _ = referer.set_username("");
        let _ = referer.set_password(None);
        referer.set_fragment(None);
        if let Ok(value) = HeaderValue::try_from(referer.as_str()) {
            headers.insert(REFERER, value);
        }
    }

    // Keeps the body (and timeout); a streaming body cannot be resent.
    let Some(mut request) = sent.try_clone() else {
        return Ok(None);
    };
    *request.method_mut() = method;
    *request.url_mut() = next;
    *request.headers_mut() = headers;
    if !keep_body {
        *request.body_mut() = None;
    }
    Ok(Some(request))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel_error::ErrorCode;

    fn callback() -> ProxyAuth {
        ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new(|| Ok(b"tok".to_vec())))
    }

    fn kerberos(service: Option<&str>, host: Option<&str>, realm: Option<&str>) -> ProxyAuth {
        ProxyAuth::Negotiate {
            service: service.map(str::to_string),
            host: host.map(str::to_string),
            realm: realm.map(str::to_string),
        }
    }

    #[test]
    fn invalid_negotiate_configs_fail_before_io() {
        let cases = [
            ("no url", None, None, None, callback()),
            ("socks url", Some("socks5://p:1080"), None, None, callback()),
            (
                "socks url kerberos",
                Some("socks5h://p:1080"),
                None,
                None,
                kerberos(None, None, None),
            ),
            (
                "basic username",
                Some("http://p:3128"),
                Some("u"),
                None,
                callback(),
            ),
            (
                "basic password",
                Some("http://p:3128"),
                None,
                Some("x"),
                kerberos(None, None, None),
            ),
            (
                "url userinfo",
                Some("http://u:x@p:3128"),
                None,
                None,
                callback(),
            ),
            ("bad url", Some("http://"), None, None, callback()),
        ];
        for (name, url, user, pass, auth) in cases {
            let err = NegotiateSource::resolve(url, user, pass, &auth).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::InvalidArgument,
                "{name}: {}",
                err.message
            );
            assert!(err.message.contains("Negotiate"), "{name}: {}", err.message);
        }
    }

    #[test]
    fn default_auth_resolves_to_none() {
        let resolved =
            NegotiateSource::resolve(Some("http://p:3128"), Some("u"), None, &ProxyAuth::Default);
        assert!(resolved.unwrap().is_none());
    }

    #[test]
    fn target_names() {
        let cases = [
            (None, None, None, "HTTP/proxy.corp"),
            (
                Some("http"),
                Some("fqdn.corp"),
                Some("CORP.EXAMPLE"),
                "http/fqdn.corp@CORP.EXAMPLE",
            ),
            (Some(" "), Some(""), Some(""), "HTTP/proxy.corp"),
            (None, None, Some("R"), "HTTP/proxy.corp@R"),
        ];
        for (service, host, realm, expected) in cases {
            let to_owned = |v: Option<&str>| v.map(str::to_string);
            let target = target_name(
                &to_owned(service),
                &to_owned(host),
                &to_owned(realm),
                "proxy.corp",
            )
            .unwrap();
            assert_eq!(target, expected);
        }
    }

    #[test]
    fn nul_in_kerberos_target_components_is_invalid_before_io() {
        for (field, auth) in [
            ("service", kerberos(Some("HTTP\0suffix"), None, None)),
            ("host", kerberos(None, Some("proxy.test\0suffix"), None)),
            ("realm", kerberos(None, None, Some("REALM\0suffix"))),
        ] {
            let error = NegotiateSource::resolve(Some("http://proxy.test:3128"), None, None, &auth)
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArgument);
            assert!(!error.retryable);
            assert_eq!(
                error.message,
                format!("Negotiate proxy authentication {field} must not contain NUL bytes")
            );
        }
    }

    #[cfg(not(feature = "proxy-negotiate"))]
    #[test]
    fn kerberos_without_feature_is_unsupported() {
        let err = NegotiateSource::resolve(
            Some("http://p:3128"),
            None,
            None,
            &kerberos(None, None, None),
        )
        .unwrap_err();
        assert!(err.message.contains("unsupported"), "{}", err.message);
        assert!(err.message.contains("proxy-negotiate"), "{}", err.message);
        assert!(err.message.contains("HTTP/p"), "{}", err.message);
    }

    #[cfg(feature = "proxy-negotiate")]
    #[test]
    fn kerberos_target_defaults_to_proxy_host() {
        let source = NegotiateSource::resolve(
            Some("http://[::1]:3128"),
            None,
            None,
            &kerberos(None, None, None),
        )
        .unwrap()
        .unwrap();
        assert_eq!(format!("{source:?}"), "Kerberos(HTTP/::1)");
    }

    #[test]
    fn callback_header_is_sensitive_and_base64() {
        let source = NegotiateSource::resolve(Some("http://p:3128"), None, None, &callback())
            .unwrap()
            .unwrap();
        let value = source.header().unwrap();
        assert_eq!(value.to_str().unwrap(), "Negotiate dG9r");
        assert!(value.is_sensitive());
        assert_eq!(format!("{value:?}"), "Sensitive");
        assert_eq!(format!("{source:?}"), "Callback");
    }

    #[test]
    fn callback_failures_are_unauthenticated() {
        let cases: [(&str, NegotiateTokenCallback); 2] = [
            (
                "error",
                NegotiateTokenCallback::new(|| Err("no ticket".to_string())),
            ),
            ("empty", NegotiateTokenCallback::new(|| Ok(Vec::new()))),
        ];
        for (name, callback) in cases {
            let auth = ProxyAuth::NegotiateCallback(callback);
            let source = NegotiateSource::resolve(Some("http://p:3128"), None, None, &auth)
                .unwrap()
                .unwrap();
            let err = source.header().unwrap_err();
            assert_eq!(err.code, ErrorCode::Unauthenticated, "{name}");
            assert!(!err.retryable, "{name}");
        }
    }
}
