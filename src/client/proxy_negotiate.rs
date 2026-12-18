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
        target: Target,
    },
    Callback(NegotiateTokenCallback),
}

/// Kerberos target of the proxy: `<service>@<host>` (host-based, so
/// `krb5.conf` can canonicalize the host), or `<service>/<host>@<realm>`
/// when a realm is set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    service: String,
    host: String,
    realm: Option<String>,
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.realm {
            None => write!(f, "{}@{}", self.service, self.host),
            Some(realm) => write!(f, "{}/{}@{}", self.service, self.host, realm),
        }
    }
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
        // The relay talks to the proxy over plain TCP.
        let parsed = match reqwest::Url::parse(url) {
            Ok(parsed) if parsed.scheme() == "http" => parsed,
            Ok(_) => return invalid("supports only http:// proxy URLs"),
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

/// `<service>@<host>`, or `<service>/<host>@<realm>` when a realm is set;
/// blank overrides fall back to the defaults (`HTTP` and the proxy host).
fn target_name(
    service: &Option<String>,
    host: &Option<String>,
    realm: &Option<String>,
    proxy_host: &str,
) -> Result<Target> {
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
    Ok(Target {
        service: pick(service).unwrap_or_else(|| "HTTP".to_string()),
        host: pick(host).unwrap_or_else(|| proxy_host.to_string()),
        realm: pick(realm),
    })
}

#[cfg(feature = "proxy-negotiate")]
fn kerberos_token(target: &Target) -> Result<Vec<u8>> {
    platform_token(target).map_err(|e| {
        Error::unauthenticated().message(format!(
            "Negotiate proxy authentication failed: no Kerberos token for {target}: {e}"
        ))
    })
}

/// Unix: GSSAPI through `libgssapi` (MIT Kerberos on Linux, GSS.framework
/// on macOS) with the ambient credentials, requesting mutual authentication
/// and sequence detection as requests-kerberos does. Only the first token
/// is sent: no further legs are run.
#[cfg(all(feature = "proxy-negotiate", unix))]
fn platform_token(target: &Target) -> std::result::Result<Vec<u8>, String> {
    use libgssapi::context::{ClientCtx, CtxFlags};
    use libgssapi::name::Name;
    use libgssapi::oid::{GSS_MECH_KRB5, GSS_NT_HOSTBASED_SERVICE, GSS_NT_KRB5_PRINCIPAL};

    let kind = if target.realm.is_some() {
        GSS_NT_KRB5_PRINCIPAL
    } else {
        GSS_NT_HOSTBASED_SERVICE
    };
    let name = Name::new(target.to_string().as_bytes(), Some(kind)).map_err(|e| e.to_string())?;
    let flags = CtxFlags::GSS_C_MUTUAL_FLAG | CtxFlags::GSS_C_SEQUENCE_FLAG;
    let mut ctx = ClientCtx::new(None, name, flags, Some(GSS_MECH_KRB5));
    match ctx.step(None, None).map_err(|e| e.to_string())? {
        Some(token) => Ok(token.to_vec()),
        None => Ok(Vec::new()),
    }
}

/// Windows: SSPI through `cross-krb5` with the logon session's credentials
/// and the SPN `<service>/<host>`, plus `@<realm>` when set.
#[cfg(all(feature = "proxy-negotiate", windows))]
fn platform_token(target: &Target) -> std::result::Result<Vec<u8>, String> {
    let mut spn = format!("{}/{}", target.service, target.host);
    if let Some(realm) = &target.realm {
        spn.push('@');
        spn.push_str(realm);
    }
    let flags = cross_krb5::InitiateFlags::empty();
    let (_pending, token) =
        cross_krb5::ClientCtx::new(flags, None, &spn, None).map_err(|e| format!("{e:#}"))?;
    Ok(token.to_vec())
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
            ("https url", Some("https://p:3128"), None, None, callback()),
            (
                "https url kerberos",
                Some("https://p:3128"),
                None,
                None,
                kerberos(None, None, None),
            ),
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
            (None, None, None, "HTTP@proxy.corp"),
            (Some("svc"), Some("fqdn.corp"), None, "svc@fqdn.corp"),
            (
                Some("http"),
                Some("fqdn.corp"),
                Some("CORP.EXAMPLE"),
                "http/fqdn.corp@CORP.EXAMPLE",
            ),
            (Some(" "), Some(""), Some(""), "HTTP@proxy.corp"),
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
            assert_eq!(target.to_string(), expected);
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
        assert!(err.message.contains("HTTP@p"), "{}", err.message);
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
        assert_eq!(format!("{source:?}"), "Kerberos(HTTP@::1)");
    }

    #[cfg(all(feature = "proxy-negotiate", unix))]
    #[test]
    fn kerberos_without_a_ticket_is_unauthenticated() {
        let source = NegotiateSource::resolve(
            Some("http://proxy.test:3128"),
            None,
            None,
            &kerberos(None, Some("kernel-test.invalid"), None),
        )
        .unwrap()
        .unwrap();
        let error = source.header().unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthenticated, "{}", error.message);
        assert!(
            error.message.contains("HTTP@kernel-test.invalid"),
            "{}",
            error.message
        );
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
