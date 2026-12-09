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

//! C ABI tests for the host proxy resolver: lifetime of `user_data`, conflict
//! checks at open, how the answer setters map to a decision, concurrent calls,
//! and a session routed through the resolver.

use super::*;
use crate::c_abi::error::{kernel_get_last_error, KernelError};
use crate::c_abi::http_callback::{KernelHttpRequest, KernelHttpResponse};
use crate::c_abi::session::{
    kernel_session_close, kernel_session_config_free, kernel_session_config_new,
    kernel_session_config_set_auth_pat, kernel_session_config_set_http_callback,
    kernel_session_config_set_proxy, kernel_session_config_set_proxy_resolver,
    kernel_session_config_set_tls_trusted_certs, kernel_session_config_set_warehouse,
    kernel_session_open, kernel_session_t, KernelSessionConfig,
};
use crate::client::proxy_resolver::tests::{tls, Fixture};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

type Handler = Box<dyn Fn(&str, *mut KernelProxyAnswer) -> i32 + Send + Sync>;

/// Test `user_data`: forwards each call to `handler` and counts calls and
/// releases.
struct Probe {
    calls: AtomicUsize,
    releases: AtomicUsize,
    urls: Mutex<Vec<String>>,
    handler: Handler,
}

impl Probe {
    fn new(
        handler: impl Fn(&str, *mut KernelProxyAnswer) -> i32 + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
            urls: Mutex::new(Vec::new()),
            handler: Box::new(handler),
        })
    }

    fn user_data(self: &Arc<Self>) -> *mut c_void {
        Arc::as_ptr(self) as *mut c_void
    }

    fn resolver(self: &Arc<Self>) -> ProxyResolverCallback {
        ProxyResolverCallback::new(probe_call, Some(probe_release), self.user_data())
    }

    fn releases(&self) -> usize {
        self.releases.load(Ordering::SeqCst)
    }

    fn wait_for_release(&self) {
        for _ in 0..250 {
            if self.releases() > 0 {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

unsafe extern "C" fn probe_call(
    user_data: *mut c_void,
    url: *const c_char,
    answer: *mut KernelProxyAnswer,
) -> i32 {
    let probe = &*(user_data as *const Probe);
    probe.calls.fetch_add(1, Ordering::SeqCst);
    let url = CStr::from_ptr(url).to_str().unwrap().to_string();
    probe.urls.lock().unwrap().push(url.clone());
    (probe.handler)(&url, answer)
}

unsafe extern "C" fn probe_release(user_data: *mut c_void) {
    let probe = &*(user_data as *const Probe);
    probe.releases.fetch_add(1, Ordering::SeqCst);
}

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

/// The last error's message and retryable flag.
fn last_error() -> (String, bool) {
    let mut out = std::mem::MaybeUninit::<KernelError>::uninit();
    // SAFETY: `out` is writable; the message is copied before the next call.
    unsafe {
        assert!(kernel_get_last_error(out.as_mut_ptr()));
        let error = out.assume_init();
        let message = if error.message.is_null() {
            String::new()
        } else {
            CStr::from_ptr(error.message).to_string_lossy().into_owned()
        };
        (message, error.retryable)
    }
}

fn last_error_message() -> String {
    last_error().0
}

fn new_config() -> *mut KernelSessionConfig {
    let mut config = std::ptr::null_mut();
    // SAFETY: `config` is writable.
    assert_eq!(
        unsafe { kernel_session_config_new(&mut config) },
        KernelStatusCode::Success
    );
    config
}

/// A config for `host` with PAT auth, trusting the fixtures' test CA.
fn session_config(host: &str, ca_pem: &str) -> *mut KernelSessionConfig {
    let config = new_config();
    let (host, warehouse, token) = (c(host), c("wh"), c("dapi-not-a-real-token"));
    // SAFETY: live config and NUL-terminated strings.
    unsafe {
        assert_eq!(
            kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr()),
            KernelStatusCode::Success
        );
        kernel_session_config_set_auth_pat(config, token.as_ptr());
        kernel_session_config_set_tls_trusted_certs(config, ca_pem.as_ptr(), ca_pem.len());
    }
    config
}

unsafe fn set_resolver(config: *mut KernelSessionConfig, probe: &Arc<Probe>) -> KernelStatusCode {
    kernel_session_config_set_proxy_resolver(
        config,
        Some(probe_call),
        Some(probe_release),
        probe.user_data(),
    )
}

/// AC-5: NULL config or callback is `InvalidArgument` and never releases;
/// replacing the resolver and freeing an unopened config release once each.
#[test]
fn release_on_replace_and_free() {
    let first = Probe::new(|_, _| 0);
    let second = Probe::new(|_, _| 0);
    unsafe {
        assert_eq!(
            set_resolver(std::ptr::null_mut(), &first),
            KernelStatusCode::InvalidArgument
        );
        let config = new_config();
        assert_eq!(
            kernel_session_config_set_proxy_resolver(
                config,
                None,
                Some(probe_release),
                first.user_data()
            ),
            KernelStatusCode::InvalidArgument
        );
        assert!(last_error_message().contains("callback must not be null"));
        assert_eq!(first.releases(), 0, "rejected calls do not release");

        assert_eq!(set_resolver(config, &first), KernelStatusCode::Success);
        assert_eq!(set_resolver(config, &second), KernelStatusCode::Success);
        assert_eq!(first.releases(), 1, "replacing releases the previous one");
        kernel_session_config_free(config);
        assert_eq!(second.releases(), 1, "freeing an unopened config releases");
        assert_eq!(first.releases(), 1);
    }
    assert_eq!(
        first.calls.load(Ordering::SeqCst) + second.calls.load(Ordering::SeqCst),
        0
    );
}

unsafe extern "C" fn unused_http(
    _: *mut c_void,
    _: *const KernelHttpRequest,
    _: *mut KernelHttpResponse,
) -> i32 {
    panic!("the HTTP callback must not be called");
}

/// AC-4: a resolver together with `set_proxy` or `set_http_callback` fails the
/// open with `InvalidArgument` naming both setters, before anything is sent,
/// and the resolver is released once.
#[test]
fn conflicts_rejected_at_open() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let tls = tls();
    let proxy = runtime.block_on(Fixture::start(tls.clone()));
    for other in [
        "kernel_session_config_set_proxy",
        "kernel_session_config_set_http_callback",
    ] {
        let probe = Probe::new(|_, a| unsafe { kernel_proxy_answer_set_direct(a) as i32 });
        let config = session_config("https://w.dbx.test", &tls.ca_pem);
        unsafe {
            assert_eq!(set_resolver(config, &probe), KernelStatusCode::Success);
            if other == "kernel_session_config_set_proxy" {
                let url = c(&format!("http://127.0.0.1:{}", proxy.port));
                let none = std::ptr::null();
                kernel_session_config_set_proxy(config, url.as_ptr(), none, none, none);
            } else {
                kernel_session_config_set_http_callback(
                    config,
                    Some(unused_http),
                    None,
                    std::ptr::null_mut(),
                );
            }
            let mut session: *mut kernel_session_t = std::ptr::null_mut();
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::InvalidArgument
            );
            assert!(session.is_null());
        }
        let message = last_error_message();
        assert!(
            message.contains("kernel_session_config_set_proxy_resolver") && message.contains(other),
            "{message}"
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 0, "{other}");
        assert_eq!(probe.releases(), 1, "{other}: a failed open releases once");
    }
    assert_eq!(proxy.connections(), 0, "nothing is sent");
}

/// The setters map to exactly one decision; anything else is a refusal. Each
/// setter copies its string before returning.
#[test]
fn answers_map_to_decisions() {
    use crate::client::proxy_resolver::{ProxyDecision, ResolveProxy};
    let decide = |handler: fn(*mut KernelProxyAnswer) -> i32| {
        Probe::new(move |_, a| handler(a))
            .resolver()
            .resolve("https://h.test/")
    };
    let refused = |reason: &str| ProxyDecision::Refuse(reason.to_string());
    unsafe {
        assert_eq!(
            decide(|a| kernel_proxy_answer_set_direct(a) as i32),
            ProxyDecision::Direct
        );
        assert_eq!(
            decide(|a| {
                let mut url = c("http://u:fake-secret@127.0.0.1:3128").into_bytes_with_nul();
                let status = kernel_proxy_answer_set_proxy(a, url.as_ptr() as *const c_char);
                url.fill(b'#');
                status as i32
            }),
            ProxyDecision::Proxy("http://u:fake-secret@127.0.0.1:3128".into())
        );
        assert_eq!(
            decide(|a| kernel_proxy_answer_set_refusal(a, c("blocked").as_ptr()) as i32),
            refused("blocked")
        );
        assert_eq!(decide(|_| 0), refused("the proxy resolver gave no answer"));
        assert_eq!(
            decide(|a| {
                kernel_proxy_answer_set_direct(a);
                kernel_proxy_answer_set_refusal(a, c("blocked").as_ptr());
                0
            }),
            refused("the proxy resolver gave more than one answer")
        );
        assert_eq!(
            decide(|a| {
                kernel_proxy_answer_set_direct(a);
                7
            }),
            refused("the proxy resolver returned 7")
        );
        assert_eq!(
            decide(|a| {
                kernel_proxy_answer_set_refusal(a, c("no route").as_ptr());
                -1
            }),
            refused("no route"),
            "a non-zero return keeps the host's refusal reason"
        );
        for bad in ["http://p\r\n:1", "line\nbreak"] {
            let bad = c(bad);
            let probe = Probe::new(move |_, a| {
                let status = kernel_proxy_answer_set_proxy(a, bad.as_ptr());
                assert_eq!(status, KernelStatusCode::InvalidArgument);
                0
            });
            assert_eq!(
                probe.resolver().resolve("https://h.test/"),
                refused("the proxy resolver set an invalid answer")
            );
        }
        assert_eq!(
            decide(|a| {
                assert_eq!(
                    kernel_proxy_answer_set_refusal(a, std::ptr::null()),
                    KernelStatusCode::InvalidArgument
                );
                0
            }),
            refused("the proxy resolver set an invalid answer")
        );
        assert_eq!(
            kernel_proxy_answer_set_direct(std::ptr::null_mut()),
            KernelStatusCode::InvalidArgument
        );
        assert_eq!(
            kernel_proxy_answer_set_proxy(std::ptr::null_mut(), c("http://p:1").as_ptr()),
            KernelStatusCode::InvalidArgument
        );
    }
}

/// Callbacks from several threads at once each get their own answer.
#[test]
fn concurrent_callbacks_are_safe() {
    use crate::client::proxy_resolver::{ProxyDecision, ResolveProxy};
    let probe = Probe::new(|url, a| unsafe {
        let host = url.trim_start_matches("https://").trim_end_matches('/');
        kernel_proxy_answer_set_refusal(a, c(host).as_ptr()) as i32
    });
    let resolver = Arc::new(probe.resolver());
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let resolver = Arc::clone(&resolver);
            std::thread::spawn(move || {
                for i in 0..200 {
                    let host = format!("h{t}-{i}.test");
                    let decision = resolver.resolve(&format!("https://{host}/"));
                    assert_eq!(decision, ProxyDecision::Refuse(host));
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1600);
    drop(resolver);
    assert_eq!(probe.releases(), 1);
}

/// A session opens with every connection routed by the resolver (here through
/// a recording proxy), and closing it releases `user_data` once. A refused
/// warehouse fails the open without a retry or a connection.
#[test]
fn session_routes_through_resolver_and_releases_once() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let tls = tls();
    let (proxy, direct) = runtime.block_on(async {
        (
            Fixture::start(tls.clone()).await,
            Fixture::start(tls.clone()).await,
        )
    });
    let proxy_url = format!("http://127.0.0.1:{}", proxy.port);
    let probe = Probe::new(move |url, a| unsafe {
        if url == "https://w.dbx.test/" {
            kernel_proxy_answer_set_proxy(a, c(&proxy_url).as_ptr());
        } else if url.starts_with("https://127.0.0.1:") {
            kernel_proxy_answer_set_direct(a);
        } else {
            kernel_proxy_answer_set_refusal(a, c("not on the allow list").as_ptr());
        }
        0
    });
    for (host, seen, other) in [
        ("https://w.dbx.test".to_string(), &proxy, &direct),
        (
            format!("https://127.0.0.1:{}", direct.port),
            &direct,
            &proxy,
        ),
    ] {
        let probe = Probe::new({
            let probe = Arc::clone(&probe);
            move |url, a| (probe.handler)(url, a)
        });
        let before = other.connections();
        let config = session_config(&host, &tls.ca_pem);
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        unsafe {
            assert_eq!(set_resolver(config, &probe), KernelStatusCode::Success);
            assert_eq!(
                kernel_session_open(config, &mut session),
                KernelStatusCode::Success,
                "{host}: {}",
                last_error_message()
            );
            assert_eq!(probe.releases(), 0, "kept while the session is open");
            assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        }
        probe.wait_for_release();
        assert_eq!(probe.releases(), 1, "{host}: closing releases once");
        assert!(
            seen.count("/api/2.0/sql/warehouses/wh/sessions") >= 1,
            "{host}: {:?}",
            seen.events()
        );
        assert_eq!(other.connections(), before, "{host}");
    }
    assert!(
        proxy.count("connect w.dbx.test:443 auth=false") >= 1,
        "{:?}",
        proxy.events()
    );

    let refused = Probe::new(move |url, a| (probe.handler)(url, a));
    let config = session_config("https://other.dbx.test", &tls.ca_pem);
    let (proxy_before, direct_before) = (proxy.connections(), direct.connections());
    let mut session: *mut kernel_session_t = std::ptr::null_mut();
    unsafe {
        assert_eq!(set_resolver(config, &refused), KernelStatusCode::Success);
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::NetworkError
        );
    }
    let (message, retryable) = last_error();
    assert!(!retryable, "{message}");
    assert!(
        message.contains("https://other.dbx.test:443: not on the allow list"),
        "{message}"
    );
    assert_eq!(refused.calls.load(Ordering::SeqCst), 1, "{message}");
    refused.wait_for_release();
    assert_eq!(refused.releases(), 1, "a failed open releases once");
    assert_eq!(
        (proxy.connections(), direct.connections()),
        (proxy_before, direct_before)
    );
}
