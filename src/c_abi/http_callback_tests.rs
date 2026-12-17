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

//! C ABI tests for the host HTTP callback: lifetime of `user_data`, copying,
//! accessor bounds, error kinds, and concurrent calls off the async workers.

use super::*;
use crate::c_abi::error::{kernel_get_last_error, KernelError};
use crate::c_abi::session::{
    kernel_session_close, kernel_session_config_free, kernel_session_config_new,
    kernel_session_config_set_auth_pat, kernel_session_config_set_http_callback,
    kernel_session_config_set_proxy, kernel_session_config_set_tls_certificate_revocation,
    kernel_session_config_set_tls_client_certificate, kernel_session_config_set_tls_trusted_certs,
    kernel_session_config_set_warehouse, kernel_session_open, kernel_session_t,
    KernelSessionConfig,
};
use crate::client::host_http::tests::{bare_request, canned_workspace, Recorder};
use crate::client::host_http::HostSender;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Test `user_data`: forwards each call to `handler` (through the C accessors
/// and setters) and counts calls and releases.
struct Probe {
    calls: AtomicUsize,
    releases: AtomicUsize,
    handler: Box<dyn Fn(*const KernelHttpRequest, *mut KernelHttpResponse) -> i32 + Send + Sync>,
}

impl Probe {
    fn new(
        handler: impl Fn(*const KernelHttpRequest, *mut KernelHttpResponse) -> i32
            + Send
            + Sync
            + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
            handler: Box::new(handler),
        })
    }

    fn user_data(self: &Arc<Self>) -> *mut c_void {
        Arc::as_ptr(self) as *mut c_void
    }

    fn callback(self: &Arc<Self>) -> HttpCallback {
        HttpCallback::new(probe_call, Some(probe_release), self.user_data())
    }
}

unsafe extern "C" fn probe_call(
    user_data: *mut c_void,
    request: *const KernelHttpRequest,
    response: *mut KernelHttpResponse,
) -> i32 {
    let probe = &*(user_data as *const Probe);
    probe.calls.fetch_add(1, Ordering::SeqCst);
    (probe.handler)(request, response)
}

unsafe extern "C" fn probe_release(user_data: *mut c_void) {
    let probe = &*(user_data as *const Probe);
    probe.releases.fetch_add(1, Ordering::SeqCst);
}

fn c_str(ptr: *const c_char) -> Option<String> {
    // SAFETY: the accessors return NULL or a NUL-terminated string.
    unsafe { c_bytes(ptr) }.map(|b| String::from_utf8(b.to_vec()).unwrap())
}

/// Rebuild the request with the C accessors only, as a host would.
fn read_request(request: *const KernelHttpRequest) -> HostHttpRequest {
    unsafe {
        let count = kernel_http_request_header_count(request);
        let headers = (0..count)
            .map(|i| {
                (
                    c_str(kernel_http_request_header_name(request, i)).unwrap(),
                    c_str(kernel_http_request_header_value(request, i))
                        .unwrap()
                        .into_bytes(),
                )
            })
            .collect();
        assert!(kernel_http_request_header_name(request, count).is_null());
        assert!(kernel_http_request_header_value(request, count).is_null());
        let mut len = usize::MAX;
        let data = kernel_http_request_body(request, &mut len);
        let body = if len == 0 {
            assert!(data.is_null());
            Vec::new()
        } else {
            std::slice::from_raw_parts(data, len).to_vec()
        };
        HostHttpRequest {
            method: c_str(kernel_http_request_method(request)).unwrap(),
            url: c_str(kernel_http_request_url(request)).unwrap(),
            headers,
            body,
            timeout: Duration::from_millis(kernel_http_request_timeout_ms(request)),
        }
    }
}

/// Write a response with the C setters only, the body in 7-byte pieces from a
/// buffer that is overwritten after each write (so the kernel must copy).
fn write_response(response: *mut KernelHttpResponse, answer: &HostHttpResponse) {
    unsafe {
        assert_eq!(
            kernel_http_response_set_status(response, answer.status),
            KernelStatusCode::Success
        );
        for (name, value) in &answer.headers {
            let name = CString::new(name.clone()).unwrap();
            let value = CString::new(value.clone()).unwrap();
            assert_eq!(
                kernel_http_response_add_header(response, name.as_ptr(), value.as_ptr()),
                KernelStatusCode::Success
            );
        }
        let mut scratch = [0_u8; 7];
        for piece in answer.body.chunks(7) {
            scratch[..piece.len()].copy_from_slice(piece);
            assert_eq!(
                kernel_http_response_write_body(response, scratch.as_ptr(), piece.len()),
                KernelStatusCode::Success
            );
            scratch.fill(b'#');
        }
    }
}

fn last_error_message() -> String {
    let mut out = std::mem::MaybeUninit::<KernelError>::uninit();
    // SAFETY: `out` is writable; the message pointer is read before the next call.
    unsafe {
        assert!(kernel_get_last_error(out.as_mut_ptr()));
        c_str(out.assume_init().message).unwrap_or_default()
    }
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

/// AC-5: NULL config or callback is `InvalidArgument` and never releases;
/// replacing the callback and freeing an unopened config release once each.
#[test]
fn http_callback_release_on_replace_and_free() {
    let first = Probe::new(|_, _| 0);
    let second = Probe::new(|_, _| 0);
    unsafe {
        assert_eq!(
            kernel_session_config_set_http_callback(
                std::ptr::null_mut(),
                Some(probe_call),
                Some(probe_release),
                first.user_data(),
            ),
            KernelStatusCode::InvalidArgument
        );
        let config = new_config();
        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                None,
                Some(probe_release),
                first.user_data()
            ),
            KernelStatusCode::InvalidArgument
        );
        assert!(last_error_message().contains("callback must not be null"));
        assert_eq!(
            first.releases.load(Ordering::SeqCst),
            0,
            "rejected calls do not release"
        );

        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                Some(probe_call),
                Some(probe_release),
                first.user_data()
            ),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                Some(probe_call),
                Some(probe_release),
                second.user_data()
            ),
            KernelStatusCode::Success
        );
        assert_eq!(
            first.releases.load(Ordering::SeqCst),
            1,
            "replacing releases the old user_data"
        );
        assert_eq!(second.releases.load(Ordering::SeqCst), 0);
        kernel_session_config_free(config);
        assert_eq!(
            second.releases.load(Ordering::SeqCst),
            1,
            "freeing an unopened config releases"
        );
        assert_eq!(first.releases.load(Ordering::SeqCst), 1);
        assert_eq!(
            first.calls.load(Ordering::SeqCst) + second.calls.load(Ordering::SeqCst),
            0
        );
    }
}

/// AC-5: a session opened through the C ABI sends its requests to the
/// callback and releases `user_data` exactly once after close; a failed open
/// releases once too and carries the callback's error.
#[test]
fn http_callback_release_after_session_close_and_failed_open() {
    let recorder = Recorder::new(canned_workspace(
        "https://c-abi-host.invalid".into(),
        "sess-c-abi",
    ));
    let forward = Arc::clone(&recorder);
    let probe = Probe::new(move |request, response| {
        let request = read_request(request);
        match crate::client::host_http::HostHttpSender::send(&*forward, &request) {
            Ok(answer) => {
                write_response(response, &answer);
                0
            }
            Err(_) => 1,
        }
    });
    unsafe {
        let config = new_config();
        let host = CString::new("https://c-abi-host.invalid").unwrap();
        let warehouse = CString::new("wh").unwrap();
        let token = CString::new("dapi-not-a-real-token").unwrap();
        assert_eq!(
            kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr()),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_session_config_set_auth_pat(config, token.as_ptr()),
            KernelStatusCode::Success
        );
        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                Some(probe_call),
                Some(probe_release),
                probe.user_data()
            ),
            KernelStatusCode::Success
        );
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success,
            "{}",
            last_error_message()
        );
        assert!(recorder
            .routes()
            .contains(&"POST /api/2.0/sql/warehouses/wh/sessions".to_string()));
        assert_eq!(
            probe.releases.load(Ordering::SeqCst),
            0,
            "not released while the session is open"
        );
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        for _ in 0..200 {
            if probe.releases.load(Ordering::SeqCst) > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(
            probe.releases.load(Ordering::SeqCst),
            1,
            "released once after close"
        );
    }

    // A failing callback fails the open with its message and releases once. A
    // TLS failure is never retried, so the open fails on the first attempt.
    let failing = Probe::new(|_, response| unsafe {
        let message = CString::new("probe transport is down").unwrap();
        assert_eq!(
            kernel_http_response_set_error(response, 3, message.as_ptr()),
            KernelStatusCode::Success
        );
        1
    });
    unsafe {
        let config = new_config();
        let host = CString::new("https://c-abi-host.invalid").unwrap();
        let warehouse = CString::new("wh").unwrap();
        let token = CString::new("dapi-not-a-real-token").unwrap();
        kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr());
        kernel_session_config_set_auth_pat(config, token.as_ptr());
        kernel_session_config_set_http_callback(
            config,
            Some(probe_call),
            Some(probe_release),
            failing.user_data(),
        );
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_ne!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success
        );
        assert!(session.is_null());
        let message = last_error_message();
        assert!(message.contains("probe transport is down"), "{message}");
        assert_eq!(
            failing.calls.load(Ordering::SeqCst),
            1,
            "a TLS failure is not retried"
        );
        for _ in 0..200 {
            if failing.releases.load(Ordering::SeqCst) > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(
            failing.releases.load(Ordering::SeqCst),
            1,
            "a failed open releases once"
        );
    }
}

/// AC-5: the host owns TLS and proxying, so the kernel's TLS, revocation and
/// proxy settings neither apply to nor block a callback session. Settings that
/// fail a plain session's open before any request (revocation checking where
/// it is unsupported, an unsupported proxy scheme, a CA buffer with no
/// certificate) still let a callback session open through the callback.
#[test]
fn http_callback_session_ignores_kernel_tls_and_proxy_settings() {
    // A config whose kernel TLS and proxy settings cannot build a client.
    unsafe fn unusable_transport_config() -> *mut KernelSessionConfig {
        let config = new_config();
        let host = CString::new("https://c-abi-tls-host.invalid").unwrap();
        let warehouse = CString::new("wh").unwrap();
        let token = CString::new("dapi-not-a-real-token").unwrap();
        let proxy = CString::new("ftp://proxy.invalid:21").unwrap();
        let not_pem = b"not a certificate";
        for status in [
            kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr()),
            kernel_session_config_set_auth_pat(config, token.as_ptr()),
            kernel_session_config_set_tls_certificate_revocation(config, true, false),
            kernel_session_config_set_proxy(
                config,
                proxy.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
            ),
            kernel_session_config_set_tls_trusted_certs(config, not_pem.as_ptr(), not_pem.len()),
        ] {
            assert_eq!(status, KernelStatusCode::Success);
        }
        config
    }

    // Control: without a callback these settings fail the open before any
    // request, so existing validation is unchanged.
    unsafe {
        let config = unusable_transport_config();
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_ne!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success
        );
        // `kernel_session_open` consumes the config, even on failure.
        assert!(session.is_null());
    }

    let recorder = Recorder::new(canned_workspace(
        "https://c-abi-tls-host.invalid".into(),
        "sess-c-abi-tls",
    ));
    let forward = Arc::clone(&recorder);
    let probe = Probe::new(move |request, response| {
        let request = read_request(request);
        match crate::client::host_http::HostHttpSender::send(&*forward, &request) {
            Ok(answer) => {
                write_response(response, &answer);
                0
            }
            Err(_) => 1,
        }
    });
    unsafe {
        let config = unusable_transport_config();
        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                Some(probe_call),
                Some(probe_release),
                probe.user_data()
            ),
            KernelStatusCode::Success
        );
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success,
            "{}",
            last_error_message()
        );
        assert!(recorder
            .routes()
            .contains(&"POST /api/2.0/sql/warehouses/wh/sessions".to_string()));
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        for _ in 0..200 {
            if probe.releases.load(Ordering::SeqCst) > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(probe.releases.load(Ordering::SeqCst), 1);
    }
}

/// AC-5: a kernel mTLS client identity does not block a callback session on an
/// explicit `http://` endpoint, because the host owns TLS. The same
/// configuration without a callback is still rejected before any request.
#[test]
fn http_callback_session_ignores_kernel_mtls_identity_on_http_endpoint() {
    const HOST: &str = "http://c-abi-mtls-host.invalid";
    unsafe fn http_mtls_config() -> *mut KernelSessionConfig {
        let config = new_config();
        let host = CString::new(HOST).unwrap();
        let warehouse = CString::new("wh").unwrap();
        let token = CString::new("dapi-not-a-real-token").unwrap();
        let cert = b"-----BEGIN CERTIFICATE-----\nnot-a-cert\n-----END CERTIFICATE-----\n";
        let key = format!(
            "-----BEGIN {} KEY-----\nnot-a-key\n-----END {} KEY-----\n",
            "PRIVATE", "PRIVATE"
        )
        .into_bytes();
        for status in [
            kernel_session_config_set_warehouse(config, host.as_ptr(), warehouse.as_ptr()),
            kernel_session_config_set_auth_pat(config, token.as_ptr()),
            kernel_session_config_set_tls_client_certificate(
                config,
                cert.as_ptr(),
                cert.len(),
                key.as_ptr(),
                key.len(),
            ),
        ] {
            assert_eq!(status, KernelStatusCode::Success);
        }
        config
    }

    // Control: without a callback the plaintext mTLS endpoint is rejected.
    unsafe {
        let config = http_mtls_config();
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::InvalidArgument
        );
        assert!(session.is_null());
        let message = last_error_message();
        assert!(
            message.contains("mTLS client identity requires an HTTPS endpoint"),
            "{message}"
        );
    }

    let recorder = Recorder::new(canned_workspace(HOST.into(), "sess-c-abi-mtls"));
    let forward = Arc::clone(&recorder);
    let probe = Probe::new(move |request, response| {
        let request = read_request(request);
        match crate::client::host_http::HostHttpSender::send(&*forward, &request) {
            Ok(answer) => {
                write_response(response, &answer);
                0
            }
            Err(_) => 1,
        }
    });
    unsafe {
        let config = http_mtls_config();
        assert_eq!(
            kernel_session_config_set_http_callback(
                config,
                Some(probe_call),
                Some(probe_release),
                probe.user_data()
            ),
            KernelStatusCode::Success
        );
        let mut session: *mut kernel_session_t = std::ptr::null_mut();
        assert_eq!(
            kernel_session_open(config, &mut session),
            KernelStatusCode::Success,
            "{}",
            last_error_message()
        );
        assert!(recorder
            .routes()
            .contains(&"POST /api/2.0/sql/warehouses/wh/sessions".to_string()));
        assert_eq!(kernel_session_close(session), KernelStatusCode::Success);
        for _ in 0..200 {
            if probe.releases.load(Ordering::SeqCst) > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(probe.releases.load(Ordering::SeqCst), 1);
    }
}

/// AC-5: the callback sees every request field through the accessors, the
/// accessors are bounds- and NULL-checked, and the kernel copies the response
/// before the callback returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn http_callback_copies_request_and_response() {
    unsafe {
        assert!(kernel_http_request_method(std::ptr::null()).is_null());
        assert!(kernel_http_request_url(std::ptr::null()).is_null());
        assert_eq!(kernel_http_request_header_count(std::ptr::null()), 0);
        assert!(kernel_http_request_header_name(std::ptr::null(), 0).is_null());
        let mut len = 9;
        assert!(kernel_http_request_body(std::ptr::null(), &mut len).is_null());
        assert_eq!(len, 0);
        assert_eq!(kernel_http_request_timeout_ms(std::ptr::null()), 0);
        assert_eq!(
            kernel_http_response_set_status(std::ptr::null_mut(), 200),
            KernelStatusCode::InvalidArgument
        );
    }
    let seen = Arc::new(Mutex::new(None));
    let record = Arc::clone(&seen);
    let probe = Probe::new(move |request, response| {
        *record.lock().unwrap() = Some(read_request(request));
        write_response(
            response,
            &HostHttpResponse {
                status: 201,
                headers: vec![(b"content-type".to_vec(), b"application/json".to_vec())],
                body: br#"{"answer":"copied across several writes"}"#.to_vec(),
                ..Default::default()
            },
        );
        0
    });
    let sender = HostSender::new(Arc::new(probe.callback()));
    let mut request = bare_request(reqwest::Method::PUT, "https://copy.invalid/a/b?c=d");
    request.headers_mut().insert("x-one", "1".parse().unwrap());
    request.headers_mut().insert("x-two", "2".parse().unwrap());
    *request.timeout_mut() = Some(Duration::from_millis(2500));
    *request.body_mut() = Some("request body".into());
    let response = sender
        .send_reqwest(request, "Agent/1", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(
        response.text().await.unwrap(),
        r#"{"answer":"copied across several writes"}"#
    );
    let seen = seen.lock().unwrap().clone().unwrap();
    assert_eq!(seen.method, "PUT");
    assert_eq!(seen.url, "https://copy.invalid/a/b?c=d");
    assert_eq!(seen.body, b"request body");
    crate::client::host_http::assert_host_deadline(seen.timeout, Duration::from_millis(2500));
    let mut headers: Vec<_> = seen
        .headers
        .iter()
        .map(|(n, v)| format!("{n}: {}", String::from_utf8_lossy(v)))
        .collect();
    headers.sort();
    assert_eq!(
        headers,
        ["accept: */*", "user-agent: Agent/1", "x-one: 1", "x-two: 2"]
    );
    drop(sender);
    assert_eq!(
        probe.releases.load(Ordering::SeqCst),
        1,
        "dropping the last sender releases"
    );
}

/// AC-5 / AC-3: error kinds from `set_error`, a non-zero return without it
/// (`Other`), and invalid setter input, which also fails the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn http_callback_error_kinds_and_invalid_input() {
    // (case, what the callback does, expected outcome)
    type Act = fn(*mut KernelHttpResponse) -> i32;
    let cases: [(&str, Act, &str); 10] = [
        (
            "permanent kind",
            |r| unsafe {
                let m = CString::new("no such host").unwrap();
                assert_eq!(
                    kernel_http_response_set_error(r, 4, m.as_ptr()),
                    KernelStatusCode::Success
                );
                1
            },
            "custom HTTP transport permanent error: no such host",
        ),
        (
            // An invalid status is not forgiven by a valid one set afterwards.
            "bad status then good",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_status(r, 700),
                    KernelStatusCode::InvalidArgument
                );
                assert_eq!(
                    kernel_http_response_set_status(r, 200),
                    KernelStatusCode::Success
                );
                0
            },
            "invalid response: status 700 is outside 100-599",
        ),
        (
            "NULL header value",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_status(r, 200),
                    KernelStatusCode::Success
                );
                let n = CString::new("x-a").unwrap();
                assert_eq!(
                    kernel_http_response_add_header(r, n.as_ptr(), std::ptr::null()),
                    KernelStatusCode::InvalidArgument
                );
                0
            },
            "invalid response: a header had a NULL name or value",
        ),
        (
            "no set_error",
            |_| 7,
            "custom HTTP transport request error: callback returned status 7",
        ),
        (
            "tls kind",
            |r| unsafe {
                // The URL's user info and presigned query do not reach the error.
                let m = CString::new(
                    "certificate rejected for https://user:pw@storage.invalid/f?sig=SECRET#x",
                )
                .unwrap();
                assert_eq!(
                    kernel_http_response_set_error(r, 3, m.as_ptr()),
                    KernelStatusCode::Success
                );
                1
            },
            "custom HTTP transport TLS error: certificate rejected for https://storage.invalid/f",
        ),
        (
            "unknown kind",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_error(r, 9, std::ptr::null()),
                    KernelStatusCode::InvalidArgument
                );
                1
            },
            "custom HTTP transport request error: the callback reported no detail",
        ),
        (
            "bad status",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_status(r, 700),
                    KernelStatusCode::InvalidArgument
                );
                0
            },
            "status 700 is outside 100-599",
        ),
        (
            "CR LF header",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_status(r, 200),
                    KernelStatusCode::Success
                );
                let n = CString::new("x-a").unwrap();
                let v = CString::new("a\r\nX-Injected: 1").unwrap();
                assert_eq!(
                    kernel_http_response_add_header(r, n.as_ptr(), v.as_ptr()),
                    KernelStatusCode::InvalidArgument
                );
                0
            },
            "invalid value for header x-a",
        ),
        (
            "no status",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_write_body(r, std::ptr::null(), 0),
                    KernelStatusCode::Success
                );
                0
            },
            "no status was set",
        ),
        (
            // A callback that ignores the failed write and reports success must
            // not produce a truncated 200.
            "NULL body data",
            |r| unsafe {
                assert_eq!(
                    kernel_http_response_set_status(r, 200),
                    KernelStatusCode::Success
                );
                assert_eq!(
                    kernel_http_response_write_body(r, b"ab".as_ptr(), 2),
                    KernelStatusCode::Success
                );
                assert_eq!(
                    kernel_http_response_write_body(r, std::ptr::null(), 3),
                    KernelStatusCode::InvalidArgument
                );
                0
            },
            "invalid response: a body write had NULL data",
        ),
    ];
    for (name, act, expected) in cases {
        let probe = Probe::new(move |_, response| act(response));
        let sender = HostSender::new(Arc::new(probe.callback()));
        let request = bare_request(reqwest::Method::GET, "https://kinds.invalid/");
        let error = sender
            .send_reqwest(request, "Agent/1", Duration::from_secs(5))
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains(expected), "{name}: {text}");
        assert!(!text.contains("X-Injected"), "{name}: value echoed");
        if name == "tls kind" {
            assert!(
                matches!(error, crate::client::host_http::SendError::Host(ref e) if e.kind == HostErrorKind::Tls)
            );
        }
    }
}

/// AC-5: the callback runs off the async workers and may run concurrently.
/// With a single runtime worker, two calls that each wait for the other only
/// finish if both run at once on other threads.
#[test]
fn http_callback_concurrent_calls() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let gate = Arc::new((Mutex::new(0_usize), Condvar::new()));
    let inside = Arc::clone(&gate);
    let probe = Probe::new(move |_, response| {
        let (count, ready) = &*inside;
        let mut entered = count.lock().unwrap();
        *entered += 1;
        ready.notify_all();
        let (entered, wait) = ready
            .wait_timeout_while(entered, Duration::from_secs(10), |n| *n < 2)
            .unwrap();
        let status = if wait.timed_out() { 504 } else { 200 };
        drop(entered);
        write_response(
            response,
            &HostHttpResponse {
                status,
                ..Default::default()
            },
        );
        0
    });
    let sender = HostSender::new(Arc::new(probe.callback()));
    let statuses = runtime.block_on(async {
        let calls = (0..2).map(|_| {
            let sender = sender.clone();
            tokio::spawn(async move {
                let request = bare_request(reqwest::Method::GET, "https://concurrent.invalid/");
                sender
                    .send_reqwest(request, "Agent/1", Duration::from_secs(30))
                    .await
                    .unwrap()
                    .status()
                    .as_u16()
            })
        });
        futures::future::join_all(calls).await
    });
    let statuses: Vec<u16> = statuses.into_iter().map(Result::unwrap).collect();
    assert_eq!(
        statuses,
        [200, 200],
        "both calls overlapped off the single async worker"
    );
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
}
