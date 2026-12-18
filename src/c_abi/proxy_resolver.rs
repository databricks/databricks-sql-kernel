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

//! Host proxy resolver over the C ABI: the callback registered with
//! `kernel_session_config_set_proxy_resolver` answers, for each destination,
//! through the `kernel_proxy_answer_*` setters. See
//! [`crate::client::proxy_resolver`] for how the answer is applied.

use super::KernelStatusCode;
use crate::client::proxy_resolver::{ProxyDecision, ResolveProxy};
use crate::kernel_error::Error;
use std::ffi::{c_char, c_void, CStr, CString};

/// The answer a [`KernelProxyResolverCallback`] fills. Kernel-owned; valid only
/// while the callback runs.
#[derive(Default)]
pub struct KernelProxyAnswer {
    answer: Option<ProxyDecision>,
    /// Setter calls, valid or not. Exactly one valid call routes the request.
    calls: usize,
    invalid: bool,
}

/// Host callback that decides the route to `url` (`scheme://host[:port]/`):
/// it calls exactly one of `kernel_proxy_answer_set_direct`, `_set_proxy` or
/// `_set_refusal` and returns `0`. Anything else refuses the destination.
pub type KernelProxyResolverCallback = unsafe extern "C" fn(
    user_data: *mut c_void,
    url: *const c_char,
    answer: *mut KernelProxyAnswer,
) -> i32;

/// Optional host callback that releases `user_data` once the kernel no longer
/// needs it: when the session is closed and dropped, when the config is freed
/// or the open fails, or when a later `set_proxy_resolver` call replaces it.
pub type KernelProxyResolverReleaseCallback = unsafe extern "C" fn(user_data: *mut c_void);

/// The callback registered by `kernel_session_config_set_proxy_resolver`.
pub(crate) struct ProxyResolverCallback {
    callback: KernelProxyResolverCallback,
    release: Option<KernelProxyResolverReleaseCallback>,
    user_data: *mut c_void,
}

// SAFETY: the setter's contract requires the callback and `user_data` to be
// usable from any thread; the kernel never dereferences `user_data` itself.
unsafe impl Send for ProxyResolverCallback {}
unsafe impl Sync for ProxyResolverCallback {}

impl ProxyResolverCallback {
    pub(crate) fn new(
        callback: KernelProxyResolverCallback,
        release: Option<KernelProxyResolverReleaseCallback>,
        user_data: *mut c_void,
    ) -> Self {
        Self {
            callback,
            release,
            user_data,
        }
    }
}

impl Drop for ProxyResolverCallback {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: called once, after the last use of `user_data`.
            unsafe { release(self.user_data) };
        }
    }
}

impl ResolveProxy for ProxyResolverCallback {
    fn resolve(&self, destination: &str) -> ProxyDecision {
        let refuse = |reason: &str| ProxyDecision::Refuse(reason.to_string());
        let Ok(url) = CString::new(destination) else {
            return refuse("the destination contains NUL");
        };
        let mut answer = KernelProxyAnswer::default();
        // SAFETY: the host's callback contract; `url` and `answer` outlive the call.
        let status = unsafe { (self.callback)(self.user_data, url.as_ptr(), &mut answer) };
        match answer {
            _ if status != 0 => match answer.answer {
                Some(ProxyDecision::Refuse(reason)) if !answer.invalid && answer.calls == 1 => {
                    ProxyDecision::Refuse(reason)
                }
                _ => refuse(&format!("the proxy resolver returned {status}")),
            },
            KernelProxyAnswer { invalid: true, .. } => {
                refuse("the proxy resolver set an invalid answer")
            }
            KernelProxyAnswer { calls: 0, .. } => refuse("the proxy resolver gave no answer"),
            KernelProxyAnswer {
                calls: 1,
                answer: Some(decision),
                ..
            } => decision,
            _ => refuse("the proxy resolver gave more than one answer"),
        }
    }
}

/// Route the destination directly.
///
/// # Safety
/// `answer` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_proxy_answer_set_direct(
    answer: *mut KernelProxyAnswer,
) -> KernelStatusCode {
    on_answer(answer, |a| {
        a.answer = Some(ProxyDecision::Direct);
        Ok(())
    })
}

/// Route the destination through `proxy_url` (`http`, `https`, `socks4`,
/// `socks4a`, `socks5` or `socks5h`, credentials as URL userinfo). Copied.
///
/// # Safety
/// `answer` must be null or the pointer passed to the running callback;
/// `proxy_url` must be null or a NUL-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn kernel_proxy_answer_set_proxy(
    answer: *mut KernelProxyAnswer,
    proxy_url: *const c_char,
) -> KernelStatusCode {
    on_answer(answer, |a| {
        a.answer = Some(ProxyDecision::Proxy(answer_text(proxy_url, "proxy_url")?));
        Ok(())
    })
}

/// Refuse the destination; `reason` becomes part of the request's error and is
/// copied. It must not contain credentials.
///
/// # Safety
/// `answer` must be null or the pointer passed to the running callback;
/// `reason` must be null or a NUL-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn kernel_proxy_answer_set_refusal(
    answer: *mut KernelProxyAnswer,
    reason: *const c_char,
) -> KernelStatusCode {
    on_answer(answer, |a| {
        a.answer = Some(ProxyDecision::Refuse(answer_text(reason, "reason")?));
        Ok(())
    })
}

/// A copied answer string: not null, UTF-8, and without CR or LF.
///
/// # Safety
/// `ptr` must be null or a NUL-terminated C string.
unsafe fn answer_text(ptr: *const c_char, what: &str) -> Result<String, Error> {
    if ptr.is_null() {
        return Err(Error::invalid_argument().message(format!("{what} must not be null")));
    }
    let text = CStr::from_ptr(ptr)
        .to_str()
        .map_err(|_| Error::invalid_argument().message(format!("{what} is not valid UTF-8")))?;
    if text.contains(['\r', '\n']) {
        return Err(Error::invalid_argument().message(format!("{what} contains CR or LF")));
    }
    Ok(text.to_string())
}

/// Shared body of the `kernel_proxy_answer_*` setters. Every call counts, and
/// a rejected one makes the answer a refusal.
///
/// # Safety
/// `answer` must be null or the pointer passed to the running callback.
unsafe fn on_answer(
    answer: *mut KernelProxyAnswer,
    f: impl FnOnce(&mut KernelProxyAnswer) -> Result<(), Error>,
) -> KernelStatusCode {
    super::catch_ffi(|| {
        let Some(a) = answer.as_mut() else {
            return crate::c_abi::error::store_and_code(
                Error::invalid_argument().message("answer must not be null"),
            );
        };
        a.calls += 1;
        match f(a) {
            Ok(()) => KernelStatusCode::Success,
            Err(e) => {
                a.invalid = true;
                crate::c_abi::error::store_and_code(e)
            }
        }
    })
}

#[cfg(test)]
#[path = "proxy_resolver_tests.rs"]
mod tests;
