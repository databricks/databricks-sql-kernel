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

//! Host HTTP callback over the C ABI: the request a [`KernelHttpCallback`]
//! reads through the `kernel_http_request_*` accessors and the response it
//! fills through the `kernel_http_response_*` setters. Registered with
//! `kernel_session_config_set_http_callback`.

use super::KernelStatusCode;
use crate::client::host_http::{
    redact_urls, HostErrorKind, HostHttpError, HostHttpRequest, HostHttpResponse, HostHttpSender,
};
use crate::kernel_error::Error;
use std::ffi::{c_char, c_void, CStr, CString};

/// One request for a [`KernelHttpCallback`]. Kernel-owned; every pointer the
/// accessors return is valid only while the callback runs.
pub struct KernelHttpRequest {
    method: CString,
    url: CString,
    headers: Vec<(CString, CString)>,
    body: Vec<u8>,
    timeout_ms: u64,
}

/// The response a [`KernelHttpCallback`] fills. Kernel-owned; valid only while
/// the callback runs.
#[derive(Default)]
pub struct KernelHttpResponse {
    response: HostHttpResponse,
    error: Option<HostHttpError>,
}

/// Host callback that performs one HTTP request.
///
/// It reads the request with the `kernel_http_request_*` accessors, performs
/// it, fills `response` with `kernel_http_response_*` and returns `0`. Any
/// other return fails the attempt; the callback may first describe the failure
/// with [`kernel_http_response_set_error`], whose kind decides the retry.
pub type KernelHttpCallback = unsafe extern "C" fn(
    user_data: *mut c_void,
    request: *const KernelHttpRequest,
    response: *mut KernelHttpResponse,
) -> i32;

/// Optional host callback that releases `user_data` once the kernel no longer
/// needs it: when the session is closed and dropped, when the config is freed
/// without opening, or when a later `set_http_callback` call replaces it.
pub type KernelHttpReleaseCallback = unsafe extern "C" fn(user_data: *mut c_void);

/// The callback registered by `kernel_session_config_set_http_callback`.
pub(crate) struct HttpCallback {
    callback: KernelHttpCallback,
    release: Option<KernelHttpReleaseCallback>,
    user_data: *mut c_void,
}

// SAFETY: the setter's contract requires the callback and `user_data` to be
// usable from any thread; the kernel never dereferences `user_data` itself.
unsafe impl Send for HttpCallback {}
unsafe impl Sync for HttpCallback {}

impl HttpCallback {
    pub(crate) fn new(
        callback: KernelHttpCallback,
        release: Option<KernelHttpReleaseCallback>,
        user_data: *mut c_void,
    ) -> Self {
        Self {
            callback,
            release,
            user_data,
        }
    }
}

impl Drop for HttpCallback {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: called once, after the last use of `user_data`.
            unsafe { release(self.user_data) };
        }
    }
}

impl HostHttpSender for HttpCallback {
    fn send(&self, request: &HostHttpRequest) -> Result<HostHttpResponse, HostHttpError> {
        let request = KernelHttpRequest::new(request)?;
        let mut out = KernelHttpResponse::default();
        // SAFETY: the host's callback contract; `request` and `out` outlive the call.
        let status = unsafe { (self.callback)(self.user_data, &request, &mut out) };
        if status != 0 {
            return Err(out.error.unwrap_or_else(|| HostHttpError {
                kind: HostErrorKind::Other,
                message: format!("callback returned status {status}"),
            }));
        }
        Ok(out.response)
    }
}

impl KernelHttpRequest {
    fn new(request: &HostHttpRequest) -> Result<Self, HostHttpError> {
        // Kernel-built requests never hold NUL; a failure here is a kernel bug,
        // reported rather than truncated.
        let c = |what: &str, bytes: Vec<u8>| {
            CString::new(bytes).map_err(|_| HostHttpError {
                kind: HostErrorKind::Other,
                message: format!("the request {what} contains NUL"),
            })
        };
        let headers = request
            .headers
            .iter()
            .map(|(name, value)| {
                Ok((
                    c("header name", name.clone().into_bytes())?,
                    c("header value", value.clone())?,
                ))
            })
            .collect::<Result<Vec<_>, HostHttpError>>()?;
        Ok(Self {
            method: c("method", request.method.clone().into_bytes())?,
            url: c("URL", request.url.clone().into_bytes())?,
            headers,
            body: request.body.clone(),
            // A sub-millisecond deadline still reaches the host as a deadline.
            timeout_ms: u64::try_from(request.timeout.as_millis())
                .unwrap_or(u64::MAX)
                .max(1),
        })
    }
}

/// The request method (`GET`, `POST`, ...), or NULL for a NULL request.
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_method(
    request: *const KernelHttpRequest,
) -> *const c_char {
    request
        .as_ref()
        .map_or(std::ptr::null(), |r| r.method.as_ptr())
}

/// The full request URL, query included, or NULL for a NULL request.
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_url(
    request: *const KernelHttpRequest,
) -> *const c_char {
    request
        .as_ref()
        .map_or(std::ptr::null(), |r| r.url.as_ptr())
}

/// The number of request headers (0 for a NULL request).
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_header_count(
    request: *const KernelHttpRequest,
) -> usize {
    request.as_ref().map_or(0, |r| r.headers.len())
}

/// The name of header `index`, or NULL when `index` is out of range.
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_header_name(
    request: *const KernelHttpRequest,
    index: usize,
) -> *const c_char {
    request
        .as_ref()
        .and_then(|r| r.headers.get(index))
        .map_or(std::ptr::null(), |(name, _)| name.as_ptr())
}

/// The value of header `index`, or NULL when `index` is out of range.
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_header_value(
    request: *const KernelHttpRequest,
    index: usize,
) -> *const c_char {
    request
        .as_ref()
        .and_then(|r| r.headers.get(index))
        .map_or(std::ptr::null(), |(_, value)| value.as_ptr())
}

/// The request body. Writes its length to `*len` (when `len` is non-null) and
/// returns NULL for an empty body or a NULL request.
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback; `len`
/// must be null or writable.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_body(
    request: *const KernelHttpRequest,
    len: *mut usize,
) -> *const u8 {
    let body = request.as_ref().map_or(&[][..], |r| r.body.as_slice());
    if let Some(len) = len.as_mut() {
        *len = body.len();
    }
    if body.is_empty() {
        std::ptr::null()
    } else {
        body.as_ptr()
    }
}

/// The deadline for the whole request, response body included, in
/// milliseconds. Always at least 1 (0 for a NULL request).
///
/// # Safety
/// `request` must be null or the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_request_timeout_ms(request: *const KernelHttpRequest) -> u64 {
    request.as_ref().map_or(0, |r| r.timeout_ms)
}

/// Set the response status. A status outside 100-599 returns `InvalidArgument`
/// and fails the request.
///
/// # Safety
/// `response` must be the pointer passed to the running callback.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_response_set_status(
    response: *mut KernelHttpResponse,
    status: i32,
) -> KernelStatusCode {
    on_response(response, |r| {
        r.response.status = status;
        if (100..=599).contains(&status) {
            Ok(())
        } else {
            // Latched, so the request fails if the callback ignores this return
            // code, even if it sets a valid status afterwards.
            if r.response.invalid.is_none() {
                r.response.invalid = Some(format!("status {status} is outside 100-599"));
            }
            Err(Error::invalid_argument()
                .message(format!("HTTP status {status} is outside 100-599")))
        }
    })
}

/// Add one response header. Both strings are copied. A name or value that is
/// not valid HTTP (CR and LF included) returns `InvalidArgument` and fails the
/// request.
///
/// # Safety
/// `response` must be the pointer passed to the running callback; `name` and
/// `value` must be NUL-terminated C strings.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_response_add_header(
    response: *mut KernelHttpResponse,
    name: *const c_char,
    value: *const c_char,
) -> KernelStatusCode {
    on_response(response, |r| {
        let (Some(name), Some(value)) = (c_bytes(name), c_bytes(value)) else {
            // Latched, so the request fails if the callback ignores this return code.
            if r.response.invalid.is_none() {
                r.response.invalid = Some("a header had a NULL name or value".to_string());
            }
            return Err(Error::invalid_argument().message("name and value must not be null"));
        };
        let valid = http::HeaderName::from_bytes(name).is_ok()
            && http::HeaderValue::from_bytes(value).is_ok();
        // Kept even when invalid, so the request fails if the callback ignores
        // this return code.
        r.response.headers.push((name.to_vec(), value.to_vec()));
        if valid {
            Ok(())
        } else {
            Err(Error::invalid_argument().message("invalid HTTP header name or value"))
        }
    })
}

/// Append `len` bytes to the response body. May be called many times; the
/// bytes are copied. The body must be decoded: a response with a
/// `Content-Encoding` other than `identity` fails the request. NULL `data`
/// with a non-zero `len` returns `InvalidArgument` and fails the request.
///
/// # Safety
/// `response` must be the pointer passed to the running callback; `data` must
/// point to `len` readable bytes (it may be NULL when `len` is 0).
#[no_mangle]
pub unsafe extern "C" fn kernel_http_response_write_body(
    response: *mut KernelHttpResponse,
    data: *const u8,
    len: usize,
) -> KernelStatusCode {
    on_response(response, |r| {
        if len == 0 {
            return Ok(());
        }
        if data.is_null() {
            // Latched, so the request fails (instead of returning a truncated
            // body) if the callback ignores this return code.
            if r.response.invalid.is_none() {
                r.response.invalid = Some("a body write had NULL data".to_string());
            }
            return Err(Error::invalid_argument().message("data must not be null"));
        }
        r.response
            .body
            .extend_from_slice(std::slice::from_raw_parts(data, len));
        Ok(())
    })
}

/// Describe why the callback is about to return non-zero. `kind` is one of the
/// `KernelHttpErrorKind` values and decides the retry; `message` (may be NULL)
/// becomes part of the request's error and is copied. Do not include
/// credentials; the kernel removes the user info, query and fragment of URLs
/// in it.
///
/// # Safety
/// `response` must be the pointer passed to the running callback; `message`
/// must be null or a NUL-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn kernel_http_response_set_error(
    response: *mut KernelHttpResponse,
    kind: i32,
    message: *const c_char,
) -> KernelStatusCode {
    on_response(response, |r| {
        let known = match kind {
            0 => Some(HostErrorKind::Other),
            1 => Some(HostErrorKind::Connect),
            2 => Some(HostErrorKind::Timeout),
            3 => Some(HostErrorKind::Tls),
            4 => Some(HostErrorKind::Permanent),
            _ => None,
        };
        // The message reaches kernel errors and logs, so URLs in it lose their
        // user info and query, as the kernel's own client's errors do.
        let message = c_bytes(message)
            .map(|m| redact_urls(&String::from_utf8_lossy(m)))
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| "the callback reported no detail".to_string());
        r.error = Some(HostHttpError {
            kind: known.unwrap_or(HostErrorKind::Other),
            message,
        });
        match known {
            Some(_) => Ok(()),
            None => {
                Err(Error::invalid_argument().message(format!("unknown HTTP error kind {kind}")))
            }
        }
    })
}

/// The bytes of a C string, or `None` for NULL.
///
/// # Safety
/// `ptr` must be null or a NUL-terminated C string.
unsafe fn c_bytes<'a>(ptr: *const c_char) -> Option<&'a [u8]> {
    (!ptr.is_null()).then(|| CStr::from_ptr(ptr).to_bytes())
}

/// Shared body of the `kernel_http_response_*` functions.
///
/// # Safety
/// `response` must be null or the pointer passed to the running callback.
unsafe fn on_response(
    response: *mut KernelHttpResponse,
    f: impl FnOnce(&mut KernelHttpResponse) -> Result<(), Error>,
) -> KernelStatusCode {
    super::catch_ffi(|| {
        let result = match response.as_mut() {
            Some(r) => f(r),
            None => Err(Error::invalid_argument().message("response must not be null")),
        };
        match result {
            Ok(()) => KernelStatusCode::Success,
            Err(e) => crate::c_abi::error::store_and_code(e),
        }
    })
}

#[cfg(test)]
#[path = "http_callback_tests.rs"]
mod tests;
