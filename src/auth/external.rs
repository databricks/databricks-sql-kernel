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

//! [`AuthConfig::External`](crate::AuthConfig::External): a host-supplied
//! credentials provider.
//!
//! The provider runs once per authenticated request, with no kernel cache; the
//! host's own wrapper decides caching and refresh. It is not wrapped by the
//! kernel's token-federation exchange. Its headers are validated before they
//! reach the wire, and an error fails the request without a retry.

use super::AuthProvider;
use crate::config::TokenProvider;
use crate::kernel_error::{Error, Result};
use std::sync::Mutex;
use tokio::runtime::{Handle as RuntimeHandle, RuntimeFlavor};

/// Headers the kernel sets itself. A provider cannot override them.
const KERNEL_MANAGED_HEADERS: [&str; 8] = [
    "user-agent",
    "content-type",
    "content-length",
    "host",
    "transfer-encoding",
    "connection",
    "accept-encoding",
    "x-databricks-org-id",
];

type Headers = Vec<(String, String)>;

/// Adapts a [`TokenProvider`] to the kernel's per-request [`AuthProvider`].
pub(crate) struct ExternalAuthProvider {
    provider: Box<dyn TokenProvider>,
    /// Captured at session open so the sync `AuthProvider` methods can drive
    /// the provider's async `headers()`.
    runtime_handle: RuntimeHandle,
    /// Headers from the session-open [`preflight`](AuthProvider::preflight),
    /// handed to the next request so it does not call the provider again.
    primed: Mutex<Option<Headers>>,
}

impl std::fmt::Debug for ExternalAuthProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExternalAuthProvider(<token provider>)")
    }
}

impl ExternalAuthProvider {
    /// Must be called inside a tokio runtime (`Session::open`).
    pub(crate) fn new(provider: Box<dyn TokenProvider>) -> Self {
        Self {
            provider,
            runtime_handle: RuntimeHandle::current(),
            primed: Mutex::new(None),
        }
    }

    fn primed(&self) -> std::sync::MutexGuard<'_, Option<Headers>> {
        self.primed.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Awaits the provider once on the caller's runtime and validates what it
    /// returned. Used by every kernel request, so the caller's runtime keeps
    /// running other tasks while the provider waits.
    async fn call_provider_async(&self) -> Result<Headers> {
        checked(self.provider.headers().await)
    }

    /// Synchronous [`call_provider_async`](Self::call_provider_async), for the
    /// sync [`AuthProvider`] methods only.
    fn call_provider(&self) -> Result<Headers> {
        let fut = self.provider.headers();
        let multi_thread =
            |handle: &RuntimeHandle| matches!(handle.runtime_flavor(), RuntimeFlavor::MultiThread);
        let result = match RuntimeHandle::try_current() {
            Ok(handle) if multi_thread(&handle) => {
                tokio::task::block_in_place(|| self.runtime_handle.block_on(fut))
            }
            Err(_) if multi_thread(&self.runtime_handle) => self.runtime_handle.block_on(fut),
            // A current-thread runtime is driven only by the thread blocked
            // here, so a provider awaiting its timers or I/O would never
            // finish. Drive the provider on a helper thread with its own
            // runtime instead. Work the provider awaits on the blocked
            // runtime cannot progress here; the async path has no such limit.
            _ => block_on_helper_thread(fut),
        };
        checked(result)
    }
}

/// Maps a provider error to `Unauthenticated` and validates the headers.
fn checked(result: Result<Headers>) -> Result<Headers> {
    let headers = result.map_err(|e| {
        Error::unauthenticated()
            .message(format!("Custom credentials provider failed: {}", e.message))
            .with_cause(e)
    })?;
    validate_headers(headers)
}

/// Runs `fut` to completion on a scoped thread with a fresh current-thread
/// runtime, and blocks the caller until it finishes. A panic in the provider
/// propagates to the caller, as it would with `block_on`.
fn block_on_helper_thread<F>(fut: F) -> Result<Headers>
where
    F: std::future::Future<Output = Result<Headers>> + Send,
{
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        Error::io().message(format!(
                            "Could not start a runtime for the custom credentials provider: {e}"
                        ))
                    })?
                    .block_on(fut)
            })
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// Rejects names and values that could split or smuggle a header, and drops
/// headers the kernel manages. Never logs values.
fn validate_headers(headers: Vec<(String, String)>) -> Result<Vec<(String, String)>> {
    let mut out = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err() {
            return Err(Error::unauthenticated().message(format!(
                "Custom credentials provider returned an invalid header name {name:?}"
            )));
        }
        if value.contains(['\r', '\n', '\0'])
            || reqwest::header::HeaderValue::from_str(&value).is_err()
        {
            return Err(Error::unauthenticated().message(format!(
                "Custom credentials provider returned an invalid value for header {name:?}"
            )));
        }
        if KERNEL_MANAGED_HEADERS
            .iter()
            .any(|managed| name.eq_ignore_ascii_case(managed))
        {
            crate::klog::debug!(
                header = %name,
                "ignoring a kernel-managed header from the custom credentials provider"
            );
            continue;
        }
        out.push((name, value));
    }
    Ok(out)
}

fn is_authorization(name: &str) -> bool {
    name.eq_ignore_ascii_case("authorization")
}

#[async_trait::async_trait]
impl AuthProvider for ExternalAuthProvider {
    fn get_auth_header(&self) -> Result<String> {
        self.request_headers()?
            .into_iter()
            .find(|(name, _)| is_authorization(name))
            .map(|(_, value)| value)
            .ok_or_else(|| {
                Error::unauthenticated()
                    .message("Custom credentials provider returned no Authorization header")
            })
    }

    fn extra_headers(&self) -> Result<Vec<(String, String)>> {
        Ok(self
            .request_headers()?
            .into_iter()
            .filter(|(name, _)| !is_authorization(name))
            .collect())
    }

    fn request_headers(&self) -> Result<Headers> {
        let primed = self.primed().take();
        match primed {
            Some(headers) => Ok(headers),
            None => self.call_provider(),
        }
    }

    async fn request_headers_async(&self) -> Result<Headers> {
        let primed = self.primed().take();
        match primed {
            Some(headers) => Ok(headers),
            None => self.call_provider_async().await,
        }
    }

    /// One provider call that fails the open on error, as for the other
    /// providers. Its headers go to the first request, so the provider runs
    /// exactly once per authenticated request.
    async fn preflight(&self) -> Result<()> {
        let headers = self.call_provider_async().await?;
        *self.primed() = Some(headers);
        Ok(())
    }
}

/// Placeholder left in `AuthConfig::External` after the session takes the
/// caller's provider. Never called.
pub(crate) struct ConsumedTokenProvider;

#[async_trait::async_trait]
impl TokenProvider for ConsumedTokenProvider {
    async fn token(&self) -> Result<String> {
        Err(Error::invalid_state().message("token provider was moved into the session"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct Fixed(Result<Vec<(String, String)>>, Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl TokenProvider for Fixed {
        async fn token(&self) -> Result<String> {
            unreachable!("headers() is overridden")
        }
        async fn headers(&self) -> Result<Vec<(String, String)>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.clone()
        }
    }

    struct TokenOnly;

    #[async_trait::async_trait]
    impl TokenProvider for TokenOnly {
        async fn token(&self) -> Result<String> {
            Ok("tok-1".to_string())
        }
    }

    /// Awaits a tokio timer before answering, like a provider doing I/O.
    struct Pending;

    #[async_trait::async_trait]
    impl TokenProvider for Pending {
        async fn token(&self) -> Result<String> {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok("tok-pending".to_string())
        }
    }

    fn pairs(list: &[(&str, &str)]) -> Headers {
        list.iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect()
    }

    fn provider(result: Result<Vec<(String, String)>>) -> (ExternalAuthProvider, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let p = ExternalAuthProvider::new(Box::new(Fixed(result, calls.clone())));
        (p, calls)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn token_only_provider_defaults_to_bearer_header() {
        let p = ExternalAuthProvider::new(Box::new(TokenOnly));
        assert_eq!(
            p.request_headers().unwrap(),
            pairs(&[("Authorization", "Bearer tok-1")])
        );
        assert_eq!(p.get_auth_header().unwrap(), "Bearer tok-1");
        assert!(p.extra_headers().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn request_headers_call_the_provider_once() {
        let (p, calls) = provider(Ok(pairs(&[
            ("Authorization", "Bearer a"),
            ("X-Ddf-Probe", "1"),
        ])));
        assert_eq!(
            p.request_headers().unwrap(),
            pairs(&[("Authorization", "Bearer a"), ("X-Ddf-Probe", "1")])
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn works_on_a_current_thread_runtime() {
        let (p, _) = provider(Ok(pairs(&[("Authorization", "Bearer a")])));
        assert_eq!(p.get_auth_header().unwrap(), "Bearer a");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn preflight_headers_serve_the_next_request_only() {
        let (p, calls) = provider(Ok(pairs(&[("Authorization", "Bearer a")])));
        p.preflight().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            p.request_headers().unwrap(),
            pairs(&[("Authorization", "Bearer a")])
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "first request reuses the preflight"
        );
        p.request_headers().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2, "later requests call again");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failing_preflight_calls_the_provider_once() {
        let (p, calls) = provider(Err(Error::io().message("host says no")));
        assert_eq!(
            p.preflight().await.unwrap_err().code,
            crate::ErrorCode::Unauthenticated
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            p.request_headers().is_err(),
            "nothing primed after a failure"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// A provider awaiting a tokio timer must finish on a current-thread
    /// runtime too. Run on a side thread so a regression fails the test
    /// instead of hanging it.
    #[test]
    fn current_thread_runtime_drives_a_pending_provider() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let got = rt
                .block_on(async { ExternalAuthProvider::new(Box::new(Pending)).get_auth_header() });
            let _ = tx.send(got);
        });
        let got = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("provider stalled the current-thread runtime");
        assert_eq!(got.unwrap(), "Bearer tok-pending");
    }

    /// Answers only through a task spawned on the caller's runtime.
    struct ViaCallerTask(tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<String>>);

    #[async_trait::async_trait]
    impl TokenProvider for ViaCallerTask {
        async fn token(&self) -> Result<String> {
            let (reply, answer) = tokio::sync::oneshot::channel();
            self.0
                .send(reply)
                .await
                .map_err(|_| Error::io().message("token task gone"))?;
            answer
                .await
                .map_err(|_| Error::io().message("token task dropped the reply"))
        }
    }

    /// A provider awaiting work scheduled on the caller's own current-thread
    /// runtime must finish on the request path (preflight and later
    /// requests). Bounded so a regression fails instead of hanging.
    #[test]
    fn current_thread_request_path_lets_the_caller_runtime_progress() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let got = rt.block_on(async {
                let (requests, mut inbox) =
                    tokio::sync::mpsc::channel::<tokio::sync::oneshot::Sender<String>>(1);
                tokio::spawn(async move {
                    let mut n = 0;
                    while let Some(reply) = inbox.recv().await {
                        n += 1;
                        let _ = reply.send(format!("tok-task-{n}"));
                    }
                });
                let p = ExternalAuthProvider::new(Box::new(ViaCallerTask(requests)));
                p.preflight().await?;
                let first = p.request_headers_async().await?;
                let second = p.request_headers_async().await?;
                Ok::<_, Error>((first, second))
            });
            let _ = tx.send(got);
        });
        let (first, second) = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("provider deadlocked the caller's current-thread runtime")
            .unwrap();
        assert_eq!(first, pairs(&[("Authorization", "Bearer tok-task-1")]));
        assert_eq!(second, pairs(&[("Authorization", "Bearer tok-task-2")]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn header_validation_cases() {
        // (provider headers, expected Ok headers or None for an error)
        let cases: Vec<(Headers, Option<Headers>)> = vec![
            (pairs(&[("X-Only", "1")]), Some(pairs(&[("X-Only", "1")]))),
            (
                pairs(&[
                    ("Authorization", "Bearer a"),
                    ("User-Agent", "evil"),
                    ("content-type", "text/plain"),
                    ("Host", "evil"),
                    ("Content-Length", "1"),
                    ("Transfer-Encoding", "chunked"),
                    ("Connection", "close"),
                    ("Accept-Encoding", "br"),
                    ("X-Databricks-Org-Id", "1"),
                ]),
                Some(pairs(&[("Authorization", "Bearer a")])),
            ),
            (
                pairs(&[("Authorization", "Bearer a\r\nX-Injected: 1")]),
                None,
            ),
            (pairs(&[("Authorization", "Bearer a\n")]), None),
            (pairs(&[("Authorization", "Bearer a\0")]), None),
            (pairs(&[("Bad Name", "1")]), None),
            (pairs(&[("Bad\r\nName", "1")]), None),
        ];
        for (input, expected) in cases {
            let (p, _) = provider(Ok(input.clone()));
            match (p.request_headers(), expected) {
                (Ok(got), Some(want)) => assert_eq!(got, want, "{input:?}"),
                (Err(e), None) => {
                    assert_eq!(e.code, crate::ErrorCode::Unauthenticated, "{input:?}");
                    assert!(
                        !e.message.contains("Bearer a"),
                        "value leaked: {}",
                        e.message
                    );
                }
                (got, want) => panic!("{input:?}: got {got:?}, want {want:?}"),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn provider_error_carries_the_host_message() {
        let (p, calls) = provider(Err(Error::io().message("host says no")));
        let err = p.request_headers().unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::Unauthenticated);
        assert!(err.message.contains("host says no"), "{}", err.message);
        assert!(!err.retryable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn missing_authorization_is_an_error_only_for_get_auth_header() {
        let (p, _) = provider(Ok(pairs(&[("X-Only", "1")])));
        assert_eq!(p.request_headers().unwrap(), pairs(&[("X-Only", "1")]));
        assert_eq!(
            p.get_auth_header().unwrap_err().code,
            crate::ErrorCode::Unauthenticated
        );
    }
}
