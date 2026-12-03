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

//! Proxy credentials (URL userinfo and explicit username/password) must not
//! appear in client errors or in `debug` logs, including the retry warnings
//! of a request through a dead SOCKS proxy.
//!
//! Its own test binary because it installs a global `tracing` subscriber
//! (see `presigned_url_logging.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use databricks_sql_kernel::client::http::{DatabricksHttpClient, HttpClientConfig, ProxyConfig};
use databricks_sql_kernel::client::retry::{build_retry_configs, RequestType, RetryConfig};

#[derive(Clone, Default)]
struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn proxy_credentials_stay_out_of_errors_and_logs() {
    let logs = CapturedLogs::default();
    let writer = logs.clone();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    )
    .expect("the only subscriber in this binary");

    // Nothing listens on a port whose listener was dropped.
    let dead = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let retry = RetryConfig {
        min_wait: Duration::from_millis(1),
        max_wait: Duration::from_millis(1),
        overall_timeout: Duration::from_secs(10),
        max_retries: 1,
        override_retryable_codes: None,
    };
    let secrets = ["url-user", "url-secret", "explicit-secret"];
    // (URL, explicit username/password)
    let cases = [
        (format!("socks5h://url-user:url-secret@{dead}"), None),
        (
            format!("socks5://url-user:url-secret@{dead}"),
            Some(("explicit-user", "explicit-secret")),
        ),
        (format!("socks4a://url-user:url-secret@{dead}"), None),
        (format!("http://url-user:url-secret@{dead}"), None),
        // Rejected before any request.
        (format!("socks://url-user:url-secret@{dead}"), None),
        ("url-user:url-secret@proxy:1080".to_string(), None),
    ];
    for (url, explicit) in cases {
        let config = HttpClientConfig {
            proxy: ProxyConfig {
                url: Some(url.clone()),
                username: explicit.map(|(user, _)| user.to_string()),
                password: explicit.map(|(_, password)| password.to_string()),
                bypass_hosts: None,
                ..ProxyConfig::default()
            },
            ..HttpClientConfig::default()
        };
        let error =
            match DatabricksHttpClient::new(config, build_retry_configs(&retry, &HashMap::new())) {
                Err(error) => error,
                Ok(client) => {
                    let request = client
                        .inner()
                        .post("http://warehouse.example.test/api/2.0/sql/sessions")
                        .build()
                        .unwrap();
                    client
                        .execute_without_auth(request, RequestType::CreateSession)
                        .await
                        .expect_err("dead proxy must fail")
                }
            };
        let text = format!("{error} {error:?}");
        for secret in secrets {
            assert!(!text.contains(secret), "{url}: {secret} leaked: {text}");
        }
    }

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(
        logs.contains(&format!("configured with proxy: socks5h://***@{dead}")),
        "{logs}"
    );
    assert!(logs.contains("before retry"), "{logs}");
    for secret in secrets {
        assert!(!logs.contains(secret), "{secret} leaked: {logs}");
    }
}
