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

//! Authentication mechanisms for the Databricks ADBC driver.

pub mod config;
pub(crate) mod external;
pub mod oauth;
pub mod pat;

pub use config::{AuthConfig, AuthType};
pub use oauth::{
    AuthorizationCodeProvider, ClientCredentialsProvider, FederationProvider,
    JwtClientCredentialsProvider,
};
pub use pat::PersonalAccessToken;

use crate::kernel_error::Result;
use std::fmt::Debug;

/// Trait for authentication providers.
#[async_trait::async_trait]
pub trait AuthProvider: Send + Sync + Debug {
    /// Returns the authorization header value for HTTP requests.
    fn get_auth_header(&self) -> Result<String>;

    /// Extra headers to attach **alongside** `Authorization` on authenticated
    /// requests (never on the unauthenticated token/OIDC calls). Default: none.
    ///
    /// Overridden by the Azure service-principal provider, which emits the
    /// `X-Databricks-Azure-SP-Management-Token` /
    /// `X-Databricks-Azure-Workspace-Resource-Id` header pair only when a
    /// workspace resource id is configured (JDBC parity: `if (resourceId !=
    /// null)`); in the common workspace-member case neither header is emitted
    /// and no ARM `.default` exchange runs. When present, the pair lets the
    /// control plane authorize a service principal that has an Azure RBAC role
    /// but is not a workspace member — matching the Thrift connector. These are dynamic (the management token
    /// refreshes), so they cannot be static `custom_headers`. Called on every
    /// authenticated request, so implementations must be cheap / internally
    /// cached.
    fn extra_headers(&self) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    /// All auth headers for one authenticated request, in send order.
    /// Defaults to `Authorization` followed by [`extra_headers`](Self::extra_headers).
    /// The external provider overrides it so its host callback runs once per
    /// request and may omit `Authorization`.
    fn request_headers(&self) -> Result<Vec<(String, String)>> {
        let mut headers = vec![("Authorization".to_string(), self.get_auth_header()?)];
        headers.extend(self.extra_headers()?);
        Ok(headers)
    }

    /// [`request_headers`](Self::request_headers) for the kernel's async
    /// request paths. The external provider overrides it to await the host
    /// callback on the caller's runtime, so a callback waiting on other tasks
    /// of that runtime (even a current-thread one) can finish.
    async fn request_headers_async(&self) -> Result<Vec<(String, String)>> {
        self.request_headers()
    }

    /// Authenticates once at session open so a failure surfaces before any
    /// request. Defaults to fetching (and so caching) the request headers.
    /// The external provider keeps its headers for the first request instead.
    async fn preflight(&self) -> Result<()> {
        self.request_headers_async().await.map(drop)
    }
}

/// Whether `name` is one of a request's auth headers (case-insensitive).
/// Auth headers replace every same-named header the kernel would also send,
/// as on the Thrift connectors, so a refreshed credential never travels next
/// to a stale configured one.
pub(crate) fn replaced_by_auth(auth_headers: &[(String, String)], name: &str) -> bool {
    auth_headers
        .iter()
        .any(|(auth_name, _)| auth_name.eq_ignore_ascii_case(name))
}
