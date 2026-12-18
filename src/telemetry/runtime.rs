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

use super::circuit_breaker::{maybe_wrap_exporter, maybe_wrap_exporter_unshared};
use super::databricks::{DatabricksTelemetryExporter, TelemetryEndpoint};
use super::exporter::TelemetryExporter;
use super::manager::{TelemetryClientLease, TelemetryClientManager};
use super::models::{
    unix_time_millis, DriverAuthFlow, DriverAuthMech, DriverConnectionParameters, DriverErrorInfo,
    DriverMode, DriverSystemConfiguration, FrontendLogContext, FrontendLogEntry, HostDetails,
    OperationDetail, OperationType, OssSqlDriverTelemetryLog, ResultLatency, SqlExecutionEvent,
    StatementType, TelemetryClientContext, TelemetryFrontendLog,
};
use super::statement::{ChunkMetrics, StatementTelemetry, StatementTelemetryContext};
use crate::client::DatabricksHttpClient;
use crate::config::{AuthConfig, ConnectionConfig, TelemetryConfig};
use crate::kernel_error::Error as KernelError;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub(crate) struct TelemetryRuntime {
    connection: Arc<dyn ConnectionTelemetry>,
}

impl TelemetryRuntime {
    pub(crate) fn disabled() -> Self {
        Self {
            connection: Arc::new(NoOpConnectionTelemetry),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_config(
        config: &TelemetryConfig,
        connection: &ConnectionConfig,
        auth: &AuthConfig,
        tls: &crate::config::TlsConfig,
        system_configuration: Option<DriverSystemConfiguration>,
        http_client: Arc<DatabricksHttpClient>,
        session_id: String,
        proxy_relay: bool,
    ) -> Self {
        if !valid_config(config) {
            return Self::disabled();
        }

        let session = Arc::new(TelemetrySessionContext {
            session_id,
            workspace_id: connection
                .org_id
                .as_deref()
                .and_then(|org_id| org_id.parse::<i64>().ok())
                .unwrap_or_default(),
            system_configuration: build_system_configuration(system_configuration),
            connection_params: build_connection_params(connection, auth, tls),
            auth_type: auth_type(auth),
        });
        let cache_key = session_cache_key(
            &connection.host,
            http_client.revocation(),
            proxy_relay.then_some(session.session_id.as_str()),
        );
        // The process-global breaker map never evicts, so the breaker stays keyed by host and
        // revocation mode, not by a relayed session's own cache key.
        let breaker_key = telemetry_cache_key(&connection.host, http_client.revocation());
        let (exporter, bypass_cache) =
            exporter_for_config(config, connection, http_client, &breaker_key);
        let Some(lease) = TelemetryClientManager::global().get_or_create(
            &cache_key,
            config,
            exporter,
            bypass_cache,
        ) else {
            return Self::disabled();
        };

        Self {
            connection: Arc::new(RealConnectionTelemetry {
                session,
                lease,
                next_event_id: AtomicU64::new(1),
            }),
        }
    }

    pub(crate) fn connection(&self) -> Arc<dyn ConnectionTelemetry> {
        Arc::clone(&self.connection)
    }

    pub(crate) fn statement_observer(
        &self,
        statement_type: StatementType,
        operation_type: OperationType,
    ) -> StatementTelemetry {
        if self.connection.session().is_some() {
            StatementTelemetry::new(Arc::clone(&self.connection), statement_type, operation_type)
        } else {
            StatementTelemetry::noop()
        }
    }
}

pub(crate) trait ConnectionTelemetry: Send + Sync {
    fn session(&self) -> Option<Arc<TelemetrySessionContext>>;

    fn emit_operation(
        &self,
        operation_type: OperationType,
        elapsed: Duration,
        error: Option<&KernelError>,
    );

    fn emit_statement_operation(
        &self,
        context: StatementTelemetryContext,
        elapsed: Duration,
        error: Option<&KernelError>,
    );

    fn finish<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

#[derive(Debug)]
pub(crate) struct TelemetrySessionContext {
    pub session_id: String,
    pub workspace_id: i64,
    pub system_configuration: DriverSystemConfiguration,
    pub connection_params: DriverConnectionParameters,
    pub auth_type: String,
}

#[derive(Debug)]
struct NoOpConnectionTelemetry;

impl ConnectionTelemetry for NoOpConnectionTelemetry {
    fn session(&self) -> Option<Arc<TelemetrySessionContext>> {
        None
    }

    fn emit_operation(
        &self,
        _operation_type: OperationType,
        _elapsed: Duration,
        _error: Option<&KernelError>,
    ) {
    }

    fn emit_statement_operation(
        &self,
        _context: StatementTelemetryContext,
        _elapsed: Duration,
        _error: Option<&KernelError>,
    ) {
    }

    fn finish<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
}

struct RealConnectionTelemetry {
    session: Arc<TelemetrySessionContext>,
    lease: TelemetryClientLease,
    next_event_id: AtomicU64,
}

impl RealConnectionTelemetry {
    fn build_operation_log(
        &self,
        operation_type: OperationType,
        elapsed: Duration,
        error: Option<&KernelError>,
    ) -> TelemetryFrontendLog {
        let event_id = self.next_event_id.fetch_add(1, Ordering::Relaxed);
        TelemetryFrontendLog {
            workspace_id: self.session.workspace_id,
            frontend_log_event_id: format!("{}-{event_id}", self.session.session_id),
            context: Some(FrontendLogContext {
                client_context: Some(TelemetryClientContext {
                    user_agent: Some(format!(
                        "{}/{}",
                        env!("CARGO_PKG_NAME"),
                        env!("CARGO_PKG_VERSION")
                    )),
                }),
                timestamp_millis: unix_time_millis(),
            }),
            entry: Some(FrontendLogEntry {
                sql_driver_log: Some(OssSqlDriverTelemetryLog {
                    session_id: Some(self.session.session_id.clone()),
                    system_configuration: Some(self.session.system_configuration.clone()),
                    driver_connection_params: Some(self.session.connection_params.clone()),
                    auth_type: Some(self.session.auth_type.clone()),
                    sql_operation: Some(SqlExecutionEvent {
                        operation_detail: Some(OperationDetail {
                            operation_type: Some(operation_type),
                            is_internal_call: Some(false),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    error_info: error.map(sanitize_error),
                    operation_latency_ms: Some(duration_millis(elapsed)),
                    ..Default::default()
                }),
            }),
        }
    }

    fn build_statement_log(
        &self,
        context: StatementTelemetryContext,
        elapsed: Duration,
        error: Option<&KernelError>,
    ) -> TelemetryFrontendLog {
        let event_id = self.next_event_id.fetch_add(1, Ordering::Relaxed);
        let result_latency = if context.first_batch_latency.is_some()
            || context.consumption_latency.is_some()
        {
            Some(ResultLatency {
                result_set_ready_latency_millis: context.first_batch_latency.map(duration_millis),
                result_set_consumption_latency_millis: context
                    .consumption_latency
                    .map(duration_millis),
            })
        } else {
            None
        };
        TelemetryFrontendLog {
            workspace_id: self.session.workspace_id,
            frontend_log_event_id: format!("{}-{event_id}", self.session.session_id),
            context: Some(FrontendLogContext {
                client_context: Some(TelemetryClientContext {
                    user_agent: Some(format!(
                        "{}/{}",
                        env!("CARGO_PKG_NAME"),
                        env!("CARGO_PKG_VERSION")
                    )),
                }),
                timestamp_millis: unix_time_millis(),
            }),
            entry: Some(FrontendLogEntry {
                sql_driver_log: Some(OssSqlDriverTelemetryLog {
                    session_id: Some(self.session.session_id.clone()),
                    sql_statement_id: context.statement_id,
                    system_configuration: Some(self.session.system_configuration.clone()),
                    driver_connection_params: Some(self.session.connection_params.clone()),
                    auth_type: Some(self.session.auth_type.clone()),
                    sql_operation: Some(SqlExecutionEvent {
                        statement_type: Some(context.statement_type),
                        is_compressed: context.is_compressed,
                        execution_result: context.result_format,
                        retry_count: context.retry_count,
                        result_latency,
                        chunk_details: context.chunk_metrics.map(ChunkMetrics::into_details),
                        operation_detail: Some(OperationDetail {
                            n_operation_status_calls: Some(context.poll_count),
                            operation_status_latency_millis: Some(duration_millis(
                                context.poll_latency,
                            )),
                            operation_type: Some(context.operation_type),
                            is_internal_call: Some(context.is_internal_call),
                        }),
                        ..Default::default()
                    }),
                    error_info: error.map(sanitize_error),
                    operation_latency_ms: Some(duration_millis(elapsed)),
                    ..Default::default()
                }),
            }),
        }
    }
}

impl ConnectionTelemetry for RealConnectionTelemetry {
    fn session(&self) -> Option<Arc<TelemetrySessionContext>> {
        Some(Arc::clone(&self.session))
    }

    fn emit_operation(
        &self,
        operation_type: OperationType,
        elapsed: Duration,
        error: Option<&KernelError>,
    ) {
        self.lease
            .client()
            .enqueue(self.build_operation_log(operation_type, elapsed, error));
    }

    fn emit_statement_operation(
        &self,
        context: StatementTelemetryContext,
        elapsed: Duration,
        error: Option<&KernelError>,
    ) {
        self.lease
            .client()
            .enqueue(self.build_statement_log(context, elapsed, error));
    }

    fn finish<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.lease.release().await;
        })
    }
}

fn valid_config(config: &TelemetryConfig) -> bool {
    // A misconfigured circuit breaker (threshold == 0 or timeout == 0) is NOT
    // treated as an invalid telemetry config: doing so would disable *all*
    // telemetry, whereas `CircuitBreakerConfig::from_telemetry_config` degrades
    // the same state to "breaker off" and lets telemetry flow unwrapped. Keep
    // the two paths consistent by only validating the core telemetry knobs here.
    config.enabled.unwrap_or(false)
        && config.batch_size > 0
        && !config.flush_interval.is_zero()
        && !config.close_flush_timeout.is_zero()
}

fn exporter_for_config(
    config: &TelemetryConfig,
    connection: &ConnectionConfig,
    http_client: Arc<DatabricksHttpClient>,
    breaker_key: &str,
) -> (Arc<dyn TelemetryExporter>, bool) {
    // `breaker_key` is the host plus the revocation mode, so sessions with different revocation
    // modes to one host get separate breakers.
    // A session whose requests go through a host HTTP sender gets its own
    // unmanaged telemetry client: a cached per-host client keeps the HTTP client
    // of the session that created it, so sharing it would send one session's
    // telemetry through another session's transport. For the same reason it gets
    // a breaker of its own: a failing host transport must not stop telemetry for
    // any other session, with or without a host transport. A session with a
    // host proxy resolver is isolated the same way, so its telemetry follows its
    // own routing and the resolver is released when the session is dropped.
    let host_sender = http_client.host_sender().is_some() || http_client.proxy_resolver().is_some();
    let wrap = |exporter: Arc<dyn TelemetryExporter>| {
        if host_sender {
            maybe_wrap_exporter_unshared(&connection.host, config, exporter)
        } else {
            maybe_wrap_exporter(&connection.host, breaker_key, config, exporter)
        }
    };
    #[cfg(test)]
    {
        if let Some(exporter) = config.exporter.clone() {
            // Test-injected exporters must not enter the global per-host cache:
            // parallel tests commonly reuse the same mock host with different
            // capturing exporters, and cache reuse would route events to the
            // exporter from whichever test created the host client first.
            return (wrap(exporter), true);
        }
    }

    (
        wrap(Arc::new(DatabricksTelemetryExporter::new(
            &connection.host,
            http_client,
            TelemetryEndpoint::Authenticated,
        ))),
        host_sender,
    )
}

/// The per-host telemetry client cache key. A cached client holds the HTTP client of the
/// session that created it, so the revocation mode is part of the key: sessions to one host
/// with different revocation settings must not share a client.
///
/// Limit: the key covers the host and the effective revocation mode only. Sessions to one host
/// with different custom CA, self-signed, mTLS or proxy settings still share a telemetry client,
/// as they did before revocation was added. Per-session isolation is a follow-up.
pub(super) fn telemetry_cache_key(host: &str, revocation: Option<bool>) -> String {
    let mode = match revocation {
        None => "off",
        Some(false) => "strict",
        Some(true) => "accept_undetermined",
    };
    format!("{host}|revocation={mode}")
}

/// The cache key of a session's telemetry client. A Negotiate session's HTTP
/// client goes through its own proxy relay, which stops when that session
/// is dropped, so its telemetry client is keyed by `relayed_session_id` and
/// never shared with another session.
fn session_cache_key(
    host: &str,
    revocation: Option<bool>,
    relayed_session_id: Option<&str>,
) -> String {
    let key = telemetry_cache_key(host, revocation);
    match relayed_session_id {
        Some(session_id) => format!("{key}|proxy_relay_session={session_id}"),
        None => key,
    }
}

fn build_system_configuration(
    override_config: Option<DriverSystemConfiguration>,
) -> DriverSystemConfiguration {
    let defaults = DriverSystemConfiguration {
        driver_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        runtime_name: Some("rust".to_string()),
        runtime_version: option_env!("RUSTC_VERSION").map(str::to_string),
        runtime_vendor: Some("rust-lang".to_string()),
        os_name: Some(std::env::consts::OS.to_string()),
        os_version: None,
        os_arch: Some(std::env::consts::ARCH.to_string()),
        driver_name: Some("Databricks SQL Kernel".to_string()),
        client_app_name: None,
        locale_name: std::env::var("LANG").ok().filter(|s| !s.is_empty()),
        char_set_encoding: Some("UTF-8".to_string()),
        process_name: std::env::args().next(),
    };

    merge_system_configuration(defaults, override_config)
}

fn merge_system_configuration(
    defaults: DriverSystemConfiguration,
    override_config: Option<DriverSystemConfiguration>,
) -> DriverSystemConfiguration {
    let Some(override_config) = override_config else {
        return defaults;
    };

    DriverSystemConfiguration {
        driver_version: override_config.driver_version.or(defaults.driver_version),
        runtime_name: override_config.runtime_name.or(defaults.runtime_name),
        runtime_version: override_config.runtime_version.or(defaults.runtime_version),
        runtime_vendor: override_config.runtime_vendor.or(defaults.runtime_vendor),
        os_name: override_config.os_name.or(defaults.os_name),
        os_version: override_config.os_version.or(defaults.os_version),
        os_arch: override_config.os_arch.or(defaults.os_arch),
        driver_name: override_config.driver_name.or(defaults.driver_name),
        client_app_name: override_config.client_app_name.or(defaults.client_app_name),
        locale_name: override_config.locale_name.or(defaults.locale_name),
        char_set_encoding: override_config
            .char_set_encoding
            .or(defaults.char_set_encoding),
        process_name: override_config.process_name.or(defaults.process_name),
    }
}

/// Connection parameters for telemetry. The revocation fields carry the session's configured
/// values, as JDBC reports them, and are unset when the session did not set them.
fn build_connection_params(
    connection: &ConnectionConfig,
    auth: &AuthConfig,
    tls: &crate::config::TlsConfig,
) -> DriverConnectionParameters {
    DriverConnectionParameters {
        check_certificate_revocation: tls.check_certificate_revocation,
        accept_undetermined_certificate_revocation: tls.accept_undetermined_certificate_revocation,
        http_path: Some(format!("/sql/1.0/warehouses/{}", connection.warehouse_id)),
        mode: Some(DriverMode::Sea),
        host_info: Some(HostDetails {
            host_url: Some(connection.host.clone()),
            // Only a port the caller applied explicitly via `with_port` (it may equal the default).
            port: connection.applied_port.map(i32::from),
            proxy_auth_type: None,
        }),
        auth_mech: Some(auth_mech(auth)),
        auth_flow: auth_flow(auth),
        enable_arrow: Some(true),
        enable_direct_results: Some(true),
        auto_commit: Some(true),
        ..Default::default()
    }
}

fn auth_type(auth: &AuthConfig) -> String {
    match auth {
        AuthConfig::Pat { .. } => "pat",
        AuthConfig::OAuthM2M { .. } => "oauth-m2m",
        AuthConfig::OAuthM2MPrivateKey { .. } => "oauth-m2m-jwt",
        AuthConfig::OAuthU2M { .. } => "oauth-u2m",
        AuthConfig::AzureServicePrincipal { .. } => "azure-sp-m2m",
        AuthConfig::OAuthFederation { .. } => "oauth-federation",
        AuthConfig::External(_) | AuthConfig::ExternalFederation { .. } => "external",
    }
    .to_string()
}

fn auth_mech(auth: &AuthConfig) -> DriverAuthMech {
    match auth {
        AuthConfig::Pat { .. } => DriverAuthMech::Pat,
        AuthConfig::OAuthM2M { .. }
        | AuthConfig::OAuthM2MPrivateKey { .. }
        | AuthConfig::OAuthU2M { .. }
        | AuthConfig::AzureServicePrincipal { .. }
        | AuthConfig::OAuthFederation { .. } => DriverAuthMech::Oauth,
        AuthConfig::External(_) | AuthConfig::ExternalFederation { .. } => DriverAuthMech::Other,
    }
}

fn auth_flow(auth: &AuthConfig) -> Option<DriverAuthFlow> {
    match auth {
        AuthConfig::Pat { .. } => None,
        AuthConfig::OAuthM2M { .. }
        | AuthConfig::OAuthM2MPrivateKey { .. }
        | AuthConfig::AzureServicePrincipal { .. } => Some(DriverAuthFlow::ClientCredentials),
        AuthConfig::OAuthU2M { .. } => Some(DriverAuthFlow::BrowserBasedAuthentication),
        AuthConfig::OAuthFederation { .. }
        | AuthConfig::External(_)
        | AuthConfig::ExternalFederation { .. } => None,
    }
}

fn sanitize_error(error: &KernelError) -> DriverErrorInfo {
    DriverErrorInfo {
        error_name: Some(error.code.slug().to_string()),
        stack_trace: error.sql_state.clone(),
    }
}

fn duration_millis(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_params_report_the_configured_revocation_values() {
        let connection = ConnectionConfig::new("https://example.cloud.databricks.com", "wh");
        let auth = AuthConfig::Pat {
            token: "dapi-test".into(),
            identity_federation_client_id: None,
        };

        let set = crate::config::TlsConfig {
            check_certificate_revocation: Some(true),
            accept_undetermined_certificate_revocation: Some(false),
            ..Default::default()
        };
        let params = build_connection_params(&connection, &auth, &set);
        assert_eq!(params.check_certificate_revocation, Some(true));
        assert_eq!(
            params.accept_undetermined_certificate_revocation,
            Some(false)
        );

        let unset = crate::config::TlsConfig::default();
        let params = build_connection_params(&connection, &auth, &unset);
        assert_eq!(params.check_certificate_revocation, None);
        assert_eq!(params.accept_undetermined_certificate_revocation, None);
    }

    #[test]
    fn relayed_sessions_get_their_own_telemetry_client() {
        let plain = session_cache_key("example.com", None, None);
        assert_eq!(plain, telemetry_cache_key("example.com", None));
        let relayed = session_cache_key("example.com", None, Some("sess-1"));
        assert_ne!(relayed, plain);
        assert_ne!(
            relayed,
            session_cache_key("example.com", None, Some("sess-2"))
        );
    }

    #[test]
    fn pat_auth_has_no_driver_auth_flow() {
        let auth = AuthConfig::Pat {
            token: "dapi-token".to_string(),
            identity_federation_client_id: None,
        };

        assert_eq!(auth_mech(&auth), DriverAuthMech::Pat);
        assert_eq!(auth_flow(&auth), None);
    }

    #[test]
    fn oauth_auth_configs_report_driver_auth_flow() {
        let m2m = AuthConfig::OAuthM2M {
            client_id: "client-id".to_string(),
            client_secret: "client-secret".to_string(),
            scopes: None,
            token_url_override: None,
            identity_federation_client_id: None,
        };
        let u2m = AuthConfig::OAuthU2M {
            client_id: None,
            redirect_ports: None,
            scopes: None,
            token_url_override: None,
            callback_timeout: None,
            token_cache: None,
            identity_federation_client_id: None,
        };

        assert_eq!(auth_flow(&m2m), Some(DriverAuthFlow::ClientCredentials));
        assert_eq!(
            auth_flow(&u2m),
            Some(DriverAuthFlow::BrowserBasedAuthentication)
        );
    }

    #[test]
    fn connection_params_report_only_an_applied_port() {
        let pat = AuthConfig::Pat {
            token: "dapi-token".to_string(),
            identity_federation_client_id: None,
        };
        let tls = crate::config::TlsConfig::default();

        // No port applied: host_info.port stays absent, as before.
        let unset = ConnectionConfig::new("https://h", "abc")
            .with_port(0)
            .expect("noop");
        assert_eq!(
            build_connection_params(&unset, &pat, &tls)
                .host_info
                .unwrap()
                .port,
            None
        );

        // A port applied via with_port is reported as the effective port.
        let folded = ConnectionConfig::new("https://h", "abc")
            .with_port(8443)
            .expect("fold");
        let info = build_connection_params(&folded, &pat, &tls)
            .host_info
            .unwrap();
        assert_eq!(info.port, Some(8443));
        assert_eq!(info.host_url.as_deref(), Some("https://h:8443"));
    }

    #[test]
    fn telemetry_config_requires_non_zero_flush_interval() {
        let default_config = TelemetryConfig::default();
        assert_eq!(default_config.flush_interval, Duration::from_secs(5));
        assert!(default_config.circuit_breaker_enabled);
        assert_eq!(default_config.circuit_breaker_threshold, 5);
        assert_eq!(
            default_config.circuit_breaker_timeout,
            Duration::from_secs(60)
        );

        let enabled = TelemetryConfig {
            enabled: Some(true),
            ..TelemetryConfig::default()
        };
        assert!(valid_config(&enabled));

        let zero_interval = TelemetryConfig {
            enabled: Some(true),
            flush_interval: Duration::ZERO,
            ..TelemetryConfig::default()
        };
        assert!(!valid_config(&zero_interval));

        // A misconfigured circuit breaker must NOT invalidate the whole
        // telemetry config: it degrades to "breaker off" (see
        // `CircuitBreakerConfig::from_telemetry_config`), so telemetry stays on.
        let zero_breaker_threshold = TelemetryConfig {
            enabled: Some(true),
            circuit_breaker_enabled: true,
            circuit_breaker_threshold: 0,
            ..TelemetryConfig::default()
        };
        assert!(valid_config(&zero_breaker_threshold));

        let zero_breaker_timeout = TelemetryConfig {
            enabled: Some(true),
            circuit_breaker_timeout: Duration::ZERO,
            ..TelemetryConfig::default()
        };
        assert!(valid_config(&zero_breaker_timeout));
    }
}
