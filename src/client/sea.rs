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

//! SEA (Statement Execution API) client implementation.
//!
//! This module implements the `Transport` trait using the Databricks
//! SQL Statement Execution API (REST-based).

use crate::client::retry::RequestType;
use crate::client::transport::ExecutionParams;
use crate::client::{
    ChunkLinkFetchResult, DatabricksHttpClient, DirectOutcome, ExecuteResponse, ExecuteResult,
    ExecuteResultData, ExecutionTimeout, InlineChunkFetchResult, SessionAttribution, SessionInfo,
    Transport, TransportConfig,
};
use crate::config::ComputeTarget;
use crate::kernel_error::{Error, Result};
use crate::klog::{debug, warn};
use crate::metadata::sql::SqlCommandBuilder;
use crate::reader::ResultReaderFactory;
use crate::statement::timeout::{
    CleanupAction, StatementCleanupManager, ABANDONED_METADATA_CLEANUP,
};
use crate::telemetry::{ExecutionResultFormat, StatementTelemetry};
use crate::types::cloudfetch::CloudFetchLink;
use crate::types::sea::{
    CompressionCodec, CreateSessionRequest, CreateSessionResponse, ExecuteParams,
    ExecuteStatementRequest, GetChunksResponse, SessionExecutionMode, SessionVersion,
    StatementExecutionResponse, StatementParameterSet, StatementState,
};
use async_trait::async_trait;
use reqwest::Method;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::runtime::Handle as RuntimeHandle;

/// Header telling the server a metadata query may be executed fully
/// synchronously, letting it answer in the initial response instead of
/// going through the asynchronous statement machinery.
///
/// Sent on every synchronous metadata query, unconditionally. It is
/// advisory — a server that does not recognise it ignores it — so there is
/// nothing for a caller to configure.
const SEA_SYNC_METADATA_HEADER: &str = "x-databricks-sea-can-run-fully-sync";
const REALTIME_SESSION_HEADER: &str = "x-databricks-rt-session";
/// DBSQL omits session versions, while server-issued FAST versions start at 1.
const NO_SESSION_VERSION: i64 = 0;
/// First negotiated protocol version (V8) that accepts scalar parameters on APC.
const APC_SCALAR_PARAMETERS_PROTOCOL_VERSION: i64 = 42248;
/// First negotiated protocol version (V10) that accepts native parameter sets on APC.
const APC_NATIVE_PARAMETER_SETS_PROTOCOL_VERSION: i64 = 42250;

/// Identifies the Thrift metadata operation represented by a SEA SQL
/// statement. The server uses this together with
/// [`REQUIRE_THRIFT_NATIVE_METADATA_HEADER`] to return the canonical Thrift
/// result schema instead of the raw SQL result schema.
const METADATA_OPERATION_HEADER: &str = "x-databricks-metadata-operation-type";
const REQUIRE_THRIFT_NATIVE_METADATA_HEADER: &str = "x-databricks-require-thrift-native-metadata";

#[derive(Debug, Clone, Copy)]
enum MetadataOperation {
    Catalogs,
    Schemas,
    Tables,
    Columns,
    Functions,
    PrimaryKeys,
    CrossReference,
    Procedures,
    ProcedureColumns,
}

impl MetadataOperation {
    fn header_value(self) -> &'static str {
        match self {
            Self::Catalogs => "GetCatalogs",
            Self::Schemas => "GetSchemas",
            Self::Tables => "GetTables",
            Self::Columns => "GetColumns",
            Self::Functions => "GetFunctions",
            Self::PrimaryKeys => "GetPrimaryKeys",
            Self::CrossReference => "GetCrossReference",
            Self::Procedures => "GetProcedures",
            Self::ProcedureColumns => "GetProcedureColumns",
        }
    }

    fn supports_thrift_native(self) -> bool {
        !matches!(self, Self::Procedures | Self::ProcedureColumns)
    }
}

struct ExecutionRequest {
    request_type: RequestType,
    metadata_operation: Option<MetadataOperation>,
}

/// Cleanup for an abandoned metadata statement in `state`: cancel a statement
/// that may still run, close a terminal one, and skip one already closed.
fn abandoned_cleanup_action(state: StatementState) -> Option<CleanupAction> {
    match state {
        StatementState::Closed => None,
        StatementState::Pending | StatementState::Running => Some(CleanupAction::CancelAndClose),
        _ => Some(CleanupAction::Close),
    }
}

/// Best-effort statement cleanup when a metadata future is dropped before
/// handing ownership to a result stream.
struct MetadataAbortGuard<'a> {
    transport: &'a SeaRestTransport,
    statement: std::sync::Mutex<Option<(String, StatementState)>>,
}

impl MetadataAbortGuard<'_> {
    fn record(&self, statement_id: String, state: StatementState) {
        *self.statement.lock().unwrap_or_else(|e| e.into_inner()) = Some((statement_id, state));
    }

    fn update_state(&self, state: StatementState) {
        if let Some((_, current)) = self
            .statement
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            *current = state;
        }
    }

    fn disarm(&self) {
        *self.statement.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

impl Drop for MetadataAbortGuard<'_> {
    fn drop(&mut self) {
        let Some((statement_id, state)) = self
            .statement
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            return;
        };
        self.transport.spawn_statement_cleanup(statement_id, state);
    }
}

/// Cleans up a statement if a spawned POST landed in the oneshot right before
/// the caller future was dropped and never polled the receiver again. Closing
/// the receiver first makes a send that races the drop fail, so the spawned
/// task cleans up that statement itself.
struct InflightPostGuard<'a> {
    rx: Option<tokio::sync::oneshot::Receiver<Result<ExecuteResponse>>>,
    transport: &'a SeaRestTransport,
}

impl Drop for InflightPostGuard<'_> {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            rx.close();
            if let Ok(Ok(response)) = rx.try_recv() {
                self.transport
                    .spawn_statement_cleanup(response.statement_id, response.status.state);
            }
        }
    }
}

#[derive(serde::Serialize)]
struct BatchRequest<'a> {
    #[serde(flatten)]
    statement: ExecuteStatementRequest,
    #[serde(skip_serializing_if = "slice_is_empty")]
    parameter_sets: &'a [StatementParameterSet],
    #[serde(skip_serializing_if = "Option::is_none")]
    backend_compute: Option<serde_json::Value>,
}

#[derive(serde::Serialize)]
struct ApcSessionRequest<'a> {
    backend_compute: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a str>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    session_confs: &'a HashMap<String, String>,
}

/// Keep APC negotiation separate from FAST's session-version tracking and
/// preserve exhaustive construction of the public warehouse response type.
#[derive(serde::Deserialize)]
struct ApcCreateSessionResponse {
    #[serde(flatten)]
    common: CreateSessionResponse,
    #[serde(default)]
    negotiated_protocol_version: Option<i64>,
}

#[derive(serde::Deserialize)]
struct ApcExecuteResponse {
    // Synchronous rejections can omit the ID; parse_response validates it by state.
    #[serde(default)]
    statement_id: String,
    status: crate::types::sea::StatementStatus,
    #[serde(default)]
    manifest: Option<ApcResultManifest>,
    #[serde(default)]
    result: Option<ApcResultData>,
}

/// APC decoding needs the physical payload, not a complete logical manifest.
#[derive(serde::Deserialize)]
struct ApcResultManifest {
    #[serde(default)]
    format: String,
    #[serde(default)]
    schema: Option<serde_json::Value>,
    #[serde(
        default,
        deserialize_with = "crate::types::sea::deserialize_base64_schema"
    )]
    arrow_schema: Option<Vec<u8>>,
    #[serde(default)]
    result_compression: Option<String>,
    #[serde(default)]
    is_volume_operation: bool,
}

impl From<ApcResultManifest> for crate::types::sea::ResultManifest {
    fn from(manifest: ApcResultManifest) -> Self {
        Self {
            format: manifest.format,
            // Logical metadata is a hint, not a prerequisite for decoding Arrow.
            schema: manifest
                .schema
                .map(|mut schema| {
                    let has_columns = schema["column_count"]
                        .as_i64()
                        .is_some_and(|count| count > 0)
                        || schema["columns"]
                            .as_array()
                            .is_some_and(|columns| !columns.is_empty());
                    if let Some(columns) = schema["columns"].as_array() {
                        // The vector decoder needs the columns, not a matching
                        // (or even present) informational column_count.
                        let count = columns.len();
                        schema["column_count"] = serde_json::json!(count);
                    }
                    serde_json::from_value(schema).unwrap_or(crate::types::sea::ResultSchema {
                        column_count: i32::from(has_columns),
                        columns: Vec::new(),
                    })
                })
                .unwrap_or(crate::types::sea::ResultSchema {
                    column_count: 0,
                    columns: Vec::new(),
                }),
            arrow_schema: manifest.arrow_schema,
            result_compression: manifest.result_compression,
            is_volume_operation: manifest.is_volume_operation,
            total_chunk_count: None,
            total_row_count: None,
            total_byte_count: None,
            truncated: false,
            chunks: None,
            is_native_metadata_result: None,
        }
    }
}

#[derive(serde::Deserialize)]
struct ApcResultData {
    #[serde(
        default,
        deserialize_with = "crate::types::sea::deserialize_base64_attachment"
    )]
    attachment: Option<Vec<u8>>,
    #[serde(default)]
    arrow_batches: Option<Vec<crate::types::sea::NativeArrowBatch>>,
    #[serde(default)]
    columnar_data: Option<crate::reader::columnar::ColumnarData>,
    #[serde(default)]
    next_chunk_index: Option<i64>,
    #[serde(default)]
    next_chunk_internal_link: Option<String>,
    #[serde(default)]
    external_links: Option<Vec<crate::types::sea::ExternalLink>>,
    #[serde(default)]
    data_array: Option<serde_json::Value>,
}

fn slice_is_empty<T>(values: &&[T]) -> bool {
    values.is_empty()
}

/// Internal terminal-outcome for a single SEA statement response.
///
/// Used by the shared decoder [`SeaRestTransport::terminal_outcome`]
/// so the sync polling loop and the async one-shot
/// [`Transport::completed_result`] materialisation produce identical
/// outcomes (and identical errors) for `FAILED` / `CANCELLED` responses.
// R can borrow the response without copying Arrow data; keep errors inline.
#[allow(clippy::large_enum_variant)]
enum StatementOutcome<R> {
    /// Terminal success — `Succeeded` OR `Closed` (with or without inline
    /// data; an empty `Closed` is a valid empty result set, materialised
    /// downstream by `create_reader`'s `EmptyReader`).
    Done(R),
    /// `Pending` / `Running` — caller polls again.
    NotReady(R),
    /// Terminal error.
    Err(Error),
}

#[derive(Debug)]
enum SessionRoute {
    Standard { session_url: String },
    Realtime { session_url: String },
}

/// Mapped terminal outcome from the synchronous execution phase.
///
/// `statement_id` is captured from the initial execute response for cleanup;
/// the outcome still carries the unmaterialised response on success.
struct TerminalExecution {
    statement_id: String,
    outcome: TerminalExecutionOutcome,
    /// Whether the terminal response came from GetStatementStatus. The old
    /// synchronous path enriched those responses with a DML count, but not an
    /// initial terminal ExecuteStatement response.
    response_from_poll: bool,
}

/// Terminal-state mapping belongs to execution, while reader/schema creation
/// and DML-result enrichment belong to result materialisation. Keeping the
/// boundary explicit lets a later execution deadline cover success/error/cancel
/// mapping without also covering result work.
#[allow(
    clippy::large_enum_variant,
    reason = "ephemeral per-execution handoff; boxing would add a heap allocation to every successful query"
)]
enum TerminalExecutionOutcome {
    Succeeded(ExecuteResponse),
    Failed(Error),
}

/// Execution failure and any statement id available for cleanup.
#[derive(Debug)]
struct TerminalExecutionFailure {
    statement_id: Option<String>,
    error: Error,
}

/// Read the statement id used to attribute and clean up a client timeout.
/// Recovering a poisoned observer preserves best-effort cleanup after a panic.
fn timeout_query_id(params: &ExecutionParams) -> Option<String> {
    params
        .scalar
        .inflight_id_observer
        .as_ref()
        .and_then(|slot| {
            slot.lock()
                .unwrap_or_else(|poisoned| {
                    warn!("in-flight statement id lock poisoned; recovering for timeout cleanup");
                    poisoned.into_inner()
                })
                .clone()
        })
}

/// SEA client for the Databricks SQL Statement Execution API.
///
/// This client implements the `Transport` trait using REST endpoints.
/// The `reader_factory` is set after construction via `set_reader_factory()` because
/// `ResultReaderFactory` needs a `Weak<dyn Transport>`, which requires wrapping
/// `SeaRestTransport` in `Arc` first.
pub(crate) struct SeaRestTransport {
    http_client: Arc<DatabricksHttpClient>,
    host: String,
    target: ComputeTarget,
    config: TransportConfig,
    session_route: OnceLock<SessionRoute>,
    session_version: AtomicI64,
    /// Captured only from CreateSession. Missing negotiation grants no
    /// scalar or native parameter-set capability on APC.
    negotiated_protocol_version: OnceLock<Option<i64>>,
    reader_factory: OnceLock<ResultReaderFactory>,
    runtime_handle: OnceLock<RuntimeHandle>,
    statement_cleanup: OnceLock<StatementCleanupManager>,
}

impl std::fmt::Debug for SeaRestTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeaRestTransport")
            .field("host", &self.host)
            .field("target", &self.target)
            .field("config", &self.config)
            .field("session_version", &self.current_session_version())
            .field(
                "negotiated_protocol_version",
                &self.negotiated_protocol_version,
            )
            .field(
                "reader_factory",
                &if self.reader_factory.get().is_some() {
                    "<set>"
                } else {
                    "<not set>"
                },
            )
            .finish()
    }
}

impl SeaRestTransport {
    /// Create a new SEA client.
    ///
    /// After construction, call `set_reader_factory()` to enable result reader creation.
    /// This two-step initialization is required because `ResultReaderFactory` needs
    /// `Weak<dyn Transport>`, which is only available after wrapping in `Arc`.
    pub fn new(
        http_client: Arc<DatabricksHttpClient>,
        host: impl Into<String>,
        target: impl Into<ComputeTarget>,
        config: TransportConfig,
    ) -> Self {
        Self {
            http_client,
            host: host.into(),
            target: target.into(),
            config,
            session_route: OnceLock::new(),
            session_version: AtomicI64::new(NO_SESSION_VERSION),
            negotiated_protocol_version: OnceLock::new(),
            reader_factory: OnceLock::new(),
            runtime_handle: OnceLock::new(),
            statement_cleanup: OnceLock::new(),
        }
    }

    /// Set the reader factory and runtime handle. Must be called once after wrapping in `Arc`.
    pub fn set_reader_factory(
        &self,
        reader_factory: ResultReaderFactory,
        runtime_handle: RuntimeHandle,
    ) {
        let _ = self.reader_factory.set(reader_factory);
        let _ = self.runtime_handle.set(runtime_handle);
    }

    /// Share the session's bounded cleanup for abandoned metadata statements.
    pub(crate) fn set_statement_cleanup(&self, cleanup: StatementCleanupManager) {
        let _ = self.statement_cleanup.set(cleanup);
    }

    fn reader_factory(&self) -> Result<&ResultReaderFactory> {
        self.reader_factory.get().ok_or_else(|| {
            Error::invalid_state().message("SeaRestTransport reader_factory not initialized")
        })
    }

    fn base_url(&self) -> String {
        match self.session_route.get() {
            Some(SessionRoute::Realtime { session_url }) => session_url.clone(),
            Some(SessionRoute::Standard { .. }) | None => {
                format!("{}/api/2.0/sql", self.host.trim_end_matches('/'))
            }
        }
    }

    fn warehouse_id(&self) -> Option<&str> {
        match &self.target {
            ComputeTarget::Warehouse(id) => Some(id),
            ComputeTarget::AllPurposeCluster(_) => None,
        }
    }

    /// Only this session's CreateSession negotiation grants scalar capability.
    /// FAST's independently updated `session_version` counter grants nothing.
    fn supports_scalar_parameters(&self) -> bool {
        self.negotiated_protocol_version
            .get()
            .copied()
            .flatten()
            .is_some_and(|version| version >= APC_SCALAR_PARAMETERS_PROTOCOL_VERSION)
    }

    fn backend_compute(&self) -> Option<serde_json::Value> {
        match &self.target {
            ComputeTarget::AllPurposeCluster(id) => Some(serde_json::json!({
                "all_purpose_cluster_compute": { "cluster_id": id }
            })),
            ComputeTarget::Warehouse(_) => None,
        }
    }

    fn target_query(&self, url: String) -> Result<String> {
        if let ComputeTarget::AllPurposeCluster(id) = &self.target {
            let mut url = reqwest::Url::parse(&url)
                .map_err(|_| Error::invalid_argument().message("invalid SEA URL"))?;
            url.query_pairs_mut()
                .append_pair("backend_compute.all_purpose_cluster_compute.cluster_id", id);
            Ok(url.into())
        } else {
            Ok(url)
        }
    }

    fn warehouse_sessions_url(&self) -> String {
        match self.warehouse_id() {
            Some(id) => format!(
                "{}/api/2.0/sql/warehouses/{id}/sessions",
                self.host.trim_end_matches('/')
            ),
            None => format!("{}/sessions", self.base_url()),
        }
    }

    fn statement_read_base_url(&self, session_attribution: SessionAttribution) -> String {
        match session_attribution {
            SessionAttribution::Current => self.base_url(),
            SessionAttribution::Detached => {
                format!("{}/api/2.0/sql", self.host.trim_end_matches('/'))
            }
        }
    }

    fn current_session_version(&self) -> Option<SessionVersion> {
        let version_id = self.session_version.load(Ordering::SeqCst);
        (version_id != NO_SESSION_VERSION).then_some(SessionVersion { version_id })
    }

    fn observe_session_version(&self, version: Option<SessionVersion>) {
        if let Some(version) = version {
            self.session_version
                .fetch_max(version.version_id, Ordering::SeqCst);
        }
    }

    /// Build the `/result/chunks/{idx}` URL, optionally with the
    /// `row_offset` query parameter set.
    ///
    /// `chunk_index` is a path parameter (the SEA REST contract).
    /// `row_offset` is appended as a query parameter on the inline-
    /// Arrow path. This revives the previously deprecated `row_offset`
    /// field for clients fetching by `chunk_index + rowOffset` against
    /// ThriftServer's `FETCH_ABSOLUTE`-based inline path. On the
    /// CloudFetch path (where the kernel passes
    /// `row_offset = 0`) we omit the parameter entirely so we don't
    /// perturb the existing wire shape that today's SEA accepts.
    ///
    /// Negative `row_offset` is treated the same as `0` (omitted) —
    /// the field is `i64` for arithmetic convenience upstream but the
    /// SEA wire only accepts non-negative offsets. A debug-build
    /// assertion catches the negative case so it surfaces at the
    /// call-site during development rather than as a silent omission
    /// in production. Pathological-but-valid values (`i64::MAX`)
    /// serialise as-is; the server is expected to reject those, and
    /// the kernel does not pre-validate row-position semantics.
    ///
    /// **Invariant** (preserve when calling this helper): the kernel
    /// never *synthesises* a non-zero `row_offset`. Non-zero values
    /// are only ever echoed back from a prior server
    /// `next_row_offset` response. SEA versions that haven't shipped
    /// the inline-Arrow row-offset path return `next_row_offset = None`
    /// in `GetChunksResponse`, so the kernel naturally keeps
    /// `row_offset = 0` and the `?row_offset=N` query parameter
    /// never appears on the wire. If a future change starts
    /// originating row offsets client-side (e.g. for cursor
    /// resumption), it must coordinate with the SEA rollout so a
    /// workspace rollback can't strand the kernel sending
    /// `?row_offset=N` to a server that doesn't recognise it.
    ///
    /// **Future**: if a second optional query parameter ever lands
    /// on this URL, migrate to `reqwest::Url::parse(...).query_pairs_mut()`
    /// — the `format!`-based concatenation only handles one
    /// parameter cleanly and is easy to misuse (`?` vs `&` ordering)
    /// when adding more.
    ///
    /// See: <https://docs.databricks.com/api/workspace/statementexecution>
    fn result_chunks_url(
        &self,
        statement_id: &str,
        chunk_index: i64,
        row_offset: i64,
        session_attribution: SessionAttribution,
    ) -> String {
        debug_assert!(
            row_offset >= 0,
            "row_offset must be non-negative on the SEA wire (got {row_offset})",
        );
        if row_offset > 0 {
            format!(
                "{}/statements/{}/result/chunks/{}?row_offset={}",
                self.statement_read_base_url(session_attribution),
                statement_id,
                chunk_index,
                row_offset
            )
        } else {
            format!(
                "{}/statements/{}/result/chunks/{}",
                self.statement_read_base_url(session_attribution),
                statement_id,
                chunk_index
            )
        }
    }

    /// Convert SEA response to internal ExecuteResultData.
    fn convert_result_data(result: crate::types::sea::ResultData) -> Result<ExecuteResultData> {
        let external_links = if let Some(ref links) = result.external_links {
            let converted: Result<Vec<CloudFetchLink>> = links
                .iter()
                .map(CloudFetchLink::from_external_link)
                .collect();
            Some(converted?)
        } else {
            None
        };

        Ok(ExecuteResultData {
            next_chunk_internal_link: result.next_chunk_internal_link,
            external_links,
            inline_arrow_data: result.attachment,
            inline_arrow_batches: None,
            columnar_data: None,
            inline_chunk_index: result.chunk_index,
            inline_row_offset: result.row_offset,
            inline_row_count: result.row_count,
            inline_next_chunk_index: result.next_chunk_index,
        })
    }

    fn convert_apc_result_data(
        result: ApcResultData,
        statement_id: &str,
    ) -> Result<ExecuteResultData> {
        let has_payload = result.attachment.is_some()
            || result.columnar_data.is_some()
            || result.arrow_batches.as_ref().is_some_and(|b| !b.is_empty())
            || result
                .external_links
                .as_ref()
                .is_some_and(|l| !l.is_empty());
        if !has_payload
            && result.data_array.as_ref().is_some_and(|data| {
                !data.is_null() && data.as_array().is_none_or(|rows| !rows.is_empty())
            })
        {
            return Err(Error::not_implemented()
                .message("APC JSON results are not supported")
                .with_sql_state("HYC00"));
        }
        let external_links = result
            .external_links
            .as_ref()
            .map(|links| {
                links
                    .iter()
                    .map(CloudFetchLink::from_external_link)
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()
            .map_err(|_| {
                Error::data_loss()
                    .message("malformed APC external result link")
                    .with_sql_state("HY000")
            })?;
        let mut converted = ExecuteResultData {
            next_chunk_internal_link: result.next_chunk_internal_link,
            external_links,
            inline_arrow_data: result.attachment,
            inline_arrow_batches: result.arrow_batches,
            columnar_data: result.columnar_data,
            inline_chunk_index: None,
            inline_row_offset: None,
            inline_row_count: None,
            inline_next_chunk_index: result.next_chunk_index,
        };
        if let Some(link) = converted
            .next_chunk_internal_link
            .as_deref()
            .filter(|_| converted.inline_next_chunk_index.is_none())
        {
            // Extract only the cursor. Never follow a server-provided URL: fetches
            // use the saved SEA host, statement identity and APC target.
            let url = reqwest::Url::parse(link).or_else(|_| {
                reqwest::Url::parse("https://sea.invalid/")
                    .expect("static base URL")
                    .join(link)
            });
            let index = url
                .ok()
                .filter(|url| url.fragment().is_none())
                .and_then(|url| {
                    url.path()
                        .strip_prefix(&format!(
                            "/api/2.0/sql/statements/{statement_id}/result/chunks/"
                        ))?
                        .parse::<i64>()
                        .ok()
                        .filter(|index| *index >= 0)
                })
                .ok_or_else(|| {
                    Error::data_loss()
                        .message("invalid APC internal continuation link")
                        .with_sql_state("HY000")
                })?;
            converted.inline_next_chunk_index = Some(index);
        }
        Ok(converted)
    }

    fn parse_response(body: &[u8], apc: bool, phase: &str) -> Result<ExecuteResponse> {
        if apc {
            let response: ApcExecuteResponse = serde_json::from_slice(body).map_err(|_| {
                Error::data_loss()
                    .message(format!("malformed APC {phase} response"))
                    .with_sql_state("HY000")
            })?;
            if phase == "execute"
                && response.statement_id.is_empty()
                && !matches!(
                    response.status.state,
                    StatementState::Failed | StatementState::Canceled
                )
            {
                return Err(Error::data_loss()
                    .message(format!("APC {phase} response is missing statement_id"))
                    .with_sql_state("HY000"));
            }
            let result = response
                .result
                .map(|result| Self::convert_apc_result_data(result, &response.statement_id))
                .transpose()?;
            Ok(ExecuteResponse {
                statement_id: response.statement_id,
                status: response.status,
                manifest: response.manifest.map(Into::into),
                result,
            })
        } else {
            let response = serde_json::from_slice(body).map_err(|e| {
                Error::data_loss().message(format!(
                    "Failed to parse {phase} response: {e} - body: {}",
                    String::from_utf8_lossy(body)
                ))
            })?;
            Self::convert_response(response)
        }
    }

    /// Fetch and decode a statement status without materialising any result data.
    ///
    /// The synchronous execution loop uses this raw response so observing a terminal
    /// server state is a distinct phase from reader creation and DML-count extraction.
    async fn get_statement_status_raw(
        &self,
        statement_id: &str,
        session_attribution: SessionAttribution,
    ) -> Result<ExecuteResponse> {
        let mut url = self.target_query(format!(
            "{}/statements/{}",
            self.statement_read_base_url(session_attribution),
            statement_id
        ))?;
        if self.is_all_purpose_cluster() {
            url.push_str("&row_offset=0");
        }

        debug!("Getting statement status at {}", url);

        let request = self
            .http_client
            .inner()
            .request(Method::GET, &url)
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

        let response = self
            .http_client
            .execute(request, RequestType::GetStatementStatus)
            .await?;
        // Parse the raw bytes: `text()` would copy a multi-MB inline-Arrow
        // body into a `String` first.
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;

        let mut sea_response =
            Self::parse_response(&body, self.is_all_purpose_cluster(), "status")?;
        if self.is_all_purpose_cluster() && sea_response.statement_id.is_empty() {
            // The request already identifies the statement; an echoed ID is unnecessary.
            sea_response.statement_id = statement_id.to_owned();
        }

        if session_attribution == SessionAttribution::Current {
            self.observe_session_version(sea_response.status.session_version);
        }

        debug!(
            "Status response: statement_id={}, status={:?}",
            sea_response.statement_id, sea_response.status.state
        );

        Ok(sea_response)
    }

    /// Fetch statement status for callers that expose the status directly.
    ///
    /// Unlike the synchronous execution loop, async status callers need the DML row
    /// count before fetching the result, so this path retains the existing enrichment.
    async fn get_statement_status(
        &self,
        statement_id: &str,
        session_attribution: SessionAttribution,
    ) -> Result<ExecuteResponse> {
        let mut response = self
            .get_statement_status_raw(statement_id, session_attribution)
            .await?;
        self.enrich_num_modified_rows(&mut response, session_attribution)
            .await;
        Ok(response)
    }

    /// SEA omits the DML row count from the status envelope — for an
    /// INSERT/UPDATE/DELETE/MERGE it rides in the result set instead (a single
    /// row of `num_*_rows` counters). Thrift, by contrast, reports it on the
    /// operation status. When a terminal GetStatement response carries a
    /// DML-count result inline, derive `num_affected_rows` (the total) and set
    /// it on the status so the extended-status accessors reach Thrift parity —
    /// crucially on the async path, where the count would otherwise require an
    /// explicit result fetch. No extra round-trip: the count rides on the status
    /// poll the caller already made.
    ///
    /// Gated on the manifest's column signature so SELECTs (real columns) never
    /// hit the decode path; a DML-count result is always tiny and inline.
    async fn enrich_num_modified_rows(
        &self,
        response: &mut ExecuteResponse,
        session_attribution: SessionAttribution,
    ) {
        if response.status.num_modified_rows.is_some() {
            return;
        }
        match response.manifest.as_ref() {
            Some(m) if crate::statement::dml_count::manifest_is_dml_count(m) => {}
            _ => return,
        }
        let Ok(factory) = self.reader_factory() else {
            return;
        };
        // Decode the inline count via a throwaway reader; this is independent of
        // any later fetch the caller makes (a fresh GetStatement builds its own
        // reader), so result consumption is unaffected.
        let reader = match factory
            .create_reader(&response.statement_id, response, session_attribution)
            .await
        {
            Ok(r) => r,
            Err(_) => return,
        };
        let mut stream = match crate::result_stream::ResultStream::from_reader(reader).await {
            Ok(s) => s,
            Err(_) => return,
        };
        if let Ok(Some(n)) = crate::statement::dml_count::read_dml_affected_rows(&mut stream).await
        {
            response.status.num_modified_rows = Some(n);
        }
    }

    /// Decode a single SEA `ExecuteResponse` into a terminal outcome.
    ///
    /// Shared by synchronous execution after it observes a raw terminal state and
    /// [`Transport::completed_result`] (async materialisation), so both paths
    /// produce identical errors for `FAILED` / `CANCELLED`.
    /// `CLOSED` (with or without result data) is a terminal success — JDBC
    /// parity; an empty `CLOSED` materialises an empty result downstream.
    fn terminal_outcome<R: std::borrow::Borrow<ExecuteResponse>>(raw: R) -> StatementOutcome<R> {
        let response = raw.borrow();
        match response.status.state {
            StatementState::Succeeded => StatementOutcome::Done(raw),
            StatementState::Failed => {
                let service_error = response.status.error.as_ref();
                let error_msg = service_error
                    .and_then(|e| e.message.clone())
                    .unwrap_or_else(|| "Unknown error".to_string());

                // Server-reported failure → SqlError. The server's
                // `error_code` slug is NOT used to pick the categorical
                // bucket: SEA returns the generic `BAD_REQUEST` slug for
                // genuine SQL errors too (e.g. `TABLE_OR_VIEW_NOT_FOUND`,
                // SQLSTATE 42P01 — verified live), so it is not a reliable
                // InvalidArgument signal. The slug + SQLSTATE are carried
                // below for wrappers that want finer-grained mapping.
                let mut error = Error::sql_error()
                    .message(&error_msg)
                    .with_query_id(&response.statement_id);

                if let Some(s) = crate::kernel_error::extract_sqlstate_from_status(&response.status)
                {
                    error = error.with_sql_state(s);
                }

                if let Some(err) = service_error {
                    // Databricks-specific error code slug
                    // (`STATEMENT_NOT_FOUND`, `WAREHOUSE_STOPPED`, …).
                    // Wrappers branch on this to map host-language
                    // exception taxonomies.
                    if let Some(ec) = err.error_code.as_deref().filter(|s| !s.is_empty()) {
                        error = error.with_error_code(ec);
                    }
                }

                // Carry the extended status fields onto the Error so
                // wrappers see what Thrift's `TGetOperationStatusResp`
                // surfaces on terminal-error states.
                StatementOutcome::Err(crate::kernel_error::carry_extended_status(
                    error,
                    &response.status,
                ))
            }
            StatementState::Canceled => {
                // `cancelled()` (ErrorCode::Cancelled), not invalid_state:
                // a server-side cancel (admin cancel, warehouse eviction,
                // another client's cancel) is an operational/cancelled
                // condition, not a caller-argument error. The connector
                // maps "Cancelled" -> OperationalError (the DatabaseError
                // family Thrift uses), whereas invalid_state collapses to
                // InvalidArgument -> ProgrammingError (misleading "bad SQL").
                let error = Error::cancelled()
                    .message("Statement was canceled")
                    .with_query_id(&response.statement_id);
                StatementOutcome::Err(crate::kernel_error::carry_extended_status(
                    error,
                    &response.status,
                ))
            }
            StatementState::Closed => {
                // CLOSED is a terminal SUCCESS state — parity with JDBC's
                // `DatabricksSdkClient`, which treats SUCCEEDED and CLOSED
                // identically as success (anything else → handleFailedExecution).
                // It's the server's auto-close-on-completion signal. A CLOSED
                // response with NO result payload is a valid EMPTY result set
                // (common for DDL/DML and no-row queries that auto-close), NOT
                // an error: `create_reader` builds an `EmptyReader` from the
                // manifest schema for exactly this case (see its own CLOSED arm
                // in reader/mod.rs). Gating on `result.is_some()` here was both
                // stricter than JDBC and internally inconsistent with that.
                StatementOutcome::Done(raw)
            }
            StatementState::Pending | StatementState::Running => StatementOutcome::NotReady(raw),
        }
    }

    /// Poll until the server reports a raw terminal state.
    async fn wait_for_terminal(
        &self,
        response: ExecuteResponse,
        timeout: ExecutionTimeout,
        status_request_in_flight: &AtomicBool,
        poll_telemetry: Option<&StatementTelemetry>,
    ) -> Result<(ExecuteResponse, bool)> {
        let started = std::time::Instant::now();
        let mut current_response = response;
        let mut response_from_poll = false;

        loop {
            match current_response.status.state {
                StatementState::Pending | StatementState::Running => {
                    if matches!(timeout, ExecutionTimeout::Default)
                        && started.elapsed() >= self.config.poll_timeout
                    {
                        return Err(Error::timeout().message("Statement execution timed out"));
                    }
                    if matches!(
                        timeout,
                        ExecutionTimeout::Deadline(deadline)
                            if std::time::Instant::now() >= deadline
                    ) {
                        return Err(crate::statement::timeout::client_query_timeout_error(Some(
                            &current_response.statement_id,
                        )));
                    }
                    tokio::time::sleep(self.config.poll_interval).await;
                    // When the execution future is resumed during status grace,
                    // do not turn a completed poll sleep into a new status call.
                    if matches!(
                        timeout,
                        ExecutionTimeout::Deadline(deadline)
                            if std::time::Instant::now() >= deadline
                    ) {
                        return Err(crate::statement::timeout::client_query_timeout_error(Some(
                            &current_response.statement_id,
                        )));
                    }
                    debug!(
                        statement_id = %current_response.statement_id,
                        state = ?current_response.status.state,
                        "Polling statement status"
                    );
                    status_request_in_flight.store(true, Ordering::Release);
                    let status_started = std::time::Instant::now();
                    let status_result = self
                        .get_statement_status_raw(
                            &current_response.statement_id,
                            SessionAttribution::Current,
                        )
                        .await;
                    status_request_in_flight.store(false, Ordering::Release);
                    current_response = status_result?;
                    if let Some(telemetry) = poll_telemetry {
                        telemetry.record_poll(status_started.elapsed());
                    }
                    response_from_poll = true;
                }
                StatementState::Succeeded
                | StatementState::Failed
                | StatementState::Canceled
                | StatementState::Closed => {
                    return Ok((current_response, response_from_poll));
                }
            }
        }
    }

    fn spawn_statement_cleanup(&self, statement_id: String, state: StatementState) {
        let Some(action) = abandoned_cleanup_action(state) else {
            return;
        };
        if statement_id.is_empty() {
            return;
        }
        let (Some(runtime), Some(cleanup), Ok(transport)) = (
            self.runtime_handle.get(),
            self.statement_cleanup.get(),
            self.reader_factory()
                .and_then(ResultReaderFactory::transport),
        ) else {
            debug!(
                "abandoned metadata statement {statement_id}: no runtime or transport for cleanup"
            );
            return;
        };
        cleanup.dispatch(
            runtime,
            transport,
            Some(statement_id),
            action,
            ABANDONED_METADATA_CLEANUP,
        );
    }

    fn build_execute_request(
        &self,
        session_id: &str,
        sql: &str,
        scalar: &ExecuteParams,
        params: &ExecutionParams,
        request_type: RequestType,
        metadata_operation: Option<MetadataOperation>,
    ) -> Result<reqwest::Request> {
        if !params.parameter_sets.is_empty() && !self.supports_native_parameter_sets() {
            return Err(Error::not_implemented()
                .message(
                    "APC native parameter sets require negotiated protocol version V10 or later",
                )
                .with_sql_state("HYC00"));
        }
        if self.is_all_purpose_cluster() {
            if metadata_operation.is_some() {
                return Err(Error::not_implemented()
                    .message("APC remote catalogs are not supported")
                    .with_sql_state("HYC00"));
            }
            if !scalar.parameters.is_empty() && !self.supports_scalar_parameters() {
                return Err(Error::not_implemented()
                    .message("APC bound parameters require negotiated protocol version V8 or later")
                    .with_sql_state("HYC00"));
            }
            if scalar
                .parameters
                .iter()
                .chain(params.parameter_sets.iter().flat_map(|set| &set.parameters))
                .any(|parameter| {
                    let base = parameter
                        .param_type
                        .trim_start()
                        .split(|c: char| c.is_whitespace() || matches!(c, '<' | '('))
                        .next()
                        .unwrap_or("");
                    [
                        "BINARY",
                        "VARBINARY",
                        "ARRAY",
                        "MAP",
                        "STRUCT",
                        "VARIANT",
                        "GEOGRAPHY",
                        "GEOMETRY",
                    ]
                    .iter()
                    .any(|unsupported| base.eq_ignore_ascii_case(unsupported))
                })
            {
                return Err(Error::not_implemented()
                    .message("APC binary and complex parameters are not supported")
                    .with_sql_state("HYC00"));
            }
            if let Some(factory) = self.reader_factory.get() {
                factory.observe_session_sql(sql);
            }
        }
        let url = format!("{}/statements", self.base_url());

        let (warehouse_id, session_id) = match self.session_route.get() {
            Some(SessionRoute::Standard { .. }) | None => (
                self.warehouse_id().map(str::to_owned),
                Some(session_id.to_string()),
            ),
            Some(SessionRoute::Realtime { .. }) => (None, None),
        };
        let compression = if params
            .lz4_compression
            .unwrap_or(self.config.lz4_compression_enabled)
        {
            "LZ4_FRAME"
        } else {
            "NONE"
        };
        let request_body = ExecuteStatementRequest {
            warehouse_id,
            statement: sql.to_string(),
            session_id,
            session_version: self.current_session_version(),
            catalog: scalar.catalog.clone(),
            schema: scalar.schema.clone(),
            disposition: "INLINE_OR_EXTERNAL_LINKS".to_string(),
            format: if self.is_all_purpose_cluster() {
                "ARROW_BATCH"
            } else {
                "ARROW_STREAM"
            }
            .to_string(),
            wait_timeout: scalar.wait_timeout.clone(),
            on_wait_timeout: scalar.on_wait_timeout.clone(),
            row_limit: scalar.row_limit,
            result_compression: Some(compression.to_string()),
            parameters: scalar.parameters.clone(),
            query_tags: scalar.query_tags.clone(),
        };

        debug!("Executing statement at {}: {}", url, sql);

        let mut builder = self
            .http_client
            .inner()
            .request(Method::POST, &url)
            .header("Content-Type", "application/json");

        // Signal that a metadata query may be served fully synchronously, so
        // the server can skip the async statement machinery and answer in the
        // initial response.
        //
        // Sent unconditionally for metadata queries — there is no opt-out knob.
        // The header is advisory: a server that does not recognise it ignores
        // it and the query still succeeds through the normal path, so there is
        // no configuration a caller could need to express. (JDBC exposes an
        // EnableSeaSyncMetadata property for this; we deliberately don't, since
        // a flag whose only settings are "faster" and "same but slower" is a
        // support liability rather than a feature.)
        //
        // Metadata queries always run through `execute_and_read`, including
        // submitted pollable operations, so the header is safe here.
        if request_type == RequestType::ExecuteMetadataQuery {
            debug!("Adding {SEA_SYNC_METADATA_HEADER} for synchronous metadata query");
            builder = builder.header(SEA_SYNC_METADATA_HEADER, "true");
        }

        if let Some(operation) = metadata_operation {
            builder = builder.header(METADATA_OPERATION_HEADER, operation.header_value());
            if operation.supports_thrift_native() {
                builder = builder.header(REQUIRE_THRIFT_NATIVE_METADATA_HEADER, "true");
            }
        }

        let request_body = BatchRequest {
            statement: request_body,
            parameter_sets: &params.parameter_sets,
            backend_compute: self.backend_compute(),
        };
        builder
            .json(&request_body)
            .build()
            .map_err(|e| Error::invalid_argument().message(format!("Failed to build request: {e}")))
    }

    async fn send_execute_request(
        http_client: Arc<DatabricksHttpClient>,
        request: reqwest::Request,
        request_type: RequestType,
        all_purpose_cluster: bool,
    ) -> Result<ExecuteResponse> {
        let response = http_client.execute(request, request_type).await?;
        // Parse the raw bytes: `text()` would copy a multi-MB inline-Arrow
        // body into a `String` first.
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;

        let sea_response = Self::parse_response(&body, all_purpose_cluster, "execute")?;

        debug!(
            "Execute response: statement_id={}, status={:?}",
            sea_response.statement_id, sea_response.status.state
        );

        Ok(sea_response)
    }

    /// Call the execute statement API endpoint (without polling or reader creation).
    async fn call_execute_api(
        &self,
        session_id: &str,
        sql: &str,
        scalar: &ExecuteParams,
        params: &ExecutionParams,
        request_type: RequestType,
        metadata_operation: Option<MetadataOperation>,
    ) -> Result<ExecuteResponse> {
        let request = self.build_execute_request(
            session_id,
            sql,
            scalar,
            params,
            request_type,
            metadata_operation,
        )?;
        let response = Self::send_execute_request(
            Arc::clone(&self.http_client),
            request,
            request_type,
            self.is_all_purpose_cluster(),
        )
        .await?;
        self.observe_session_version(response.status.session_version);
        Ok(response)
    }

    /// Execute the POST on a spawned task so that dropping the caller mid-POST
    /// still cancels and closes any server statement once the reply arrives.
    async fn call_execute_api_with_abort_cleanup(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
        request: ExecutionRequest,
    ) -> Result<ExecuteResponse> {
        let Some(runtime) = self.runtime_handle.get() else {
            return self
                .call_execute_api(
                    session_id,
                    sql,
                    &params.scalar,
                    params,
                    request.request_type,
                    request.metadata_operation,
                )
                .await;
        };
        let built = self.build_execute_request(
            session_id,
            sql,
            &params.scalar,
            params,
            request.request_type,
            request.metadata_operation,
        )?;
        let http_client = Arc::clone(&self.http_client);
        let transport = self
            .reader_factory()
            .and_then(ResultReaderFactory::transport)
            .ok();
        let cleanup = self.statement_cleanup.get().cloned();
        let cleanup_runtime = runtime.clone();
        let all_purpose_cluster = self.is_all_purpose_cluster();
        let (tx, rx) = tokio::sync::oneshot::channel();
        // The POST keeps the caller's call context; cleanup after an abandoned
        // POST goes through the session's bounded cleanup, which runs without one.
        let post = tracing::Instrument::in_current_span(async move {
            let result = Self::send_execute_request(
                http_client,
                built,
                request.request_type,
                all_purpose_cluster,
            )
            .await;
            let Err(Ok(response)) = tx.send(result) else {
                return;
            };
            if let (Some(transport), Some(cleanup), Some(action)) = (
                transport,
                cleanup,
                abandoned_cleanup_action(response.status.state),
            ) {
                cleanup.dispatch(
                    &cleanup_runtime,
                    transport,
                    Some(response.statement_id),
                    action,
                    ABANDONED_METADATA_CLEANUP,
                );
            }
        });
        crate::auth::call_context::spawn_in_call_context(runtime, post);
        let mut inflight = InflightPostGuard {
            rx: Some(rx),
            transport: self,
        };
        let response = inflight
            .rx
            .as_mut()
            .expect("receiver present")
            .await
            .map_err(|_| {
                Error::internal().message("metadata execute task ended without a response")
            })??;
        inflight.rx = None;
        self.observe_session_version(response.status.session_version);
        Ok(response)
    }

    /// Convert SEA response to internal ExecuteResponse.
    fn convert_response(response: StatementExecutionResponse) -> Result<ExecuteResponse> {
        let result = response.result.map(Self::convert_result_data).transpose()?;

        Ok(ExecuteResponse {
            statement_id: response.statement_id,
            status: response.status,
            manifest: response.manifest,
            result,
        })
    }

    fn telemetry_result_format(response: &ExecuteResponse) -> ExecutionResultFormat {
        let Some(result) = response.result.as_ref() else {
            return ExecutionResultFormat::FormatUnspecified;
        };
        if result
            .external_links
            .as_ref()
            .is_some_and(|links| !links.is_empty())
        {
            ExecutionResultFormat::ExternalLinks
        } else if result.inline_arrow_data.is_some() {
            ExecutionResultFormat::InlineArrow
        } else {
            ExecutionResultFormat::FormatUnspecified
        }
    }

    fn telemetry_is_compressed(response: &ExecuteResponse) -> bool {
        matches!(
            CompressionCodec::from_manifest(
                response
                    .manifest
                    .as_ref()
                    .and_then(|manifest| manifest.result_compression.as_deref())
            ),
            CompressionCodec::Lz4Frame
        )
    }

    /// Execute through terminal-state mapping, without creating a reader.
    #[allow(clippy::too_many_arguments)]
    async fn execute_to_terminal(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
        request: ExecutionRequest,
        timeout: ExecutionTimeout,
        status_request_in_flight: &AtomicBool,
        metadata_abort: Option<&MetadataAbortGuard<'_>>,
    ) -> std::result::Result<TerminalExecution, TerminalExecutionFailure> {
        let response = if metadata_abort.is_some() {
            self.call_execute_api_with_abort_cleanup(session_id, sql, params, request)
                .await
        } else {
            self.call_execute_api(
                session_id,
                sql,
                &params.scalar,
                params,
                request.request_type,
                request.metadata_operation,
            )
            .await
        }
        .map_err(|error| TerminalExecutionFailure {
            statement_id: None,
            error,
        })?;
        let statement_id = response.statement_id.clone();

        if let Some(guard) = metadata_abort.filter(|_| !statement_id.is_empty()) {
            guard.record(statement_id.clone(), response.status.state);
        }

        // Publish the server statement id to the caller's canceller slot before
        // polling so a concurrent canceller can target a running sync query.
        if let Some(observer) = params.scalar.inflight_id_observer.as_ref() {
            if let Ok(mut slot) = observer.lock() {
                *slot = Some(statement_id.clone());
            }
        }

        let (response, response_from_poll) = self
            .wait_for_terminal(
                response,
                timeout,
                status_request_in_flight,
                params.status_poll_telemetry.as_ref(),
            )
            .await
            .map_err(|error| TerminalExecutionFailure {
                statement_id: Some(statement_id.clone()),
                error,
            })?;

        if let Some(guard) = metadata_abort {
            guard.update_state(response.status.state);
        }

        let outcome = match Self::terminal_outcome(response) {
            StatementOutcome::Done(response) => TerminalExecutionOutcome::Succeeded(response),
            StatementOutcome::Err(error) => TerminalExecutionOutcome::Failed(error),
            StatementOutcome::NotReady(_) => {
                unreachable!("wait_for_terminal returned a non-terminal response")
            }
        };

        Ok(TerminalExecution {
            statement_id,
            outcome,
            response_from_poll,
        })
    }

    /// Materialise a successful terminal response into a ready-to-read result.
    async fn materialise_response(
        &self,
        reader_factory: &ResultReaderFactory,
        response: ExecuteResponse,
    ) -> Result<ExecuteResult> {
        // `create_reader` wraps in a `ResultPostProcessor` internally, so the
        // reader returned here already carries the server-reported per-column
        // metadata (`databricks.type_name` etc.) on its schema and on every
        // emitted batch. Bindings (PySQL, future ADBC) read those attributes to
        // recover the precise type for columns whose Arrow shape collapses
        // (VARIANT → Utf8, intervals → Interval, GEOMETRY/GEOGRAPHY → Utf8).
        // The post-processor also handles the optional complex-types-as-JSON
        // rewrite in the same pass and can eagerly download CloudFetch chunk 0
        // to extract its schema.
        let reader = reader_factory
            .create_reader(
                &response.statement_id,
                &response,
                SessionAttribution::Current,
            )
            .await?;

        // Carry the full status forward so the executed handle can skip a
        // redundant CloseStatement when the server already cleaned up
        // (state=Closed) and expose extended status fields without another
        // GetStatementStatus round-trip.
        let telemetry_result_format = Self::telemetry_result_format(&response);
        let telemetry_is_compressed = Self::telemetry_is_compressed(&response);
        Ok(ExecuteResult {
            statement_id: response.statement_id,
            reader,
            manifest: response.manifest,
            telemetry_result_format,
            telemetry_is_compressed,
            status: response.status,
        })
    }

    /// Execute a SQL statement end-to-end: raw execution → result materialisation.
    ///
    /// Shared implementation for both user queries (`ExecuteStatement`) and
    /// metadata queries (`ExecuteMetadataQuery`). The `request_type` controls
    /// the retry strategy (idempotent vs non-idempotent).
    async fn execute_and_read(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
        request_type: RequestType,
        metadata_operation: Option<MetadataOperation>,
        timeout: ExecutionTimeout,
    ) -> Result<ExecuteResult> {
        // After call_execute_api succeeds, the SEA statement is open
        // on the server. Any subsequent failure before we hand back
        // an ExecuteResult (which wraps it in an ExecutedStatement
        // whose Drop / explicit close() cleans up) would orphan the
        // server-side statement until SQL Gateway's
        // CommandInactivityTimeout (~1h) reclaims it. Two known
        // paths into that gap:
        //
        //   - wait_for_terminal times out (`Error::timeout`) while
        //     the server still considers the statement live in
        //     PENDING / RUNNING. (Terminal FAILED / CANCELED is the
        //     server's own cleanup signal — no CloseStatement
        //     needed.)
        //   - create_reader fails. The most likely sub-failure today
        //     is `ResultPostProcessor::new ->
        //     StreamingCloudFetchProvider::get_schema` eagerly
        //     downloading chunk 0 to extract the result schema; a
        //     non-retriable 4xx / 5xx on that GET propagates up.
        //
        let status_request_in_flight = AtomicBool::new(false);
        let arm_abort_cleanup =
            request_type == RequestType::ExecuteMetadataQuery || params.abort_cleanup;
        // Every caller that arms the guard runs without a client deadline, so the
        // deadline branches below never leave an armed guard to repeat the timeout
        // cleanup.
        debug_assert!(!arm_abort_cleanup || !matches!(timeout, ExecutionTimeout::Deadline(_)));
        let metadata_abort = arm_abort_cleanup.then(|| MetadataAbortGuard {
            transport: self,
            statement: std::sync::Mutex::new(None),
        });
        let execution = self.execute_to_terminal(
            session_id,
            sql,
            params,
            ExecutionRequest {
                request_type,
                metadata_operation,
            },
            timeout,
            &status_request_in_flight,
            metadata_abort.as_ref(),
        );
        tokio::pin!(execution);
        let execution_result = match timeout {
            ExecutionTimeout::Deadline(deadline) => {
                let deadline = tokio::time::Instant::from_std(deadline);
                match tokio::time::timeout_at(deadline, &mut execution).await {
                    Ok(result) => result,
                    Err(_) if status_request_in_flight.load(Ordering::Acquire) => {
                        let grace_deadline = deadline
                            .checked_add(
                                crate::statement::timeout::CLIENT_QUERY_TIMEOUT_STATUS_GRACE,
                            )
                            .unwrap_or(deadline);
                        match tokio::time::timeout_at(grace_deadline, &mut execution).await {
                            // Terminal server errors are mapped into a successful
                            // TerminalExecution, so only that shape may beat the
                            // client timeout during grace.
                            Ok(Ok(terminal)) => Ok(terminal),
                            Ok(Err(_)) | Err(_) => {
                                let query_id = timeout_query_id(params);
                                return Err(crate::statement::timeout::client_query_timeout_error(
                                    query_id.as_deref(),
                                ));
                            }
                        }
                    }
                    Err(_) => {
                        let query_id = timeout_query_id(params);
                        return Err(crate::statement::timeout::client_query_timeout_error(
                            query_id.as_deref(),
                        ));
                    }
                }
            }
            ExecutionTimeout::Default | ExecutionTimeout::Unlimited => execution.await,
        };
        let terminal = match execution_result {
            Ok(terminal) => terminal,
            Err(TerminalExecutionFailure {
                statement_id,
                error,
            }) => {
                // The deadline can become ready in the same scheduler tick as
                // the poll sleep. If the inner check wins, preserve the normal
                // timeout contract: the statement layer dispatches bounded
                // cancel/close cleanup without delaying this return.
                if crate::statement::timeout::is_client_query_timeout(&error) {
                    return Err(error);
                }
                if let Some(statement_id) = statement_id {
                    self.close_orphaned_statement(&statement_id, "wait_for_terminal")
                        .await;
                    if let Some(guard) = &metadata_abort {
                        guard.disarm();
                    }
                }
                return Err(error);
            }
        };

        let TerminalExecution {
            statement_id,
            outcome,
            response_from_poll,
        } = terminal;
        let mut response = match outcome {
            TerminalExecutionOutcome::Succeeded(response) => response,
            TerminalExecutionOutcome::Failed(error) => {
                self.close_orphaned_statement(&statement_id, "terminal_outcome")
                    .await;
                if let Some(guard) = &metadata_abort {
                    guard.disarm();
                }
                return Err(error);
            }
        };
        // Preserve the old sync behavior: a terminal GetStatementStatus response
        // is DML-enriched before the result reader is handed off. It now happens
        // after terminal mapping, keeping this result work out of the execution
        // phase without shifting it onto the public result stream.
        if response_from_poll {
            self.enrich_num_modified_rows(&mut response, SessionAttribution::Current)
                .await;
        }

        let reader_factory = self.reader_factory()?;
        match self.materialise_response(reader_factory, response).await {
            Ok(result) => {
                // Metadata callers attach a StatementCloseGuard in the same
                // poll before awaiting schema or batches, and an abort-cleanup
                // Statement::execute holds one until its handle exists.
                if let Some(guard) = &metadata_abort {
                    guard.disarm();
                }
                Ok(result)
            }
            Err(error) => {
                self.close_orphaned_statement(&statement_id, "create_reader")
                    .await;
                if let Some(guard) = &metadata_abort {
                    guard.disarm();
                }
                Err(error)
            }
        }
    }

    /// Best-effort close for a server-side statement we opened but
    /// can't hand off to an `ExecutedStatement` because of a failure
    /// in `wait_for_terminal`, terminal outcome handling, or `create_reader`.
    /// The trait method
    /// `close_statement` already swallows its own errors (line 797);
    /// the wrapper here is just a logging seam so a future failure
    /// to clean up shows up in traces with the failing-phase
    /// attribution (`wait_for_terminal` vs `terminal_outcome` vs `create_reader`).
    async fn close_orphaned_statement(&self, statement_id: &str, phase: &str) {
        // A synchronously-rejected request (e.g. a `BAD_REQUEST`
        // parameter-binding failure) returns FAILED with no
        // `statement_id` — nothing was opened server-side, so there is
        // nothing to close. Skip rather than issue a CloseStatement for
        // an empty id.
        if statement_id.is_empty() {
            return;
        }
        debug!(
            statement_id = %statement_id,
            phase = %phase,
            "execute_and_read: closing orphaned statement after failure"
        );
        if let Err(e) = crate::auth::call_context::without_call_context(
            <Self as Transport>::close_statement(self, statement_id),
        )
        .await
        {
            // `close_statement` is documented as best-effort and
            // returns Ok even on inner failure (see body), but the
            // signature is fallible so future implementations can
            // surface real errors. Demote to warn — the caller is
            // already returning the originating error.
            warn!(
                statement_id = %statement_id,
                phase = %phase,
                error = %e,
                "execute_and_read: orphan-close failed; statement may linger \
                 until SQL Gateway CommandInactivityTimeout"
            );
        }
    }
}

/// Convert a parsed `GetChunksResponse` into the kernel-facing
/// `ChunkLinkFetchResult`. Extracted from `get_result_chunks`
/// so the continuation derivation (top-level vs per-link
/// `next_chunk_index`, `next_row_offset` from `.last()`,
/// `has_more` flag) is unit-testable without setting up a
/// wiremock for `/result/chunks/{N}`.
///
/// Continuation derivation:
/// - `next_chunk_index` prefers the top-level field, falling
///   back to the *last* link's `next_chunk_index` if the
///   top-level is absent.
/// - `next_row_offset` comes from the last link's
///   `row_offset + row_count` (saturating).
/// - `has_more = next_chunk_index.is_some()`.
fn derive_chunk_fetch_result(chunks_response: GetChunksResponse) -> Result<ChunkLinkFetchResult> {
    let links = if let Some(ref external_links) = chunks_response.external_links {
        external_links
            .iter()
            .map(CloudFetchLink::from_external_link)
            .collect::<Result<Vec<_>>>()?
    } else {
        vec![]
    };

    // The `next_chunk_index` may be:
    // 1. At the top level of the response, OR
    // 2. Inside the external_link (each link knows its next chunk)
    //
    // Prefer top-level, fall back to the *last* link's
    // `next_chunk_index`. A previous version of this code read
    // `links.first()` — wrong if the batch contains multiple
    // links, since only the last link's continuation pointer is
    // meaningful. Today the SEA chunk-fetch endpoint typically
    // returns a single link per response so the bug was latent,
    // but extracting this into a unit-testable function makes a
    // regression to `.first()` impossible to land silently.
    let next_chunk_index = chunks_response.next_chunk_index.or_else(|| {
        chunks_response
            .external_links
            .as_ref()
            .and_then(|links| links.last())
            .and_then(|link| link.next_chunk_index)
    });

    let has_more = next_chunk_index.is_some();

    // Per the bounded-SEA-API contract for OSS drivers, the
    // server-provided `external_links[].row_offset` is what the
    // next fetch must send back. We propagate the last link's
    // `row_offset + row_count` as the offset for the *next*
    // fetch. `saturating_add` so a malicious/buggy server
    // emitting `i64::MAX` row counts can't trigger an arithmetic
    // panic in debug builds.
    let next_row_offset = if has_more {
        links
            .last()
            .map(|l| l.row_offset.saturating_add(l.row_count))
    } else {
        None
    };

    Ok(ChunkLinkFetchResult {
        links,
        has_more,
        next_chunk_index,
        next_row_offset,
    })
}

#[async_trait]
impl Transport for SeaRestTransport {
    fn is_all_purpose_cluster(&self) -> bool {
        matches!(self.target, ComputeTarget::AllPurposeCluster(_))
    }

    fn supports_native_parameter_sets(&self) -> bool {
        !self.is_all_purpose_cluster()
            || self
                .negotiated_protocol_version
                .get()
                .copied()
                .flatten()
                .is_some_and(|version| version >= APC_NATIVE_PARAMETER_SETS_PROTOCOL_VERSION)
    }

    async fn create_session(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        mut session_config: HashMap<String, String>,
    ) -> Result<SessionInfo> {
        let url = self.warehouse_sessions_url();

        if !self.config.cloudfetch_enabled {
            session_config.retain(|key, _| !key.eq_ignore_ascii_case("can_cloud_download"));
            session_config.insert("can_cloud_download".to_string(), "false".to_string());
        }

        debug!("Creating session at {}", url);

        let builder = self
            .http_client
            .inner()
            .request(Method::POST, &url)
            .header("Content-Type", "application/json");
        let builder = match self.backend_compute() {
            Some(backend_compute) => builder.json(&ApcSessionRequest {
                backend_compute,
                catalog,
                schema,
                session_confs: &session_config,
            }),
            None => builder.json(&CreateSessionRequest {
                warehouse_id: None,
                catalog: catalog.map(str::to_owned),
                schema: schema.map(str::to_owned),
                session_confs: session_config,
                execution_mode: SessionExecutionMode::Fast,
            }),
        };
        let request = builder.build().map_err(|e| {
            Error::invalid_argument().message(format!("Failed to build request: {e}"))
        })?;

        let response = self
            .http_client
            .execute(request, RequestType::CreateSession)
            .await?;
        let realtime = response
            .headers()
            .get(REALTIME_SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let body = response
            .text()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;

        let session_response: CreateSessionResponse = if self.is_all_purpose_cluster() {
            let response: ApcCreateSessionResponse = serde_json::from_str(&body).map_err(|_| {
                Error::data_loss()
                    .message("malformed APC session response")
                    .with_sql_state("HY000")
            })?;
            if response.common.session_id.is_empty() {
                return Err(Error::data_loss()
                    .message("APC session response is missing session_id")
                    .with_sql_state("HY000"));
            }
            let _ = self
                .negotiated_protocol_version
                .set(response.negotiated_protocol_version);
            response.common
        } else {
            serde_json::from_str(&body).map_err(|e| {
                Error::data_loss().message(format!(
                    "Failed to parse session response: {e} - body: {body}"
                ))
            })?
        };
        let route = if self.is_all_purpose_cluster() {
            SessionRoute::Standard {
                session_url: self.target_query(format!(
                    "{}/sessions/{}",
                    self.base_url(),
                    session_response.session_id
                ))?,
            }
        } else if realtime {
            SessionRoute::Realtime {
                session_url: format!("{}/{}", url, session_response.session_id),
            }
        } else {
            SessionRoute::Standard {
                // SEA requires warehouse_id on standard session close to avoid HTTP 400.
                session_url: format!(
                    "{}/sessions/{}?warehouse_id={}",
                    self.base_url(),
                    session_response.session_id,
                    self.warehouse_id().unwrap_or_default()
                ),
            }
        };
        self.session_route.set(route).map_err(|_| {
            Error::invalid_state().message("SQL transport already created a session")
        })?;
        self.observe_session_version(session_response.session_version);

        debug!("Created session: {}", session_response.session_id);

        Ok(SessionInfo {
            session_id: session_response.session_id,
        })
    }

    async fn delete_session(&self) -> Result<()> {
        let route = self.session_route.get().ok_or_else(|| {
            Error::invalid_state().message("SQL transport has not created a session")
        })?;
        let url = match route {
            SessionRoute::Standard { session_url } | SessionRoute::Realtime { session_url } => {
                session_url
            }
        };

        debug!("Deleting session at {}", url);

        let request = self
            .http_client
            .inner()
            .request(Method::DELETE, url.as_str())
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

        // Best-effort cleanup. The HTTP client already retries the
        // global Sea-category ceiling (900s / 5 attempts) before
        // surfacing a final error here; once we're past that, the
        // session was probably already torn down by an idle timeout
        // or the network is hard down. Log so failures aren't
        // invisible, but don't propagate — the caller has no
        // useful recovery path.
        if let Err(e) = self
            .http_client
            .execute(request, RequestType::CloseSession)
            .await
        {
            crate::klog::warn!(
                session_url = %url,
                error = %e,
                "delete_session failed after HTTP retries; server-side session will be reclaimed by idle timeout"
            );
        } else {
            debug!("Deleted session at {}", url);
        }

        Ok(())
    }

    async fn execute_statement(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
        timeout: ExecutionTimeout,
    ) -> Result<ExecuteResult> {
        self.execute_and_read(
            session_id,
            sql,
            params,
            RequestType::ExecuteStatement,
            None,
            timeout,
        )
        .await
    }

    async fn submit_statement(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
    ) -> Result<ExecuteResponse> {
        // Single POST /statements; no polling, no reader creation.
        // Force `wait_timeout = "0s"` regardless of what the caller
        // passed — submit's contract is "no wait", and silently
        // honouring a non-zero caller value would defeat the point
        // (the server would block up to 50s and we'd just be slower
        // about handing back a PENDING handle). `RequestType::ExecuteStatement`
        // matches the retry policy of the sync path — submit is also
        // non-idempotent in the worst case (e.g. an INSERT submitted
        // twice).
        let mut scalar = params.scalar.clone();
        scalar.wait_timeout = Some("0s".to_string());
        scalar.on_wait_timeout = Some("CONTINUE".to_string());
        self.call_execute_api(
            session_id,
            sql,
            &scalar,
            params,
            RequestType::ExecuteStatement,
            None,
        )
        .await
    }

    async fn execute_statement_direct(
        &self,
        session_id: &str,
        sql: &str,
        params: &ExecutionParams,
    ) -> Result<DirectOutcome> {
        // directResults model: OMIT `wait_timeout` (exactly like the sync
        // `execute` path) so the server applies its default ~10s inline wait
        // AND auto-closes on success (returns `state=CLOSED`). This is the fast
        // path: a quick query / fire-and-forget DDL comes back terminal AND
        // already server-closed, so the handle's `close()` is a true no-op (no
        // cancel+close round-trip that would otherwise discard an unfetched
        // result). Setting `wait_timeout=10s` explicitly instead yields
        // `SUCCEEDED` (statement still alive → needs an explicit cancel+close),
        // which is both slower and breaks fire-and-forget. We just DON'T run the
        // internal poll loop: a query that outlasts the inline wait
        // comes back `Running` for the caller to poll/cancel.
        let response = self
            .call_execute_api(
                session_id,
                sql,
                &params.scalar,
                params,
                RequestType::ExecuteStatement,
                None,
            )
            .await?;
        let statement_id = response.statement_id.clone();

        // Publish the server statement id to the caller's canceller slot now —
        // a concurrent `StatementCanceller::cancel()` (the Running arm) can
        // target the still-running query immediately, no mid-execute observer
        // race (the id is known from this POST response).
        if let Some(observer) = params.scalar.inflight_id_observer.as_ref() {
            if let Ok(mut slot) = observer.lock() {
                *slot = Some(statement_id.clone());
            }
        }

        match Self::terminal_outcome(response) {
            // Terminal + succeeded within the inline wait → materialise the
            // reader from the inline result (no extra GetStatementResult).
            StatementOutcome::Done(r) => {
                let reader_factory = self.reader_factory()?;
                let reader = match reader_factory
                    .create_reader(&r.statement_id, &r, SessionAttribution::Current)
                    .await
                {
                    Ok(reader) => reader,
                    Err(e) => {
                        self.close_orphaned_statement(&statement_id, "create_reader (direct)")
                            .await;
                        return Err(e);
                    }
                };
                let telemetry_result_format = Self::telemetry_result_format(&r);
                let telemetry_is_compressed = Self::telemetry_is_compressed(&r);
                Ok(DirectOutcome::Completed(ExecuteResult {
                    statement_id: r.statement_id,
                    reader,
                    manifest: r.manifest,
                    telemetry_result_format,
                    telemetry_is_compressed,
                    status: r.status,
                }))
            }
            // Still running after the inline wait → hand back a running handle;
            // the caller polls (and may cancel) via the statement id.
            StatementOutcome::NotReady(r) => Ok(DirectOutcome::Running(r)),
            // Inline terminal failure/cancel → surface it (close the orphan).
            StatementOutcome::Err(e) => {
                self.close_orphaned_statement(&statement_id, "execute_statement_direct")
                    .await;
                Err(e)
            }
        }
    }

    async fn completed_result(
        &self,
        response: &ExecuteResponse,
        session_attribution: SessionAttribution,
    ) -> Result<Option<ExecuteResult>> {
        match Self::terminal_outcome(response) {
            StatementOutcome::Done(r) => {
                let reader_factory = self.reader_factory()?;
                let reader = reader_factory
                    .create_reader(&r.statement_id, r, session_attribution)
                    .await?;
                let telemetry_result_format = Self::telemetry_result_format(r);
                let telemetry_is_compressed = Self::telemetry_is_compressed(r);
                Ok(Some(ExecuteResult {
                    statement_id: r.statement_id.clone(),
                    reader,
                    manifest: r.manifest.clone(),
                    telemetry_result_format,
                    telemetry_is_compressed,
                    status: r.status.clone(),
                }))
            }
            StatementOutcome::NotReady(_) => Ok(None),
            StatementOutcome::Err(e) => Err(e),
        }
    }

    async fn statement_status(
        &self,
        statement_id: &str,
        session_attribution: SessionAttribution,
    ) -> Result<ExecuteResponse> {
        self.get_statement_status(statement_id, session_attribution)
            .await
    }

    async fn apc_result_page(
        &self,
        statement_id: &str,
        chunk_index: i64,
        row_offset: i64,
        session_attribution: SessionAttribution,
    ) -> Result<(Option<crate::types::sea::ResultManifest>, ExecuteResultData)> {
        if statement_id.is_empty() || chunk_index < 0 || row_offset < 0 {
            return Err(Error::data_loss()
                .message("invalid APC result cursor")
                .with_sql_state("HY000"));
        }
        let url = self.target_query(format!(
            "{}/statements/{}/result/chunks/{}?row_offset={}",
            self.statement_read_base_url(session_attribution),
            statement_id,
            chunk_index,
            row_offset,
        ))?;
        let request = self
            .http_client
            .inner()
            .request(Method::GET, &url)
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;
        let response = self
            .http_client
            .execute(request, RequestType::GetResultChunks)
            .await?;
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;
        #[derive(serde::Deserialize)]
        struct Page {
            #[serde(default)]
            manifest: Option<ApcResultManifest>,
            #[serde(flatten)]
            data: ApcResultData,
        }
        let page: Page = serde_json::from_slice(&body).map_err(|_| {
            Error::data_loss()
                .message("malformed APC result page")
                .with_sql_state("HY000")
        })?;
        let manifest = page.manifest.map(Into::into);
        let data = Self::convert_apc_result_data(page.data, statement_id)?;
        Ok((manifest, data))
    }

    async fn get_result_chunks(
        &self,
        statement_id: &str,
        chunk_index: i64,
        row_offset: i64,
        session_attribution: SessionAttribution,
    ) -> Result<ChunkLinkFetchResult> {
        let url =
            self.result_chunks_url(statement_id, chunk_index, row_offset, session_attribution);

        debug!("Getting result chunks at {}", url);

        let request = self
            .http_client
            .inner()
            .request(Method::GET, &url)
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

        let response = self
            .http_client
            .execute(request, RequestType::GetResultChunks)
            .await?;
        let body = response
            .text()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;

        let chunks_response: GetChunksResponse = serde_json::from_str(&body).map_err(|e| {
            Error::data_loss().message(format!(
                "Failed to parse chunks response: {e} - body: {body}"
            ))
        })?;

        let result = derive_chunk_fetch_result(chunks_response)?;
        debug!(
            "Chunks response: {} links, next_chunk_index={:?}, next_row_offset={:?}, has_more={}",
            result.links.len(),
            result.next_chunk_index,
            result.next_row_offset,
            result.has_more,
        );
        Ok(result)
    }

    async fn get_inline_chunk(
        &self,
        statement_id: &str,
        chunk_index: i64,
        row_offset: i64,
        session_attribution: SessionAttribution,
    ) -> Result<InlineChunkFetchResult> {
        // Same endpoint as CloudFetch chunk-link fetching, but on
        // the inline-Arrow path the response carries Arrow IPC bytes
        // in `attachment` instead of `external_links`. `row_offset`
        // is sent unconditionally on the inline path — required
        // from drivers per the bounded SEA API contract, and the
        // ThriftServer `FETCH_ABSOLUTE` cursor needs it to find
        // the right row even when row_offset == 0 (the first
        // chunk of a paginated inline result is still a fetch
        // with row_offset = 0; omitting the parameter would be
        // ambiguous from the server's perspective).
        debug_assert!(
            row_offset >= 0,
            "row_offset must be non-negative on the SEA wire (got {row_offset})",
        );
        let row_offset = row_offset.max(0);
        let url = format!(
            "{}/statements/{}/result/chunks/{}?row_offset={}",
            self.statement_read_base_url(session_attribution),
            statement_id,
            chunk_index,
            row_offset,
        );

        debug!(
            "Getting inline chunk {} at {} (row_offset={})",
            chunk_index, url, row_offset
        );

        let request = self
            .http_client
            .inner()
            .request(Method::GET, &url)
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

        let response = self
            .http_client
            .execute(request, RequestType::GetResultChunks)
            .await?;
        // Parse the raw bytes: `text()` would copy a multi-MB inline-Arrow
        // body into a `String` first.
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::network_error().message(format!("Failed to read response: {e}")))?;

        let chunks_response: GetChunksResponse = serde_json::from_slice(&body).map_err(|e| {
            Error::data_loss().message(format!(
                "Failed to parse inline chunk response: {e} - body: {}",
                String::from_utf8_lossy(&body)
            ))
        })?;

        let bytes = chunks_response.attachment.ok_or_else(|| {
            Error::data_loss().message(format!(
                "Inline chunk {} response missing `attachment` field — \
                 server did not return inline Arrow data and \
                 returned a CloudFetch response",
                chunk_index
            ))
        })?;

        // Per the bounded SEA API contract, the chunk metadata we
        // need is on the response itself (top-level, not nested).
        //
        // `chunk_index` and `row_offset`: fall back to the values
        // we sent in the request — the server is supposed to echo
        // them back, but a missing field can be reconstructed from
        // the request without ambiguity.
        //
        // `row_count`: cannot be defaulted. A missing `row_count`
        // on a response that DOES carry an attachment is a server
        // contract violation; defaulting it to 0 would silently
        // corrupt the next-fetch row_offset (we compute
        // `row_offset + row_count` for the continuation). Surface
        // as `data_loss` so the consumer sees a typed error rather
        // than silently-dropped rows.
        let chunk_idx = chunks_response.chunk_index.unwrap_or(chunk_index);
        let returned_row_offset = chunks_response.row_offset.unwrap_or(row_offset);
        let row_count = chunks_response.row_count.ok_or_else(|| {
            Error::data_loss().message(format!(
                "Inline chunk {} response carries `attachment` but no `row_count` — \
                 cannot derive next-fetch row_offset safely. Body: {}",
                chunk_idx,
                String::from_utf8_lossy(&body),
            ))
        })?;
        let next_chunk_index = chunks_response.next_chunk_index;

        debug!(
            "Inline chunk {} response: row_offset={}, row_count={}, next_chunk_index={:?}, bytes={}",
            chunk_idx,
            returned_row_offset,
            row_count,
            next_chunk_index,
            bytes.len(),
        );

        Ok(InlineChunkFetchResult {
            bytes,
            chunk_index: chunk_idx,
            row_offset: returned_row_offset,
            row_count,
            next_chunk_index,
        })
    }

    fn poll_config(&self) -> TransportConfig {
        self.config.clone()
    }

    async fn cancel_statement(&self, statement_id: &str) -> Result<()> {
        if self.is_all_purpose_cluster() && statement_id.is_empty() {
            return Ok(());
        }
        let url = format!("{}/statements/{}/cancel", self.base_url(), statement_id);

        debug!("Canceling statement at {}", url);

        let mut builder = self.http_client.inner().request(Method::POST, &url);
        if let Some(backend_compute) = self.backend_compute() {
            builder = builder.json(&serde_json::json!({ "backend_compute": backend_compute }));
        }
        let request = builder.build().map_err(|e| {
            Error::invalid_argument().message(format!("Failed to build request: {e}"))
        })?;

        self.http_client
            .execute(request, RequestType::CancelStatement)
            .await?;

        debug!("Canceled statement: {}", statement_id);

        Ok(())
    }

    async fn close_statement(&self, statement_id: &str) -> Result<()> {
        if self.is_all_purpose_cluster() && statement_id.is_empty() {
            return Ok(());
        }
        let url = self.target_query(format!("{}/statements/{}", self.base_url(), statement_id))?;

        debug!("Closing statement at {}", url);

        let request = self
            .http_client
            .inner()
            .request(Method::DELETE, &url)
            .build()
            .map_err(|e| {
                Error::invalid_argument().message(format!("Failed to build request: {e}"))
            })?;

        // Surface the wire error so the caller's retry-on-failure path can
        // run — `ExecutedStatement::close` / `ExecutedAsyncStatement::close`
        // only flip their `closed` flag on success, so a swallowed error here
        // would make their store-on-success semantics dead code (and a failed
        // explicit close would look like it succeeded). The HTTP client has
        // already applied the SEA retry policy, so callers see only the
        // post-retry result; the `Drop` fire-and-forget fallback close still
        // runs on the kernel side if the explicit close errored.
        if let Err(e) = self
            .http_client
            .execute(request, RequestType::CloseStatement)
            .await
        {
            crate::klog::warn!(
                statement_id = %statement_id,
                error = %e,
                "close_statement failed after HTTP retries; surfacing to caller (Drop fallback close will run)"
            );
            return Err(e);
        }

        debug!("Closed statement: {}", statement_id);

        Ok(())
    }

    // --- Metadata ---

    async fn list_catalogs(&self, session_id: &str) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::new().build_show_catalogs();
        debug!("list_catalogs: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Catalogs),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_schemas(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
    ) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::new()
            .with_catalog(catalog)
            .with_schema_pattern(schema_pattern)
            .build_show_schemas();
        debug!("list_schemas: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Schemas),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_tables(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
        table_pattern: Option<&str>,
        _table_types: Option<&[&str]>,
    ) -> Result<ExecuteResult> {
        // Note: table_types filtering is done client-side after fetching
        let sql = SqlCommandBuilder::new()
            .with_catalog(catalog)
            .with_schema_pattern(schema_pattern)
            .with_table_pattern(table_pattern)
            .build_show_tables();
        debug!("list_tables: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Tables),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_columns(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
        table_pattern: Option<&str>,
        column_pattern: Option<&str>,
    ) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::new()
            .with_schema_pattern(schema_pattern)
            .with_table_pattern(table_pattern)
            .with_column_pattern(column_pattern)
            .build_show_columns(catalog);
        debug!("list_columns: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Columns),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_procedures(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
        procedure_pattern: Option<&str>,
    ) -> Result<ExecuteResult> {
        let sql =
            SqlCommandBuilder::build_get_procedures(catalog, schema_pattern, procedure_pattern);
        debug!("list_procedures: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Procedures),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_functions(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
        function_pattern: Option<&str>,
    ) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::build_get_functions(catalog, schema_pattern, function_pattern);
        debug!("list_functions: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::Functions),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_procedure_columns(
        &self,
        session_id: &str,
        catalog: Option<&str>,
        schema_pattern: Option<&str>,
        procedure_pattern: Option<&str>,
        column_pattern: Option<&str>,
    ) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::build_get_procedure_columns(
            catalog,
            schema_pattern,
            procedure_pattern,
            column_pattern,
        );
        debug!("list_procedure_columns: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::ProcedureColumns),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_primary_keys(
        &self,
        session_id: &str,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<ExecuteResult> {
        let sql = SqlCommandBuilder::build_show_primary_keys(catalog, schema, table);
        debug!("list_primary_keys: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::PrimaryKeys),
            ExecutionTimeout::Default,
        )
        .await
    }

    async fn list_foreign_keys(
        &self,
        session_id: &str,
        _parent_catalog: Option<&str>,
        _parent_schema: Option<&str>,
        _parent_table: Option<&str>,
        foreign_catalog: &str,
        foreign_schema: &str,
        foreign_table: &str,
    ) -> Result<ExecuteResult> {
        // ODBC `SQLForeignKeys` and JDBC `getImportedKeys` /
        // `getCrossReference` collapse into one Transport call here:
        // the foreign side identifies the table, the parent side (if
        // provided) is a post-fetch filter on the result's `parent*`
        // columns. Databricks `SHOW FOREIGN KEYS IN ...` is
        // server-side single-sided — it queries by the foreign
        // (FK-bearing) table only and returns the parent linkage as
        // result columns. The kernel passes those columns through
        // unchanged; wrappers narrow on `parentCatalogName` /
        // `parentNamespace` / `parentTableName` if the caller
        // provided a parent-side filter.
        let sql = SqlCommandBuilder::build_show_foreign_keys(
            foreign_catalog,
            foreign_schema,
            foreign_table,
        );
        debug!("list_foreign_keys: {}", sql);
        self.execute_and_read(
            session_id,
            &sql,
            &ExecutionParams::default(),
            RequestType::ExecuteMetadataQuery,
            Some(MetadataOperation::CrossReference),
            ExecutionTimeout::Default,
        )
        .await
    }

    fn list_table_types(&self) -> Vec<String> {
        vec![
            "SYSTEM TABLE".to_string(),
            "TABLE".to_string(),
            "VIEW".to_string(),
            "METRIC_VIEW".to_string(),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::PersonalAccessToken;
    use crate::client::retry::{build_retry_configs, RetryConfig};
    use crate::client::HttpClientConfig;
    use crate::config::GeospatialResultRepresentation;
    use crate::reader::post_processor::PostProcessOptions;
    use crate::result_stream::{ResultBatch, ResultStream};
    use crate::types::cloudfetch::CloudFetchConfig;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field, Schema};
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use serde_json::json;

    fn create_test_client() -> SeaRestTransport {
        let retry_configs = build_retry_configs(&RetryConfig::default(), &HashMap::new());
        let http_client = Arc::new(
            DatabricksHttpClient::new(HttpClientConfig::default(), retry_configs).unwrap(),
        );
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
        http_client.set_auth_provider(auth);
        SeaRestTransport::new(
            http_client,
            "https://test.databricks.com",
            "warehouse-123",
            TransportConfig::default(),
        )
    }

    fn create_ready_test_client_against(
        host: &str,
        config: TransportConfig,
    ) -> Arc<SeaRestTransport> {
        let retry_configs = build_retry_configs(&RetryConfig::default(), &HashMap::new());
        let http_client = Arc::new(
            DatabricksHttpClient::new(HttpClientConfig::default(), retry_configs).unwrap(),
        );
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
        http_client.set_auth_provider(auth);

        let transport = Arc::new(SeaRestTransport::new(
            http_client.clone(),
            host,
            "warehouse-123",
            config,
        ));
        let runtime_handle = tokio::runtime::Handle::current();
        let reader_factory = ResultReaderFactory::new(
            Arc::<SeaRestTransport>::downgrade(&transport),
            http_client,
            CloudFetchConfig::default(),
            PostProcessOptions::default(),
            GeospatialResultRepresentation::String,
            runtime_handle.clone(),
        );
        transport.set_reader_factory(reader_factory, runtime_handle);
        transport
    }

    fn succeeded_inline_dml_body(statement_id: &str, affected_rows: i64) -> String {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "num_affected_rows",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![affected_rows]))],
        )
        .unwrap();
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        json!({
            "statement_id": statement_id,
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "format": "ARROW_STREAM",
                "schema": {
                    "column_count": 1,
                    "columns": [{
                        "name": "num_affected_rows",
                        "type_name": "BIGINT",
                        "type_text": "BIGINT",
                        "position": 0,
                    }],
                },
                "total_chunk_count": 1,
                "total_row_count": 1,
                "total_byte_count": ipc.len() as i64,
                "truncated": false,
            },
            "result": {
                "chunk_index": 0,
                "row_offset": 0,
                "row_count": 1,
                "byte_count": ipc.len() as i64,
                "attachment": STANDARD.encode(&ipc),
            },
        })
        .to_string()
    }

    #[tokio::test]
    async fn apc_negotiation_is_session_scoped_for_scalar_and_native_bindings() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for negotiated in [
            Some(42251),
            Some(42250),
            Some(42249),
            Some(42248),
            Some(42247),
            None,
        ] {
            let server = MockServer::start().await;
            let mut body = json!({
                "session_id":"raw-session",
                "session_version":{"version_id":99999}
            });
            if let Some(version) = negotiated {
                body["negotiated_protocol_version"] = json!(version);
            }
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/sessions"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .expect(1)
                .mount(&server)
                .await;
            let mut transport = create_test_client();
            assert!(transport.supports_native_parameter_sets());
            transport.host = server.uri();
            transport.target = ComputeTarget::AllPurposeCluster("Cluster_1".into());
            assert!(!transport.supports_native_parameter_sets());
            transport
                .create_session(None, None, HashMap::new())
                .await
                .unwrap();
            assert_eq!(
                transport.negotiated_protocol_version.get(),
                Some(&negotiated)
            );
            assert_eq!(
                transport.current_session_version().unwrap().version_id,
                99999
            );
            let native_allowed = negotiated.is_some_and(|version| version >= 42250);
            assert_eq!(transport.supports_native_parameter_sets(), native_allowed);
            transport.observe_session_version(Some(SessionVersion { version_id: 100000 }));
            assert_eq!(transport.supports_native_parameter_sets(), native_allowed);
            let allowed = negotiated.is_some_and(|version| version >= 42248);
            assert_eq!(transport.supports_scalar_parameters(), allowed);
            let mut params = ExecutionParams::default();
            params
                .scalar
                .parameters
                .push(crate::types::sea::StatementParameter {
                    name: None,
                    ordinal: Some(1),
                    param_type: "INT".into(),
                    value: Some("7".into()),
                });
            let scalar_request = transport.build_execute_request(
                "raw-session",
                "SELECT ?",
                &params.scalar,
                &params,
                RequestType::ExecuteStatement,
                None,
            );
            if allowed {
                let request = scalar_request.unwrap();
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert_eq!(
                    body["parameters"],
                    json!([{"ordinal":1,"type":"INT","value":"7"}])
                );
            } else {
                assert_eq!(
                    scalar_request.unwrap_err().sql_state.as_deref(),
                    Some("HYC00")
                );
            }
            let mut params = ExecutionParams::default();
            params
                .parameter_sets
                .push(StatementParameterSet { parameters: vec![] });
            let native_request = transport.build_execute_request(
                "raw-session",
                "INSERT INTO t VALUES (?)",
                &params.scalar,
                &params,
                RequestType::ExecuteStatement,
                None,
            );
            if native_allowed {
                let request = native_request.unwrap();
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
                assert!(body.get("parameters").is_none());
                assert_eq!(body["parameter_sets"], json!([{"parameters":[]}]));
            } else {
                assert_eq!(
                    native_request.unwrap_err().sql_state.as_deref(),
                    Some("HYC00")
                );
            }
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn execute_statement_enriches_polled_dml_before_result_handoff() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "stmt-polled-dml",
                "status": { "state": "RUNNING" },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/stmt-polled-dml"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(succeeded_inline_dml_body("stmt-polled-dml", 9)),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-polled-dml"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(
            &server.uri(),
            TransportConfig {
                poll_interval: std::time::Duration::ZERO,
                ..TransportConfig::default()
            },
        );
        let result = transport
            .execute_and_read(
                "sess-test",
                "UPDATE t SET x = x + 1",
                &ExecutionParams::default(),
                RequestType::ExecuteStatement,
                None,
                ExecutionTimeout::Default,
            )
            .await
            .expect("polled DML execution must succeed");

        // Assert at the transport boundary, before Statement::execute can
        // derive the same value from its public ResultStream fallback.
        assert_eq!(result.status.num_modified_rows, Some(9));

        // Enrichment uses an independent throwaway reader. The reader handed
        // to the caller must still contain the DML summary row.
        let mut stream = ResultStream::from_reader(result.reader)
            .await
            .expect("result reader must initialise");
        let ResultBatch::Arrow(batch) = stream
            .next_batch()
            .await
            .expect("DML result read must succeed")
            .expect("DML result must contain one batch");
        let affected = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("num_affected_rows must be Int64");
        assert_eq!(affected.value(0), 9);

        transport
            .close_statement("stmt-polled-dml")
            .await
            .expect("test statement close must succeed");
        server.verify().await;
    }

    #[tokio::test]
    async fn execute_to_terminal_includes_terminal_error_mapping() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "stmt-mapped-failure",
                "status": {
                    "state": "FAILED",
                    "sql_state": "42601",
                    "error": {
                        "error_code": "PARSE_SYNTAX_ERROR",
                        "message": "syntax error. SQLSTATE: 42601",
                    },
                },
            })))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(&server.uri(), TransportConfig::default());
        let terminal = transport
            .execute_to_terminal(
                "sess-test",
                "SELEKT 1",
                &ExecutionParams::default(),
                ExecutionRequest {
                    request_type: RequestType::ExecuteStatement,
                    metadata_operation: None,
                },
                ExecutionTimeout::Unlimited,
                &AtomicBool::new(false),
                None,
            )
            .await
            .expect("terminal server failure is a mapped execution outcome");

        assert_eq!(terminal.statement_id, "stmt-mapped-failure");
        match terminal.outcome {
            TerminalExecutionOutcome::Failed(error) => {
                assert_eq!(error.code, crate::kernel_error::ErrorCode::SqlError);
                assert_eq!(error.sql_state.as_deref(), Some("42601"));
                assert_eq!(error.query_id.as_deref(), Some("stmt-mapped-failure"));
            }
            TerminalExecutionOutcome::Succeeded(_) => {
                panic!("FAILED must be mapped before execute_to_terminal returns")
            }
        }
        server.verify().await;
    }

    #[tokio::test]
    async fn default_execute_retains_poll_timeout() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let running = json!({
            "statement_id": "stmt-default-timeout",
            "status": { "state": "RUNNING" },
        });
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(running.clone()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/stmt-default-timeout"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-default-timeout"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(
            &server.uri(),
            TransportConfig {
                poll_timeout: std::time::Duration::ZERO,
                poll_interval: std::time::Duration::ZERO,
                ..TransportConfig::default()
            },
        );
        let error = match transport
            .execute_and_read(
                "sess-test",
                "SELECT 1",
                &ExecutionParams::default(),
                RequestType::ExecuteStatement,
                None,
                ExecutionTimeout::Default,
            )
            .await
        {
            Ok(_) => panic!("default execution must retain the transport poll timeout"),
            Err(error) => error,
        };

        assert_eq!(error.code, crate::kernel_error::ErrorCode::Timeout);
        assert_eq!(error.message, "Statement execution timed out");
        assert!(error.retryable);
        assert_eq!(error.sql_state, None);
        assert_eq!(error.query_id, None);
        server.verify().await;
    }

    #[tokio::test]
    async fn explicit_unlimited_execute_bypasses_poll_timeout() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let running = json!({
            "statement_id": "stmt-explicit-unlimited",
            "status": { "state": "RUNNING" },
        });
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(running))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/stmt-explicit-unlimited"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(succeeded_inline_dml_body("stmt-explicit-unlimited", 1)),
            )
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(
            &server.uri(),
            TransportConfig {
                poll_timeout: std::time::Duration::ZERO,
                poll_interval: std::time::Duration::ZERO,
                ..TransportConfig::default()
            },
        );
        transport
            .execute_and_read(
                "sess-test",
                "SELECT 1",
                &ExecutionParams::default(),
                RequestType::ExecuteStatement,
                None,
                ExecutionTimeout::Unlimited,
            )
            .await
            .expect("an explicit unlimited timeout must bypass the default ceiling");

        server.verify().await;
    }

    #[tokio::test]
    async fn metadata_execute_retains_poll_timeout() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let running = json!({
            "statement_id": "stmt-metadata-timeout",
            "status": { "state": "RUNNING" },
        });
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(running))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/stmt-metadata-timeout"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/statements/stmt-metadata-timeout"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(
            &server.uri(),
            TransportConfig {
                poll_timeout: std::time::Duration::ZERO,
                poll_interval: std::time::Duration::ZERO,
                ..TransportConfig::default()
            },
        );
        let error = match transport
            .execute_and_read(
                "sess-test",
                "SHOW CATALOGS",
                &ExecutionParams::default(),
                RequestType::ExecuteMetadataQuery,
                Some(MetadataOperation::Catalogs),
                ExecutionTimeout::Default,
            )
            .await
        {
            Ok(_) => panic!("metadata execution must retain its poll timeout"),
            Err(error) => error,
        };

        assert_eq!(error.code, crate::kernel_error::ErrorCode::Timeout);
        assert_eq!(error.message, "Statement execution timed out");
        server.verify().await;
    }

    #[test]
    fn test_base_url() {
        let client = create_test_client();
        assert_eq!(client.base_url(), "https://test.databricks.com/api/2.0/sql");
    }

    #[test]
    fn native_metadata_support_matches_server_contract() {
        assert!(MetadataOperation::Columns.supports_thrift_native());
        assert!(MetadataOperation::CrossReference.supports_thrift_native());
        assert!(MetadataOperation::Functions.supports_thrift_native());
        assert!(!MetadataOperation::Procedures.supports_thrift_native());
        assert!(!MetadataOperation::ProcedureColumns.supports_thrift_native());
    }

    #[test]
    fn terminal_outcome_failed_envelope_without_statement_id_surfaces_full_error() {
        // A synchronously-rejected request (e.g. a parameter-binding
        // `BAD_REQUEST`) comes back FAILED with no statement_id. The
        // envelope must surface as a SqlError carrying the real server
        // message, parsed SQLSTATE, and the `error_code` slug — NOT an
        // opaque DataLoss parse failure. The slug is deliberately NOT
        // remapped to InvalidArgument: SEA returns `BAD_REQUEST` for
        // genuine SQL errors too (TABLE_OR_VIEW_NOT_FOUND etc.), so it's
        // not a reliable caller-error signal. (The mutually-exclusive
        // param case that motivated this is caught client-side at bind
        // time; see `statement::mutable`.)
        use crate::types::sea::{ServiceError, StatementState, StatementStatus};
        let response = ExecuteResponse {
            statement_id: String::new(),
            status: StatementStatus {
                state: StatementState::Failed,
                error: Some(ServiceError {
                    error_code: Some("BAD_REQUEST".to_string()),
                    message: Some(
                        "[INVALID_PARAMETER_MARKER_VALUE.MISSING_NAME] ... SQLSTATE: 22023"
                            .to_string(),
                    ),
                    sql_state: None,
                }),
                sql_state: None,
                session_version: None,
                num_modified_rows: None,
                display_message: None,
                diagnostic_info: None,
                error_details_json: None,
            },
            manifest: None,
            result: None,
        };
        match SeaRestTransport::terminal_outcome(response) {
            StatementOutcome::Err(e) => {
                assert_eq!(e.code, crate::kernel_error::ErrorCode::SqlError);
                assert_eq!(e.error_code.as_deref(), Some("BAD_REQUEST"));
                assert!(e.message.contains("MISSING_NAME"));
                // SQLSTATE parsed from the message text.
                assert_eq!(e.sql_state.as_deref(), Some("22023"));
            }
            _ => panic!("expected Err outcome for a FAILED response"),
        }
    }

    #[test]
    fn test_base_url_strips_trailing_slash() {
        let retry_configs = build_retry_configs(&RetryConfig::default(), &HashMap::new());
        let http_client = Arc::new(
            DatabricksHttpClient::new(HttpClientConfig::default(), retry_configs).unwrap(),
        );
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
        http_client.set_auth_provider(auth);
        let client = SeaRestTransport::new(
            http_client,
            "https://test.databricks.com/",
            "warehouse-123",
            TransportConfig::default(),
        );
        assert_eq!(client.base_url(), "https://test.databricks.com/api/2.0/sql");
    }

    #[test]
    fn test_convert_result_data_without_external_links() {
        let result = crate::types::sea::ResultData {
            chunk_index: Some(0),
            row_offset: Some(0),
            row_count: Some(100),
            byte_count: Some(5000),
            next_chunk_index: Some(1),
            next_chunk_internal_link: None,
            external_links: None,
            data_array: None,
            attachment: None,
        };

        let converted = SeaRestTransport::convert_result_data(result).unwrap();
        assert!(converted.external_links.is_none());
        assert!(converted.inline_arrow_data.is_none());
    }

    #[test]
    fn test_convert_result_data_with_inline_arrow_data() {
        let test_data = vec![1u8, 2, 3, 4, 5];
        let result = crate::types::sea::ResultData {
            chunk_index: Some(0),
            row_offset: Some(0),
            row_count: Some(10),
            byte_count: Some(500),
            next_chunk_index: None,
            next_chunk_internal_link: None,
            external_links: None,
            data_array: None,
            attachment: Some(test_data.clone()),
        };

        let converted = SeaRestTransport::convert_result_data(result).unwrap();
        assert!(converted.inline_arrow_data.is_some());
        assert_eq!(converted.inline_arrow_data.unwrap(), test_data);
    }

    #[test]
    fn telemetry_is_compressed_matches_manifest_codec_parser() {
        use crate::types::sea::{ResultManifest, ResultSchema, StatementState, StatementStatus};

        let mut response = ExecuteResponse {
            statement_id: "stmt-compression".to_string(),
            status: StatementStatus {
                state: StatementState::Succeeded,
                error: None,
                sql_state: None,
                session_version: None,
                num_modified_rows: None,
                display_message: None,
                diagnostic_info: None,
                error_details_json: None,
            },
            manifest: Some(ResultManifest {
                format: "ARROW_STREAM".to_string(),
                schema: ResultSchema {
                    column_count: 0,
                    columns: vec![],
                },
                arrow_schema: None,
                total_chunk_count: None,
                total_row_count: None,
                total_byte_count: None,
                truncated: false,
                chunks: None,
                result_compression: Some("LZ4_FRAME".to_string()),
                is_native_metadata_result: None,
                is_volume_operation: false,
            }),
            result: None,
        };

        assert!(SeaRestTransport::telemetry_is_compressed(&response));

        for codec in [None, Some(""), Some("NONE"), Some("UNKNOWN")] {
            response
                .manifest
                .as_mut()
                .expect("manifest")
                .result_compression = codec.map(str::to_string);
            assert!(
                !SeaRestTransport::telemetry_is_compressed(&response),
                "codec {codec:?} should match CompressionCodec::None"
            );
        }
    }

    #[test]
    fn test_list_table_types() {
        let client = create_test_client();
        let types = client.list_table_types();
        assert_eq!(types, vec!["SYSTEM TABLE", "TABLE", "VIEW", "METRIC_VIEW"]);
    }

    // ──────────────────────────────────────────────────────────────
    // `derive_chunk_fetch_result` — guards the `.last()`-vs-`.first()`
    // continuation derivation. The bug this protects against:
    // reading `links.first().next_chunk_index` would return the
    // wrong continuation pointer when SEA returns a multi-link
    // batch. Today's SEA chunk-fetch typically returns single-link
    // responses (so the bug was latent), but a future regression
    // to `.first()` would silently truncate or rewind the cursor.
    // ──────────────────────────────────────────────────────────────

    fn test_external_link(
        chunk_index: i64,
        row_offset: i64,
        row_count: i64,
        next_chunk_index: Option<i64>,
    ) -> crate::types::sea::ExternalLink {
        crate::types::sea::ExternalLink {
            external_link: format!("https://storage.example.com/chunk{}", chunk_index),
            expiration: "2099-12-31T23:59:59Z".to_string(),
            chunk_index,
            row_offset,
            row_count,
            byte_count: row_count * 100,
            http_headers: None,
            next_chunk_index,
        }
    }

    #[test]
    fn test_derive_chunk_fetch_result_multi_link_uses_last_for_continuation() {
        // The critical regression guard: response carries 3 links
        // where the *first* link has a `next_chunk_index` (mid-stream)
        // but the *last* link has `None` (end-of-stream). The
        // derived `has_more` must be `false` (matching the last
        // link's signal), and `next_row_offset` must come from
        // the last link's `row_offset + row_count`.
        let response = crate::types::sea::GetChunksResponse {
            statement_id: None,
            chunk_index: None,
            row_offset: None,
            row_count: None,
            // Top-level next_chunk_index absent — forces fallback
            // to per-link inspection.
            next_chunk_index: None,
            external_links: Some(vec![
                test_external_link(0, 0, 1000, Some(1)),
                test_external_link(1, 1000, 1000, Some(2)),
                // Last link signals end-of-stream.
                test_external_link(2, 2000, 1000, None),
            ]),
            attachment: None,
        };

        let result = derive_chunk_fetch_result(response).unwrap();

        assert_eq!(result.links.len(), 3);
        assert!(
            !result.has_more,
            "last-link `next_chunk_index = None` must surface as has_more=false; \
             a regression to `links.first()` would set has_more=true here",
        );
        assert!(result.next_chunk_index.is_none());
        assert_eq!(
            result.next_row_offset, None,
            "next_row_offset is gated by has_more — must be None at EOS",
        );
    }

    #[test]
    fn test_derive_chunk_fetch_result_multi_link_mid_stream_uses_last() {
        // Mid-stream multi-link response: last link points to
        // chunk N. Derived `next_chunk_index` and `next_row_offset`
        // come from the *last* link, not the first.
        let response = crate::types::sea::GetChunksResponse {
            statement_id: None,
            chunk_index: None,
            row_offset: None,
            row_count: None,
            next_chunk_index: None,
            external_links: Some(vec![
                test_external_link(5, 5000, 1000, Some(6)),
                test_external_link(6, 6000, 1000, Some(7)),
                // Last link's next_chunk_index = 8 (and row_offset
                // + row_count = 7000 + 500 = 7500). A `.first()`
                // reader would report next=6 and offset=6000 — wrong.
                test_external_link(7, 7000, 500, Some(8)),
            ]),
            attachment: None,
        };

        let result = derive_chunk_fetch_result(response).unwrap();

        assert!(result.has_more);
        assert_eq!(
            result.next_chunk_index,
            Some(8),
            "must use links.last().next_chunk_index, not links.first()",
        );
        assert_eq!(
            result.next_row_offset,
            Some(7500),
            "next_row_offset must come from last link's row_offset + row_count",
        );
    }

    #[test]
    fn test_derive_chunk_fetch_result_top_level_next_chunk_wins() {
        // When the top-level `next_chunk_index` is present, it
        // takes precedence over per-link signals. (Same precedence
        // rule the production code follows.)
        let response = crate::types::sea::GetChunksResponse {
            statement_id: None,
            chunk_index: None,
            row_offset: None,
            row_count: None,
            next_chunk_index: Some(99),
            external_links: Some(vec![test_external_link(5, 5000, 1000, Some(6))]),
            attachment: None,
        };

        let result = derive_chunk_fetch_result(response).unwrap();
        assert_eq!(
            result.next_chunk_index,
            Some(99),
            "top-level next_chunk_index must win over per-link",
        );
    }

    #[test]
    fn test_derive_chunk_fetch_result_empty_response_no_more() {
        // No links + no top-level signal → end-of-stream.
        let response = crate::types::sea::GetChunksResponse {
            statement_id: None,
            chunk_index: None,
            row_offset: None,
            row_count: None,
            next_chunk_index: None,
            external_links: None,
            attachment: None,
        };

        let result = derive_chunk_fetch_result(response).unwrap();
        assert!(result.links.is_empty());
        assert!(!result.has_more);
        assert!(result.next_chunk_index.is_none());
        assert!(result.next_row_offset.is_none());
    }

    #[test]
    fn result_chunks_url_omits_row_offset_when_zero() {
        let client = create_test_client();
        // CloudFetch path: row_offset=0 is the kernel default and must
        // produce the legacy URL shape (no `?row_offset=...`).
        assert_eq!(
            client.result_chunks_url("01abc", 7, 0, SessionAttribution::Current),
            "https://test.databricks.com/api/2.0/sql/statements/01abc/result/chunks/7"
        );
    }

    // Note: negative-row_offset behaviour is now gated by a
    // `debug_assert!` in `result_chunks_url`. Debug builds (which is
    // what `cargo test` runs by default) will panic on
    // `row_offset < 0` so an upstream bug surfaces immediately
    // during development. In release builds the assertion is
    // compiled out and the URL builder silently omits the query
    // parameter (treats negative the same as zero); intentional, so
    // a stray negative in production can't produce a malformed URL.

    #[test]
    fn result_chunks_url_includes_row_offset_when_positive() {
        // Inline-Arrow path: row_offset>0 is appended as a query
        // parameter so SEA can FETCH_ABSOLUTE into ThriftServer at
        // the right rowOffset.
        let client = create_test_client();
        assert_eq!(
            client.result_chunks_url("01abc", 3, 12345, SessionAttribution::Current),
            "https://test.databricks.com/api/2.0/sql/statements/01abc/result/chunks/3?row_offset=12345"
        );
    }

    #[test]
    fn result_chunks_url_appends_row_offset_at_inclusivity_edge() {
        // Branch boundary is `row_offset > 0`. Test `row_offset = 1`
        // explicitly so a refactor that swaps `>` to `>=` (which
        // would still match `12345` and `i64::MAX`) is caught.
        let client = create_test_client();
        assert_eq!(
            client.result_chunks_url("01abc", 3, 1, SessionAttribution::Current),
            "https://test.databricks.com/api/2.0/sql/statements/01abc/result/chunks/3?row_offset=1"
        );
    }

    #[test]
    fn result_chunks_url_serialises_i64_max_row_offset() {
        // Pathological: i64::MAX is a valid i64 and serialises as
        // its decimal form. The kernel does not pre-validate
        // row-position semantics; the server rejects nonsensical
        // offsets at request-time. The URL builder must not panic
        // or truncate for the legal range.
        let client = create_test_client();
        let url = client.result_chunks_url("01abc", 0, i64::MAX, SessionAttribution::Current);
        assert!(
            url.ends_with(&format!("?row_offset={}", i64::MAX)),
            "i64::MAX must serialise as decimal: got {url}",
        );
    }

    /// Build a `SeaRestTransport` pointed at a wiremock-controlled
    /// host so we can assert wire-level behaviour rather than just
    /// URL-string output.
    fn create_test_client_against(host: &str) -> SeaRestTransport {
        let retry_configs = build_retry_configs(&RetryConfig::default(), &HashMap::new());
        let http_client = Arc::new(
            DatabricksHttpClient::new(HttpClientConfig::default(), retry_configs).unwrap(),
        );
        let auth = Arc::new(PersonalAccessToken::new("test-token".to_string()));
        http_client.set_auth_provider(auth);
        SeaRestTransport::new(
            http_client,
            host,
            "warehouse-123",
            TransportConfig::default(),
        )
    }

    #[tokio::test]
    async fn realtime_session_uses_warehouse_urls_for_owned_lifecycle() {
        use wiremock::matchers::{body_json, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions"))
            .and(body_json(json!({ "execution_mode": "FAST" })))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(REALTIME_SESSION_HEADER, "true")
                    .set_body_json(json!({
                        "session_id": "session-1",
                        "session_version": { "version_id": 7 },
                    })),
            )
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path(
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements",
            ))
            .and(body_json(json!({
                "statement": "SELECT 1",
                "session_version": { "version_id": 7 },
                "disposition": "INLINE_OR_EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "wait_timeout": "0s",
                "on_wait_timeout": "CONTINUE",
                "result_compression": "LZ4_FRAME",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-1",
                "status": { "state": "PENDING" },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements/statement-1",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-1",
                "status": { "state": "RUNNING" },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements/statement-1/result/chunks/0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "external_links": [],
                "next_chunk_index": null,
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements/inline-statement/result/chunks/1",
            ))
            .and(query_param("row_offset", "3"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "chunk_index": 1,
                "row_offset": 3,
                "row_count": 1,
                "next_chunk_index": null,
                "attachment": "AQ==",
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements/statement-1/cancel"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements/statement-1",
            ))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1",
            ))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_test_client_against(&server.uri());
        let session = transport
            .create_session(None, None, HashMap::new())
            .await
            .expect("session creation must succeed");
        transport
            .submit_statement(&session.session_id, "SELECT 1", &ExecutionParams::default())
            .await
            .expect("execute must succeed");
        transport
            .get_statement_status("statement-1", SessionAttribution::Current)
            .await
            .expect("owned status must succeed");
        transport
            .get_result_chunks("statement-1", 0, 0, SessionAttribution::Current)
            .await
            .expect("owned chunk fetch must succeed");
        transport
            .get_inline_chunk("inline-statement", 1, 3, SessionAttribution::Current)
            .await
            .expect("owned inline chunk fetch must succeed");
        transport
            .cancel_statement("statement-1")
            .await
            .expect("cancel must succeed");
        transport
            .close_statement("statement-1")
            .await
            .expect("statement close must succeed");
        transport
            .delete_session()
            .await
            .expect("session close must succeed");

        server.verify().await;
        let requests = server.received_requests().await.unwrap();
        let close = requests
            .iter()
            .find(|request| {
                request.method == Method::DELETE
                    && request.url.path()
                        == "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1"
            })
            .expect("session close request must be recorded");
        assert!(close.url.query().is_none());
        assert!(requests
            .iter()
            .all(|request| request.headers.get(REALTIME_SESSION_HEADER).is_none()));
    }

    #[tokio::test]
    async fn create_session_response_selects_session_statement_urls() {
        use wiremock::matchers::{body_json, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let cases = [(Some("TRUE"), true), (Some("false"), false), (None, false)];

        for (header_value, realtime) in cases {
            let server = MockServer::start().await;
            let mut create_response = ResponseTemplate::new(200).set_body_json(json!({
                "session_id": "session-1",
            }));
            if let Some(value) = header_value {
                create_response = create_response.insert_header(REALTIME_SESSION_HEADER, value);
            }

            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions"))
                .and(body_json(json!({ "execution_mode": "FAST" })))
                .respond_with(create_response)
                .expect(1)
                .mount(&server)
                .await;
            let statement_path = if realtime {
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1/statements"
            } else {
                "/api/2.0/sql/statements"
            };
            let mut statement_body = json!({
                "statement": "SELECT 1",
                "disposition": "INLINE_OR_EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "wait_timeout": "0s",
                "on_wait_timeout": "CONTINUE",
                "result_compression": "LZ4_FRAME",
            });
            if !realtime {
                statement_body["warehouse_id"] = json!("warehouse-123");
                statement_body["session_id"] = json!("session-1");
            }
            Mock::given(method("POST"))
                .and(path(statement_path))
                .and(body_json(statement_body))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": "statement-1",
                    "status": { "state": "PENDING" },
                })))
                .expect(1)
                .mount(&server)
                .await;
            let close_path = if realtime {
                "/api/2.0/sql/warehouses/warehouse-123/sessions/session-1"
            } else {
                "/api/2.0/sql/sessions/session-1"
            };
            let mut close_mock = Mock::given(method("DELETE")).and(path(close_path));
            if !realtime {
                close_mock = close_mock.and(query_param("warehouse_id", "warehouse-123"));
            }
            close_mock
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let transport = create_test_client_against(&server.uri());
            let session = transport
                .create_session(None, None, HashMap::new())
                .await
                .expect("session creation must succeed");
            transport
                .submit_statement(&session.session_id, "SELECT 1", &ExecutionParams::default())
                .await
                .expect("execute must succeed");
            transport
                .delete_session()
                .await
                .expect("session close must succeed");

            server.verify().await;
            let requests = server.received_requests().await.unwrap();
            assert!(requests
                .iter()
                .any(|request| request.url.path() == statement_path));
            assert!(requests
                .iter()
                .any(|request| request.url.path() == close_path));
        }
    }

    #[tokio::test]
    async fn attached_dml_reads_use_standard_urls_without_advancing_session_version() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(REALTIME_SESSION_HEADER, "true")
                    .set_body_json(json!({
                        "session_id": "session-1",
                        "session_version": { "version_id": 7 },
                    })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let mut response: serde_json::Value =
            serde_json::from_str(&succeeded_inline_dml_body("attached", 9)).unwrap();
        let mut chunk = response["result"].clone();
        chunk["chunk_index"] = json!(1);
        let schema = Schema::new(vec![Field::new(
            "num_affected_rows",
            DataType::Int64,
            false,
        )]);
        let mut empty_ipc = Vec::new();
        StreamWriter::try_new(&mut empty_ipc, &schema)
            .unwrap()
            .finish()
            .unwrap();
        response["status"]["session_version"] = json!({ "version_id": 11 });
        response["manifest"]["total_chunk_count"] = json!(2);
        response["result"]["attachment"] = json!(STANDARD.encode(&empty_ipc));
        response["result"]["row_count"] = json!(0);
        response["result"]["next_chunk_index"] = json!(1);
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/attached"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/attached/result/chunks/1"))
            .and(query_param("row_offset", "0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(chunk))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_ready_test_client_against(&server.uri(), TransportConfig::default());
        transport
            .create_session(None, None, HashMap::new())
            .await
            .expect("session creation must succeed");
        let status = transport
            .get_statement_status("attached", SessionAttribution::Detached)
            .await
            .expect("attached status must succeed");

        assert_eq!(status.status.num_modified_rows, Some(9));
        assert_eq!(
            transport.current_session_version(),
            Some(SessionVersion { version_id: 7 })
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn exchanges_session_versions_on_create_and_execute() {
        use serde_json::json;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions"))
            .and(body_json(json!({
                "execution_mode": "FAST",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "session_id": "session-1",
                "session_version": { "version_id": 7 },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_json(json!({
                "warehouse_id": "warehouse-123",
                "statement": "SELECT 1",
                "session_id": "session-1",
                "session_version": { "version_id": 7 },
                "disposition": "INLINE_OR_EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "wait_timeout": "0s",
                "on_wait_timeout": "CONTINUE",
                "result_compression": "LZ4_FRAME",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-1",
                "status": {
                    "state": "PENDING",
                },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/statement-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-1",
                "status": {
                    "state": "SUCCEEDED",
                    "session_version": { "version_id": 9 },
                },
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_json(json!({
                "warehouse_id": "warehouse-123",
                "statement": "SELECT 2",
                "session_id": "session-1",
                "session_version": { "version_id": 9 },
                "disposition": "INLINE_OR_EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "wait_timeout": "0s",
                "on_wait_timeout": "CONTINUE",
                "result_compression": "LZ4_FRAME",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-2",
                "status": {
                    "state": "PENDING",
                },
            })))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_test_client_against(&server.uri());
        let session = transport
            .create_session(None, None, HashMap::new())
            .await
            .expect("FAST session creation must succeed");

        transport
            .submit_statement(&session.session_id, "SELECT 1", &ExecutionParams::default())
            .await
            .expect("FAST execution must send the initial session version");
        transport
            .get_statement_status("statement-1", SessionAttribution::Current)
            .await
            .expect("session-owned polling must observe the terminal version");
        assert_eq!(
            transport.current_session_version(),
            Some(SessionVersion { version_id: 9 })
        );

        transport
            .submit_statement(&session.session_id, "SELECT 2", &ExecutionParams::default())
            .await
            .expect("FAST execution must send the maximum observed session version");
        transport.observe_session_version(Some(SessionVersion { version_id: 8 }));
        assert_eq!(
            transport.current_session_version(),
            Some(SessionVersion { version_id: 9 })
        );
    }

    #[tokio::test]
    async fn keeps_session_version_absent_when_server_omits_it() {
        use serde_json::json;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/warehouse-123/sessions"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string(r#"{"session_id":"session-1"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .and(body_json(json!({
                "warehouse_id": "warehouse-123",
                "statement": "SELECT 1",
                "session_id": "session-1",
                "disposition": "INLINE_OR_EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "wait_timeout": "0s",
                "on_wait_timeout": "CONTINUE",
                "result_compression": "LZ4_FRAME",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "statement-1",
                "status": {
                    "state": "PENDING",
                },
            })))
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_test_client_against(&server.uri());
        let session = transport
            .create_session(None, None, HashMap::new())
            .await
            .expect("FAST session creation must accept a missing session version");
        assert_eq!(transport.current_session_version(), None);

        transport
            .submit_statement(&session.session_id, "SELECT 1", &ExecutionParams::default())
            .await
            .expect("execution without a session version must succeed");
        assert_eq!(transport.current_session_version(), None);
    }

    #[tokio::test]
    async fn advances_session_version_only_from_session_owned_polls() {
        use serde_json::json;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        for (statement_id, version_id) in [("owned", 9), ("detached", 11)] {
            Mock::given(method("GET"))
                .and(path(format!("/api/2.0/sql/statements/{statement_id}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": statement_id,
                    "status": {
                        "state": "SUCCEEDED",
                        "session_version": { "version_id": version_id },
                    },
                })))
                .expect(1)
                .mount(&server)
                .await;
        }

        let transport = create_test_client_against(&server.uri());
        transport.observe_session_version(Some(SessionVersion { version_id: 7 }));

        transport
            .get_statement_status("owned", SessionAttribution::Current)
            .await
            .expect("session-owned polling must succeed");
        assert_eq!(
            transport.current_session_version(),
            Some(SessionVersion { version_id: 9 })
        );

        transport
            .statement_status("detached", SessionAttribution::Detached)
            .await
            .expect("detached polling must succeed");
        assert_eq!(
            transport.current_session_version(),
            Some(SessionVersion { version_id: 9 })
        );
    }

    #[tokio::test]
    async fn get_result_chunks_sends_row_offset_query_param_on_wire() {
        // Pin the wire shape of the inline-Arrow row_offset query
        // parameter against accidental refactors. The unit-test
        // assertions on `result_chunks_url` would all pass even if
        // a refactor short-circuited the helper call from
        // `get_result_chunks` (e.g. shadowing `row_offset` with
        // `0`). Driving through the public `Transport` trait
        // catches that.
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // Server contract: `/result/chunks/{idx}?row_offset=N` returns
        // an inline-Arrow result chunk page. Empty external_links is
        // fine — the test only cares about the request shape.
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/01abc/result/chunks/3"))
            .and(query_param("row_offset", "100"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"external_links":[],"next_chunk_index":null}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_test_client_against(&server.uri());
        let _ = transport
            .get_result_chunks("01abc", 3, 100, SessionAttribution::Current)
            .await
            .expect("get_result_chunks must succeed against the mock");

        // The `expect(1)` on the Mock + the matcher on
        // `query_param("row_offset", "100")` together assert that
        // exactly one request landed with that exact wire shape.
        // wiremock's drop-time check verifies the expectation; we
        // also assert it explicitly so a failure surfaces in this
        // test's panic message rather than wiremock's.
        server.verify().await;
    }

    #[tokio::test]
    async fn get_result_chunks_omits_row_offset_when_zero_on_wire() {
        // Mirror of the above: when the caller passes
        // `row_offset = 0`, the wire URL must NOT carry the
        // `?row_offset=...` query parameter. Confirms the omission
        // contract end-to-end, not just in URL formatting.
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // Mount a permissive mock: matches the path but inspects
        // the recorded request afterwards to assert there's no
        // `row_offset` query parameter.
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/01abc/result/chunks/3"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"external_links":[],"next_chunk_index":null}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let transport = create_test_client_against(&server.uri());
        let _ = transport
            .get_result_chunks("01abc", 3, 0, SessionAttribution::Current)
            .await
            .expect("get_result_chunks must succeed against the mock");

        let recorded = server.received_requests().await.unwrap();
        let req = recorded
            .iter()
            .find(|r| r.url.path().ends_with("/result/chunks/3"))
            .expect("chunk-fetch request must be recorded");
        assert!(
            req.url.query().is_none() || !req.url.query().unwrap().contains("row_offset"),
            "row_offset=0 must NOT appear on the wire; got query: {:?}",
            req.url.query(),
        );
    }
}
