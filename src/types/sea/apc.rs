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

//! Private APC wire extensions. Keep the public warehouse structs compatible
//! and apply tolerant parsing only where APC can decode without that metadata.

use super::{
    deserialize_base64_attachment, ChunkInfo, NativeArrowBatch, ResultManifest, ResultSchema,
    StatementStatus,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize)]
pub(crate) struct BackendCompute {
    pub all_purpose_cluster_compute: AllPurposeClusterCompute,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct AllPurposeClusterCompute {
    pub cluster_id: String,
}

#[derive(Serialize)]
pub(crate) struct CreateSessionRequest {
    pub backend_compute: BackendCompute,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub session_confs: HashMap<String, String>,
}

#[derive(Deserialize)]
pub(crate) struct CreateSessionResponse {
    #[serde(flatten)]
    pub session: super::CreateSessionResponse,
    #[serde(default)]
    pub negotiated_protocol_version: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct StatementExecutionResponse {
    #[serde(default)]
    pub statement_id: String,
    pub status: StatementStatus,
    #[serde(default)]
    pub manifest: Option<Manifest>,
    #[serde(default)]
    pub result: Option<ResultData>,
}

#[derive(Deserialize)]
pub(crate) struct ResultData {
    #[serde(default)]
    pub next_chunk_index: Option<i64>,
    #[serde(default)]
    pub next_chunk_internal_link: Option<String>,
    // P1 only needs to recognize unsupported delivery, not validate link metadata.
    #[serde(default)]
    pub external_links: Option<serde_json::Value>,
    #[serde(default)]
    pub data_array: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_base64_attachment")]
    pub attachment: Option<Vec<u8>>,
    #[serde(default)]
    pub arrow_batches: Option<Vec<NativeArrowBatch>>,
}

#[derive(Deserialize)]
pub(crate) struct Manifest(#[serde(with = "ManifestFields")] pub ResultManifest);

// A private serde view reuses the manifest representation without changing its
// public deserializer (or accepting malformed warehouse metadata).
#[derive(Deserialize)]
#[serde(remote = "ResultManifest")]
struct ManifestFields {
    #[serde(default)]
    pub format: String,
    #[serde(default, deserialize_with = "deserialize_result_schema")]
    pub schema: ResultSchema,
    #[serde(default, deserialize_with = "deserialize_base64_schema")]
    pub arrow_schema: Option<Vec<u8>>,
    #[serde(default, deserialize_with = "deserialize_metadata")]
    pub total_chunk_count: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_metadata")]
    pub total_row_count: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_metadata")]
    pub total_byte_count: Option<i64>,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default, deserialize_with = "deserialize_metadata")]
    pub chunks: Option<Vec<ChunkInfo>>,
    #[serde(default)]
    pub result_compression: Option<String>,
    #[serde(default)]
    pub is_native_metadata_result: Option<bool>,
    #[serde(default)]
    pub is_volume_operation: bool,
}

fn deserialize_result_schema<'de, D>(deserializer: D) -> Result<ResultSchema, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    // Incomplete logical metadata is not needed for Arrow decoding, but must
    // still distinguish a manifest-only result from a resultless command.
    let has_columns = value["column_count"]
        .as_i64()
        .is_some_and(|count| count > 0)
        || value["columns"]
            .as_array()
            .is_some_and(|columns| !columns.is_empty());
    Ok(serde_json::from_value(value).unwrap_or(ResultSchema {
        column_count: i32::from(has_columns),
        columns: Vec::new(),
    }))
}

fn deserialize_metadata<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: serde::de::DeserializeOwned + Default,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).unwrap_or_default())
}

fn deserialize_base64_schema<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    // Streams carry their own schema; only the bare-batch reader needs this.
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(value
        .as_str()
        .and_then(|value| STANDARD.decode(value).ok())
        .filter(|bytes| !bytes.is_empty()))
}
