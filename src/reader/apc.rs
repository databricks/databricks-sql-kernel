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

use super::*;
use crate::client::transport::ExecuteResultData;
use crate::reader::inline::{DecodedInlineChunk, InlineChunkSource};

fn malformed(message: &str) -> Error {
    Error::data_loss().message(message).with_sql_state("HY000")
}

pub(super) fn physical_schema(manifest: &ResultManifest) -> Result<SchemaRef> {
    if !matches!(
        manifest.format.as_str(),
        "ARROW_BATCH" | "ARROW_STREAM" | "COLUMN_BASED_SET"
    ) {
        return Err(malformed("unknown APC result format"));
    }
    if manifest.schema.column_count < 0
        || manifest.schema.column_count as usize != manifest.schema.columns.len()
    {
        return Err(malformed("inconsistent APC manifest column count"));
    }
    let physical = match manifest.arrow_schema.as_deref() {
        Some(bytes) if !bytes.is_empty() => {
            let mut reader = StreamReader::try_new(Cursor::new(bytes), None)
                .map_err(|_| malformed("invalid APC manifest.arrow_schema"))?;
            let schema = reader.schema();
            if schema.fields().len() != manifest.schema.columns.len() || reader.next().is_some() {
                return Err(malformed("inconsistent APC manifest.arrow_schema"));
            }
            Some(schema)
        }
        Some(_) => return Err(malformed("empty APC manifest.arrow_schema")),
        None => None,
    };
    if manifest.format == "COLUMN_BASED_SET" {
        return super::columnar::schema(manifest);
    }
    physical
        .or_else(|| (manifest.schema.column_count == 0).then(|| Arc::new(Schema::empty())))
        .ok_or_else(|| malformed("APC Arrow result is missing manifest.arrow_schema"))
}

pub(super) fn compression(manifest: &ResultManifest) -> Result<CompressionCodec> {
    match manifest.result_compression.as_deref() {
        None | Some("NONE") => Ok(CompressionCodec::None),
        Some("LZ4_FRAME") => Ok(CompressionCodec::Lz4Frame),
        _ => Err(malformed("unknown APC Arrow compression codec")),
    }
}

fn has_payload(result: &ExecuteResultData) -> bool {
    result.inline_arrow_data.is_some()
        || result.columnar_data.is_some()
        || result
            .inline_arrow_batches
            .as_ref()
            .is_some_and(|b| !b.is_empty())
        || result
            .external_links
            .as_ref()
            .is_some_and(|links| !links.is_empty())
}

fn decode_inline(
    manifest: &ResultManifest,
    result: &ExecuteResultData,
    chunk_index: i64,
    row_offset: i64,
) -> Result<DecodedInlineChunk> {
    let schema = physical_schema(manifest)?;
    if result
        .inline_chunk_index
        .is_some_and(|index| index != chunk_index)
        || result
            .inline_row_offset
            .is_some_and(|offset| offset != row_offset)
        || result.inline_row_count.is_some_and(|count| count < 0)
        || result
            .inline_next_chunk_index
            .is_some_and(|index| index <= chunk_index)
    {
        return Err(malformed("inconsistent APC inline cursor"));
    }
    if result
        .external_links
        .as_ref()
        .is_some_and(|links| !links.is_empty())
    {
        return Err(malformed("APC inline continuation returned external links"));
    }
    if result.next_chunk_internal_link.is_some() && result.inline_next_chunk_index.is_none() {
        return Err(malformed("APC internal link is missing next_chunk_index"));
    }
    let compression = compression(manifest)?;
    if manifest.format != "COLUMN_BASED_SET" && result.columnar_data.is_some() {
        return Err(malformed(
            "APC Arrow page contains unexpected columnar_data",
        ));
    }
    let batches = match manifest.format.as_str() {
        "COLUMN_BASED_SET" => {
            if result.inline_arrow_data.is_some()
                || result
                    .inline_arrow_batches
                    .as_ref()
                    .is_some_and(|b| !b.is_empty())
            {
                return Err(malformed(
                    "APC columnar page contains unexpected Arrow payload",
                ));
            }
            let data = result
                .columnar_data
                .as_ref()
                .ok_or_else(|| malformed("APC page is missing columnar_data"))?;
            vec![super::columnar::decode(data, schema.clone())?]
        }
        "ARROW_BATCH" => {
            if result.inline_arrow_data.is_some() {
                return Err(malformed(
                    "ARROW_BATCH returned an attachment instead of arrow_batches",
                ));
            }
            let mut batches = Vec::new();
            for native in result.inline_arrow_batches.as_deref().unwrap_or_default() {
                let bytes = native
                    .batch
                    .as_deref()
                    .filter(|bytes| !bytes.is_empty())
                    .ok_or_else(|| malformed("APC Arrow batch is missing batch bytes"))?;
                let decoded = cloudfetch::arrow_parser::parse_arrow_batch(
                    manifest
                        .arrow_schema
                        .as_deref()
                        .ok_or_else(|| malformed("missing APC Arrow schema"))?,
                    bytes,
                    compression,
                )?;
                let actual = decoded
                    .iter()
                    .map(|batch| batch.num_rows() as i64)
                    .sum::<i64>();
                if native.row_count.is_some_and(|count| count != actual) {
                    return Err(malformed(
                        "APC Arrow batch row_count does not match decoded rows",
                    ));
                }
                batches.extend(decoded);
            }
            batches
        }
        "ARROW_STREAM" => {
            if result
                .inline_arrow_batches
                .as_ref()
                .is_some_and(|b| !b.is_empty())
            {
                return Err(malformed("ARROW_STREAM returned native arrow_batches"));
            }
            let bytes = result
                .inline_arrow_data
                .as_deref()
                .ok_or_else(|| malformed("APC Arrow page is missing its payload"))?;
            cloudfetch::parse_arrow_ipc(bytes, compression)
                .map_err(|_| malformed("invalid APC Arrow attachment"))?
        }
        _ => unreachable!("validated Arrow format"),
    };
    if batches.is_empty() {
        return Err(malformed(
            "APC empty Arrow success requires a decoded zero-row batch",
        ));
    }
    if batches
        .iter()
        .any(|batch| batch.schema().as_ref() != schema.as_ref())
    {
        return Err(malformed(
            "APC Arrow payload disagrees with manifest.arrow_schema",
        ));
    }
    let actual = batches
        .iter()
        .try_fold(0_i64, |sum, batch| sum.checked_add(batch.num_rows() as i64))
        .ok_or_else(|| malformed("APC row count overflow"))?;
    if result.inline_row_count.is_some_and(|count| count != actual) {
        return Err(malformed(
            "APC Arrow batch row_count does not match decoded rows",
        ));
    }
    row_offset
        .checked_add(actual)
        .ok_or_else(|| malformed("APC row offset overflow"))?;
    // APC totals are deprecated. Only decoded rows establish result size.
    Ok(DecodedInlineChunk {
        batches,
        chunk_index,
        row_offset,
        row_count: actual,
        next_chunk_index: result.inline_next_chunk_index,
    })
}

#[derive(Debug)]
struct ApcInlineSource {
    client: Arc<dyn Transport>,
    manifest: ResultManifest,
    schema: SchemaRef,
    session_attribution: SessionAttribution,
}

#[async_trait]
impl InlineChunkSource for ApcInlineSource {
    async fn get_inline_chunk(&self, _: &str, _: i64, _: i64) -> Result<InlineChunkFetchResult> {
        Err(Error::invalid_state().message("APC chunks require format-aware decoding"))
    }

    async fn get_decoded_chunk(
        &self,
        statement_id: &str,
        chunk_index: i64,
        row_offset: i64,
        _: CompressionCodec,
    ) -> Result<DecodedInlineChunk> {
        let (manifest, data) = self
            .client
            .apc_result_page(
                statement_id,
                chunk_index,
                row_offset,
                self.session_attribution,
            )
            .await?;
        let manifest = manifest.as_ref().unwrap_or(&self.manifest);
        if physical_schema(manifest)?.as_ref() != self.schema.as_ref() {
            return Err(malformed("APC continuation changed the result schema"));
        }
        decode_inline(manifest, &data, chunk_index, row_offset)
    }
}

impl ResultReaderFactory {
    pub(super) async fn create_apc_reader(
        &self,
        statement_id: &str,
        response: &ExecuteResponse,
        session_attribution: SessionAttribution,
    ) -> Result<Box<dyn ResultReader + Send>> {
        if !matches!(
            response.status.state,
            StatementState::Succeeded | StatementState::Closed
        ) {
            return Err(Error::invalid_state().message("APC statement has not succeeded"));
        }
        let mut result = response.result.as_ref();
        if result.is_some_and(|r| {
            r.inline_row_offset.is_some_and(|offset| offset != 0)
                || r.inline_chunk_index.is_some_and(|index| index != 0)
                || r.inline_row_count.is_some_and(|count| count < 0)
        }) {
            return Err(malformed("APC initial result must start at offset and chunk zero with a nonnegative row count"));
        }
        let Some(manifest) = response.manifest.as_ref() else {
            return if result.is_none_or(|r| {
                !has_payload(r)
                    && r.inline_next_chunk_index.is_none()
                    && r.next_chunk_internal_link.is_none()
                    && r.inline_row_count.unwrap_or(0) == 0
            }) {
                Ok(Box::new(EmptyReader::new(Arc::new(Schema::empty()))))
            } else {
                Err(malformed("APC result is missing its manifest"))
            };
        };
        let schema = physical_schema(manifest)?;
        compression(manifest)?;
        if manifest.schema.column_count == 0
            && result.is_none_or(|r| {
                !has_payload(r)
                    && r.inline_next_chunk_index.is_none()
                    && r.next_chunk_internal_link.is_none()
            })
        {
            if result.is_some_and(|r| r.inline_row_count.is_some_and(|count| count != 0)) {
                return Err(malformed(
                    "APC resultless command has a nonzero result row count",
                ));
            }
            return Ok(Box::new(EmptyReader::new(schema)));
        }
        let fetched = if result.is_none_or(|r| !has_payload(r)) {
            Some(
                self.transport()?
                    .apc_result_page(statement_id, 0, 0, session_attribution)
                    .await?,
            )
        } else {
            None
        };
        let page_manifest = fetched
            .as_ref()
            .and_then(|page| page.0.as_ref())
            .unwrap_or(manifest);
        if physical_schema(page_manifest)?.as_ref() != schema.as_ref() {
            return Err(malformed("APC first fetch changed the result schema"));
        }
        if let Some(ref page) = fetched {
            result = Some(&page.1);
        }
        let result = result.expect("initial result or first fetch");
        let codec = compression(page_manifest)?;
        if let Some(links) = result
            .external_links
            .as_ref()
            .filter(|links| !links.is_empty())
        {
            if result.inline_arrow_data.is_some()
                || result.columnar_data.is_some()
                || result
                    .inline_arrow_batches
                    .as_ref()
                    .is_some_and(|b| !b.is_empty())
            {
                return Err(malformed("APC page mixes inline and external payloads"));
            }
            if !self.config.enabled {
                return Err(malformed(
                    "CloudFetch is disabled, but APC returned cloud-storage result links",
                ));
            }
            let fetcher = Arc::new(super::apc_external::ApcExternalFetcher::new(
                self.transport()?,
                statement_id.to_string(),
                session_attribution,
                links.clone(),
                schema.clone(),
                codec,
            )?);
            let downloader = Arc::new(
                ChunkDownloader::new(
                    self.http_client.clone(),
                    codec,
                    self.config.speed_threshold_mbps,
                )
                .with_apc_schema(schema.clone()),
            );
            let provider = StreamingCloudFetchProvider::new(
                self.config.clone(),
                fetcher,
                downloader,
                None,
                self.runtime_handle.clone(),
            );
            return Ok(Box::new(CloudFetchResultReader::new(provider)));
        }
        let initial = decode_inline(page_manifest, result, 0, 0)?;
        let source = Arc::new(ApcInlineSource {
            client: self.transport()?,
            manifest: page_manifest.clone(),
            schema: schema.clone(),
            session_attribution,
        });
        let provider = InlineStreamingProvider::from_batches(
            source,
            statement_id.to_string(),
            initial,
            codec,
            self.config.inline_max_chunks_in_memory,
            Some(schema),
            self.runtime_handle.clone(),
        )?;
        Ok(Box::new(InlineStreamingReader::new(provider)))
    }
}
