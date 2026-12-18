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
    let bytes = manifest
        .arrow_schema
        .as_deref()
        .ok_or_else(|| malformed("APC Arrow result is missing manifest.arrow_schema"))?;
    StreamReader::try_new(Cursor::new(bytes), None)
        .map(|reader| reader.schema())
        .map_err(|_| malformed("invalid APC manifest.arrow_schema"))
}

pub(super) fn compression(manifest: &ResultManifest) -> CompressionCodec {
    CompressionCodec::from_manifest(manifest.result_compression.as_deref())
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
    manifest: Option<&ResultManifest>,
    result: &ExecuteResultData,
    chunk_index: i64,
    row_offset: i64,
    session_time_zone: &str,
) -> Result<(SchemaRef, DecodedInlineChunk)> {
    // Guard only what the cursor needs to make progress. Echoed positions and
    // informational row counts do not override the requested cursor or payload.
    if result
        .inline_next_chunk_index
        .is_some_and(|index| index <= chunk_index)
    {
        return Err(malformed("APC inline continuation did not advance"));
    }
    if result
        .external_links
        .as_ref()
        .is_some_and(|links| !links.is_empty())
    {
        return Err(malformed("APC inline continuation returned external links"));
    }
    let codec = manifest.map(compression).unwrap_or_default();
    // Dispatch on usable data, not the informational format label. A stream
    // carries its own schema; only bare batches and vectors need a manifest.
    let (schema, batches) = if let Some(bytes) = result.inline_arrow_data.as_deref() {
        cloudfetch::arrow_parser::parse_arrow_batch(&[], bytes, codec)?
    } else if let Some(native) = result
        .inline_arrow_batches
        .as_ref()
        .filter(|b| !b.is_empty())
    {
        let bytes = manifest
            .and_then(|manifest| manifest.arrow_schema.as_deref())
            .ok_or_else(|| malformed("APC Arrow batch is missing manifest.arrow_schema"))?;
        let mut schema = None;
        let mut batches = Vec::new();
        for native in native {
            let payload = native
                .batch
                .as_deref()
                .ok_or_else(|| malformed("APC Arrow batch is missing batch bytes"))?;
            let (decoded_schema, decoded) =
                cloudfetch::arrow_parser::parse_arrow_batch(bytes, payload, codec)?;
            schema = Some(decoded_schema);
            batches.extend(decoded);
        }
        (schema.expect("nonempty native batches"), batches)
    } else if let Some(data) = result.columnar_data.as_ref() {
        let schema = super::columnar::schema(
            manifest
                .ok_or_else(|| malformed("APC columnar result is missing its logical schema"))?,
        )?;
        let batch = super::columnar::decode(data, schema.clone(), session_time_zone)?;
        (schema, vec![batch])
    } else {
        return Err(malformed("APC page is missing its result payload"));
    };
    let actual = batches
        .iter()
        .try_fold(0_i64, |sum, batch| sum.checked_add(batch.num_rows() as i64))
        .ok_or_else(|| malformed("APC row count overflow"))?;
    row_offset
        .checked_add(actual)
        .ok_or_else(|| malformed("APC row offset overflow"))?;
    Ok((
        schema,
        DecodedInlineChunk {
            batches,
            chunk_index,
            row_offset,
            row_count: actual,
            next_chunk_index: result.inline_next_chunk_index,
        },
    ))
}

#[derive(Debug)]
struct ApcInlineSource {
    client: Arc<dyn Transport>,
    manifest: Option<ResultManifest>,
    schema: SchemaRef,
    session_attribution: SessionAttribution,
    session_time_zone: String,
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
        let manifest = manifest.as_ref().or(self.manifest.as_ref());
        let (_, mut chunk) = decode_inline(
            manifest,
            &data,
            chunk_index,
            row_offset,
            &self.session_time_zone,
        )?;
        // Arrow may use positional names and transport-specific metadata while
        // columnar pages use logical names. Reproject to the cursor's schema
        // before the provider compares schemas; Arrow still checks value types.
        for batch in &mut chunk.batches {
            *batch = RecordBatch::try_new_with_options(
                self.schema.clone(),
                batch.columns().to_vec(),
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .map_err(|_| malformed("APC continuation changed the result schema"))?;
        }
        Ok(chunk)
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
        let manifest = response.manifest.as_ref();
        let result = response.result.as_ref();
        if result.is_none_or(|r| {
            !has_payload(r)
                && r.inline_next_chunk_index.is_none()
                && r.next_chunk_internal_link.is_none()
        }) {
            let schema = manifest
                .and_then(|manifest| physical_schema(manifest).ok())
                .unwrap_or_else(|| Arc::new(Schema::empty()));
            let has_columns = !schema.fields().is_empty()
                || manifest.is_some_and(|manifest| {
                    !manifest.schema.columns.is_empty() || manifest.schema.column_count > 0
                });
            if !has_columns {
                // Resultless commands need neither a manifest nor an explicit
                // modified-row count. Deprecated totals never establish EOF.
                return Ok(Box::new(EmptyReader::new(schema)));
            }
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
            .or(manifest);
        let result = fetched
            .as_ref()
            .map(|page| &page.1)
            .or(result)
            .expect("initial result or first fetch");
        let codec = page_manifest.map(compression).unwrap_or_default();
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
            let schema = physical_schema(
                page_manifest
                    .ok_or_else(|| malformed("APC external result is missing its manifest"))?,
            )?;
            let fetcher = Arc::new(super::apc_external::ApcExternalFetcher::new(
                self.transport()?,
                statement_id.to_string(),
                session_attribution,
                links.clone(),
                codec,
            )?);
            let downloader = Arc::new(
                ChunkDownloader::new(
                    self.http_client.clone(),
                    codec,
                    self.config.speed_threshold_mbps,
                )
                .with_apc_schema(schema),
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
        let (schema, initial) =
            decode_inline(page_manifest, result, 0, 0, &self.session_time_zone)?;
        let source = Arc::new(ApcInlineSource {
            client: self.transport()?,
            manifest: page_manifest.cloned(),
            schema: schema.clone(),
            session_attribution,
            session_time_zone: self.session_time_zone.clone(),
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
