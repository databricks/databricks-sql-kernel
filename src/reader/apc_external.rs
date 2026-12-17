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

use super::cloudfetch::ChunkLinkFetcher;
use crate::client::{ChunkLinkFetchResult, SessionAttribution, Transport};
use crate::kernel_error::{Error, Result};
use crate::types::cloudfetch::CloudFetchLink;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;

fn malformed(message: &str) -> Error {
    Error::data_loss().message(message).with_sql_state("HY000")
}

/// Keep server cursors separate from CloudFetch's contiguous scheduling positions.
/// Only link metadata accumulates; the existing provider bounds downloaded payloads.
#[derive(Debug)]
pub(super) struct ApcExternalFetcher {
    client: Arc<dyn Transport>,
    statement_id: String,
    session_attribution: SessionAttribution,
    schema: arrow_schema::SchemaRef,
    compression: crate::types::sea::CompressionCodec,
    // Serialize metadata RPCs and their cache updates for this one cursor.
    // Downloads do not take this lock. Refresh callers retain their existing
    // cancellation and end-to-end deadline while waiting for the lock or RPC.
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    links: Vec<CloudFetchLink>,
    next: Option<i64>,
    row_offset: i64,
}

impl State {
    fn append(&mut self, links: Vec<CloudFetchLink>, expected_index: i64) -> Result<()> {
        if links.is_empty() || links[0].chunk_index != expected_index {
            return Err(malformed(
                "APC external page does not match the requested chunk",
            ));
        }
        if links
            .windows(2)
            .any(|pair| pair[0].next_chunk_index != Some(pair[1].chunk_index))
        {
            return Err(malformed(
                "inconsistent APC intra-page external continuation",
            ));
        }
        let mut offset = self.row_offset;
        let mut previous = None;
        for link in &links {
            if link.chunk_index < 0
                || previous.is_some_and(|index| link.chunk_index <= index)
                || link.row_offset != offset
                || link.row_count < 0
                || link
                    .next_chunk_index
                    .is_some_and(|next| next <= link.chunk_index)
            {
                return Err(malformed("inconsistent APC external cursor"));
            }
            offset = offset
                .checked_add(link.row_count)
                .ok_or_else(|| malformed("APC external row offset overflow"))?;
            previous = Some(link.chunk_index);
        }
        self.next = links.last().and_then(|link| link.next_chunk_index);
        self.row_offset = offset;
        self.links.extend(links);
        Ok(())
    }

    fn scheduled_link(&self, position: usize) -> CloudFetchLink {
        let mut link = self.links[position].clone();
        link.chunk_index = position as i64;
        link.next_chunk_index =
            (position + 1 < self.links.len() || self.next.is_some()).then_some(position as i64 + 1);
        link
    }
}

impl ApcExternalFetcher {
    pub(super) fn new(
        client: Arc<dyn Transport>,
        statement_id: String,
        session_attribution: SessionAttribution,
        links: Vec<CloudFetchLink>,
        schema: arrow_schema::SchemaRef,
        compression: crate::types::sea::CompressionCodec,
    ) -> Result<Self> {
        let mut state = State {
            links: Vec::new(),
            next: None,
            row_offset: 0,
        };
        state.append(links, 0)?;
        Ok(Self {
            client,
            statement_id,
            session_attribution,
            schema,
            compression,
            state: Mutex::new(state),
        })
    }

    async fn page(&self, index: i64, offset: i64) -> Result<Vec<CloudFetchLink>> {
        let (manifest, data) = self
            .client
            .apc_result_page(&self.statement_id, index, offset, self.session_attribution)
            .await?;
        if let Some(manifest) = manifest {
            if manifest.format == "COLUMN_BASED_SET"
                || super::apc::physical_schema(&manifest)?.as_ref() != self.schema.as_ref()
                || super::apc::compression(&manifest)? != self.compression
            {
                return Err(malformed(
                    "APC external continuation changed its schema or compression",
                ));
            }
        }
        if data.inline_arrow_data.is_some()
            || data.columnar_data.is_some()
            || data
                .inline_arrow_batches
                .as_ref()
                .is_some_and(|b| !b.is_empty())
        {
            return Err(malformed(
                "APC external continuation returned inline payload",
            ));
        }
        data.external_links
            .filter(|links| !links.is_empty())
            .ok_or_else(|| malformed("APC external continuation is missing external links"))
    }
}

#[async_trait]
impl ChunkLinkFetcher for ApcExternalFetcher {
    async fn fetch_links(&self, start_chunk_index: i64, _: i64) -> Result<ChunkLinkFetchResult> {
        let start = usize::try_from(start_chunk_index)
            .map_err(|_| malformed("invalid APC scheduling position"))?;
        let mut state = self.state.lock().await;
        while start >= state.links.len() {
            let Some(index) = state.next else {
                break;
            };
            let links = self.page(index, state.row_offset).await?;
            state.append(links, index)?;
        }
        Ok(ChunkLinkFetchResult {
            links: (start..state.links.len())
                .map(|position| state.scheduled_link(position))
                .collect(),
            has_more: state.next.is_some(),
            next_chunk_index: state.next.map(|_| state.links.len() as i64),
            next_row_offset: Some(state.row_offset),
        })
    }

    async fn refetch_link(&self, chunk_index: i64, row_offset: i64) -> Result<CloudFetchLink> {
        self.refetch_links_from(chunk_index, row_offset)
            .await?
            .into_iter()
            .find(|link| link.chunk_index == chunk_index)
            .ok_or_else(|| malformed("APC refresh omitted requested external link"))
    }

    async fn refetch_links_from(&self, chunk_index: i64, _: i64) -> Result<Vec<CloudFetchLink>> {
        let position = usize::try_from(chunk_index)
            .map_err(|_| malformed("invalid APC scheduling position"))?;
        let mut state = self.state.lock().await;
        let old = state
            .links
            .get(position)
            .ok_or_else(|| malformed("unknown APC external link"))?;
        let fresh = self.page(old.chunk_index, old.row_offset).await?;
        let mut refreshed = Vec::new();
        for link in fresh {
            if let Some(position) = state
                .links
                .iter()
                .position(|old| old.chunk_index == link.chunk_index)
            {
                let old = &state.links[position];
                if old.row_offset != link.row_offset || old.row_count != link.row_count {
                    return Err(malformed("APC refresh changed the external cursor"));
                }
                state.links[position] = link;
                refreshed.push(state.scheduled_link(position));
            }
        }
        if !refreshed.iter().any(|link| link.chunk_index == chunk_index) {
            return Err(malformed("APC refresh omitted requested external link"));
        }
        Ok(refreshed)
    }

    fn statement_id(&self) -> Option<&str> {
        Some(&self.statement_id)
    }
}
