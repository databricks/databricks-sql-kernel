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

//! `ResultStream` — Python class wrapping a kernel `ResultStream`.
//!
//! Returned by metadata calls and asynchronous statement reads. Server cleanup
//! belongs to the metadata close guard or the asynchronous statement owner.

use crate::auth::ProviderLink;
use crate::fetch;
use crate::runtime::KernelRuntime;
use arrow_pyarrow::ToPyArrow;
use arrow_schema::Schema;
use databricks_sql_kernel::ResultStream as KResultStream;
use pyo3::prelude::*;
use pyo3::{PyTraverseError, PyVisit};
use std::sync::Arc;

/// Python-facing borrowed result stream.
#[pyclass(name = "ResultStream")]
pub(crate) struct ResultStream {
    inner: Option<ResultStreamInner>,
    /// Cached schema — survives `close()` so callers can still read
    /// the description after exhausting / closing the stream.
    schema: Arc<Schema>,
    provider: ProviderLink,
}

struct ResultStreamInner {
    stream: KResultStream,
    runtime: Arc<KernelRuntime>,
    exhausted: bool,
}

impl ResultStream {
    pub(crate) fn new(
        stream: KResultStream,
        runtime: Arc<KernelRuntime>,
        provider: ProviderLink,
    ) -> Self {
        let schema = stream.schema();
        Self {
            schema,
            provider,
            inner: Some(ResultStreamInner {
                stream,
                runtime,
                exhausted: false,
            }),
        }
    }
}

#[pymethods]
impl ResultStream {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        self.provider.traverse(&visit)
    }

    fn __clear__(&mut self) {
        self.provider.clear();
    }

    /// Result schema as a `pyarrow.Schema`. Available even after `close()`.
    fn arrow_schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.schema.as_ref().to_pyarrow(py)
    }

    /// True when the server marked this result as a Volume PUT, GET or REMOVE.
    #[getter]
    fn is_volume_operation(&self) -> PyResult<bool> {
        Ok(alive!(self, "ResultStream").stream.is_volume_operation())
    }

    /// Pull the next batch as a `pyarrow.RecordBatch`, or `None` when
    /// exhausted.
    fn fetch_next_batch<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let inner = alive_mut!(self, "ResultStream");
        if inner.exhausted {
            return Ok(None);
        }
        let batch = fetch::read_batch(py, fetch::own_batch(inner.stream.try_next_batch()), || {
            fetch::next_batch(&inner.runtime, &mut inner.stream)
        })?;
        match batch {
            Some(b) => Ok(Some(b.to_pyarrow(py)?)),
            None => {
                inner.exhausted = true;
                Ok(None)
            }
        }
    }

    /// Drain the full result and return a single `pyarrow.Table`.
    fn fetch_all_arrow<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = alive_mut!(self, "ResultStream");
        let runtime = inner.runtime.clone();
        let batches = run_sync_kernel!(py, fetch::drain(&runtime, &mut inner.stream))?;
        inner.exhausted = true;
        fetch::batches_to_pyarrow_table(py, &self.schema, batches)
    }

    /// Release client-side resources. Idempotent. Subsequent calls
    /// on this handle raise `KernelError`.
    fn close(&mut self, py: Python<'_>) {
        if let Some(inner) = self.inner.take() {
            // ResultStream::close() is sync (no server RPC) and
            // consumes self; the kernel's Drop performs the same
            // cleanup, but the explicit call is cheaper to reason
            // about.
            inner.stream.close();
            KernelRuntime::release(inner.runtime, py);
        }
    }

    fn __repr__(&self) -> String {
        let state = if self.inner.is_some() {
            "open"
        } else {
            "closed"
        };
        format!("ResultStream(state={state})")
    }
}
