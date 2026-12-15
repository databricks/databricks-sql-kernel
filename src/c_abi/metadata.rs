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

//! Metadata FFI exposes synchronous and pollable entry points over `Metadata`.
//! Both deliver an owned `kernel_result_stream_t` driven by
//! `kernel_result_stream_*`.
//!
//! Each call captures the result schema up front and hands the owned
//! `ResultStream` to a self-contained handle that drives it lazily (one
//! batch per `kernel_result_stream_next_batch`), so the handle does not
//! borrow the session and a large result (e.g. a cross-catalog column
//! listing) streams with bounded memory.
//!
//! Results carry the **server-shaped** (JDBC-canonical) columns the
//! kernel's `Metadata` produces; ODBC / JDBC drivers keep their own
//! rename / reshape layer on top.

use super::error::{store_and_code, store_invalid_arg};
use super::result::{into_raw_result_stream, kernel_result_stream_t};
use super::session::kernel_session_t;
use super::statement::KernelStatementStatusKind;
use super::{block_on_ffi, catch_ffi, runtime, KernelStatusCode};
use crate::kernel_error::{Error, ErrorCode, Result};
use crate::metadata_v0::{Identifier, LikePattern, Metadata};
use crate::result_stream::ResultStream;
use crate::session::Session;
use futures::FutureExt;
use std::ffi::{c_char, CStr};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

/// Read an optional C string: null → `None`, else borrowed `&str`
/// (errors on non-UTF-8).
///
/// # Safety
/// `ptr`, if non-null, must point to a NUL-terminated C string.
unsafe fn opt_str<'a>(ptr: *const c_char, what: &str) -> Result<Option<&'a str>> {
    if ptr.is_null() {
        return Ok(None);
    }
    CStr::from_ptr(ptr)
        .to_str()
        .map(Some)
        .map_err(|_| Error::invalid_argument().message(format!("{what} is not valid UTF-8")))
}

/// Read a required C string as a borrowed `&str`.
///
/// # Safety
/// As [`opt_str`].
unsafe fn req_str<'a>(ptr: *const c_char, what: &str) -> Result<&'a str> {
    opt_str(ptr, what)?
        .ok_or_else(|| Error::invalid_argument().message(format!("{what} must not be null")))
}

/// Read an optional C string, treating both a null pointer AND an empty /
/// whitespace-only string as "unfiltered" (`None`).
///
/// ODBC/JDBC drivers routinely pass an empty string rather than NULL to
/// mean "match all catalogs/schemas/tables"; the header only documents
/// NULL, but rejecting `""` with `InvalidArgument` (as `Identifier::new`
/// would) breaks those callers. Normalising empty → `None` here makes the
/// two spellings equivalent for every filter arg.
///
/// # Safety
/// As [`opt_str`].
unsafe fn opt_filter_str<'a>(ptr: *const c_char, what: &str) -> Result<Option<&'a str>> {
    Ok(opt_str(ptr, what)?.filter(|s| !s.trim().is_empty()))
}

/// Optional [`Identifier`] from a C string (null or empty → `None`).
unsafe fn opt_ident<'a>(ptr: *const c_char, what: &str) -> Result<Option<Identifier<'a>>> {
    match opt_filter_str(ptr, what)? {
        Some(s) => Ok(Some(Identifier::new(s)?)),
        None => Ok(None),
    }
}

/// Optional [`LikePattern`] from a C string (null or empty → `None`).
unsafe fn opt_pattern<'a>(ptr: *const c_char, what: &str) -> Result<Option<LikePattern<'a>>> {
    match opt_filter_str(ptr, what)? {
        Some(s) => Ok(Some(LikePattern::new(s)?)),
        None => Ok(None),
    }
}

/// Validated owned [`Identifier`] copied on the caller thread so both sync and
/// submitted calls validate inputs identically before spawning work.
struct OwnedIdent(String);

impl OwnedIdent {
    unsafe fn opt(ptr: *const c_char, what: &str) -> Result<Option<Self>> {
        Ok(opt_ident(ptr, what)?.map(|id| Self(id.as_str().to_owned())))
    }

    unsafe fn req(ptr: *const c_char, what: &str) -> Result<Self> {
        let id = Identifier::new(req_str(ptr, what)?)?;
        Ok(Self(id.as_str().to_owned()))
    }

    fn as_ident(&self) -> Identifier<'_> {
        Identifier::new(&self.0).expect("identifier validated at C ABI boundary")
    }
}

/// Validated owned [`LikePattern`] copied on the caller thread.
struct OwnedPattern(String);

impl OwnedPattern {
    unsafe fn opt(ptr: *const c_char, what: &str) -> Result<Option<Self>> {
        Ok(opt_pattern(ptr, what)?.map(|pattern| Self(pattern.as_str().to_owned())))
    }

    fn as_pattern(&self) -> LikePattern<'_> {
        LikePattern::new(&self.0).expect("LIKE pattern validated at C ABI boundary")
    }
}

/// Opaque pollable metadata operation handle.
#[repr(C)]
#[allow(non_camel_case_types)]
pub struct kernel_metadata_operation_t {
    _private: [u8; 0],
}

enum MetadataState {
    Pending,
    Succeeded(Option<ResultStream>),
    Failed(Error),
    /// Cancelled locally or by the server; carries the error to report.
    Cancelled(Error),
}

struct MetadataOperation {
    state: Arc<Mutex<MetadataState>>,
    task: JoinHandle<()>,
}

impl Drop for MetadataOperation {
    fn drop(&mut self) {
        // Closing a pending operation cancels it, as cancel does, so a result
        // the task stores afterwards is reported as cancelled.
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(*state, MetadataState::Pending) {
                *state = MetadataState::Cancelled(metadata_cancelled_error());
            }
        }
        self.task.abort();
    }
}

enum MetadataOutput {
    Stream(*mut *mut kernel_result_stream_t),
    Operation(*mut *mut kernel_metadata_operation_t),
}

impl MetadataOutput {
    unsafe fn clear_if_non_null(&self) -> bool {
        match *self {
            Self::Stream(out) if !out.is_null() => {
                ptr::write(out, ptr::null_mut());
                true
            }
            Self::Operation(out) if !out.is_null() => {
                ptr::write(out, ptr::null_mut());
                true
            }
            _ => false,
        }
    }
}

fn metadata_cancelled_error() -> Error {
    Error::cancelled()
        .message("Metadata operation canceled")
        .with_sql_state("HY008")
}

/// Shared body for synchronous and submitted metadata entry points: validate
/// handles and copy/validate C-string arguments on the caller thread, then
/// either drive the future to completion via `block_on_ffi` or spawn it on the
/// C-ABI runtime.
///
/// # Safety
/// `session` must be a live session handle; `output` must contain a writable
/// pointer.
unsafe fn run_metadata<A, F>(
    session: *mut kernel_session_t,
    output: MetadataOutput,
    parse_args: impl FnOnce() -> Result<A>,
    build: impl FnOnce(Metadata, A) -> F,
) -> KernelStatusCode
where
    F: Future<Output = Result<ResultStream>> + Send + 'static,
{
    catch_ffi(|| {
        let has_out = output.clear_if_non_null();
        let Some(session) = (session as *const Session).as_ref() else {
            return store_invalid_arg("metadata: session must not be null");
        };
        if !has_out {
            return store_invalid_arg("metadata: out must not be null");
        }
        let args = match parse_args() {
            Ok(args) => args,
            Err(error) => return store_and_code(error),
        };
        let future = build(session.metadata(), args);
        match output {
            MetadataOutput::Stream(out) => match block_on_ffi(|| future) {
                Ok(stream) => {
                    ptr::write(out, into_raw_result_stream(stream.schema(), stream));
                    KernelStatusCode::Success
                }
                Err(code) => code,
            },
            MetadataOutput::Operation(out) => {
                let rt = match runtime() {
                    Ok(rt) => rt,
                    Err(error) => return store_and_code(error),
                };
                let state = Arc::new(Mutex::new(MetadataState::Pending));
                let task_state = Arc::clone(&state);
                // The work runs after submit returns, under the submitting
                // thread's call context, as a blocking call's would.
                let call_context = super::CALL_CONTEXT.get();
                let future =
                    crate::auth::call_context::TASK_CALL_CONTEXT.scope(call_context, future);
                let task = rt.spawn(async move {
                    let outcome = match AssertUnwindSafe(future).catch_unwind().await {
                        Ok(Ok(stream)) => MetadataState::Succeeded(Some(stream)),
                        // A server-side cancel is a cancelled outcome, as it is for
                        // async statements; keep its original diagnostics.
                        Ok(Err(error)) if error.code == ErrorCode::Cancelled => {
                            MetadataState::Cancelled(error)
                        }
                        Ok(Err(error)) => MetadataState::Failed(error),
                        Err(panic) => {
                            let detail = super::panic_message(&panic);
                            tracing::error!(
                                target: crate::klog::KERNEL_LOG_TARGET,
                                detail = %detail,
                                "panic caught in async metadata operation"
                            );
                            MetadataState::Failed(
                                Error::internal()
                                    .message(format!("panic in metadata operation: {detail}"))
                                    .location(concat!(file!(), ":", line!())),
                            )
                        }
                    };
                    let mut discarded = None;
                    {
                        let mut guard = task_state.lock().unwrap_or_else(|e| e.into_inner());
                        if matches!(*guard, MetadataState::Pending) {
                            *guard = outcome;
                        } else {
                            discarded = Some(outcome);
                        }
                    }
                    // A local cancel or close won, so the host sees Cancelled;
                    // report the unread result the same way.
                    if let Some(MetadataState::Succeeded(Some(mut stream))) = discarded {
                        stream.abandon_telemetry(&metadata_cancelled_error());
                    }
                });
                ptr::write(
                    out,
                    Box::into_raw(Box::new(MetadataOperation { state, task })).cast(),
                );
                KernelStatusCode::Success
            }
        }
    })
}

/// Poll a metadata operation without waiting. Pending and Succeeded return
/// Success; Failed and Cancelled return their error code and populate the
/// calling thread's last-error slot on every poll. A local cancel reports
/// SQLSTATE HY008; a server-side cancel keeps the server's error.
///
/// # Safety
/// `op` must be a live metadata operation; `out` must be writable. Close must
/// not run concurrently.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_operation_status(
    op: *mut kernel_metadata_operation_t,
    out: *mut KernelStatementStatusKind,
) -> KernelStatusCode {
    catch_ffi(|| {
        if out.is_null() {
            return store_invalid_arg("metadata status: out must not be null");
        }
        ptr::write(out, KernelStatementStatusKind::Pending);
        let Some(op) = op.cast::<MetadataOperation>().as_ref() else {
            return store_invalid_arg("metadata operation must not be null");
        };
        let state = op.state.lock().unwrap_or_else(|e| e.into_inner());
        let (kind, code) = match &*state {
            MetadataState::Pending => (
                KernelStatementStatusKind::Pending,
                KernelStatusCode::Success,
            ),
            MetadataState::Succeeded(_) => (
                KernelStatementStatusKind::Succeeded,
                KernelStatusCode::Success,
            ),
            MetadataState::Failed(error) => (
                KernelStatementStatusKind::Failed,
                store_and_code(error.clone()),
            ),
            MetadataState::Cancelled(error) => (
                KernelStatementStatusKind::Cancelled,
                store_and_code(error.clone()),
            ),
        };
        ptr::write(out, kind);
        code
    })
}

/// Transfer the owned lazy result stream once after status reports Succeeded.
/// The stream remains usable after closing the operation. Failed and cancelled
/// operations return their terminal error.
///
/// # Safety
/// `op` must be a live metadata operation; `out` must be writable. Close must
/// not run concurrently.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_operation_get_result_stream(
    op: *mut kernel_metadata_operation_t,
    out: *mut *mut kernel_result_stream_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if out.is_null() {
            return store_invalid_arg("metadata result stream: out must not be null");
        }
        ptr::write(out, ptr::null_mut());
        let Some(op) = op.cast::<MetadataOperation>().as_ref() else {
            return store_invalid_arg("metadata operation must not be null");
        };
        let stream = {
            let mut state = op.state.lock().unwrap_or_else(|e| e.into_inner());
            match &mut *state {
                MetadataState::Pending => {
                    return store_invalid_arg(
                        "metadata operation is pending; poll kernel_metadata_operation_status",
                    );
                }
                MetadataState::Succeeded(stream) => {
                    let Some(stream) = stream.take() else {
                        return store_invalid_arg("metadata result stream was already taken");
                    };
                    stream
                }
                MetadataState::Failed(error) => return store_and_code(error.clone()),
                MetadataState::Cancelled(error) => return store_and_code(error.clone()),
            }
        };
        ptr::write(out, into_raw_result_stream(stream.schema(), stream));
        KernelStatusCode::Success
    })
}

/// Cancel a pending metadata operation. Thread-safe with status polling and
/// idempotent; calls after completion have no effect.
///
/// Does not wait for the task to stop or for background statement cleanup.
/// Cleanup is best effort and may race a subsequent session close.
///
/// # Safety
/// `op` must be a live metadata operation. Close must not run concurrently.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_operation_cancel(
    op: *mut kernel_metadata_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        let Some(op) = op.cast::<MetadataOperation>().as_ref() else {
            return store_invalid_arg("metadata operation must not be null");
        };
        let mut state = op.state.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*state, MetadataState::Pending) {
            *state = MetadataState::Cancelled(metadata_cancelled_error());
            op.task.abort();
        }
        KernelStatusCode::Success
    })
}

/// Close and consume the operation handle, requesting abort of any pending task
/// without waiting.
///
/// Cleanup is best effort and may race a subsequent session close.
///
/// # Safety
/// `op` must be live and must not be in use by any other call.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_operation_close(
    op: *mut kernel_metadata_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if op.is_null() {
            return store_invalid_arg("metadata operation must not be null");
        }
        drop(Box::from_raw(op.cast::<MetadataOperation>()));
        KernelStatusCode::Success
    })
}

macro_rules! metadata_entry_points {
    ($(#[$attr:meta])* $blocking:ident, $submit:ident, ($($arg:ident),*), parse => $parse:expr, run => |$metadata:ident, $parsed:pat_param| $query:block) => {
        metadata_entry_points!(@entry $(#[$attr])* $blocking, Stream, kernel_result_stream_t, ($($arg),*), $parse, |$metadata, $parsed| $query);
        metadata_entry_points!(
            @entry
            #[doc = concat!("Submit the asynchronous equivalent of [`", stringify!($blocking), "`].")]
            ///
            /// # Safety
            /// `session` must be live during submit, non-null string inputs must
            /// be NUL-terminated, and `out` must be writable.
            #[allow(clippy::too_many_arguments)]
            $submit, Operation, kernel_metadata_operation_t, ($($arg),*), $parse, |$metadata, $parsed| $query
        );
    };
    (@entry $(#[$attr:meta])* $name:ident, $output:ident, $out_ty:ty, ($($arg:ident),*), $parse:expr, |$metadata:ident, $parsed:pat_param| $query:block) => {
        $(#[$attr])*
        #[no_mangle]
        pub unsafe extern "C" fn $name(
            session: *mut kernel_session_t,
            $($arg: *const c_char,)*
            out: *mut *mut $out_ty,
        ) -> KernelStatusCode {
            run_metadata(
                session,
                MetadataOutput::$output(out),
                || -> Result<_> { $parse },
                |$metadata, $parsed| async move $query,
            )
        }
    };
}

metadata_entry_points!(
    /// List the catalogs visible to the session.
    ///
    /// # Safety
    /// `session` must be a live handle from `kernel_session_open`; `out`
    /// must be a valid, writable pointer.
    kernel_metadata_list_catalogs,
    kernel_metadata_submit_list_catalogs,
    (),
    parse => Ok(()),
    run => |metadata, ()| { metadata.list_catalogs().await }
);

metadata_entry_points!(
    /// List schemas filtered by catalog (exact) and schema-name pattern.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_list_schemas,
    kernel_metadata_submit_list_schemas,
    (catalog, schema_pattern),
    parse => Ok((
        OwnedIdent::opt(catalog, "catalog")?,
        OwnedPattern::opt(schema_pattern, "schema_pattern")?,
    )),
    run => |metadata, (catalog, schema_pattern)| {
        metadata
            .list_schemas(
                catalog.as_ref().map(OwnedIdent::as_ident),
                schema_pattern.as_ref().map(OwnedPattern::as_pattern),
            )
            .await
    }
);

/// Split a comma-separated `table_types` CSV into a borrowed slice of
/// non-empty, trimmed type names.
///
/// Empty entries are dropped, so ODBC's "" / whitespace / comma-only
/// junk (e.g. `""`, `" "`, `",,"`) normalizes to an empty `Vec`. The
/// caller MUST collapse an empty `Vec` to `None` before calling
/// `list_tables`: since hiveserver2 #83 the kernel treats an explicit
/// `Some(&[])` as match-NONE (zero rows), so passing the empty vec
/// straight through would turn ODBC's empty→"all types" convention
/// into a match-nothing bug. See the `.filter(|t| !t.is_empty())` at
/// the call site.
fn split_table_types_csv(csv: &str) -> Vec<&str> {
    csv.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect()
}

/// Map an optional ODBC `table_types` CSV to the kernel's typed filter:
/// `Some(non-empty types)` to restrict, or `None` to match all types.
///
/// ODBC's `SQLTables` treats an empty `TableType` argument as "type not
/// used to restrict the search" — i.e. all types — and has no way to
/// express a non-null *empty* type list distinctly (which is why
/// driver-test's METADATA-035 skips ODBC). So a `None` CSV (null arg) OR
/// a CSV that splits to zero real types (`""` / `"  "` / `",,"`) both
/// mean match-all → `None`.
///
/// This collapse is load-bearing: since hiveserver2 #83 the kernel treats
/// an explicit `Some(&[])` as match-NONE (zero rows), so passing the empty
/// vec straight through would turn ODBC's empty→"all types" convention
/// into a match-nothing bug. (It restores the guard #223 removed — safe to
/// drop only while `Some(&[])` == `None`, which #83 reversed.) Only a CSV
/// with at least one real type reaches `list_tables` as a `Some`.
fn parse_table_types_filter(csv: Option<&str>) -> Option<Vec<&str>> {
    csv.map(split_table_types_csv)
        .filter(|types| !types.is_empty())
}

metadata_entry_points!(
    /// List tables filtered by catalog (**pattern**), schema / table
    /// patterns, and an optional comma-separated `table_types` filter.
    ///
    /// The catalog is an ODBC/JDBC LIKE pattern here (`%` / `_`),
    /// matching Thrift's `TGetTablesReq.catalogName` and ODBC `SQLTables`
    /// under the default `SQL_ATTR_METADATA_ID = SQL_FALSE`. A literal
    /// catalog (no wildcards, or `SQL_ATTR_METADATA_ID = SQL_TRUE`
    /// identifier semantics) still works and takes the fast exact
    /// single-catalog path. See [`Metadata::list_tables`](crate::metadata_v0::Metadata::list_tables).
    ///
    /// **Empty-string catalog:** at this C ABI boundary a `NULL` **or an
    /// empty / whitespace-only** `catalog` is normalized to "all catalogs"
    /// (the ODBC convention where drivers pass `""` for "no catalog
    /// filter"). This differs from the Rust / pyo3 / napi surface, where an
    /// empty-string catalog is a valid `LikePattern` meaning "match
    /// nothing" (zero rows). C / ODBC callers who want "match nothing"
    /// should not rely on `""`; the pattern-value distinction only exists
    /// on the typed surfaces.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_list_tables,
    kernel_metadata_submit_list_tables,
    (catalog, schema_pattern, table_pattern, table_types_csv),
    parse => Ok((
        OwnedPattern::opt(catalog, "catalog")?,
        OwnedPattern::opt(schema_pattern, "schema_pattern")?,
        OwnedPattern::opt(table_pattern, "table_pattern")?,
        parse_table_types_filter(opt_str(table_types_csv, "table_types")?)
            .map(|types| types.into_iter().map(str::to_owned).collect::<Vec<_>>()),
    )),
    run => |metadata, (catalog, schema_pattern, table_pattern, table_types)| {
        let types_ref: Option<Vec<&str>> = table_types
            .as_ref()
            .map(|types| types.iter().map(String::as_str).collect());
        metadata
            .list_tables(
                catalog.as_ref().map(OwnedPattern::as_pattern),
                schema_pattern.as_ref().map(OwnedPattern::as_pattern),
                table_pattern.as_ref().map(OwnedPattern::as_pattern),
                types_ref.as_deref(),
            )
            .await
    }
);

metadata_entry_points!(
    /// List columns filtered by catalog (exact) and schema / table / column
    /// patterns.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_list_columns,
    kernel_metadata_submit_list_columns,
    (catalog, schema_pattern, table_pattern, column_pattern),
    parse => Ok((
        OwnedIdent::opt(catalog, "catalog")?,
        OwnedPattern::opt(schema_pattern, "schema_pattern")?,
        OwnedPattern::opt(table_pattern, "table_pattern")?,
        OwnedPattern::opt(column_pattern, "column_pattern")?,
    )),
    run => |metadata, (catalog, schema_pattern, table_pattern, column_pattern)| {
        metadata
            .list_columns(
                catalog.as_ref().map(OwnedIdent::as_ident),
                schema_pattern.as_ref().map(OwnedPattern::as_pattern),
                table_pattern.as_ref().map(OwnedPattern::as_pattern),
                column_pattern.as_ref().map(OwnedPattern::as_pattern),
            )
            .await
    }
);

metadata_entry_points!(
    /// Primary keys for an exactly-named table.
    ///
    /// # Safety
    /// `session` must be a live session handle; `table` must be a
    /// NUL-terminated C string; `catalog` / `schema`, if non-null, must be
    /// NUL-terminated C strings; `out` must be writable.
    kernel_metadata_primary_keys,
    kernel_metadata_submit_primary_keys,
    (catalog, schema, table),
    parse => Ok((
        OwnedIdent::opt(catalog, "catalog")?,
        OwnedIdent::opt(schema, "schema")?,
        OwnedIdent::req(table, "table")?,
    )),
    run => |metadata, (catalog, schema, table)| {
        metadata
            .primary_keys(
                catalog.as_ref().map(OwnedIdent::as_ident),
                schema.as_ref().map(OwnedIdent::as_ident),
                table.as_ident(),
            )
            .await
    }
);

metadata_entry_points!(
    /// Foreign keys. Mirrors ODBC `SQLForeignKeys`: the `parent_*` triple is
    /// the referenced (primary-key) table, the `foreign_*` triple the
    /// referencing table. The `parent_*` triple is optional and filters the
    /// referenced side.
    ///
    /// A NULL `foreign_table` means "no referencing table to look up": the
    /// call returns an **empty result** (0 rows, no server statement) rather
    /// than `InvalidArgument`. This matches the JDBC SEA
    /// `listCrossReferences` contract and the ODBC "primary-keys only"
    /// `SQLForeignKeys` form (FK table left NULL). Only when a
    /// `foreign_table` *is* supplied are `foreign_catalog` / `foreign_schema`
    /// required (they scope the `SHOW FOREIGN KEYS` lookup); a NULL there
    /// returns `InvalidArgument`.
    ///
    /// # Safety
    /// `session` must be a live session handle; the identifier args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    #[allow(clippy::too_many_arguments)]
    kernel_metadata_foreign_keys,
    kernel_metadata_submit_foreign_keys,
    (
        parent_catalog,
        parent_schema,
        parent_table,
        foreign_catalog,
        foreign_schema,
        foreign_table
    ),
    parse => {
        let parent_catalog = OwnedIdent::opt(parent_catalog, "parent_catalog")?;
        let parent_schema = OwnedIdent::opt(parent_schema, "parent_schema")?;
        let parent_table = OwnedIdent::opt(parent_table, "parent_table")?;
        let foreign_catalog = OwnedIdent::opt(foreign_catalog, "foreign_catalog")?;
        let foreign_schema = OwnedIdent::opt(foreign_schema, "foreign_schema")?;
        let foreign_table = OwnedIdent::opt(foreign_table, "foreign_table")?;
        Ok((
            parent_catalog,
            parent_schema,
            parent_table,
            foreign_catalog,
            foreign_schema,
            foreign_table,
        ))
    },
    run => |
        metadata,
        (
            parent_catalog,
            parent_schema,
            parent_table,
            foreign_catalog,
            foreign_schema,
            foreign_table
        )
    | {
        metadata
            .foreign_keys(
                parent_catalog.as_ref().map(OwnedIdent::as_ident),
                parent_schema.as_ref().map(OwnedIdent::as_ident),
                parent_table.as_ref().map(OwnedIdent::as_ident),
                foreign_catalog.as_ref().map(OwnedIdent::as_ident),
                foreign_schema.as_ref().map(OwnedIdent::as_ident),
                foreign_table.as_ref().map(OwnedIdent::as_ident),
            )
            .await
    }
);

/// List the table types the workspace supports (`TABLE`, `VIEW`,
/// `SYSTEM TABLE`, …). No filters and no wire call: the set is derived
/// from the session's transport (see `Metadata::table_types`). Backs the
/// ODBC `SQLTables(table_type = SQL_ALL_TABLE_TYPES)` enumeration mode.
/// The stream carries a single `TABLE_TYPE` column (JDBC `getTableTypes`
/// shape).
///
/// # Safety
/// `session` must be a live handle from `kernel_session_open`; `out`
/// must be a valid, writable pointer.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_list_table_types(
    session: *mut kernel_session_t,
    out: *mut *mut kernel_result_stream_t,
) -> KernelStatusCode {
    run_metadata(
        session,
        MetadataOutput::Stream(out),
        || Ok(()),
        |metadata, ()| async move { metadata.table_types().await },
    )
}

metadata_entry_points!(
    /// List procedures filtered by catalog (exact) and schema / procedure
    /// name patterns. Mirrors JDBC `getProcedures` / ODBC `SQLProcedures`.
    /// Result columns are the JDBC-canonical `getProcedures` set.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_procedures,
    kernel_metadata_submit_procedures,
    (catalog, schema_pattern, procedure_pattern),
    parse => Ok((
        OwnedIdent::opt(catalog, "catalog")?,
        OwnedPattern::opt(schema_pattern, "schema_pattern")?,
        OwnedPattern::opt(procedure_pattern, "procedure_pattern")?,
    )),
    run => |metadata, (catalog, schema_pattern, procedure_pattern)| {
        metadata
            .procedures(
                catalog.as_ref().map(OwnedIdent::as_ident),
                schema_pattern.as_ref().map(OwnedPattern::as_pattern),
                procedure_pattern.as_ref().map(OwnedPattern::as_pattern),
            )
            .await
    }
);

/// List functions filtered by catalog (exact) and schema / function
/// name patterns. Mirrors JDBC `getFunctions`. Result columns are the
/// JDBC-canonical `getFunctions` set.
///
/// # Safety
/// `session` must be a live session handle; the string args, if
/// non-null, must be NUL-terminated C strings; `out` must be writable.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_functions(
    session: *mut kernel_session_t,
    catalog: *const c_char,
    schema_pattern: *const c_char,
    function_pattern: *const c_char,
    out: *mut *mut kernel_result_stream_t,
) -> KernelStatusCode {
    run_metadata(
        session,
        MetadataOutput::Stream(out),
        || {
            Ok((
                OwnedIdent::opt(catalog, "catalog")?,
                OwnedPattern::opt(schema_pattern, "schema_pattern")?,
                OwnedPattern::opt(function_pattern, "function_pattern")?,
            ))
        },
        |metadata, (catalog, schema_pattern, function_pattern)| async move {
            metadata
                .functions(
                    catalog.as_ref().map(OwnedIdent::as_ident),
                    schema_pattern.as_ref().map(OwnedPattern::as_pattern),
                    function_pattern.as_ref().map(OwnedPattern::as_pattern),
                )
                .await
        },
    )
}

metadata_entry_points!(
    /// List procedure parameter / return columns filtered by catalog
    /// (exact) and schema / procedure / column name patterns. Mirrors JDBC
    /// `getProcedureColumns` / ODBC `SQLProcedureColumns` (procedures only:
    /// function arguments are excluded). Result columns are the
    /// JDBC-canonical `getProcedureColumns` set.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_procedure_columns,
    kernel_metadata_submit_procedure_columns,
    (catalog, schema_pattern, procedure_pattern, column_pattern),
    parse => Ok((
        OwnedIdent::opt(catalog, "catalog")?,
        OwnedPattern::opt(schema_pattern, "schema_pattern")?,
        OwnedPattern::opt(procedure_pattern, "procedure_pattern")?,
        OwnedPattern::opt(column_pattern, "column_pattern")?,
    )),
    run => |metadata, (catalog, schema_pattern, procedure_pattern, column_pattern)| {
        metadata
            .procedure_columns(
                catalog.as_ref().map(OwnedIdent::as_ident),
                schema_pattern.as_ref().map(OwnedPattern::as_pattern),
                procedure_pattern.as_ref().map(OwnedPattern::as_pattern),
                column_pattern.as_ref().map(OwnedPattern::as_pattern),
            )
            .await
    }
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    /// A null pointer, an empty string, and a whitespace-only string all
    /// mean "unfiltered" (`None`); a real value is borrowed through. This
    /// lets ODBC/JDBC callers pass "" (their common "match all" spelling)
    /// instead of NULL without hitting `Identifier`'s empty-string reject.
    #[test]
    fn opt_filter_str_treats_null_and_blank_as_unfiltered() {
        unsafe {
            assert_eq!(opt_filter_str(std::ptr::null(), "catalog").unwrap(), None);

            let empty = CString::new("").unwrap();
            assert_eq!(opt_filter_str(empty.as_ptr(), "catalog").unwrap(), None);

            let blank = CString::new("   ").unwrap();
            assert_eq!(opt_filter_str(blank.as_ptr(), "catalog").unwrap(), None);

            let real = CString::new("main").unwrap();
            assert_eq!(
                opt_filter_str(real.as_ptr(), "catalog").unwrap(),
                Some("main")
            );
        }
    }

    /// `opt_ident` inherits the same normalisation: null / empty / blank →
    /// `None` (no `InvalidArgument`), a real value → `Some(ident)`.
    #[test]
    fn opt_ident_maps_empty_to_none_not_error() {
        unsafe {
            assert!(opt_ident(std::ptr::null(), "catalog").unwrap().is_none());

            let empty = CString::new("").unwrap();
            assert!(
                opt_ident(empty.as_ptr(), "catalog").unwrap().is_none(),
                "empty identifier must be treated as unfiltered, not rejected"
            );

            let real = CString::new("main").unwrap();
            assert!(opt_ident(real.as_ptr(), "catalog").unwrap().is_some());
        }
    }

    /// ODBC's "" / whitespace / comma-only `table_types` spellings all
    /// normalize to an empty type list. The `list_tables` call site then
    /// collapses that empty list to `None` (match-all, like a NULL arg),
    /// since after hiveserver2 #83 an explicit `Some(&[])` means match-NONE.
    /// A non-empty CSV parses into its trimmed, non-empty entries.
    #[test]
    fn split_table_types_csv_normalizes_empty_and_parses_values() {
        // Empty / whitespace / comma-only junk → empty list (all types).
        assert!(split_table_types_csv("").is_empty());
        assert!(split_table_types_csv("   ").is_empty());
        assert!(split_table_types_csv(",").is_empty());
        assert!(split_table_types_csv(",,").is_empty());
        assert!(split_table_types_csv(" , , ").is_empty());

        // Real values are trimmed; interspersed empties are dropped.
        assert_eq!(split_table_types_csv("TABLE"), vec!["TABLE"]);
        assert_eq!(split_table_types_csv("TABLE, VIEW"), vec!["TABLE", "VIEW"]);
        assert_eq!(
            split_table_types_csv(" TABLE ,, VIEW ,"),
            vec!["TABLE", "VIEW"]
        );
    }

    /// The empty→`None` collapse at the C-ABI boundary: a null arg AND any
    /// CSV that splits to zero real types both map to `None` (ODBC
    /// empty→"all types"), while a CSV with real types maps to `Some`.
    /// Locks the guard so it isn't dropped again — after hiveserver2 #83 a
    /// `Some(&[])` reaching the kernel means match-NONE, so an empty ODBC
    /// `TableType` must NOT reach `list_tables` as `Some(&[])`.
    #[test]
    fn parse_table_types_filter_collapses_empty_to_none() {
        // Null arg (ODBC NULL TableType) → None (all types).
        assert_eq!(parse_table_types_filter(None), None);

        // Empty / whitespace / comma-only junk → None (all types), NOT
        // Some(&[]) (which the kernel would treat as match-none).
        assert_eq!(parse_table_types_filter(Some("")), None);
        assert_eq!(parse_table_types_filter(Some("   ")), None);
        assert_eq!(parse_table_types_filter(Some(",")), None);
        assert_eq!(parse_table_types_filter(Some(",,")), None);
        assert_eq!(parse_table_types_filter(Some(" , , ")), None);

        // At least one real type → Some(trimmed, non-empty entries).
        assert_eq!(parse_table_types_filter(Some("TABLE")), Some(vec!["TABLE"]));
        assert_eq!(
            parse_table_types_filter(Some(" TABLE ,, VIEW ,")),
            Some(vec!["TABLE", "VIEW"])
        );
    }
}
