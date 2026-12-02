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

//! Metadata FFI exposes blocking and pollable operations. Both deliver an
//! owned `kernel_result_stream_t` driven by `kernel_result_stream_*`.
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
use crate::kernel_error::{Error, Result};
use crate::metadata_v0::{Identifier, LikePattern, Metadata};
use crate::result_stream::ResultStream;
use crate::session::Session;
use futures::FutureExt;
use std::ffi::{c_char, CStr, CString};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

/// Copy a nullable, NUL-terminated C string before returning to the caller.
unsafe fn copy_arg(ptr: *const c_char) -> Option<CString> {
    (!ptr.is_null()).then(|| CStr::from_ptr(ptr).to_owned())
}

fn opt_str<'a>(arg: Option<&'a CStr>, what: &str) -> Result<Option<&'a str>> {
    arg.map(|value| {
        value
            .to_str()
            .map_err(|_| Error::invalid_argument().message(format!("{what} is not valid UTF-8")))
    })
    .transpose()
}

fn req_str<'a>(arg: Option<&'a CStr>, what: &str) -> Result<&'a str> {
    opt_str(arg, what)?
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
fn opt_filter_str<'a>(arg: Option<&'a CStr>, what: &str) -> Result<Option<&'a str>> {
    Ok(opt_str(arg, what)?.filter(|s| !s.trim().is_empty()))
}

/// Optional [`Identifier`] from a C string (null or empty → `None`).
fn opt_ident<'a>(arg: Option<&'a CStr>, what: &str) -> Result<Option<Identifier<'a>>> {
    match opt_filter_str(arg, what)? {
        Some(s) => Ok(Some(Identifier::new(s)?)),
        None => Ok(None),
    }
}

/// Optional [`LikePattern`] from a C string (null or empty → `None`).
fn opt_pattern<'a>(arg: Option<&'a CStr>, what: &str) -> Result<Option<LikePattern<'a>>> {
    match opt_filter_str(arg, what)? {
        Some(s) => Ok(Some(LikePattern::new(s)?)),
        None => Ok(None),
    }
}

/// An owned, pollable metadata request.
#[repr(C)]
#[allow(non_camel_case_types)]
pub struct kernel_metadata_operation_t {
    _private: [u8; 0],
}

enum MetadataState {
    Pending,
    Succeeded(Option<ResultStream>),
    Failed(Error),
    Cancelled,
}

struct MetadataOperation {
    state: Arc<Mutex<MetadataState>>,
    task: JoinHandle<()>,
}

impl Drop for MetadataOperation {
    fn drop(&mut self) {
        self.task.abort();
    }
}

enum MetadataOutput {
    Stream(*mut *mut kernel_result_stream_t),
    Operation(*mut *mut kernel_metadata_operation_t),
}

unsafe fn run_metadata<F>(
    session: *mut kernel_session_t,
    output: MetadataOutput,
    build: impl FnOnce(Metadata) -> F,
) -> KernelStatusCode
where
    F: Future<Output = Result<ResultStream>> + Send + 'static,
{
    catch_ffi(|| {
        match output {
            MetadataOutput::Stream(out) if !out.is_null() => ptr::write(out, ptr::null_mut()),
            MetadataOutput::Operation(out) if !out.is_null() => ptr::write(out, ptr::null_mut()),
            _ => return store_invalid_arg("metadata: out must not be null"),
        }
        let Some(session) = (session as *const Session).as_ref() else {
            return store_invalid_arg("metadata: session must not be null");
        };
        let future = build(session.metadata());
        match output {
            MetadataOutput::Stream(out) => match block_on_ffi(|| future) {
                Ok(stream) => ptr::write(out, into_raw_result_stream(stream.schema(), stream)),
                Err(code) => return code,
            },
            MetadataOutput::Operation(out) => {
                let rt = match runtime() {
                    Ok(rt) => rt,
                    Err(error) => return store_and_code(error),
                };
                let state = Arc::new(Mutex::new(MetadataState::Pending));
                let task_state = Arc::clone(&state);
                let task = rt.spawn(async move {
                    let outcome = match AssertUnwindSafe(future).catch_unwind().await {
                        Ok(Ok(stream)) => MetadataState::Succeeded(Some(stream)),
                        Ok(Err(error)) => MetadataState::Failed(error),
                        Err(panic) => MetadataState::Failed(Error::internal().message(format!(
                            "Metadata operation panicked: {}",
                            super::panic_message(&panic)
                        ))),
                    };
                    let mut state = task_state.lock().expect("metadata state lock poisoned");
                    if matches!(*state, MetadataState::Pending) {
                        *state = outcome;
                    }
                });
                ptr::write(
                    out,
                    Box::into_raw(Box::new(MetadataOperation { state, task })).cast(),
                );
            }
        }
        KernelStatusCode::Success
    })
}

fn metadata_cancelled_error() -> Error {
    Error::cancelled()
        .message("Metadata operation canceled")
        .with_sql_state("HY008")
}

/// Poll a metadata request without waiting for it to finish. Failures are
/// copied to this thread's last-error data on every poll.
///
/// # Safety
/// `op` must be a live metadata operation; `out` must be writable.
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
        let state = op.state.lock().expect("metadata state lock poisoned");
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
            MetadataState::Cancelled => (
                KernelStatementStatusKind::Cancelled,
                store_and_code(metadata_cancelled_error()),
            ),
        };
        ptr::write(out, kind);
        code
    })
}

/// Take the owned result stream once after status reports Succeeded. The stream
/// remains usable after closing the operation. Failed and cancelled operations
/// return their terminal error.
///
/// # Safety
/// `op` must be a live metadata operation; `out` must be writable.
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
            let mut state = op.state.lock().expect("metadata state lock poisoned");
            match &mut *state {
                MetadataState::Pending => {
                    return store_invalid_arg(
                        "metadata operation is pending; poll kernel_metadata_operation_status",
                    )
                }
                MetadataState::Succeeded(stream) => {
                    let Some(stream) = stream.take() else {
                        return store_invalid_arg("metadata result stream was already taken");
                    };
                    stream
                }
                MetadataState::Failed(error) => return store_and_code(error.clone()),
                MetadataState::Cancelled => return store_and_code(metadata_cancelled_error()),
            }
        };
        ptr::write(out, into_raw_result_stream(stream.schema(), stream));
        KernelStatusCode::Success
    })
}

/// Cancel a pending operation. Safe to call concurrently with status polls.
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
        let mut state = op.state.lock().expect("metadata state lock poisoned");
        if matches!(*state, MetadataState::Pending) {
            *state = MetadataState::Cancelled;
            op.task.abort();
        }
        KernelStatusCode::Success
    })
}

/// Close and consume the operation, requesting abort of any pending task.
///
/// Does not wait for the task to stop or for background statement cleanup.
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
    ($(#[$attr:meta])* $blocking:ident, $submit:ident, ($($arg:ident),*), |$metadata:ident| $query:block) => {
        metadata_entry_points!(@entry $(#[$attr])* $blocking, Stream, kernel_result_stream_t, ($($arg),*), |$metadata| $query);
        metadata_entry_points!(@entry
            #[doc = concat!("Submit the asynchronous equivalent of [`", stringify!($blocking), "`].")]
            ///
            /// # Safety
            /// The session must be live, non-null string inputs must be NUL-terminated, and
            /// the output pointer must be writable.
            #[allow(clippy::too_many_arguments)]
            $submit, Operation, kernel_metadata_operation_t, ($($arg),*), |$metadata| $query);
    };
    (@entry $(#[$attr:meta])* $name:ident, $output:ident, $out_ty:ty, ($($arg:ident),*), |$metadata:ident| $query:block) => {
        $(#[$attr])*
        #[no_mangle]
        pub unsafe extern "C" fn $name(
            session: *mut kernel_session_t,
            $($arg: *const c_char,)*
            out: *mut *mut $out_ty,
        ) -> KernelStatusCode {
            run_metadata(session, MetadataOutput::$output(out), |$metadata| {
                $(let $arg = copy_arg($arg);)*
                async move $query
            })
        }
    };
}

/// Submit a lookup of the session's current catalog. Success contains one
/// in-memory TABLE_CAT row after the lookup and statement close attempt finish.
///
/// # Safety
/// `session` must be live during submit and `out` must be writable.
#[no_mangle]
pub unsafe extern "C" fn kernel_metadata_submit_current_catalog(
    session: *mut kernel_session_t,
    out: *mut *mut kernel_metadata_operation_t,
) -> KernelStatusCode {
    run_metadata(
        session,
        MetadataOutput::Operation(out),
        |metadata| async move { metadata.current_catalog_stream().await },
    )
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
    |metadata| { metadata.list_catalogs().await }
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
    |metadata| {
        metadata
            .list_schemas(
                opt_ident(catalog.as_deref(), "catalog")?,
                opt_pattern(schema_pattern.as_deref(), "schema_pattern")?,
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
    /// identifier semantics) still works — it takes the fast exact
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
    (catalog, schema_pattern, table_pattern, table_types),
    |metadata| {
        let catalog = opt_pattern(catalog.as_deref(), "catalog")?;
        let schema = opt_pattern(schema_pattern.as_deref(), "schema_pattern")?;
        let table = opt_pattern(table_pattern.as_deref(), "table_pattern")?;
        let types = parse_table_types_filter(opt_str(table_types.as_deref(), "table_types")?);
        metadata
            .list_tables(catalog, schema, table, types.as_deref())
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
    |metadata| {
        metadata
            .list_columns(
                opt_ident(catalog.as_deref(), "catalog")?,
                opt_pattern(schema_pattern.as_deref(), "schema_pattern")?,
                opt_pattern(table_pattern.as_deref(), "table_pattern")?,
                opt_pattern(column_pattern.as_deref(), "column_pattern")?,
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
    |metadata| {
        metadata
            .primary_keys(
                opt_ident(catalog.as_deref(), "catalog")?,
                opt_ident(schema.as_deref(), "schema")?,
                Identifier::new(req_str(table.as_deref(), "table")?)?,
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
    |metadata| {
        metadata
            .foreign_keys(
                opt_ident(parent_catalog.as_deref(), "parent_catalog")?,
                opt_ident(parent_schema.as_deref(), "parent_schema")?,
                opt_ident(parent_table.as_deref(), "parent_table")?,
                opt_ident(foreign_catalog.as_deref(), "foreign_catalog")?,
                opt_ident(foreign_schema.as_deref(), "foreign_schema")?,
                opt_ident(foreign_table.as_deref(), "foreign_table")?,
            )
            .await
    }
);

/// List the table types the workspace supports (`TABLE`, `VIEW`,
/// `SYSTEM TABLE`, …). No filters and no wire call — the set is derived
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
        |metadata| async move { metadata.table_types().await },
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
    |metadata| {
        metadata
            .procedures(
                opt_ident(catalog.as_deref(), "catalog")?,
                opt_pattern(schema_pattern.as_deref(), "schema_pattern")?,
                opt_pattern(procedure_pattern.as_deref(), "procedure_pattern")?,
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
    run_metadata(session, MetadataOutput::Stream(out), |metadata| {
        let catalog = copy_arg(catalog);
        let schema_pattern = copy_arg(schema_pattern);
        let function_pattern = copy_arg(function_pattern);
        async move {
            metadata
                .functions(
                    opt_ident(catalog.as_deref(), "catalog")?,
                    opt_pattern(schema_pattern.as_deref(), "schema_pattern")?,
                    opt_pattern(function_pattern.as_deref(), "function_pattern")?,
                )
                .await
        }
    })
}

metadata_entry_points!(
    /// List procedure parameter / return columns filtered by catalog
    /// (exact) and schema / procedure / column name patterns. Mirrors JDBC
    /// `getProcedureColumns` / ODBC `SQLProcedureColumns` (procedures only —
    /// function arguments are excluded). Result columns are the
    /// JDBC-canonical `getProcedureColumns` set.
    ///
    /// # Safety
    /// `session` must be a live session handle; the string args, if
    /// non-null, must be NUL-terminated C strings; `out` must be writable.
    kernel_metadata_procedure_columns,
    kernel_metadata_submit_procedure_columns,
    (catalog, schema_pattern, procedure_pattern, column_pattern),
    |metadata| {
        metadata
            .procedure_columns(
                opt_ident(catalog.as_deref(), "catalog")?,
                opt_pattern(schema_pattern.as_deref(), "schema_pattern")?,
                opt_pattern(procedure_pattern.as_deref(), "procedure_pattern")?,
                opt_pattern(column_pattern.as_deref(), "column_pattern")?,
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
        {
            assert_eq!(opt_filter_str(None, "catalog").unwrap(), None);

            let empty = CString::new("").unwrap();
            assert_eq!(opt_filter_str(Some(&empty), "catalog").unwrap(), None);

            let blank = CString::new("   ").unwrap();
            assert_eq!(opt_filter_str(Some(&blank), "catalog").unwrap(), None);

            let real = CString::new("main").unwrap();
            assert_eq!(
                opt_filter_str(Some(&real), "catalog").unwrap(),
                Some("main")
            );
        }
    }

    /// `opt_ident` inherits the same normalisation: null / empty / blank →
    /// `None` (no `InvalidArgument`), a real value → `Some(ident)`.
    #[test]
    fn opt_ident_maps_empty_to_none_not_error() {
        {
            assert!(opt_ident(None, "catalog").unwrap().is_none());

            let empty = CString::new("").unwrap();
            assert!(
                opt_ident(Some(&empty), "catalog").unwrap().is_none(),
                "empty identifier must be treated as unfiltered, not rejected"
            );

            let real = CString::new("main").unwrap();
            assert!(opt_ident(Some(&real), "catalog").unwrap().is_some());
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
