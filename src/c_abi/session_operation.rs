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

//! Owned, pollable session lifecycle and fixed session controls.

use super::error::{store_and_code, store_invalid_arg};
use super::session::{kernel_session_t, session_builder, KernelSessionConfig};
use super::{catch_ffi, runtime, KernelStatusCode};
use crate::kernel_error::{Error, ErrorCode, Result};
use crate::session::Session;
use futures::FutureExt;
use std::ffi::{c_char, CStr};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::sync::{Arc, Mutex};

/// Opaque owned operation. Closing it detaches running work without aborting it.
#[repr(C)]
#[allow(non_camel_case_types)]
pub struct kernel_session_operation_t {
    _private: [u8; 0],
}

/// Optional post-open configuration; strings are copied by open_submit.
#[repr(C)]
pub struct KernelSessionOpenSetup {
    pub catalog: *const c_char,
    pub schema: *const c_char,
    pub apply_autocommit: bool,
    pub autocommit: bool,
}

/// Fixed controls accepted by control_submit, which validates the raw integer.
#[repr(u32)]
pub enum KernelSessionControlAction {
    Commit = 0,
    Rollback = 1,
    AutocommitOn = 2,
    AutocommitOff = 3,
    UseCatalog = 4,
}

struct OpenSetup {
    catalog: Option<String>,
    schema: Option<String>,
    autocommit: Option<bool>,
}

enum State {
    Pending,
    Succeeded(Option<Session>),
    Failed(Box<Error>),
}

struct Operation(Arc<Mutex<State>>);

unsafe fn copy_string(value: *const c_char) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }
    CStr::from_ptr(value)
        .to_str()
        .map(|s| Some(s.to_owned()))
        .map_err(|_| Error::invalid_argument().message("session operation input is not UTF-8"))
}

unsafe fn submit(
    out: *mut *mut kernel_session_operation_t,
    future: impl Future<Output = Result<Option<Session>>> + Send + 'static,
) -> KernelStatusCode {
    if out.is_null() {
        return store_invalid_arg("session operation: out must not be null");
    }
    ptr::write(out, ptr::null_mut());
    let rt = match runtime() {
        Ok(rt) => rt,
        Err(error) => return store_and_code(error),
    };
    let state = Arc::new(Mutex::new(State::Pending));
    let task_state = Arc::clone(&state);
    rt.spawn(async move {
        let outcome = match AssertUnwindSafe(future).catch_unwind().await {
            Ok(Ok(session)) => State::Succeeded(session),
            Ok(Err(error)) => State::Failed(Box::new(error)),
            Err(panic) => State::Failed(Box::new(Error::internal().message(format!(
                "Session operation panicked: {}",
                super::panic_message(&panic)
            )))),
        };
        *task_state.lock().expect("session operation lock poisoned") = outcome;
    });
    ptr::write(out, Box::into_raw(Box::new(Operation(state))).cast());
    KernelStatusCode::Success
}

async fn run_use(session: &Session, keyword: &str, value: &str) -> Result<()> {
    let mut statement = session.statement();
    statement
        .spec()
        .sql(format!("USE {keyword} `{}`", value.replace('`', "``")));
    statement.execute().await.map(|_| ())
}

async fn open(config: KernelSessionConfig, setup: OpenSetup) -> Result<Option<Session>> {
    let session = session_builder(config)?.open().await?;
    let result = async {
        for (keyword, value) in [("CATALOG", setup.catalog), ("SCHEMA", setup.schema)] {
            if let Some(value) = value.filter(|v| !v.is_empty()) {
                if let Err(error) = run_use(&session, keyword, &value).await {
                    let not_found = match error.sql_state.as_deref() {
                        Some(state) => matches!(state, "42704" | "42P01" | "42S02"),
                        None => error.code == ErrorCode::NotFound,
                    };
                    if !not_found {
                        return Err(error);
                    }
                    tracing::warn!("Requested {keyword} was not found; continuing with the session default: {error}");
                }
            }
        }
        if let Some(enabled) = setup.autocommit {
            session.set_autocommit(enabled).await?;
        }
        Ok(())
    }.await;
    if let Err(error) = result {
        let _ = session.close().await;
        return Err(error);
    }
    Ok(Some(session))
}

/// Submit a full open and optional setup. Consumes config on every path.
///
/// # Safety
/// Config must be live; setup and its nullable UTF-8 strings must be valid for
/// this call. Out must be writable. No input pointer is retained.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_open_submit(
    config: *mut KernelSessionConfig,
    setup: *const KernelSessionOpenSetup,
    out: *mut *mut kernel_session_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        let config = (!config.is_null()).then(|| Box::from_raw(config));
        if !out.is_null() {
            ptr::write(out, ptr::null_mut());
        }
        let Some(config) = config else {
            return store_invalid_arg("open submit: config must not be null");
        };
        let setup = match (|| -> Result<OpenSetup> {
            match setup.as_ref() {
                Some(s) => Ok(OpenSetup {
                    catalog: copy_string(s.catalog)?,
                    schema: copy_string(s.schema)?,
                    autocommit: s.apply_autocommit.then_some(s.autocommit),
                }),
                None => Ok(OpenSetup {
                    catalog: None,
                    schema: None,
                    autocommit: None,
                }),
            }
        })() {
            Ok(setup) => setup,
            Err(error) => return store_and_code(error),
        };
        submit(out, open(*config, setup))
    })
}

/// Consume a session and await its full close on the runtime.
///
/// # Safety
/// Session must be live and exclusively owned; it is consumed even on error.
/// All child handles must already be closed. Out must be writable.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_close_submit(
    session: *mut kernel_session_t,
    out: *mut *mut kernel_session_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if !out.is_null() {
            ptr::write(out, ptr::null_mut());
        }
        if session.is_null() {
            return store_invalid_arg("close submit: session must not be null");
        }
        let session = *Box::from_raw(session.cast::<Session>());
        submit(out, async move { session.close().await.map(|()| None) })
    })
}

/// Submit a fixed control using an owned session reference. Does not consume
/// the original session. Only UseCatalog accepts a non-null catalog_value.
///
/// # Safety
/// Session must be live during this call; catalog_value must be nullable UTF-8.
/// Out must be writable. Concurrent session close is not allowed.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_control_submit(
    session: *mut kernel_session_t,
    action: u32,
    catalog_value: *const c_char,
    out: *mut *mut kernel_session_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if !out.is_null() {
            ptr::write(out, ptr::null_mut());
        }
        let Some(session) = session.cast::<Session>().as_ref() else {
            return store_invalid_arg("control submit: session must not be null");
        };
        let action = match action {
            0 => KernelSessionControlAction::Commit,
            1 => KernelSessionControlAction::Rollback,
            2 => KernelSessionControlAction::AutocommitOn,
            3 => KernelSessionControlAction::AutocommitOff,
            4 => KernelSessionControlAction::UseCatalog,
            _ => return store_invalid_arg("unknown session control action"),
        };
        if matches!(action, KernelSessionControlAction::UseCatalog) == catalog_value.is_null() {
            return store_invalid_arg("catalog_value is required only for UseCatalog");
        }
        let catalog = match copy_string(catalog_value) {
            Ok(value) => value,
            Err(error) => return store_and_code(error),
        };
        let session = session.clone_for_operation();
        submit(out, async move {
            match action {
                KernelSessionControlAction::Commit => session.commit().await?,
                KernelSessionControlAction::Rollback => session.rollback().await?,
                KernelSessionControlAction::AutocommitOn => session.set_autocommit(true).await?,
                KernelSessionControlAction::AutocommitOff => session.set_autocommit(false).await?,
                KernelSessionControlAction::UseCatalog => {
                    run_use(&session, "CATALOG", &catalog.unwrap()).await?
                }
            }
            Ok(None)
        })
    })
}

/// Poll local state. Terminal status repeats; errors are copied to caller TLS.
///
/// # Safety
/// Op must be live; done must be writable. Close must be exclusive.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_operation_poll(
    op: *mut kernel_session_operation_t,
    done: *mut bool,
) -> KernelStatusCode {
    catch_ffi(|| {
        if done.is_null() {
            return store_invalid_arg("session poll: done must not be null");
        }
        ptr::write(done, false);
        let Some(op) = op.cast::<Operation>().as_ref() else {
            return store_invalid_arg("session operation must not be null");
        };
        let state = op.0.lock().expect("session operation lock poisoned");
        ptr::write(done, !matches!(*state, State::Pending));
        match &*state {
            State::Failed(error) => store_and_code((**error).clone()),
            _ => KernelStatusCode::Success,
        }
    })
}

/// Take the session once from a successful open. It outlives this operation.
///
/// # Safety
/// Op must be live; out must be writable. Taking and closing must be exclusive.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_operation_take_session(
    op: *mut kernel_session_operation_t,
    out: *mut *mut kernel_session_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if out.is_null() {
            return store_invalid_arg("session take: out must not be null");
        }
        ptr::write(out, ptr::null_mut());
        let Some(op) = op.cast::<Operation>().as_ref() else {
            return store_invalid_arg("session operation must not be null");
        };
        let mut state = op.0.lock().expect("session operation lock poisoned");
        match &mut *state {
            State::Succeeded(session) => match session.take() {
                Some(session) => {
                    ptr::write(out, Box::into_raw(Box::new(session)).cast());
                    KernelStatusCode::Success
                }
                None => store_invalid_arg("operation has no untaken session"),
            },
            State::Pending => store_invalid_arg("session operation is pending"),
            State::Failed(error) => store_and_code((**error).clone()),
        }
    })
}

/// Consume the operation locally. Running work continues; an untaken session
/// uses the existing best-effort cleanup when the work and handle are dropped.
///
/// # Safety
/// Op must be live and must not be in use by another call.
#[no_mangle]
pub unsafe extern "C" fn kernel_session_operation_close(
    op: *mut kernel_session_operation_t,
) -> KernelStatusCode {
    catch_ffi(|| {
        if op.is_null() {
            return store_invalid_arg("session operation must not be null");
        }
        drop(Box::from_raw(op.cast::<Operation>()));
        KernelStatusCode::Success
    })
}
