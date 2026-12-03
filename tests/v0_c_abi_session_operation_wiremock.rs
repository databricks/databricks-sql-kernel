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

use databricks_sql_kernel::c_abi::error::kernel_get_last_error;
use databricks_sql_kernel::c_abi::session::*;
use databricks_sql_kernel::c_abi::session_operation::*;
use databricks_sql_kernel::c_abi::KernelStatusCode as Code;
use serde_json::json;
use std::ffi::{CStr, CString};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const CREATE: &str = "/api/2.0/sql/warehouses/test_wh/sessions";
const DELETE: &str = "/api/2.0/sql/sessions/sess-test";
const STATEMENTS: &str = "/api/2.0/sql/statements";

fn server() -> (tokio::runtime::Runtime, MockServer) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREATE))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"session_id":"sess-test", "warehouse_id":"test_wh"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(DELETE))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&server)
            .await;
        server
    });
    (rt, server)
}

unsafe fn config(server: &MockServer, ignore: bool) -> *mut KernelSessionConfig {
    let mut config = ptr::null_mut();
    assert_eq!(kernel_session_config_new(&mut config), Code::Success);
    let host = CString::new(server.uri()).unwrap();
    assert_eq!(
        kernel_session_config_set_http_path(
            config,
            host.as_ptr(),
            c"/sql/1.0/warehouses/test_wh".as_ptr()
        ),
        Code::Success
    );
    assert_eq!(
        kernel_session_config_set_auth_pat(config, c"test-token".as_ptr()),
        Code::Success
    );
    assert_eq!(
        kernel_session_config_set_ignore_transactions(config, ignore),
        Code::Success
    );
    config
}

fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "operation did not progress");
        std::thread::sleep(Duration::from_millis(2));
    }
}

unsafe fn terminal(op: *mut kernel_session_operation_t) -> Code {
    let mut code = Code::Success;
    wait(|| {
        let mut done = false;
        code = kernel_session_operation_poll(op, &mut done);
        done
    });
    code
}

fn requests(
    rt: &tokio::runtime::Runtime,
    server: &MockServer,
    verb: &str,
    route: &str,
) -> Vec<Request> {
    rt.block_on(server.received_requests())
        .unwrap()
        .into_iter()
        .filter(|r| r.method == verb && r.url.path() == route)
        .collect()
}

fn success() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"statement_id":"stmt-test", "status":{"state":"CLOSED"}}))
}

async fn mount_held_get(server: &MockServer, released: &Arc<AtomicBool>) {
    let gate = Arc::clone(released);
    Mock::given(method("GET")).and(path("/api/2.0/sql/statements/held"))
        .respond_with(move |_: &Request| ResponseTemplate::new(200).set_body_json(json!({"statement_id":"held", "status":{"state":if gate.load(Ordering::Acquire) {"CLOSED"} else {"RUNNING"}}})))
        .mount(server).await;
}

fn submitted_sql(rt: &tokio::runtime::Runtime, server: &MockServer) -> Vec<String> {
    requests(rt, server, "POST", STATEMENTS)
        .iter()
        .map(|r| {
            r.body_json::<serde_json::Value>().unwrap()["statement"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

unsafe fn open(server: &MockServer, ignore: bool) -> *mut kernel_session_t {
    let mut op = ptr::null_mut();
    assert_eq!(
        kernel_session_open_submit(config(server, ignore), ptr::null(), &mut op),
        Code::Success
    );
    assert_eq!(terminal(op), Code::Success);
    let mut session = ptr::null_mut();
    assert_eq!(
        kernel_session_operation_take_session(op, &mut session),
        Code::Success
    );
    assert_eq!(kernel_session_operation_close(op), Code::Success);
    session
}

#[test]
fn open_owns_setup_runs_in_order_and_takes_session_once() {
    let (rt, server) = server();
    let released = Arc::new(AtomicBool::new(false));
    rt.block_on(async {
        Mock::given(method("POST"))
            .and(path(STATEMENTS))
            .respond_with(|r: &Request| {
                if r.body_json::<serde_json::Value>().unwrap()["statement"] == "USE CATALOG `ca``t`"
                {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"statement_id":"held", "status":{"state":"RUNNING"}}))
                } else {
                    success()
                }
            })
            .mount(&server)
            .await;
        mount_held_get(&server, &released).await;
    });
    unsafe {
        let catalog = CString::new("ca`t").unwrap();
        let schema = CString::new("sc`h").unwrap();
        let setup = KernelSessionOpenSetup {
            catalog: catalog.as_ptr(),
            schema: schema.as_ptr(),
            apply_autocommit: true,
            autocommit: false,
        };
        let mut op = ptr::null_mut();
        assert_eq!(
            kernel_session_open_submit(config(&server, false), &setup, &mut op),
            Code::Success
        );
        drop(catalog);
        drop(schema);
        wait(|| !requests(&rt, &server, "POST", STATEMENTS).is_empty());
        let mut done = true;
        for _ in 0..10 {
            assert_eq!(kernel_session_operation_poll(op, &mut done), Code::Success);
            assert!(!done);
        }
        let mut session = ptr::null_mut();
        assert_eq!(
            kernel_session_operation_take_session(op, &mut session),
            Code::InvalidArgument
        );
        assert!(session.is_null());
        released.store(true, Ordering::Release);
        assert_eq!(terminal(op), Code::Success);
        assert_eq!(terminal(op), Code::Success);
        assert_eq!(
            kernel_session_operation_take_session(op, &mut session),
            Code::Success
        );
        let mut second = ptr::null_mut();
        assert_eq!(
            kernel_session_operation_take_session(op, &mut second),
            Code::InvalidArgument
        );
        assert!(second.is_null());
        assert_eq!(kernel_session_operation_close(op), Code::Success);
        let mut autocommit = true;
        assert_eq!(
            kernel_session_get_autocommit(session, &mut autocommit),
            Code::Success
        );
        assert!(!autocommit);
        let sql = submitted_sql(&rt, &server);
        assert_eq!(
            sql,
            [
                "USE CATALOG `ca``t`",
                "USE SCHEMA `sc``h`",
                "SET AUTOCOMMIT = FALSE"
            ]
        );
        let mut close = ptr::null_mut();
        assert_eq!(
            kernel_session_close_submit(session, &mut close),
            Code::Success
        );
        assert_eq!(terminal(close), Code::Success);
        assert_eq!(
            kernel_session_operation_take_session(close, &mut second),
            Code::InvalidArgument
        );
        assert_eq!(kernel_session_operation_close(close), Code::Success);
    }
    assert_eq!(requests(&rt, &server, "POST", CREATE).len(), 1);
    assert_eq!(requests(&rt, &server, "DELETE", DELETE).len(), 1);
}

#[test]
fn setup_not_found_is_best_effort_but_other_errors_close_and_repeat_on_caller_thread() {
    let failed = |state| {
        ResponseTemplate::new(200).set_body_json(json!({"statement_id":"failed", "status":{"state":"FAILED", "sql_state":state, "error":{"error_code":"TEST_ERROR", "message":"setup failed"}}}))
    };
    for (response, expected) in [
        (failed("42P01"), Code::Success),
        (failed("42704"), Code::Success),
        (failed("42S02"), Code::Success),
        (failed("42501"), Code::SqlError),
        (
            ResponseTemplate::new(404).set_body_json(
                json!({"error_code":"TEST_ERROR", "message":"setup failed", "sql_state":"42501"}),
            ),
            Code::NotFound,
        ),
    ] {
        let (rt, server) = server();
        rt.block_on(async {
            Mock::given(method("POST"))
                .and(path(STATEMENTS))
                .respond_with(response)
                .mount(&server)
                .await;
        });
        unsafe {
            let setup = KernelSessionOpenSetup {
                catalog: c"catalog".as_ptr(),
                schema: ptr::null(),
                apply_autocommit: false,
                autocommit: true,
            };
            let mut op = ptr::null_mut();
            assert_eq!(
                kernel_session_open_submit(config(&server, true), &setup, &mut op),
                Code::Success
            );
            assert_eq!(terminal(op), expected);
            if expected == Code::Success {
                let mut session = ptr::null_mut();
                assert_eq!(
                    kernel_session_operation_take_session(op, &mut session),
                    Code::Success
                );
                assert_eq!(kernel_session_close(session), Code::Success);
            } else {
                let address = op as usize;
                let detail = std::thread::spawn(move || {
                    let mut done = false;
                    assert_eq!(
                        kernel_session_operation_poll(address as *mut _, &mut done),
                        expected
                    );
                    assert!(done);
                    let mut error = std::mem::MaybeUninit::uninit();
                    assert!(kernel_get_last_error(error.as_mut_ptr()));
                    CStr::from_ptr(error.assume_init().message)
                        .to_string_lossy()
                        .into_owned()
                })
                .join()
                .unwrap();
                assert!(detail.contains("setup failed"));
                assert_eq!(requests(&rt, &server, "DELETE", DELETE).len(), 1);
            }
            assert_eq!(kernel_session_operation_close(op), Code::Success);
        }
    }
}

#[test]
fn fixed_controls_own_catalog_and_preserve_transaction_noops() {
    for ignore in [false, true] {
        let (rt, server) = server();
        rt.block_on(async {
            Mock::given(method("POST"))
                .and(path(STATEMENTS))
                .respond_with(success())
                .mount(&server)
                .await;
        });
        unsafe {
            let session = open(&server, ignore);
            for action in 0..=4 {
                let catalog = CString::new("ne`w").unwrap();
                let mut op = ptr::null_mut();
                assert_eq!(
                    kernel_session_control_submit(
                        session,
                        action,
                        if action == 4 {
                            catalog.as_ptr()
                        } else {
                            ptr::null()
                        },
                        &mut op
                    ),
                    Code::Success
                );
                drop(catalog);
                assert_eq!(terminal(op), Code::Success);
                assert_eq!(kernel_session_operation_close(op), Code::Success);
            }
            let mut op = ptr::dangling_mut();
            assert_eq!(
                kernel_session_control_submit(session, u32::MAX, ptr::null(), &mut op),
                Code::InvalidArgument
            );
            assert!(op.is_null());
            op = ptr::dangling_mut();
            assert_eq!(
                kernel_session_control_submit(session, 4, ptr::null(), &mut op),
                Code::InvalidArgument
            );
            assert!(op.is_null());
            op = ptr::dangling_mut();
            assert_eq!(
                kernel_session_control_submit(session, 0, c"unexpected".as_ptr(), &mut op),
                Code::InvalidArgument
            );
            assert!(op.is_null());
            assert_eq!(kernel_session_close(session), Code::Success);
        }
        let sql = submitted_sql(&rt, &server);
        if ignore {
            assert_eq!(sql, ["USE CATALOG `ne``w`"]);
        } else {
            assert_eq!(
                sql,
                [
                    "COMMIT",
                    "ROLLBACK",
                    "SET AUTOCOMMIT = TRUE",
                    "SET AUTOCOMMIT = FALSE",
                    "USE CATALOG `ne``w`"
                ]
            );
        }
    }
}

#[test]
fn closing_running_open_detaches_without_aborting_and_cleans_untaken_session() {
    let (rt, server) = server();
    let released = Arc::new(AtomicBool::new(false));
    rt.block_on(async {
        Mock::given(method("POST"))
            .and(path(STATEMENTS))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"statement_id":"held", "status":{"state":"RUNNING"}})),
            )
            .mount(&server)
            .await;
        mount_held_get(&server, &released).await;
    });
    unsafe {
        let setup = KernelSessionOpenSetup {
            catalog: c"held".as_ptr(),
            schema: ptr::null(),
            apply_autocommit: false,
            autocommit: true,
        };
        let mut op = ptr::null_mut();
        assert_eq!(
            kernel_session_open_submit(config(&server, true), &setup, &mut op),
            Code::Success
        );
        wait(|| !requests(&rt, &server, "GET", "/api/2.0/sql/statements/held").is_empty());
        assert_eq!(kernel_session_operation_close(op), Code::Success);
        assert!(requests(&rt, &server, "DELETE", DELETE).is_empty());
        released.store(true, Ordering::Release);
        wait(|| !requests(&rt, &server, "DELETE", DELETE).is_empty());
    }
    assert!(requests(&rt, &server, "POST", "/api/2.0/sql/statements/held/cancel").is_empty());
}

#[test]
fn invalid_arguments_are_rejected_and_writable_operation_outputs_are_cleared() {
    unsafe {
        let mut op = ptr::dangling_mut();
        assert_eq!(
            kernel_session_open_submit(ptr::null_mut(), ptr::null(), &mut op),
            Code::InvalidArgument
        );
        assert!(op.is_null());
        let mut config = ptr::null_mut();
        assert_eq!(kernel_session_config_new(&mut config), Code::Success);
        assert_eq!(
            kernel_session_open_submit(config, ptr::null(), ptr::null_mut()),
            Code::InvalidArgument
        );
        op = ptr::dangling_mut();
        assert_eq!(
            kernel_session_close_submit(ptr::null_mut(), &mut op),
            Code::InvalidArgument
        );
        assert!(op.is_null());
        assert_eq!(
            kernel_session_operation_close(ptr::null_mut()),
            Code::InvalidArgument
        );
        assert_eq!(
            kernel_session_operation_poll(ptr::null_mut(), ptr::null_mut()),
            Code::InvalidArgument
        );
        let mut done = true;
        assert_eq!(
            kernel_session_operation_poll(ptr::null_mut(), &mut done),
            Code::InvalidArgument
        );
    }
}
