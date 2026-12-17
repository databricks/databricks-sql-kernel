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

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use adbc_core::error::{Result, Status};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionValue};
use arrow_array::cast::AsArray as _;
use arrow_array::{Array as _, RecordBatch, RecordBatchReader};
use arrow_schema::{DataType, Schema};
use databricks_sql_kernel as kernel;

use crate::cancellation::CancellationRegistry;
use crate::error::{adbc_error, map_kernel_error, option_not_found, unsupported};
use crate::runtime::{RuntimeExt as _, RuntimeHandle};
use crate::Statement;

#[path = "metadata.rs"]
pub(crate) mod metadata;

pub struct Connection {
    session: Option<kernel::Session>,
    runtime: Arc<RuntimeHandle>,
    vendor_version: Mutex<Option<String>>,
    escape_catalog_name: bool,
    cancellation: Arc<CancellationRegistry>,
}

impl Connection {
    pub(crate) fn new(
        session: kernel::Session,
        runtime: Arc<RuntimeHandle>,
        escape_catalog_name: bool,
    ) -> Self {
        Self {
            session: Some(session),
            runtime,
            vendor_version: Mutex::new(None),
            escape_catalog_name,
            cancellation: Arc::new(CancellationRegistry::default()),
        }
    }

    fn session(&self) -> Result<&kernel::Session> {
        self.session
            .as_ref()
            .ok_or_else(|| adbc_error("connection is closed", Status::InvalidState))
    }

    fn execute_session_command(&self, sql: String) -> Result<()> {
        let mut statement = self.session()?.statement();
        let canceller = statement.canceller();
        let runtime = Arc::clone(&self.runtime);
        let _operation = self.cancellation.register(Arc::new(move || {
            let dispatched = runtime
                .block_on_safe(canceller.cancel())
                .map_err(map_kernel_error)?;
            if dispatched {
                Ok(())
            } else {
                Err(adbc_error(
                    "connection cancellation raced before the server statement identifier was available",
                    Status::Unknown,
                ))
            }
        }))?;
        statement.spec().sql(sql);
        let mut executed = self
            .runtime
            .block_on_safe(statement.execute())
            .map_err(map_kernel_error)?;
        while self
            .runtime
            .block_on_safe(executed.next_batch())
            .map_err(map_kernel_error)?
            .is_some()
        {}
        Ok(())
    }

    fn set_current_catalog(&mut self, value: String) -> Result<()> {
        let quoted = quote_session_identifier(&value)?;
        self.execute_session_command(format!("USE CATALOG {quoted}"))
    }

    fn set_current_schema(&mut self, value: String) -> Result<()> {
        let quoted = quote_session_identifier(&value)?;
        self.execute_session_command(format!("USE SCHEMA {quoted}"))
    }

    fn current_namespace(&self) -> Result<(String, String)> {
        let mut statement = self.session()?.statement();
        let canceller = statement.canceller();
        let runtime = Arc::clone(&self.runtime);
        let _operation = self.cancellation.register(Arc::new(move || {
            let dispatched = runtime
                .block_on_safe(canceller.cancel())
                .map_err(map_kernel_error)?;
            if dispatched {
                Ok(())
            } else {
                Err(adbc_error(
                    "connection cancellation raced before the server statement identifier was available",
                    Status::Unknown,
                ))
            }
        }))?;
        statement
            .spec()
            .sql("SELECT current_catalog(), current_schema()");
        let mut executed = self
            .runtime
            .block_on_safe(statement.execute())
            .map_err(map_kernel_error)?;
        let namespace = match self
            .runtime
            .block_on_safe(executed.next_batch())
            .map_err(map_kernel_error)?
        {
            Some(kernel::ResultBatch::Arrow(batch))
                if batch.num_rows() > 0 && batch.num_columns() >= 2 =>
            {
                (
                    required_namespace_value(batch, 0, "current catalog")?,
                    required_namespace_value(batch, 1, "current schema")?,
                )
            }
            Some(_) => {
                return Err(adbc_error(
                    "current namespace query returned an invalid result",
                    Status::InvalidData,
                ));
            }
            None => {
                return Err(adbc_error(
                    "current namespace query returned no result",
                    Status::InvalidData,
                ));
            }
        };
        while self
            .runtime
            .block_on_safe(executed.next_batch())
            .map_err(map_kernel_error)?
            .is_some()
        {}
        Ok(namespace)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            // Await DeleteSession before the connection-owned runtime is dropped.
            // Kernel Session::Drop is intentionally fire-and-forget, which is not
            // sufficient here because this runtime is the task executor.
            let _ = self.runtime.block_on_safe(session.close());
        }
    }
}

fn quote_session_identifier(value: &str) -> Result<String> {
    if value.is_empty() || value.trim().is_empty() {
        return Err(adbc_error(
            "identifier must not be empty or whitespace",
            Status::InvalidArguments,
        ));
    }
    if value.contains('\0') {
        return Err(adbc_error(
            "identifier must not contain a NUL byte",
            Status::InvalidArguments,
        ));
    }
    if value.len() > 255 {
        return Err(adbc_error(
            "identifier exceeds the 255-byte limit",
            Status::InvalidArguments,
        ));
    }
    Ok(format!("`{}`", value.replace('`', "``")))
}

fn required_namespace_value(batch: &RecordBatch, column: usize, label: &str) -> Result<String> {
    let value = batch.column(column);
    if value.is_null(0) {
        return Err(adbc_error(
            format!("current namespace query returned null {label}"),
            Status::InvalidData,
        ));
    }
    match value.data_type() {
        DataType::Utf8 => Ok(value.as_string::<i32>().value(0).to_owned()),
        DataType::LargeUtf8 => Ok(value.as_string::<i64>().value(0).to_owned()),
        other => Err(adbc_error(
            format!("current namespace query returned {other} for {label}, expected UTF-8"),
            Status::InvalidData,
        )),
    }
}

fn string_option(value: OptionValue, key: &str) -> Result<String> {
    match value {
        OptionValue::String(value) => Ok(value),
        _ => Err(adbc_error(
            format!("connection option {key} requires a string"),
            Status::InvalidArguments,
        )),
    }
}

impl adbc_core::Optionable for Connection {
    type Option = OptionConnection;

    fn set_option(&mut self, key: OptionConnection, value: OptionValue) -> Result<()> {
        match key {
            OptionConnection::AutoCommit => {
                let requested = bool::try_from(value)?;
                self.runtime
                    .block_on_safe(self.session()?.set_autocommit(requested))
                    .map_err(map_kernel_error)?;
                if self.session()?.autocommit() != requested {
                    return Err(unsupported(
                        "disabling autocommit while transactions are ignored",
                    ));
                }
                Ok(())
            }
            OptionConnection::CurrentCatalog => {
                let catalog = string_option(value, "CurrentCatalog")?;
                self.set_current_catalog(catalog)
            }
            OptionConnection::CurrentSchema => {
                let schema = string_option(value, "CurrentSchema")?;
                self.set_current_schema(schema)
            }
            _ => Err(unsupported(&format!("connection option {key:?}"))),
        }
    }

    fn get_option_string(&self, key: OptionConnection) -> Result<String> {
        match key {
            OptionConnection::AutoCommit => Ok(self.session()?.autocommit().to_string()),
            OptionConnection::CurrentCatalog => {
                self.current_namespace().map(|(catalog, _)| catalog)
            }
            OptionConnection::CurrentSchema => self.current_namespace().map(|(_, schema)| schema),
            _ => Err(option_not_found("connection string", key.as_ref())),
        }
    }
    fn get_option_bytes(&self, key: OptionConnection) -> Result<Vec<u8>> {
        Err(option_not_found("connection bytes", key.as_ref()))
    }
    fn get_option_int(&self, key: OptionConnection) -> Result<i64> {
        Err(option_not_found("connection integer", key.as_ref()))
    }
    fn get_option_double(&self, key: OptionConnection) -> Result<f64> {
        Err(option_not_found("connection double", key.as_ref()))
    }
}

impl adbc_core::Connection for Connection {
    type StatementType = Statement;

    fn new_statement(&mut self) -> Result<Statement> {
        Ok(Statement::new(
            self.session()?.statement(),
            self.session()?.metadata(),
            Arc::clone(&self.runtime),
            Arc::clone(&self.cancellation),
            self.escape_catalog_name,
        ))
    }
    fn cancel(&mut self) -> Result<()> {
        self.cancellation.cancel()
    }
    fn get_info(
        &self,
        codes: Option<HashSet<InfoCode>>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        metadata::get_info(self.session()?, &self.runtime, &self.vendor_version, codes)
    }
    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        table_type: Option<Vec<&str>>,
        column_name: Option<&str>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        metadata::get_objects(
            self.session()?,
            &self.runtime,
            depth,
            catalog,
            db_schema,
            table_name,
            table_type,
            column_name,
            self.escape_catalog_name,
        )
    }
    fn get_table_schema(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: &str,
    ) -> Result<Schema> {
        metadata::get_table_schema(
            self.session()?,
            &self.runtime,
            catalog,
            db_schema,
            table_name,
        )
    }
    fn get_table_types(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        metadata::get_table_types(self.session()?, &self.runtime)
    }
    fn get_statistic_names(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(unsupported("get_statistic_names"))
    }
    fn get_statistics(
        &self,
        _catalog: Option<&str>,
        _db_schema: Option<&str>,
        _table_name: Option<&str>,
        _approximate: bool,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(unsupported("get_statistics"))
    }
    fn commit(&mut self) -> Result<()> {
        if self.session()?.autocommit() {
            return Err(adbc_error(
                "cannot commit while autocommit is enabled",
                Status::InvalidState,
            ));
        }
        self.runtime
            .block_on_safe(self.session()?.commit())
            .map_err(map_kernel_error)
    }
    fn rollback(&mut self) -> Result<()> {
        if self.session()?.autocommit() {
            return Err(adbc_error(
                "cannot roll back while autocommit is enabled",
                Status::InvalidState,
            ));
        }
        self.runtime
            .block_on_safe(self.session()?.rollback())
            .map_err(map_kernel_error)
    }
    fn read_partition(
        &self,
        _partition: impl AsRef<[u8]>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(unsupported("read_partition"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::options::{OptionConnection::AutoCommit, OptionDatabase};
    use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _};
    use serde_json::json;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::config::{ACCESS_TOKEN, HTTP_PATH, IGNORE_TRANSACTIONS};

    fn autocommit(connection: &Connection) -> String {
        connection.get_option_string(AutoCommit).unwrap()
    }

    async fn transaction_database(server: &MockServer, ignored: Option<bool>) -> crate::Database {
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/warehouses/test_wh/sessions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "session_id": "sess-txn", "warehouse_id": "test_wh"
            })))
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/2.0/sql/sessions/sess-txn"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(server)
            .await;
        let mut database = crate::Driver
            .new_database_with_opts([
                (OptionDatabase::Uri, server.uri().into()),
                (
                    OptionDatabase::Other(HTTP_PATH.into()),
                    "/sql/1.0/warehouses/test_wh".into(),
                ),
                (
                    OptionDatabase::Other(ACCESS_TOKEN.into()),
                    "test-token".into(),
                ),
            ])
            .unwrap();
        if let Some(ignored) = ignored {
            database
                .set_option(
                    OptionDatabase::Other(IGNORE_TRANSACTIONS.into()),
                    ignored.into(),
                )
                .unwrap();
        }
        database
    }

    #[test]
    fn transaction_policy_preserves_initial_autocommit_and_rejects_misuse_without_sql() {
        let runtime = RuntimeHandle::create().unwrap();
        runtime.block_on(async {
            for ignored in [None, Some(true), Some(false)] {
                let server = MockServer::start().await;
                let database = transaction_database(&server, ignored).await;
                let mut connection = database.new_connection().unwrap();
                assert_eq!(autocommit(&connection), "true");
                assert_eq!(
                    connection.commit().unwrap_err().status,
                    Status::InvalidState
                );
                assert_eq!(
                    connection.rollback().unwrap_err().status,
                    Status::InvalidState
                );
                if ignored != Some(false) {
                    connection.set_option(AutoCommit, true.into()).unwrap();
                    assert_eq!(
                        connection
                            .set_option(AutoCommit, false.into())
                            .unwrap_err()
                            .status,
                        Status::NotImplemented
                    );
                    assert_eq!(autocommit(&connection), "true");
                }
                assert_eq!(server.received_requests().await.unwrap().len(), 1);
                drop(connection);
                server.verify().await;
            }
        });
    }

    #[test]
    fn transaction_hooks_forward_repeated_settings_and_preserve_cache_on_errors() {
        let runtime = RuntimeHandle::create().unwrap();
        runtime.block_on(async {
            let server = MockServer::start().await;
            let database = transaction_database(&server, Some(false)).await;
            Mock::given(method("DELETE"))
                .and(path("/api/2.0/sql/statements/stmt-txn"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            let succeeded = ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "stmt-txn", "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "format": "ARROW_STREAM",
                    "schema": {"column_count": 0, "columns": []},
                    "total_chunk_count": 0
                }
            }));
            let failed = ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "stmt-txn",
                "status": {"state": "FAILED", "sql_state": "25000", "error": {
                    "error_code": "INVALID_STATE", "message": "transaction mode change rejected"
                }}
            }));
            let mut connection = database.new_connection().unwrap();
            for requested in [false, true] {
                let sql = if requested {
                    "SET AUTOCOMMIT = TRUE"
                } else {
                    "SET AUTOCOMMIT = FALSE"
                };
                let rejected = Mock::given(method("POST"))
                    .and(path("/api/2.0/sql/statements"))
                    .and(body_partial_json(json!({"statement": sql})))
                    .respond_with(failed.clone())
                    .expect(1)
                    .mount_as_scoped(&server)
                    .await;
                let error = connection
                    .set_option(AutoCommit, requested.into())
                    .unwrap_err();
                assert_eq!(error.status, Status::InvalidState);
                assert_eq!(
                    error.sqlstate,
                    (*b"25000").map(|byte| byte as std::ffi::c_char)
                );
                assert!(error.message.contains("transaction mode change rejected"));
                assert_eq!(autocommit(&connection), (!requested).to_string());
                drop(rejected);

                let accepted = Mock::given(method("POST"))
                    .and(path("/api/2.0/sql/statements"))
                    .and(body_partial_json(json!({"statement": sql})))
                    .respond_with(succeeded.clone())
                    .expect(1)
                    .mount_as_scoped(&server)
                    .await;
                connection.set_option(AutoCommit, requested.into()).unwrap();
                assert_eq!(autocommit(&connection), requested.to_string());
                drop(accepted);

                let repeated = Mock::given(method("POST"))
                    .and(path("/api/2.0/sql/statements"))
                    .and(body_partial_json(json!({"statement": sql})))
                    .respond_with(if requested {
                        succeeded.clone()
                    } else {
                        failed.clone()
                    })
                    .expect(1)
                    .mount_as_scoped(&server)
                    .await;
                let result = connection.set_option(AutoCommit, requested.into());
                if requested {
                    result.unwrap();
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(error.status, Status::InvalidState);
                    assert_eq!(
                        error.sqlstate,
                        (*b"25000").map(|byte| byte as std::ffi::c_char)
                    );
                }
                assert_eq!(autocommit(&connection), requested.to_string());
                drop(repeated);

                if !requested {
                    let transaction_ends = Mock::given(method("POST"))
                        .and(path("/api/2.0/sql/statements"))
                        .respond_with(succeeded.clone())
                        .expect(2)
                        .mount_as_scoped(&server)
                        .await;
                    connection.rollback().unwrap();
                    assert_eq!(autocommit(&connection), "false");
                    connection.commit().unwrap();
                    assert_eq!(autocommit(&connection), "false");
                    drop(transaction_ends);
                }
            }
            let sql: Vec<String> = server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|request| {
                    request.method == "POST" && request.url.path() == "/api/2.0/sql/statements"
                })
                .map(|request| {
                    request.body_json::<serde_json::Value>().unwrap()["statement"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect();
            assert_eq!(
                sql,
                [
                    "SET AUTOCOMMIT = FALSE",
                    "SET AUTOCOMMIT = FALSE",
                    "SET AUTOCOMMIT = FALSE",
                    "ROLLBACK",
                    "COMMIT",
                    "SET AUTOCOMMIT = TRUE",
                    "SET AUTOCOMMIT = TRUE",
                    "SET AUTOCOMMIT = TRUE"
                ]
            );
            drop(connection);
            server.verify().await;
        });
    }

    #[test]
    fn malformed_set_response_preserves_cache_and_still_dispatches_reset() {
        let runtime = RuntimeHandle::create().unwrap();
        runtime.block_on(async {
            let server = MockServer::start().await;
            let database = transaction_database(&server, Some(false)).await;
            let mut connection = database.new_connection().unwrap();
            let malformed = Mock::given(method("POST"))
                .and(path("/api/2.0/sql/statements"))
                .and(body_partial_json(
                    json!({"statement": "SET AUTOCOMMIT = FALSE"}),
                ))
                .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let error = connection.set_option(AutoCommit, false.into()).unwrap_err();
            assert_eq!(error.status, Status::InvalidData);
            assert!(error.message.contains("Failed to parse execute response"));
            assert_eq!(autocommit(&connection), "true");
            drop(malformed);

            Mock::given(method("DELETE"))
                .and(path("/api/2.0/sql/statements/stmt-reset"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/2.0/sql/statements"))
                .and(body_partial_json(
                    json!({"statement": "SET AUTOCOMMIT = TRUE"}),
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "statement_id": "stmt-reset", "status": {"state": "SUCCEEDED"},
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "schema": {"column_count": 0, "columns": []},
                        "total_chunk_count": 0
                    }
                })))
                .expect(1)
                .mount(&server)
                .await;
            connection.set_option(AutoCommit, true.into()).unwrap();
            assert_eq!(autocommit(&connection), "true");
            drop(connection);
            server.verify().await;
        });
    }

    #[test]
    fn session_identifiers_are_quoted_and_validated() {
        assert_eq!(quote_session_identifier("a`b").unwrap(), "`a``b`");
        for invalid in ["", "  ", "a\0b"] {
            assert_eq!(
                quote_session_identifier(invalid).unwrap_err().status,
                Status::InvalidArguments
            );
        }
        assert_eq!(
            quote_session_identifier(&"a".repeat(256))
                .unwrap_err()
                .status,
            Status::InvalidArguments
        );
    }

    #[test]
    fn namespace_values_accept_both_arrow_string_widths() {
        let schema = Arc::new(Schema::new(vec![
            arrow_schema::Field::new("catalog", DataType::Utf8, false),
            arrow_schema::Field::new("schema", DataType::LargeUtf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["catalog"])),
                Arc::new(arrow_array::LargeStringArray::from(vec!["schema"])),
            ],
        )
        .unwrap();

        assert_eq!(
            required_namespace_value(&batch, 0, "catalog").unwrap(),
            "catalog"
        );
        assert_eq!(
            required_namespace_value(&batch, 1, "schema").unwrap(),
            "schema"
        );
    }
}
