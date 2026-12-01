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

//! End-to-end Volume PUT, GET and REMOVE against a live Databricks workspace.
//!
//! The test uses the `main.oss_odbc_probe.kernel_volume_e2e` Volume and skips
//! (rather than fails) if it can't create it.
//!
//! Run with:
//!
//! ```sh
//! set -a && source ~/.databricks/pecotesting-creds && set +a
//! cargo test --test v0_volume_e2e -- --ignored
//! ```

mod common;

use databricks_sql_kernel::{Session, VolumeCompletion, VolumeOptions};
use std::time::{SystemTime, UNIX_EPOCH};

const SCHEMA: &str = "main.oss_odbc_probe";
const VOLUME: &str = "main.oss_odbc_probe.kernel_volume_e2e";

async fn complete(
    session: &Session,
    sql: &str,
    options: &VolumeOptions,
    input: Option<Vec<u8>>,
) -> databricks_sql_kernel::Result<VolumeCompletion> {
    let mut statement = session.statement();
    statement.spec().sql(sql);
    let mut executed = statement.execute().await?;
    let stream = executed.result_stream_mut();
    assert!(stream.is_volume_operation(), "{sql}");
    match stream.complete_volume_operation(options, None).await? {
        VolumeCompletion::NeedsInputStream if input.is_some() => {
            stream.complete_volume_operation(options, input).await
        }
        outcome => Ok(outcome),
    }
}

#[tokio::test]
#[ignore]
async fn put_get_and_remove_move_files_through_a_volume() {
    let session = common::live_session().await;
    for sql in [
        format!("CREATE SCHEMA IF NOT EXISTS {SCHEMA}"),
        format!("CREATE VOLUME IF NOT EXISTS {VOLUME}"),
    ] {
        let mut statement = session.statement();
        statement.spec().sql(&sql);
        if let Err(error) = statement.execute().await {
            eprintln!("skipping: {sql} failed: {error}");
            return;
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let options = VolumeOptions::new(vec![dir.path().to_owned()], false);
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let remote = format!("/Volumes/main/oss_odbc_probe/kernel_volume_e2e/{unique}");
    let source = dir.path().join("source");
    let destination = dir.path().join("destination");
    let content: Vec<u8> = (0..=255).cycle().take(1 << 20).collect();
    std::fs::write(&source, &content).unwrap();
    let get = format!("GET '{remote}' TO '{}'", destination.display());

    // A file upload, then a shorter upload from caller bytes that replaces it
    // and is downloaded over the existing destination.
    for (sql, input, expected) in [
        (
            format!("PUT '{}' INTO '{remote}' OVERWRITE", source.display()),
            None,
            content,
        ),
        (
            format!("PUT '__input_stream__' INTO '{remote}' OVERWRITE"),
            Some(b"from bytes".to_vec()),
            b"from bytes".to_vec(),
        ),
    ] {
        assert_eq!(
            complete(&session, &sql, &options, input).await.unwrap(),
            VolumeCompletion::Completed
        );
        assert_eq!(
            complete(&session, &get, &options, None).await.unwrap(),
            VolumeCompletion::Completed
        );
        assert_eq!(std::fs::read(&destination).unwrap(), expected);
    }

    let remove = format!("REMOVE '{remote}'");
    assert_eq!(
        complete(&session, &remove, &options, None).await.unwrap(),
        VolumeCompletion::Completed
    );
    assert!(complete(&session, &get, &options, None).await.is_err());
}
