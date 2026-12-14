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

//! Call-context propagation for result work and kernel-owned cleanup.

use std::future::Future;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

tokio::task_local! {
    pub(crate) static TASK_CALL_CONTEXT: u64;
}

pub(crate) fn current_call_context() -> u64 {
    TASK_CALL_CONTEXT.try_with(|id| *id).unwrap_or(0)
}

/// Run kernel-owned cleanup without attributing it to a caller.
pub(crate) async fn without_call_context<F: Future>(future: F) -> F::Output {
    TASK_CALL_CONTEXT.scope(0, future).await
}

/// Propagate the current call context into one result-fetch task.
pub(crate) fn spawn_in_call_context<F>(handle: &Handle, future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let id = current_call_context();
    handle.spawn(TASK_CALL_CONTEXT.scope(id, future))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn simultaneous_reader_tasks_keep_distinct_contexts() {
        async fn run(id: u64) -> (u64, u64) {
            TASK_CALL_CONTEXT
                .scope(id, async {
                    let handle = Handle::current();
                    spawn_in_call_context(&handle, async {
                        let before = current_call_context();
                        tokio::task::yield_now().await;
                        (before, current_call_context())
                    })
                    .await
                    .unwrap()
                })
                .await
        }
        let (first, second) = tokio::join!(run(17), run(23));
        assert_eq!(first, (17, 17));
        assert_eq!(second, (23, 23));
    }

    #[tokio::test]
    async fn scoped_reader_spawns_inherit_and_cleanup_stays_unattributed() {
        TASK_CALL_CONTEXT
            .scope(17, async {
                let handle = Handle::current();
                let inherited = spawn_in_call_context(&handle, async {
                    let handle = Handle::current();
                    let nested = spawn_in_call_context(&handle, async { current_call_context() });
                    (current_call_context(), nested.await.unwrap())
                })
                .await
                .unwrap();
                assert_eq!(inherited, (17, 17));
                assert_eq!(
                    tokio::spawn(async { current_call_context() })
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(
                    without_call_context(async { current_call_context() }).await,
                    0
                );
                assert_eq!(current_call_context(), 17);
            })
            .await;
    }
}
