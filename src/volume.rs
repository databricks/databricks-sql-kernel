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

//! Volume PUT, GET and REMOVE file transfers.
//!
//! The server answers these statements with one row holding a presigned
//! storage URL, request headers and, for PUT and GET, a local path. This
//! module makes the storage request that row describes.

use crate::client::http::{DatabricksHttpClient, HttpClientConfig};
use crate::client::proxy_negotiate::is_proxy_auth_required;
use crate::client::retry::{calculate_backoff, RequestType, RetryConfig, RetryStrategy};
use crate::config::ProxyAuth;
use crate::kernel_error::{Error, LocalFileError, Result};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_LENGTH, RETRY_AFTER};
use reqwest::{Client, Method, Response, StatusCode, Url};
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{watch, OnceCell};
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;

const ERROR_BODY_LIMIT: usize = 4096;
const UPLOAD_CHUNK: usize = 256 * 1024;
#[cfg(unix)]
const PIPE_READER_POLL: Duration = Duration::from_millis(50);

/// Caller settings for Volume file transfers, set on
/// [`StatementSpec::volume`](crate::StatementSpec::volume).
///
/// With options set, executing a statement whose result the server marks as a
/// Volume PUT, GET or REMOVE also runs its storage transfer, and the execution
/// fails if the transfer does. Without them, the execution returns
/// the instruction row and moves no file. Either way the instruction row stays
/// readable.
///
/// A PUT reads a regular file, or uploads [`input_bytes`](Self::input_bytes)
/// for `PUT '__input_stream__'`. A GET writes the object's content, decoding
/// a gzip `Content-Encoding`. A GET into a new file removes it if the download
/// fails or is cancelled. A GET into an existing file replaces its content
/// only after the download succeeds; a failure while copying into it can leave
/// it partly written. An existing file whose folder refuses a temporary file
/// is written directly, so there a failed or cancelled download can leave it
/// truncated or partly written. On Unix a GET also writes into an existing
/// pipe or character device as the download arrives: a pipe waits for a
/// reader up to the idle limit, and a failure after the first bytes reach it
/// is not retried.
///
/// The idle limit is the session's
/// [`HttpConfig::request_timeout`](crate::HttpConfig::request_timeout): a
/// transfer fails after that long without progress.
///
/// Cancelling the execution stops the transfer, and so does dropping a call
/// that waits on it, unless an [`AsyncStatementReader`](crate::AsyncStatementReader)
/// made the call. Stopping cannot undo a PUT or REMOVE that storage already
/// applied, and a GET whose download is already being copied into an existing
/// file finishes that copy.
#[non_exhaustive]
#[derive(Clone, Default)]
pub struct VolumeOptions {
    /// Directories a PUT may read from and a GET may write to. The local path,
    /// with symlinks resolved, must be inside one of them when the file is
    /// opened or created. The check assumes nothing else swaps files or links in
    /// these directories during a transfer.
    pub allowed_paths: Vec<PathBuf>,
    /// Report success when REMOVE targets an object that does not exist.
    pub remove_not_found_is_success: bool,
    /// The content `PUT '__input_stream__'` uploads. Without it, that PUT fails.
    /// On a [`StatementSpec`](crate::StatementSpec), the next execution takes
    /// it, even one that fails or is not a Volume PUT.
    pub input_bytes: Option<Bytes>,
}

impl VolumeOptions {
    pub fn new(allowed_paths: Vec<PathBuf>, remove_not_found_is_success: bool) -> Self {
        Self {
            allowed_paths,
            remove_not_found_is_success,
            input_bytes: None,
        }
    }

    /// Sets the content `PUT '__input_stream__'` uploads.
    pub fn with_input_bytes(mut self, input_bytes: impl Into<Bytes>) -> Self {
        self.input_bytes = Some(input_bytes.into());
        self
    }
}

impl std::fmt::Debug for VolumeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VolumeOptions")
            .field("allowed_paths", &self.allowed_paths)
            .field(
                "remove_not_found_is_success",
                &self.remove_not_found_is_success,
            )
            .field("input_bytes", &self.input_bytes.as_ref().map(Bytes::len))
            .finish()
    }
}

pub(crate) struct Storage {
    config: HttpClientConfig,
    revocation: Option<bool>,
    client: OnceCell<Client>,
    /// The latest client whose fresh Negotiate token established a tunnel.
    negotiate_client: std::sync::RwLock<Option<Client>>,
    retry: RetryConfig,
    idle_limit: Option<Duration>,
    cancellation: CancellationToken,
    runtime: tokio::runtime::Handle,
}

impl Storage {
    pub(crate) fn new(
        config: HttpClientConfig,
        revocation: Option<bool>,
        retry: RetryConfig,
        idle_limit: Option<Duration>,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            config,
            revocation,
            client: OnceCell::new(),
            negotiate_client: std::sync::RwLock::new(None),
            retry,
            idle_limit: idle_limit.filter(|limit| !limit.is_zero()),
            cancellation: CancellationToken::new(),
            runtime,
        }
    }

    pub(crate) fn transfer_state(
        self: &Arc<Self>,
        mut options: Option<VolumeOptions>,
    ) -> Arc<VolumeState> {
        let input_bytes = options
            .as_mut()
            .and_then(|options| options.input_bytes.take());
        Arc::new(VolumeState {
            storage: Arc::clone(self),
            options,
            input_bytes: std::sync::Mutex::new(input_bytes),
            cancellation: self.cancellation.child_token(),
            outcome: OnceLock::new(),
        })
    }

    pub(crate) fn cancel_all(&self) {
        self.cancellation.cancel();
    }

    /// Each caller bounds its own wait for the first build by the request
    /// timeout. `OnceCell` reruns a failed build for the next waiter, so
    /// without this a stalled token would cost each concurrent caller a full
    /// timeout in turn.
    async fn client(&self) -> Result<Client> {
        let budget = self.config.read_timeout;
        let now = tokio::time::Instant::now();
        let deadline = now
            .checked_add(budget)
            .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 24 * 3600));
        let initial = tokio::time::timeout_at(
            deadline,
            self.client.get_or_try_init(|| {
                DatabricksHttpClient::storage_client_async(&self.config, self.revocation)
            }),
        )
        .await
        .map_err(|_| {
            Error::timeout()
                .message(format!(
                    "Negotiate proxy authentication timed out: no token within the {budget:?} \
                     request timeout"
                ))
                .with_retryable(false)
        })??;
        Ok(self
            .negotiate_client
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| initial.clone()))
    }
}

type Outcome = Shared<BoxFuture<'static, Result<()>>>;

/// One execution's transfer. Every result stream of the execution shares it,
/// so the transfer runs at most once.
pub(crate) struct VolumeState {
    storage: Arc<Storage>,
    options: Option<VolumeOptions>,
    /// Taken when the transfer starts, so the upload does not outlive it.
    input_bytes: std::sync::Mutex<Option<Bytes>>,
    cancellation: CancellationToken,
    /// The spawned transfer. Every call waits on it, and only cancellation stops it.
    outcome: OnceLock<Outcome>,
}

impl VolumeState {
    pub(crate) fn cancel(&self) {
        self.cancellation.cancel();
    }

    /// Runs the transfer `instruction` describes, once per execution. Dropping an
    /// `owner` call cancels the transfer; dropping any other call leaves it running.
    pub(crate) async fn complete(
        self: &Arc<Self>,
        instruction: Result<Option<RecordBatch>>,
        owner: bool,
    ) -> Result<()> {
        let Some(options) = &self.options else {
            return Ok(());
        };
        let outcome = match self.outcome.get() {
            Some(outcome) => outcome.clone(),
            None => {
                // Nothing before the transfer is kept: another result stream of the
                // execution may still read the instruction.
                let batch =
                    instruction?.ok_or_else(|| invalid("Missing Volume instruction row"))?;
                let instruction = Instruction::decode(&batch)?;
                self.outcome
                    .get_or_init(|| self.spawn(instruction, options.clone()))
                    .clone()
            }
        };
        let cancel_on_drop = owner.then(|| self.cancellation.clone().drop_guard());
        let outcome = outcome.await;
        if let Some(guard) = cancel_on_drop {
            guard.disarm();
        }
        outcome
    }

    fn spawn(self: &Arc<Self>, instruction: Instruction, options: VolumeOptions) -> Outcome {
        let state = Arc::clone(self);
        // On the session runtime's threads, which kernel-owned runtimes set to
        // block SIGPIPE, a pipe whose reader exits fails the write instead of
        // killing the host.
        let task = self
            .storage
            .runtime
            .spawn(async move { state.run(instruction, &options).await });
        async move {
            task.await.unwrap_or_else(|e| {
                Err(Error::internal().message(format!("Volume transfer failed: {e}")))
            })
        }
        .boxed()
        .shared()
    }

    async fn run(&self, instruction: Instruction, options: &VolumeOptions) -> Result<()> {
        let input_bytes = self
            .input_bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if matches!(instruction.operation, Operation::Put(None)) && input_bytes.is_none() {
            return Err(Error::invalid_argument()
                .message("A Volume PUT of __input_stream__ needs input bytes"));
        }
        // Stopping the transfer drops it, which removes a new GET destination.
        let local = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err(cancelled()),
            local = self.transfer(instruction, options, input_bytes) => local?,
        };
        // Copying a download into an existing file cannot be stopped midway, so
        // it runs to the end and the outcome reports the file it left.
        local.publish().await
    }

    async fn transfer(
        &self,
        instruction: Instruction,
        options: &VolumeOptions,
        input_bytes: Option<Bytes>,
    ) -> Result<Local> {
        let local = prepare(
            instruction.operation.clone(),
            options.allowed_paths.clone(),
            input_bytes,
        )
        .await?;
        // Initial token failures (including timeouts) do not enter storage retries.
        self.storage.client().await?;
        let retry = &self.storage.retry;
        let strategy = RetryStrategy::for_request(RequestType::CloudFetchDownload, retry);
        let mut first_failure = None;
        let mut attempt = 0;
        loop {
            let (error, retry_after) =
                match self.attempt(&instruction, &local, options, &strategy).await {
                    Ok(()) => return Ok(local),
                    Err(failure) => failure,
                };
            let wait = calculate_backoff(retry, attempt, retry_after.as_deref());
            // The retry budget runs from the first failure, so a long transfer that
            // is still making progress keeps the whole budget for a late failure.
            let waited = first_failure.get_or_insert_with(Instant::now).elapsed();
            if !error.retryable
                || attempt >= retry.max_retries
                || waited.saturating_add(wait) > retry.overall_timeout
            {
                return Err(error);
            }
            crate::klog::debug!(
                attempt = attempt + 1,
                wait_ms = wait.as_millis() as u64,
                error = %error.message,
                "retrying Volume storage request"
            );
            tokio::time::sleep(wait).await;
            attempt += 1;
        }
    }

    /// One storage request, with one fresh-token retry of a rejected proxy
    /// CONNECT. A failure carries the response's `Retry-After` value.
    async fn attempt(
        &self,
        instruction: &Instruction,
        local: &Local,
        options: &VolumeOptions,
        strategy: &RetryStrategy,
    ) -> std::result::Result<(), (Error, Option<String>)> {
        let method = local.method();
        let url = Url::parse(&instruction.url)
            .map_err(|_| (invalid("Invalid Volume storage URL"), None))?;
        let negotiate = !matches!(self.storage.config.proxy.auth, ProxyAuth::Default);
        // A plain-HTTP proxy request would carry the token without a CONNECT.
        // As in send_once, refuse it even for hosts on the bypass list.
        if negotiate && url.scheme() != "https" {
            return Err((
                Error::invalid_argument().message(format!(
                    "Negotiate proxy authentication needs https:// requests; refusing a \
                     plain-HTTP request to {}",
                    url.host_str().unwrap_or("<no host>")
                )),
                None,
            ));
        }
        let mut client = self.storage.client().await.map_err(|e| (e, None))?;
        let mut fresh_token = false;
        let response = loop {
            // Recreate everything per send: a streaming PUT body cannot be cloned.
            let (progress, mut progressed) = watch::channel(());
            let mut headers = instruction.headers.clone();
            let mut body = None;
            if let Some((chunks, length)) = local.upload() {
                headers.insert(CONTENT_LENGTH, length.into());
                body = Some(reqwest::Body::wrap_stream(chunks.inspect_ok(move |_| {
                    progress.send_replace(());
                })));
            }
            let mut request = client.request(method.clone(), url.clone()).headers(headers);
            if let Some(body) = body {
                request = request.body(body);
            }
            match self
                .idle_bounded(&mut progressed, async { Ok(request.send().await) })
                .await
                .map_err(|e| (e, None))?
            {
                Ok(response) => break response,
                Err(error) if negotiate && is_proxy_auth_required(&error) => {
                    if fresh_token {
                        // Like every other storage error, do not show the presigned URL.
                        let error = error.without_url();
                        let mut causes = crate::client::error_chain(&error)
                            .map(ToString::to_string)
                            .collect::<Vec<_>>();
                        causes.dedup();
                        return Err((
                            Error::unauthenticated()
                                .message(format!(
                                    "Negotiate proxy authentication failed: the proxy rejected a \
                                     fresh token (HTTP 407): {}",
                                    causes.join(": ")
                                ))
                                .with_retryable(false),
                            None,
                        ));
                    }
                    client = self
                        .idle_bounded(
                            &mut progressed,
                            DatabricksHttpClient::storage_client_async(
                                &self.storage.config,
                                self.storage.revocation,
                            ),
                        )
                        .await
                        .map_err(|e| (e.with_retryable(false), None))?;
                    fresh_token = true;
                }
                Err(error) => return Err((storage_error(error, strategy), None)),
            }
        };
        if fresh_token {
            // Its tunnel is up. Concurrent rebuilds each use their own token;
            // the last successful send wins. Never hold the lock over an await.
            *self
                .storage
                .negotiate_client
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(client);
        }
        let status = response.status();
        if status.is_success()
            || (method == Method::DELETE
                && status == StatusCode::NOT_FOUND
                && options.remove_not_found_is_success)
        {
            return self
                .receive(response, local, strategy)
                .await
                .map_err(|e| (e, None));
        }
        Err(self.http_failure(response, strategy).await)
    }

    /// Writes a GET response body. Bytes a pipe or device already took cannot
    /// be taken back, so a failure after the first write is not retried.
    async fn receive(
        &self,
        mut response: Response,
        local: &Local,
        strategy: &RetryStrategy,
    ) -> Result<()> {
        let Local::Download(download) = local else {
            return Ok(());
        };
        let local_error = |e| local_error(e, &download.name);
        let mut temp_file;
        #[cfg(unix)]
        let mut stream;
        let (sink, rewindable): (&mut (dyn AsyncWrite + Send + Unpin), bool) =
            match &download.destination {
                Destination::Existing {
                    temp: Some(target), ..
                }
                | Destination::Existing { file: target, .. }
                | Destination::New { file: target, .. } => {
                    temp_file = tokio::fs::File::from_std(target.try_clone().map_err(local_error)?);
                    temp_file.set_len(0).await.map_err(local_error)?;
                    temp_file.rewind().await.map_err(local_error)?;
                    (&mut temp_file, true)
                }
                #[cfg(unix)]
                Destination::Stream {
                    fifo,
                    requested,
                    roots,
                    writer,
                } => {
                    stream = writer.lock().await;
                    if stream.is_none() {
                        *stream = Some(
                            self.open_stream(requested, roots, *fifo, &download.name)
                                .await?,
                        );
                    }
                    (stream.as_mut().expect("opened above").as_mut(), false)
                }
            };
        let mut writing = false;
        let result = async {
            while let Some(chunk) = self
                .bounded(async {
                    response
                        .chunk()
                        .await
                        .map_err(|e| storage_error(e, strategy))
                })
                .await?
            {
                // A write cut short may already have reached the pipe or device.
                writing = true;
                self.bounded(async { sink.write_all(&chunk).await.map_err(local_error) })
                    .await?;
            }
            self.bounded(async { sink.flush().await.map_err(local_error) })
                .await
        }
        .await;
        if result.is_err() && rewindable {
            // A write still in flight must land before a retry rewinds the file.
            let _ = self
                .bounded(async { sink.flush().await.map_err(local_error) })
                .await;
        }
        result.map_err(|error| {
            if writing && !rewindable {
                error.with_retryable(false)
            } else {
                error
            }
        })
    }

    /// Opens a GET's pipe or device. A pipe refuses a non-blocking open until
    /// it has a reader, so the open is retried until one appears, the idle
    /// limit passes or the transfer is cancelled.
    #[cfg(unix)]
    async fn open_stream(
        &self,
        requested: &Path,
        roots: &[PathBuf],
        fifo: bool,
        name: &str,
    ) -> Result<Box<dyn AsyncWrite + Send + Unpin>> {
        let path = allowed_path(requested, roots)?;
        let local_error = |e| local_error(e, name);
        if !fifo {
            let device = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await
                .map_err(local_error)?;
            return Ok(Box::new(device));
        }
        let wait_for_reader = async {
            loop {
                match tokio::net::unix::pipe::OpenOptions::new().open_sender(&path) {
                    Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                        tokio::time::sleep(PIPE_READER_POLL).await
                    }
                    result => return result,
                }
            }
        };
        let sender = match self.storage.idle_limit {
            Some(limit) => tokio::time::timeout(limit, wait_for_reader)
                .await
                .unwrap_or_else(|_| Err(std::io::Error::from_raw_os_error(libc::ENXIO))),
            None => wait_for_reader.await,
        }
        .map_err(local_error)?;
        Ok(Box::new(sender))
    }

    async fn http_failure(
        &self,
        mut response: Response,
        strategy: &RetryStrategy,
    ) -> (Error, Option<String>) {
        let status = response.status();
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let mut error = Error::from_http_status(status.as_u16())
            .with_error_code("VOLUME_STORAGE_HTTP_ERROR")
            .with_retryable(strategy.is_retryable_status(status, retry_after.is_some()))
            .message(format!(
                "Volume storage request failed: HTTP {}",
                status.as_u16()
            ));
        for (label, header) in [("RequestId", "x-amz-request-id"), ("HostId", "x-amz-id-2")] {
            if let Some(value) = response
                .headers()
                .get(header)
                .and_then(|value| value.to_str().ok())
            {
                error = error.message(format!("{label}: {value}"));
            }
        }
        let mut body = Vec::new();
        while body.len() < ERROR_BODY_LIMIT {
            match self
                .bounded(async {
                    response
                        .chunk()
                        .await
                        .map_err(|e| storage_error(e, strategy))
                })
                .await
            {
                Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                _ => break,
            }
        }
        let body = String::from_utf8_lossy(&body);
        for tag in ["Code", "Message"] {
            if let Some(value) = xml_value(&body, tag) {
                error = error.message(format!("{tag}: {value}"));
            }
        }
        (error, retry_after)
    }

    /// Runs `work`, failing once the idle limit passes without `progress` changing.
    async fn idle_bounded<T>(
        &self,
        progress: &mut watch::Receiver<()>,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(limit) = self.storage.idle_limit else {
            return work.await;
        };
        tokio::pin!(work);
        loop {
            tokio::select! {
                result = &mut work => return result,
                Ok(()) = progress.changed() => {}
                () = tokio::time::sleep(limit) => return Err(no_progress(limit)),
            }
        }
    }

    async fn bounded<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        match self.storage.idle_limit {
            Some(limit) => tokio::time::timeout(limit, work)
                .await
                .unwrap_or_else(|_| Err(no_progress(limit))),
            None => work.await,
        }
    }
}

#[derive(Clone)]
enum Operation {
    /// `None` uploads caller-supplied bytes.
    Put(Option<PathBuf>),
    Get(PathBuf),
    Remove,
}

struct Instruction {
    operation: Operation,
    url: String,
    headers: HeaderMap,
}

impl Instruction {
    fn decode(batch: &RecordBatch) -> Result<Self> {
        if batch.num_rows() != 1 {
            return Err(invalid("Expected one Volume instruction row"));
        }
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| invalid(&format!("Missing Volume instruction column {name}")))
        };
        let text = |name: &str| {
            string_value(column(name)?)?
                .ok_or_else(|| invalid(&format!("Missing Volume instruction field {name}")))
        };
        let local_path = || match text("localFile")? {
            path if path.is_empty() => Err(invalid("Missing Volume instruction field localFile")),
            path => Ok(PathBuf::from(path)),
        };
        let operation = match text("operation")?.to_ascii_uppercase().as_str() {
            "PUT" if text("localFile")? == "__input_stream__" => Operation::Put(None),
            "PUT" => Operation::Put(Some(local_path()?)),
            "GET" => Operation::Get(local_path()?),
            "REMOVE" => Operation::Remove,
            _ => return Err(invalid("Unsupported Volume operation")),
        };
        Ok(Self {
            operation,
            url: text("presignedUrl")?,
            headers: headers(column("headers")?)?,
        })
    }
}

fn string_value(column: &ArrayRef) -> Result<Option<String>> {
    Ok(strings(column)?.into_iter().next().flatten())
}

fn strings(column: &ArrayRef) -> Result<Vec<Option<String>>> {
    let column = arrow_cast::cast(column, &DataType::Utf8)
        .map_err(|_| invalid("Invalid Volume instruction column type"))?;
    Ok(column
        .as_string::<i32>()
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect())
}

/// Storage headers arrive as a map or as a JSON object; a blank string means none.
fn headers(column: &ArrayRef) -> Result<HeaderMap> {
    let pairs: Vec<(String, String)> = if column.is_null(0) {
        Vec::new()
    } else if let Some(map) = column.as_map_opt() {
        let entries = map.value(0);
        strings(entries.column(0))?
            .into_iter()
            .zip(strings(entries.column(1))?)
            .map(|pair| match pair {
                (Some(name), Some(value)) => Ok((name, value)),
                _ => Err(invalid("Invalid Volume storage headers")),
            })
            .collect::<Result<_>>()?
    } else {
        match string_value(column)?.unwrap_or_default().trim() {
            "" => Vec::new(),
            text => serde_json::from_str::<std::collections::HashMap<String, String>>(text)
                .map_err(|_| invalid("Invalid Volume storage headers"))?
                .into_iter()
                .collect(),
        }
    };
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.insert(
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("Invalid Volume storage header name"))?,
            HeaderValue::from_str(&value)
                .map_err(|_| invalid("Invalid Volume storage header value"))?,
        );
    }
    Ok(headers)
}

enum Local {
    Upload(Upload),
    Download(Download),
    Remove,
}

enum Upload {
    File {
        file: Arc<std::fs::File>,
        length: u64,
        name: String,
    },
    Bytes(Bytes),
}

struct Download {
    destination: Destination,
    name: String,
}

enum Destination {
    /// Overwritten with a copy of `temp`, keeping the file itself. Without
    /// `temp`, because the folder refuses one, the download writes into it.
    Existing {
        file: std::fs::File,
        temp: Option<std::fs::File>,
    },
    /// Created for this download, and removed unless the download completes.
    New {
        file: std::fs::File,
        path: tempfile::TempPath,
    },
    /// A pipe or character device, written as the download arrives. It is
    /// opened once, for the first response, and kept open across retries so
    /// its reader does not see an early end.
    #[cfg(unix)]
    Stream {
        fifo: bool,
        requested: PathBuf,
        roots: Vec<PathBuf>,
        writer: tokio::sync::Mutex<Option<Box<dyn AsyncWrite + Send + Unpin>>>,
    },
}

async fn prepare(
    operation: Operation,
    roots: Vec<PathBuf>,
    input_bytes: Option<Bytes>,
) -> Result<Local> {
    tokio::task::spawn_blocking(move || match operation {
        Operation::Put(None) => Ok(Local::Upload(Upload::Bytes(
            input_bytes.unwrap_or_default(),
        ))),
        Operation::Put(Some(requested)) => {
            let path = allowed_path(&requested, &roots)?;
            let name = requested.to_string_lossy().into_owned();
            let local_error = |e| local_error(e, &name);
            let metadata = std::fs::metadata(&path).map_err(local_error)?;
            if !metadata.is_file() {
                return Err(unsupported_file(
                    &metadata,
                    &name,
                    "A Volume PUT reads regular files only",
                ));
            }
            let file = std::fs::File::open(&path).map_err(local_error)?;
            Ok(Local::Upload(Upload::File {
                file: Arc::new(file),
                length: metadata.len(),
                name,
            }))
        }
        Operation::Get(requested) => {
            let path = allowed_path(&requested, &roots)?;
            let name = requested.to_string_lossy().into_owned();
            let local_error = |e| local_error(e, &name);
            let parent = path
                .parent()
                .ok_or_else(|| invalid("Invalid Volume local file"))?;
            let destination = match std::fs::metadata(&path) {
                Ok(metadata) if metadata.is_file() => {
                    let file = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .map_err(local_error)?;
                    let temp = match tempfile::tempfile_in(parent) {
                        Ok(temp) => Some(temp),
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::PermissionDenied
                                    | std::io::ErrorKind::ReadOnlyFilesystem
                            ) =>
                        {
                            None
                        }
                        Err(error) => return Err(local_error(error)),
                    };
                    Destination::Existing { file, temp }
                }
                #[cfg(unix)]
                Ok(metadata) if is_stream(&metadata) => Destination::Stream {
                    fifo: std::os::unix::fs::FileTypeExt::is_fifo(&metadata.file_type()),
                    requested,
                    roots,
                    writer: tokio::sync::Mutex::new(None),
                },
                Ok(metadata) => {
                    return Err(unsupported_file(
                        &metadata,
                        &name,
                        if cfg!(unix) {
                            "A Volume GET writes regular files, pipes and character devices only"
                        } else {
                            "A Volume GET writes regular files only"
                        },
                    ))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let file = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&path)
                        .map_err(local_error)?;
                    Destination::New {
                        file,
                        path: tempfile::TempPath::try_from_path(path).map_err(local_error)?,
                    }
                }
                Err(error) => return Err(local_error(error)),
            };
            Ok(Local::Download(Download { destination, name }))
        }
        Operation::Remove => Ok(Local::Remove),
    })
    .await
    .map_err(|e| Error::internal().message(format!("Volume file preparation failed: {e}")))?
}

impl Local {
    fn method(&self) -> Method {
        match self {
            Local::Upload(_) => Method::PUT,
            Local::Download(_) => Method::GET,
            Local::Remove => Method::DELETE,
        }
    }

    /// The upload as chunks, each a separate unit of progress, and its length.
    fn upload(&self) -> Option<(futures::stream::BoxStream<'static, Result<Bytes>>, u64)> {
        Some(match self {
            Local::Upload(Upload::File { file, length, name }) => (
                file_chunks(Arc::clone(file), *length, name.clone()).boxed(),
                *length,
            ),
            Local::Upload(Upload::Bytes(bytes)) => {
                let all = bytes.clone();
                let chunks = (0..bytes.len())
                    .step_by(UPLOAD_CHUNK)
                    .map(move |start| Ok(all.slice(start..all.len().min(start + UPLOAD_CHUNK))));
                (futures::stream::iter(chunks).boxed(), bytes.len() as u64)
            }
            Local::Download(_) | Local::Remove => return None,
        })
    }

    async fn publish(self) -> Result<()> {
        let Local::Download(Download { destination, name }) = self else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || {
            let local_error = |e| local_error(e, &name);
            match destination {
                Destination::Existing {
                    mut file,
                    temp: Some(mut temp),
                } => {
                    temp.rewind().map_err(local_error)?;
                    let length = std::io::copy(&mut temp, &mut file).map_err(local_error)?;
                    file.set_len(length).map_err(local_error)
                }
                Destination::Existing { temp: None, .. } => Ok(()),
                Destination::New { path, .. } => {
                    path.keep().map(drop).map_err(|e| local_error(e.error))
                }
                #[cfg(unix)]
                Destination::Stream { .. } => Ok(()),
            }
        })
        .await
        .map_err(|e| Error::internal().message(format!("Volume download copy failed: {e}")))?
    }
}

/// Reads the first `length` bytes of `file` by offset, so a request never
/// shares a file position with an earlier one that still holds the handle.
fn file_chunks(
    file: Arc<std::fs::File>,
    length: u64,
    name: String,
) -> impl Stream<Item = Result<Bytes>> + Send + 'static {
    futures::stream::try_unfold(0, move |offset| {
        let (file, name) = (Arc::clone(&file), name.clone());
        async move {
            if offset >= length {
                return Ok(None);
            }
            let size = (length - offset).min(UPLOAD_CHUNK as u64) as usize;
            let chunk = tokio::task::spawn_blocking(move || {
                let mut chunk = vec![0; size];
                let read = read_at(&file, &mut chunk, offset)?;
                chunk.truncate(read);
                Ok::<_, std::io::Error>(chunk)
            })
            .await
            .map_err(|e| Error::internal().message(format!("Volume upload read failed: {e}")))?
            .map_err(|e| local_error(e, &name))?;
            if chunk.is_empty() {
                return Err(local_error(std::io::ErrorKind::UnexpectedEof.into(), &name));
            }
            let next = offset + chunk.len() as u64;
            Ok(Some((Bytes::from(chunk), next)))
        }
    })
}

fn read_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_at(file, buf, offset)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::FileExt::seek_read(file, buf, offset)
    }
}

fn xml_value<'a>(body: &'a str, tag: &str) -> Option<&'a str> {
    let (_, rest) = body.split_once(&format!("<{tag}>"))?;
    let (value, _) = rest.split_once(&format!("</{tag}>"))?;
    (!value.contains(['<', '>'])).then_some(value)
}

fn allowed_path(requested: &Path, roots: &[PathBuf]) -> Result<PathBuf> {
    let name = requested.to_string_lossy();
    let path = resolve(requested).map_err(|e| local_error(e, &name))?;
    if roots
        .iter()
        .filter(|root| !root.as_os_str().is_empty())
        .filter_map(|root| resolve(root).ok())
        .any(|root| path.starts_with(root))
    {
        Ok(path)
    } else {
        Err(Error::invalid_argument()
            .with_error_code("VOLUME_PATH_NOT_ALLOWED")
            .message(format!(
                "Local file path is outside the configured allowed roots: {name}"
            )))
    }
}

fn unsupported_file(metadata: &std::fs::Metadata, name: &str, allowed: &str) -> Error {
    let error = if metadata.is_dir() {
        #[cfg(unix)]
        let error = std::io::Error::from_raw_os_error(libc::EISDIR);
        #[cfg(not(unix))]
        let error = std::io::Error::from(std::io::ErrorKind::IsADirectory);
        error
    } else {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, allowed)
    };
    local_error(error, name)
}

#[cfg(unix)]
fn is_stream(metadata: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::FileTypeExt;
    let file_type = metadata.file_type();
    file_type.is_fifo() || file_type.is_char_device()
}

/// `path` made absolute with symlinks resolved. Trailing components that do
/// not exist yet are kept as written; a dangling symlink is an error.
fn resolve(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut existing = absolute.as_path();
    let mut missing = Vec::new();
    loop {
        match existing.canonicalize() {
            Ok(resolved) => {
                return Ok(missing
                    .iter()
                    .rev()
                    .fold(resolved, |path, name| path.join(name)))
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && existing.symlink_metadata().is_err() =>
            {
                match (existing.parent(), existing.file_name()) {
                    (Some(parent), Some(name)) => {
                        missing.push(name);
                        existing = parent;
                    }
                    _ => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
}

fn invalid(message: &str) -> Error {
    Error::invalid_argument()
        .with_error_code("VOLUME_INVALID_INSTRUCTION")
        .message(message)
}

fn cancelled() -> Error {
    Error::cancelled().message("Volume transfer was cancelled")
}

fn no_progress(limit: Duration) -> Error {
    network(format!(
        "Volume storage transfer made no progress for {} seconds",
        limit.as_secs_f64()
    ))
}

fn network(message: impl AsRef<str>) -> Error {
    Error::network_error()
        .with_error_code("VOLUME_STORAGE_NETWORK_ERROR")
        .message(message)
}

fn storage_error(error: reqwest::Error, strategy: &RetryStrategy) -> Error {
    // The upload body reports a failed read of the local source as a local error.
    if let Some(local) =
        crate::client::error_chain(&error).find_map(|cause| cause.downcast_ref::<Error>())
    {
        return local.clone();
    }
    let retryable = error.is_body() || error.is_decode() || strategy.is_retryable_error(&error);
    // The URL is presigned; it must not reach the message.
    let error = error.without_url();
    let mut causes = crate::client::error_chain(&error)
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    causes.dedup();
    network(format!(
        "Volume storage request failed: {}",
        causes.join(": ")
    ))
    .with_retryable(retryable)
}

fn local_error(error: std::io::Error, path: &str) -> Error {
    match error.kind() {
        std::io::ErrorKind::NotFound => Error::not_found(),
        std::io::ErrorKind::PermissionDenied => Error::permission_denied(),
        std::io::ErrorKind::InvalidInput
        | std::io::ErrorKind::IsADirectory
        | std::io::ErrorKind::NotADirectory => Error::invalid_argument(),
        _ => Error::io(),
    }
    .with_error_code("VOLUME_LOCAL_FILE_ERROR")
    .message(format!("{error}: {path}"))
    .with_local_error(LocalFileError::new(
        error.raw_os_error(),
        error.kind(),
        path,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::http::negotiate_tests::{assert_negotiate_only, direct_origin, StubProxy};
    use crate::config::NegotiateTokenCallback;
    use crate::ErrorCode;
    use arrow_array::builder::{MapBuilder, StringBuilder};
    use arrow_array::StringArray;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;
    use wiremock::matchers::{body_bytes, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn storage(max_retries: u32, idle_limit: Option<Duration>) -> Arc<Storage> {
        storage_with_config(HttpClientConfig::default(), max_retries, idle_limit)
    }

    fn storage_with_config(
        config: HttpClientConfig,
        max_retries: u32,
        idle_limit: Option<Duration>,
    ) -> Arc<Storage> {
        let retry = RetryConfig {
            max_retries,
            min_wait: Duration::ZERO,
            max_wait: Duration::ZERO,
            ..Default::default()
        };
        Arc::new(Storage::new(
            config,
            None,
            retry,
            idle_limit,
            tokio::runtime::Handle::current(),
        ))
    }

    fn state(storage: &Arc<Storage>, root: &Path) -> Arc<VolumeState> {
        storage.transfer_state(Some(VolumeOptions::new(vec![root.to_owned()], false)))
    }

    async fn run(storage: &Arc<Storage>, batch: RecordBatch, root: &Path) -> Result<()> {
        state(storage, root).complete(Ok(Some(batch)), true).await
    }

    /// An instruction row as the server sends it, with headers as a map.
    fn instruction(operation: &str, url: &str, local: &Path) -> RecordBatch {
        instruction_with_headers(operation, url, Some(local), &[("x-test", "yes")])
    }

    /// A REMOVE instruction row, which has no `localFile` column.
    fn remove(url: &str) -> RecordBatch {
        instruction_with_headers("REMOVE", url, None, &[])
    }

    fn instruction_with_headers(
        operation: &str,
        url: &str,
        local: Option<&Path>,
        headers: &[(&str, &str)],
    ) -> RecordBatch {
        let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for (name, value) in headers {
            map.keys().append_value(name);
            map.values().append_value(value);
        }
        map.append(true).unwrap();
        let mut columns = vec![
            (
                "operation",
                Arc::new(StringArray::from(vec![operation])) as ArrayRef,
            ),
            ("presignedUrl", Arc::new(StringArray::from(vec![url])) as _),
            ("headers", Arc::new(map.finish()) as _),
        ];
        if let Some(local) = local {
            columns.push((
                "localFile",
                Arc::new(StringArray::from(vec![local.to_str().unwrap()])) as _,
            ));
        }
        RecordBatch::try_from_iter(columns).unwrap()
    }

    async fn mount(server: &MockServer, verb: &str, route: &str, response: ResponseTemplate) {
        Mock::given(method(verb))
            .and(path(route))
            .respond_with(response)
            .expect(1)
            .mount(server)
            .await;
    }

    async fn requested(server: &MockServer) {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    }

    #[cfg(unix)]
    fn privileged() -> bool {
        unsafe { libc::geteuid() == 0 }
    }

    fn negotiate_config(proxy: &StubProxy, calls: &Arc<AtomicUsize>) -> HttpClientConfig {
        let calls = calls.clone();
        let mut config = HttpClientConfig::default();
        config.proxy.url = Some(proxy.url.clone());
        config.proxy.auth = ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new(move || {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(format!("tok-{n}").into_bytes())
        }));
        config.tls.allow_self_signed = Some(true);
        config.tls.allow_hostname_mismatch = Some(true);
        config
    }

    #[tokio::test]
    async fn negotiate_storage_get_put_and_remove_survive_replayed_tokens() {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let (origin, direct_hits) = direct_origin().await;
        let mut url = Url::parse(&origin).unwrap();
        url.set_path("/volume");
        url.set_query(Some("signature=presigned-secret"));
        let calls = Arc::new(AtomicUsize::new(0));
        // No generic retries: every replay must be handled by the 407 retry.
        let storage = storage_with_config(negotiate_config(&proxy, &calls), 0, None);
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let destination = dir.path().join("destination");
        let payload = b"\0\xffvolume bytes".repeat(UPLOAD_CHUNK / 7 + 1);
        std::fs::write(&source, &payload).unwrap();

        // Spend the first token. The stub closes each Volume tunnel, so both
        // GET and PUT below must recover from a replay on their next CONNECT.
        run(&storage, remove(url.as_str()), dir.path())
            .await
            .unwrap();
        run(
            &storage,
            instruction("PUT", url.as_str(), &source),
            dir.path(),
        )
        .await
        .unwrap();
        run(
            &storage,
            instruction("GET", url.as_str(), &destination),
            dir.path(),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), payload);

        // Byte-backed uploads must also recreate their stream on the retry.
        let bytes = Bytes::from_static(b"\xff\0stream payload");
        let state = storage.transfer_state(Some(
            VolumeOptions::new(vec![dir.path().to_owned()], false).with_input_bytes(bytes.clone()),
        ));
        state
            .complete(
                Ok(Some(instruction(
                    "PUT",
                    url.as_str(),
                    Path::new("__input_stream__"),
                ))),
                true,
            )
            .await
            .unwrap();
        run(
            &storage,
            instruction("GET", url.as_str(), &destination),
            dir.path(),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), bytes);
        run(&storage, remove(url.as_str()), dir.path())
            .await
            .unwrap();

        let seen = proxy.seen.lock().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(seen.connects.len(), 11);
        assert_eq!(seen.connects[0].1, 200);
        for (i, pair) in seen.connects[1..].as_chunks::<2>().0.iter().enumerate() {
            // Later requests use the promoted client, not the cached first one.
            assert_eq!(pair[0].0, seen.connects[2 * i].0);
            assert_eq!(pair[0].1, 407);
            assert_eq!(pair[1].1, 200);
            assert_ne!(pair[0].0, pair[1].0);
        }
        assert_eq!(seen.requests.len(), 6, "no origin operation is resent");
        assert!(seen.requests[1..5]
            .iter()
            .all(|(_, headers)| { headers.iter().any(|h| h == "x-test") }));
        for i in [1, 3] {
            assert!(seen.requests[i].1.iter().any(|h| h == "content-length"));
        }
        assert_eq!(
            seen.volume_bodies,
            vec![
                Vec::new(),
                payload,
                Vec::new(),
                bytes.to_vec(),
                Vec::new(),
                Vec::new()
            ]
        );
        assert_negotiate_only(&seen);
        assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
        assert!(storage.negotiate_client.read().unwrap().is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn negotiate_fresh_token_rebuild_obeys_volume_idle_limit() {
        let proxy = StubProxy::start(true, Duration::ZERO).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let (fresh_token_tx, fresh_token_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = std::sync::Mutex::new(release_rx);
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let mut config = negotiate_config(&proxy, &calls);
        config.read_timeout = Duration::from_secs(5);
        config.proxy.auth = ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new({
            let calls = calls.clone();
            move || {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 2 {
                    let _ = fresh_token_tx.send(());
                    let _ = release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(2));
                    let _ = finished_tx.send(());
                }
                Ok(format!("tok-{n}").into_bytes())
            }
        }));
        let storage = storage_with_config(config, 0, Some(Duration::from_millis(100)));
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_owned();
        let mut transfer = tokio::spawn(async move {
            run(&storage, remove("https://origin.test/volume"), &root).await
        });
        tokio::task::spawn_blocking(move || {
            fresh_token_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        })
        .await
        .unwrap();

        let started = Instant::now();
        let bounded = tokio::time::timeout(Duration::from_secs(1), &mut transfer).await;
        let elapsed = started.elapsed();
        let _ = release_tx.send(());
        tokio::task::spawn_blocking(move || {
            finished_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        })
        .await
        .unwrap();
        let result = match bounded {
            Ok(joined) => joined.unwrap(),
            Err(_) => {
                let _ = transfer.await;
                panic!("fresh-token client rebuild should honor the idle limit");
            }
        };
        let error = result.unwrap_err();
        assert!(error.message.contains("made no progress"), "{error}");
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(proxy.seen.lock().unwrap().connects.len(), 1);
    }

    #[tokio::test]
    async fn negotiate_storage_second_407_fails_closed_and_redacts_secrets() {
        for operation in ["GET", "PUT", "REMOVE"] {
            let proxy = StubProxy::start(true, Duration::ZERO).await;
            let (origin, direct_hits) = direct_origin().await;
            let url = format!("{origin}?signature=presigned-secret&token=query-secret");
            let calls = Arc::new(AtomicUsize::new(0));
            // A second 407 must stop even when ordinary storage retries remain.
            let storage = storage_with_config(negotiate_config(&proxy, &calls), 5, None);
            let dir = tempfile::tempdir().unwrap();
            let local = dir.path().join("local");
            if operation == "PUT" {
                std::fs::write(&local, b"payload").unwrap();
            }
            let batch = if operation == "REMOVE" {
                remove(&url)
            } else {
                instruction(operation, &url, &local)
            };
            let error = run(&storage, batch, dir.path()).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Unauthenticated, "{}", error.message);
            assert!(!error.retryable);
            assert!(error.message.starts_with(
                "Negotiate proxy authentication failed: the proxy rejected a fresh token (HTTP 407): "
            ), "{}", error.message);
            for secret in [
                "?",
                "signature",
                "presigned-secret",
                "query-secret",
                "tok-",
                "dG9r",
            ] {
                assert!(!error.message.contains(secret), "{}", error.message);
            }
            let seen = proxy.seen.lock().unwrap();
            assert_eq!(seen.connects.len(), 2);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert!(seen.requests.is_empty());
            assert_negotiate_only(&seen);
            assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
            assert!(!local.exists() || operation == "PUT");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn negotiate_storage_slow_first_token_does_not_block_async_workers() {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let signalled = Arc::new(AtomicBool::new(false));
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (signal_tx, signal_rx) = std::sync::mpsc::channel::<()>();
        let signal_rx = std::sync::Mutex::new(signal_rx);
        let mut config = negotiate_config(&proxy, &calls);
        config.proxy.auth = ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new({
            let (calls, signalled) = (calls.clone(), signalled.clone());
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = entered_tx.send(());
                let arrived = signal_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .is_ok();
                signalled.store(arrived, Ordering::SeqCst);
                Err("no Kerberos credentials".to_string())
            }
        }));
        let signaller = tokio::spawn(async move {
            if entered_rx.recv().await.is_some() {
                let _ = signal_tx.send(());
            }
        });
        let storage = storage_with_config(config, 5, None);
        let dir = tempfile::tempdir().unwrap();
        let error = run(&storage, remove("https://origin.test/volume"), dir.path())
            .await
            .unwrap_err();
        signaller.abort();
        assert!(
            signalled.load(Ordering::SeqCst),
            "the async worker was blocked"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(error.code, ErrorCode::Unauthenticated);
        assert!(error.message.contains("no Kerberos credentials"));
        assert!(proxy.seen.lock().unwrap().connects.is_empty());
    }

    /// Concurrent first transfers wait on one stalled token build. Each caller's
    /// wait is bounded by one request timeout, so all of them fail at about one
    /// timeout, not one timeout apart.
    #[tokio::test(flavor = "current_thread")]
    async fn negotiate_stalled_token_fails_concurrent_transfers_within_one_timeout() {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let mut config = negotiate_config(&proxy, &calls);
        config.read_timeout = Duration::from_secs(1);
        config.proxy.auth = ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new({
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(4));
                Ok(b"tok".to_vec())
            }
        }));
        let storage = storage_with_config(config, 0, None);
        let dir = tempfile::tempdir().unwrap();
        let started = Instant::now();
        let results = futures::future::join_all(
            (0..3).map(|_| run(&storage, remove("https://origin.test/volume"), dir.path())),
        )
        .await;
        let elapsed = started.elapsed();
        for result in results {
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::Timeout, "{}", error.message);
        }
        assert!(
            elapsed < Duration::from_millis(2500),
            "three waiters took {elapsed:?}; each should share one 1s budget"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn negotiate_storage_first_and_fresh_tokens_time_out() {
        for slow_call in [1, 2] {
            let proxy = StubProxy::start(false, Duration::ZERO).await;
            let calls = Arc::new(AtomicUsize::new(0));
            let mut config = negotiate_config(&proxy, &calls);
            // The budget also covers building the storage client and scheduling the
            // blocking call, so the fast token (and its client build) needs headroom on a
            // loaded CI runner; the slow token still outlasts it by a wide margin.
            config.read_timeout = Duration::from_secs(1);
            config.proxy.auth = ProxyAuth::NegotiateCallback(NegotiateTokenCallback::new({
                let calls = calls.clone();
                move || {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == slow_call {
                        std::thread::sleep(Duration::from_secs(3));
                    }
                    Ok(format!("tok-{n}").into_bytes())
                }
            }));
            let storage = storage_with_config(config, 5, None);
            let dir = tempfile::tempdir().unwrap();
            if slow_call == 2 {
                run(&storage, remove("https://origin.test/volume"), dir.path())
                    .await
                    .unwrap();
            }
            let started = Instant::now();
            let error = run(&storage, remove("https://origin.test/volume"), dir.path())
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Timeout, "{}", error.message);
            assert!(
                !error.retryable,
                "token timeouts must not start more blocking calls"
            );
            assert_eq!(
                error.message,
                "Negotiate proxy authentication timed out: no token within the 1s request timeout"
            );
            assert!(
                started.elapsed() < Duration::from_millis(2500),
                "{:?}",
                started.elapsed()
            );
            assert_eq!(calls.load(Ordering::SeqCst), slow_call);
            assert_eq!(
                proxy.seen.lock().unwrap().connects.len(),
                if slow_call == 1 { 0 } else { 2 }
            );
        }
    }

    #[tokio::test]
    async fn negotiate_storage_refuses_plain_http_without_io() {
        let proxy = StubProxy::start(false, Duration::ZERO).await;
        let (origin, direct_hits) = direct_origin().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let mut config = negotiate_config(&proxy, &calls);
        config.proxy.bypass_hosts = Some("127.0.0.1".to_string());
        let storage = storage_with_config(config, 5, None);
        let dir = tempfile::tempdir().unwrap();
        let url = origin.replacen("https://", "http://", 1) + "?signature=secret";
        let error = run(&storage, remove(&url), dir.path()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert!(error.message.contains("needs https://"));
        assert!(!error.message.contains("signature"));
        assert!(proxy.seen.lock().unwrap().connects.is_empty());
        assert_eq!(direct_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn put_get_and_remove_move_exact_bytes() {
        let payload = b"\0\xffvolume bytes".to_vec();
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/put"))
            .and(header("x-test", "yes"))
            .and(body_bytes(payload.clone()))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let get = ResponseTemplate::new(200).set_body_bytes(payload.clone());
        mount(&server, "GET", "/get", get).await;
        mount(&server, "DELETE", "/remove", ResponseTemplate::new(200)).await;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, &payload).unwrap();
        // An existing destination ends with exactly the download, even if it was longer.
        let destination = dir.path().join("destination");
        std::fs::write(&destination, b"an older and longer file").unwrap();
        let url = |name: &str| format!("{}/{name}", server.uri());
        let storage = storage(0, None);

        run(
            &storage,
            instruction("PUT", &url("put"), &source),
            dir.path(),
        )
        .await
        .unwrap();
        let get = instruction("GET", &url("get"), &destination);
        run(&storage, get, dir.path()).await.unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), payload);
        run(&storage, remove(&url("remove")), dir.path())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_upload_length_replaces_an_instruction_content_length() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(header("content-length", "7"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let headers = [("Content-Length", "1")];
        let put = instruction_with_headers("PUT", &server.uri(), Some(&source), &headers);
        run(&storage(0, None), put, dir.path()).await.unwrap();
    }

    #[tokio::test]
    async fn an_input_stream_put_uploads_the_input_bytes() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(body_bytes(b"caller bytes".to_vec()))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let put = instruction("PUT", &server.uri(), Path::new("__input_stream__"));
        let storage = storage(0, None);
        let without = storage.transfer_state(Some(VolumeOptions::default()));
        let error = without
            .complete(Ok(Some(put.clone())), true)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        let bytes = Bytes::from(b"caller bytes".to_vec());
        let options = VolumeOptions::default().with_input_bytes(bytes.clone());
        let with = storage.transfer_state(Some(options));
        with.complete(Ok(Some(put)), true).await.unwrap();
        // The finished transfer no longer holds the upload.
        assert!(bytes.is_unique());
    }

    #[tokio::test]
    async fn a_failed_get_into_a_new_file_leaves_no_file() {
        let server = MockServer::start().await;
        mount(&server, "GET", "/", ResponseTemplate::new(500)).await;
        let dir = tempfile::tempdir().unwrap();
        let get = instruction("GET", &server.uri(), &dir.path().join("new"));
        run(&storage(0, None), get, dir.path()).await.unwrap_err();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_gzip_encoded_download_is_written_decoded() {
        // gzip of "decoded content".
        const GZIP: [u8; 35] = [
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03, 0x4b, 0x49, 0x4d, 0xce,
            0x4f, 0x49, 0x4d, 0x51, 0x48, 0xce, 0xcf, 0x2b, 0x49, 0xcd, 0x2b, 0x01, 0x00, 0x6d,
            0xf0, 0x83, 0xb2, 0x0f, 0x00, 0x00, 0x00,
        ];
        let server = MockServer::start().await;
        let get = ResponseTemplate::new(200)
            .insert_header("content-encoding", "gzip")
            .set_body_bytes(GZIP.to_vec());
        mount(&server, "GET", "/", get).await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("destination");
        let get = instruction("GET", &server.uri(), &destination);
        run(&storage(0, None), get, dir.path()).await.unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"decoded content");
    }

    #[tokio::test]
    async fn a_failed_instruction_read_is_not_kept_for_the_execution() {
        let server = MockServer::start().await;
        mount(&server, "DELETE", "/", ResponseTemplate::new(200)).await;
        let dir = tempfile::tempdir().unwrap();
        let state = state(&storage(0, None), dir.path());
        let read = state.complete(Err(Error::network_error()), true).await;
        assert!(read.is_err());
        state
            .complete(Ok(Some(remove(&server.uri()))), true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn storage_failures_keep_local_files_and_report_storage_details() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(404)
                    .insert_header("x-amz-request-id", "request-1")
                    .set_body_string(
                        "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>",
                    ),
            )
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing");
        std::fs::write(&existing, b"old").unwrap();
        let missing = dir.path().join("missing");
        let storage = storage(0, None);
        for destination in [&existing, &missing] {
            let get = instruction("GET", &server.uri(), destination);
            let error = run(&storage, get, dir.path()).await.unwrap_err();
            assert_eq!(
                error.error_code.as_deref(),
                Some("VOLUME_STORAGE_HTTP_ERROR")
            );
            assert_eq!(error.http_status, Some(404));
            assert_eq!(
                error.message,
                "Volume storage request failed: HTTP 404; RequestId: request-1; \
                 Code: NoSuchKey; Message: gone"
            );
        }
        assert_eq!(std::fs::read(&existing).unwrap(), b"old");
        assert!(!missing.exists());
    }

    #[tokio::test]
    async fn a_remove_answered_with_not_found_succeeds_only_when_allowed() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let storage = storage(0, None);
        for remove_not_found_is_success in [true, false] {
            let options = VolumeOptions::new(Vec::new(), remove_not_found_is_success);
            let result = storage
                .transfer_state(Some(options))
                .complete(Ok(Some(remove(&server.uri()))), true)
                .await;
            assert_eq!(result.is_ok(), remove_not_found_is_success);
        }
    }

    #[tokio::test]
    async fn only_transient_storage_failures_are_retried() {
        let server = MockServer::start().await;
        Mock::given(path("/flaky"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(path("/flaky"))
            .respond_with(ResponseTemplate::new(200).set_body_string("recovered"))
            .mount(&server)
            .await;
        let denied = ResponseTemplate::new(403);
        mount(&server, "GET", "/denied", denied).await;
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("destination");
        let storage = storage(1, None);
        let flaky = instruction("GET", &format!("{}/flaky", server.uri()), &destination);
        run(&storage, flaky, dir.path()).await.unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"recovered");
        let denied = instruction("GET", &format!("{}/denied", server.uri()), &destination);
        let error = run(&storage, denied, dir.path()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::PermissionDenied);
    }

    #[tokio::test]
    async fn a_redirect_fails_without_being_followed() {
        let server = MockServer::start().await;
        let see_other = ResponseTemplate::new(303).insert_header("location", "/object");
        mount(&server, "PUT", "/", see_other).await;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let put = instruction("PUT", &server.uri(), &source);
        let error = run(&storage(0, None), put, dir.path()).await.unwrap_err();
        assert_eq!(error.http_status, Some(303));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn storage_connections_apply_the_session_revocation_policy() {
        let storage = Storage::new(
            HttpClientConfig::default(),
            Some(false),
            RetryConfig::default(),
            None,
            tokio::runtime::Handle::current(),
        );
        let unsupported = crate::client::http::revocation_unsupported_message(
            cfg!(windows),
            cfg!(feature = "tls-rustls"),
        );
        assert_eq!(
            storage.client().await.err().map(|error| error.message),
            unsupported.map(String::from)
        );
    }

    #[tokio::test]
    async fn idle_limit_fails_stalled_transfers_but_not_slow_ones() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, vec![b'x'; 16 * 1024 * 1024]).unwrap();
        let destination = dir.path().join("destination");
        // (operation, scheme, bytes the peer trickles before stalling, idle limit in ms,
        // expected to finish). Zero sets no limit. The peer never answers a TLS
        // handshake, so the https row stalls connection setup.
        for (operation, scheme, sent, limit, finishes) in [
            ("GET", "http", 15, 500, true),
            ("GET", "http", 15, 0, true),
            ("GET", "http", 1, 500, false),
            ("PUT", "http", 0, 500, false),
            ("GET", "https", 0, 500, false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("{scheme}://{}", listener.local_addr().unwrap());
            let peer = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                if sent > 0 {
                    assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 15\r\n\r\n")
                        .await
                        .unwrap();
                    for _ in 0..sent {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        socket.write_all(b"x").await.unwrap();
                    }
                }
                std::future::pending::<()>().await;
                drop(socket);
            });
            let local = if operation == "PUT" {
                &source
            } else {
                &destination
            };
            let transfer = instruction(operation, &url, local);
            let storage = storage(0, Some(Duration::from_millis(limit)));
            let result = run(&storage, transfer, dir.path()).await;
            peer.abort();
            if finishes {
                result.unwrap();
                assert_eq!(std::fs::read(&destination).unwrap(), vec![b'x'; 15]);
            } else {
                let error = result.unwrap_err();
                assert_eq!(
                    error.error_code.as_deref(),
                    Some("VOLUME_STORAGE_NETWORK_ERROR"),
                    "{operation}"
                );
                assert!(error.message.contains("made no progress"), "{operation}");
            }
        }
    }

    #[tokio::test]
    async fn storage_error_reports_a_failed_upload_read_as_local() {
        let server = MockServer::start().await;
        let body = reqwest::Body::wrap_stream(futures::stream::once(async {
            Err::<Bytes, _>(local_error(std::io::ErrorKind::Other.into(), "source"))
        }));
        let client =
            DatabricksHttpClient::storage_client(&HttpClientConfig::default(), None).unwrap();
        let error = client
            .put(server.uri())
            .body(body)
            .send()
            .await
            .unwrap_err();
        let strategy =
            RetryStrategy::for_request(RequestType::CloudFetchDownload, &RetryConfig::default());
        let error = storage_error(error, &strategy);
        assert_eq!(error.error_code.as_deref(), Some("VOLUME_LOCAL_FILE_ERROR"));
        assert!(!error.retryable);
    }

    #[test]
    fn local_paths_must_resolve_inside_an_allowed_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        let outside = dir.path().join("outside");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let roots = [root.clone()];
        let not_allowed = |path: PathBuf, roots: &[PathBuf]| {
            allowed_path(&path, roots)
                .unwrap_err()
                .error_code
                .as_deref()
                == Some("VOLUME_PATH_NOT_ALLOWED")
        };
        assert!(allowed_path(&root.join("new"), &roots).is_ok());
        assert!(not_allowed(outside.join("file"), &roots));
        assert!(not_allowed(root.join("../outside/file"), &roots));
        assert!(not_allowed(root.join("file"), &[]));
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            symlink(&outside, root.join("out")).unwrap();
            assert!(not_allowed(root.join("out/file"), &roots));
            symlink(&root, outside.join("in")).unwrap();
            assert!(allowed_path(&outside.join("in/file"), &roots).is_ok());
            symlink(root.join("missing"), root.join("dangling")).unwrap();
            assert_eq!(
                allowed_path(&root.join("dangling"), &roots)
                    .unwrap_err()
                    .code,
                ErrorCode::NotFound
            );
        }
    }

    #[cfg(unix)]
    fn mkfifo(path: &Path) {
        assert!(std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap()
            .success());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn a_get_writes_into_a_pipe_whose_reader_arrives_later() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("content"))
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("fifo");
        mkfifo(&fifo);
        let reader = async {
            requested(&server).await;
            let fifo = fifo.clone();
            tokio::task::spawn_blocking(move || std::fs::read(fifo).unwrap())
                .await
                .unwrap()
        };
        let get = instruction("GET", &server.uri(), &fifo);
        let storage = storage(0, None);
        let (result, content) = tokio::join!(run(&storage, get, dir.path()), reader);
        result.unwrap();
        assert_eq!(content, b"content");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn a_get_writes_into_a_character_device() {
        let server = MockServer::start().await;
        mount(
            &server,
            "GET",
            "/",
            ResponseTemplate::new(200).set_body_string("content"),
        )
        .await;
        let get = instruction("GET", &server.uri(), Path::new("/dev/null"));
        run(&storage(0, None), get, Path::new("/dev"))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn a_get_into_a_pipe_without_a_reader_stops_at_the_idle_limit() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("content"))
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("fifo");
        mkfifo(&fifo);
        let get = instruction("GET", &server.uri(), &fifo);
        let storage = storage(0, Some(Duration::from_millis(300)));
        let started = Instant::now();
        let error = run(&storage, get, dir.path()).await.unwrap_err();
        // It waited for a reader before giving up.
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(error.local_error.unwrap().raw_os_error, Some(libc::ENXIO));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn a_stalled_pipe_reader_stops_the_transfer_without_a_retry() {
        use std::os::unix::fs::OpenOptionsExt;
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 1 << 20]))
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("fifo");
        mkfifo(&fifo);
        let stalled = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        // A small pipe buffer makes the first write stall partway.
        #[cfg(target_os = "linux")]
        assert!(
            unsafe {
                libc::fcntl(
                    std::os::fd::AsRawFd::as_raw_fd(&stalled),
                    libc::F_SETPIPE_SZ,
                    4096,
                )
            } >= 0
        );
        let get = instruction("GET", &server.uri(), &fifo);
        let storage = storage(2, Some(Duration::from_millis(300)));
        let error = run(&storage, get, dir.path()).await.unwrap_err();
        assert!(
            error.message.contains("made no progress"),
            "{}",
            error.message
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        drop(stalled);
    }

    #[tokio::test]
    async fn a_download_cut_off_mid_body_is_retried_into_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peer = tokio::spawn({
            let accepted = Arc::clone(&accepted);
            async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
                        .await
                        .unwrap();
                }
            }
        });
        let get = instruction("GET", &url, &dir.path().join("file"));
        run(&storage(2, None), get, dir.path()).await.unwrap_err();
        peer.abort();
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(!dir.path().join("file").exists());
    }

    #[tokio::test]
    async fn local_failures_happen_before_any_storage_request() {
        let server = MockServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let url = format!("{}/object?signature=secret", server.uri());
        let storage = storage(0, None);
        let missing = dir.path().join("missing");
        let no_parent = dir.path().join("no-dir/file");
        for (operation, local) in [("PUT", &missing), ("GET", &no_parent)] {
            let transfer = instruction(operation, &url, local);
            let error = run(&storage, transfer, dir.path()).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::NotFound, "{operation}");
            assert_eq!(error.error_code.as_deref(), Some("VOLUME_LOCAL_FILE_ERROR"));
            assert!(!error.message.contains("secret"), "{operation}");
            let details = error.local_error.unwrap();
            assert_eq!(details.kind, std::io::ErrorKind::NotFound, "{operation}");
            #[cfg(unix)]
            assert_eq!(details.raw_os_error, Some(libc::ENOENT), "{operation}");
            assert_eq!(details.path, local.to_str().unwrap(), "{operation}");
        }
        for operation in ["PUT", "GET"] {
            let transfer = instruction(operation, &url, dir.path());
            let error = run(&storage, transfer, dir.path()).await.unwrap_err();
            let local = error.local_error.unwrap();
            assert_eq!(local.kind, std::io::ErrorKind::IsADirectory, "{operation}");
            #[cfg(unix)]
            assert_eq!(local.raw_os_error, Some(libc::EISDIR), "{operation}");
        }
        // A PUT needs the source's length, so it refuses a pipe without opening it.
        #[cfg(unix)]
        {
            let fifo = dir.path().join("fifo");
            mkfifo(&fifo);
            let put = instruction("PUT", &url, &fifo);
            let error = run(&storage, put, dir.path()).await.unwrap_err();
            assert_eq!(error.error_code.as_deref(), Some("VOLUME_LOCAL_FILE_ERROR"));
        }
        #[cfg(unix)]
        if !privileged() {
            use std::os::unix::fs::PermissionsExt;
            let locked = dir.path().join("locked");
            std::fs::create_dir(&locked).unwrap();
            std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o555)).unwrap();
            let new = locked.join("new");
            let get = instruction("GET", &url, &new);
            let error = run(&storage, get, dir.path()).await.unwrap_err();
            std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o755)).unwrap();
            let details = error.local_error.unwrap();
            assert_eq!(details.raw_os_error, Some(libc::EACCES));
            assert_eq!(details.path, new.to_str().unwrap());
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn an_existing_file_in_a_folder_that_refuses_files_is_still_replaced() {
        use std::os::unix::fs::PermissionsExt;
        if privileged() {
            return;
        }
        let server = MockServer::start().await;
        mount(
            &server,
            "GET",
            "/",
            ResponseTemplate::new(200).set_body_string("new"),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing");
        std::fs::write(&existing, b"old content").unwrap();
        std::fs::set_permissions(dir.path(), PermissionsExt::from_mode(0o555)).unwrap();
        let get = instruction("GET", &server.uri(), &existing);
        let result = run(&storage(0, None), get, dir.path()).await;
        std::fs::set_permissions(dir.path(), PermissionsExt::from_mode(0o755)).unwrap();
        result.unwrap();
        assert_eq!(std::fs::read(&existing).unwrap(), b"new");
    }

    #[tokio::test]
    async fn a_cancel_while_a_download_is_put_in_place_lets_it_finish() {
        let body = vec![b'x'; 32 << 20];
        let server = MockServer::start().await;
        let get = ResponseTemplate::new(200).set_body_bytes(body.clone());
        mount(&server, "GET", "/", get).await;
        let dir = tempfile::tempdir().unwrap();
        // An existing empty file changes length only once the download is copied into it.
        let destination = dir.path().join("destination");
        std::fs::write(&destination, b"").unwrap();
        let state = state(&storage(0, None), dir.path());
        let watcher = {
            let (state, destination) = (Arc::clone(&state), destination.clone());
            std::thread::spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(30);
                while std::fs::metadata(&destination).map_or(0, |m| m.len()) == 0
                    && Instant::now() < deadline
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                state.cancel();
            })
        };
        let get = instruction("GET", &server.uri(), &destination);
        state.complete(Ok(Some(get)), true).await.unwrap();
        watcher.join().unwrap();
        assert_eq!(std::fs::read(&destination).unwrap().len(), body.len());
    }

    #[tokio::test]
    async fn cancelled_or_abandoned_transfers_do_not_run_again() {
        for abandon in [false, true] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_string("new")
                        .set_delay(Duration::from_secs(30)),
                )
                .expect(1)
                .mount(&server)
                .await;
            let dir = tempfile::tempdir().unwrap();
            let destination = dir.path().join("destination");
            std::fs::write(&destination, b"old").unwrap();
            let get = instruction("GET", &server.uri(), &destination);
            let state = state(&storage(0, None), dir.path());
            let requested = requested(&server);
            tokio::time::timeout(Duration::from_secs(10), async {
                let transfer = state.complete(Ok(Some(get.clone())), true);
                if abandon {
                    tokio::select! {
                        result = transfer => panic!("transfer finished early: {result:?}"),
                        () = requested => {}
                    }
                } else {
                    let (result, ()) = tokio::join!(transfer, async {
                        requested.await;
                        state.cancel();
                    });
                    assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
                }
            })
            .await
            .unwrap();
            let repeated = state.complete(Ok(Some(get)), true).await.unwrap_err();
            assert_eq!(repeated.code, ErrorCode::Cancelled, "abandon={abandon}");
            assert_eq!(std::fs::read(&destination).unwrap(), b"old");
        }
    }

    #[tokio::test]
    async fn uploads_are_chunked_and_each_read_covers_the_whole_source() {
        let payload: Vec<u8> = (0..3 * UPLOAD_CHUNK + 1).map(|i| i as u8).collect();
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, &payload).unwrap();
        let file = Upload::File {
            file: Arc::new(std::fs::File::open(&source).unwrap()),
            length: payload.len() as u64,
            name: "source".into(),
        };
        let bytes = Upload::Bytes(payload.clone().into());
        let joined = |chunks: &[Bytes]| chunks.iter().flat_map(|c| c.to_vec()).collect::<Vec<_>>();
        for upload in [Local::Upload(file), Local::Upload(bytes)] {
            // A retry starts a new read while an earlier one may still be open.
            let (mut first, length) = upload.upload().unwrap();
            let head = first.try_next().await.unwrap().unwrap();
            let (second, _) = upload.upload().unwrap();
            let second: Vec<Bytes> = second.try_collect().await.unwrap();
            let mut rest: Vec<Bytes> = first.try_collect().await.unwrap();
            rest.insert(0, head);
            assert_eq!(length, payload.len() as u64);
            assert_eq!(second.len(), 4);
            assert_eq!(joined(&second), payload);
            assert_eq!(joined(&rest), payload);
        }
    }

    #[test]
    fn instructions_must_be_one_well_formed_row() {
        let removed = Instruction::decode(&remove("https://storage")).unwrap();
        assert!(matches!(removed.operation, Operation::Remove));
        let valid = instruction("GET", "https://storage", Path::new("/tmp/file"));
        assert_eq!(
            Instruction::decode(&valid).unwrap().headers["x-test"],
            "yes"
        );
        let replace = |name: &str, value: &str| {
            let schema = valid.schema();
            RecordBatch::try_from_iter(schema.fields().iter().zip(valid.columns()).map(
                |(field, column)| {
                    let column = if field.name() == name {
                        Arc::new(StringArray::from(vec![value])) as ArrayRef
                    } else {
                        Arc::clone(column)
                    };
                    (field.name().clone(), column)
                },
            ))
            .unwrap()
        };
        let json = Instruction::decode(&replace("headers", r#"{"x-test":"yes"}"#)).unwrap();
        assert_eq!(json.headers["x-test"], "yes");
        let blank = Instruction::decode(&replace("headers", " ")).unwrap();
        assert!(blank.headers.is_empty());
        let invalid = [
            arrow_select::concat::concat_batches(&valid.schema(), [&valid, &valid]).unwrap(),
            valid.project(&[0, 1, 2]).unwrap(),
            replace("operation", "COPY"),
            replace("headers", "not json"),
            replace("localFile", ""),
        ];
        for batch in invalid {
            assert_eq!(
                Instruction::decode(&batch)
                    .err()
                    .unwrap()
                    .error_code
                    .as_deref(),
                Some("VOLUME_INVALID_INSTRUCTION")
            );
        }
    }
}
