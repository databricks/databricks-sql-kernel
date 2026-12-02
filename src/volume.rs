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
//! storage URL, request headers and a local path. This module makes the
//! storage request that row describes.

use crate::client::http::{DatabricksHttpClient, HttpClientConfig};
use crate::client::retry::{calculate_backoff, RequestType, RetryConfig, RetryStrategy};
use crate::kernel_error::{Error, LocalFileError, Result};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use futures::{Stream, StreamExt, TryStreamExt};
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, COOKIE, LOCATION,
    PROXY_AUTHORIZATION, RETRY_AFTER,
};
use reqwest::{Client, Method, Response, StatusCode, Url};
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{watch, OnceCell};
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;

const MAX_REDIRECTS: usize = 10;
const ERROR_BODY_LIMIT: usize = 4096;
const UPLOAD_CHUNK: usize = 256 * 1024;
#[cfg(unix)]
const PIPE_READER_POLL: Duration = Duration::from_millis(50);

/// Caller settings for Volume file transfers, set on
/// [`StatementSpec::volume`](crate::StatementSpec::volume).
///
/// With options set, executing a statement the server answers with a Volume
/// PUT, GET or REMOVE instruction also runs that storage transfer, and the
/// execution fails if the transfer does. Without them, the execution returns
/// the instruction row and moves no file. Either way the instruction row stays
/// readable.
///
/// A PUT reads a regular file, or uploads [`input_bytes`](Self::input_bytes)
/// for `PUT '__input_stream__'`. A GET writes the object's content: a gzip
/// `Content-Encoding` is decoded, because it marks the stored bytes as a
/// compressed form of that content. A GET into a file replaces it only after
/// the download succeeds; a failure while copying into an existing file can
/// leave it partly written. An existing file whose folder refuses a temporary
/// file is written directly, so there a failed or cancelled download can leave
/// it truncated or partly written. On Unix a GET also writes into an existing pipe or
/// character device as the download arrives: a pipe waits for a reader up to
/// the idle limit, and a failure after the first bytes reach it is not retried.
/// Cancelling the execution stops the transfer but cannot undo a PUT or REMOVE
/// that storage already applied. A GET whose download is already being put in
/// place finishes that step; if the call is dropped meanwhile, the step keeps
/// running after the call returns, and later calls for that execution report
/// `Cancelled`.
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
    /// them, even one that fails or is not a Volume PUT.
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

/// Whether `sql` is a Volume PUT, GET or REMOVE, judged by its first keyword
/// after any leading comments.
pub(crate) fn is_volume_command(sql: &str) -> bool {
    let mut rest = sql.trim_start();
    loop {
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(comment) = rest.strip_prefix("/*") {
            rest = comment.split_once("*/").map_or("", |(_, rest)| rest);
        } else {
            break;
        }
        rest = rest.trim_start();
    }
    let keyword = rest
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .next()
        .unwrap_or("");
    ["PUT", "GET", "REMOVE"]
        .iter()
        .any(|command| keyword.eq_ignore_ascii_case(command))
}

/// Storage access shared by a session's Volume transfers.
pub(crate) struct Storage {
    config: HttpClientConfig,
    revocation: Option<bool>,
    client: OnceCell<Client>,
    retry: RetryConfig,
    idle_limit: Option<Duration>,
    cancellation: CancellationToken,
    /// The session's runtime, which runs every transfer.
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
            retry,
            idle_limit: idle_limit.filter(|limit| !limit.is_zero()),
            cancellation: CancellationToken::new(),
            runtime,
        }
    }

    /// State for one execution's transfer. Without options, the execution
    /// transfers nothing. `volume_command` is whether the statement is a Volume
    /// PUT, GET or REMOVE.
    pub(crate) fn transfer_state(
        self: &Arc<Self>,
        mut options: Option<VolumeOptions>,
        volume_command: bool,
    ) -> Arc<VolumeState> {
        let input_bytes = options
            .as_mut()
            .and_then(|options| options.input_bytes.take());
        Arc::new(VolumeState {
            storage: Arc::clone(self),
            options,
            volume_command,
            input_bytes: std::sync::Mutex::new(input_bytes),
            cancellation: self.cancellation.child_token(),
            outcome: OnceCell::new(),
            started: AtomicBool::new(false),
        })
    }

    /// Stops every transfer of the session.
    pub(crate) fn cancel_all(&self) {
        self.cancellation.cancel();
    }

    async fn client(&self) -> Result<&Client> {
        self.client
            .get_or_try_init(|| async {
                DatabricksHttpClient::storage_client(&self.config, self.revocation)
            })
            .await
    }
}

/// Stops a spawned transfer when the call driving it is dropped.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One execution's transfer. Every result stream of the execution shares it,
/// so the transfer runs at most once.
pub(crate) struct VolumeState {
    storage: Arc<Storage>,
    options: Option<VolumeOptions>,
    volume_command: bool,
    /// Taken when the transfer starts, so the upload does not outlive it.
    input_bytes: std::sync::Mutex<Option<Bytes>>,
    cancellation: CancellationToken,
    outcome: OnceCell<Result<()>>,
    /// Set when a transfer starts. A call abandoned mid-transfer caches
    /// nothing, and the transfer must not run again.
    started: AtomicBool,
}

impl VolumeState {
    pub(crate) fn cancel(&self) {
        self.cancellation.cancel();
    }

    /// The outcome for a result the server did not mark as a Volume
    /// operation. A Volume command the caller wants transferred fails rather
    /// than moving no file.
    pub(crate) fn unmarked(&self) -> Result<()> {
        if self.options.is_some() && self.volume_command {
            return Err(invalid(
                "The server did not mark this PUT, GET or REMOVE as a Volume operation, so no file was transferred",
            ));
        }
        Ok(())
    }

    /// Runs the transfer `instruction` describes, once per execution. Without
    /// options it does nothing.
    pub(crate) async fn complete(
        self: &Arc<Self>,
        instruction: Result<Option<RecordBatch>>,
    ) -> Result<()> {
        let Some(options) = &self.options else {
            return Ok(());
        };
        if let Some(outcome) = self.outcome.get() {
            return outcome.clone();
        }
        // Nothing before the transfer is cached: another result stream of the
        // execution may still read the instruction.
        let batch = instruction?.ok_or_else(|| invalid("Missing Volume instruction row"))?;
        let instruction = Instruction::decode(&batch)?;
        self.outcome
            .get_or_init(|| async {
                if self.started.swap(true, Ordering::AcqRel) {
                    return Err(cancelled());
                }
                let input_bytes = self
                    .input_bytes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if matches!(instruction.operation, Operation::Put(None)) && input_bytes.is_none() {
                    return Err(Error::invalid_argument()
                        .message("A Volume PUT of __input_stream__ needs input bytes"));
                }
                // On the session runtime's threads, which kernel-owned runtimes set to
                // block SIGPIPE, a pipe whose reader exits fails the write instead of
                // killing the host.
                let (state, options) = (Arc::clone(self), options.clone());
                let task = self
                    .storage
                    .runtime
                    .spawn(async move { state.transfer(instruction, &options, input_bytes).await });
                let _abort = AbortOnDrop(task.abort_handle());
                let local = tokio::select! {
                    biased;
                    _ = self.cancellation.cancelled() => return Err(cancelled()),
                    joined = task => joined.map_err(|e| {
                        Error::internal().message(format!("Volume transfer failed: {e}"))
                    })??,
                };
                // Putting a download in place cannot be stopped midway, so it runs to the
                // end and the outcome reports the file it left.
                local.publish().await
            })
            .await
            .clone()
    }

    /// Prepares the local side and makes the storage request, returning the
    /// local side for a GET to put its download in place.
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
        let client = self.storage.client().await?;
        let retry = &self.storage.retry;
        let strategy = RetryStrategy::for_request(RequestType::CloudFetchDownload, retry);
        let mut first_failure = None;
        let mut attempt = 0;
        loop {
            let (error, retry_after) = match self
                .attempt(client, &instruction, &local, options, &strategy)
                .await
            {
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

    /// One storage request, following redirects. A failure carries the
    /// response's `Retry-After` value.
    async fn attempt(
        &self,
        client: &Client,
        instruction: &Instruction,
        local: &Local,
        options: &VolumeOptions,
        strategy: &RetryStrategy,
    ) -> std::result::Result<(), (Error, Option<String>)> {
        let method = local.method();
        let mut url = Url::parse(&instruction.url)
            .map_err(|_| (invalid("Invalid Volume storage URL"), None))?;
        let mut headers = instruction.headers.clone();
        for _ in 0..=MAX_REDIRECTS {
            let (progress, mut progressed) = watch::channel(());
            let mut request_headers = headers.clone();
            let mut body = None;
            if let Some((chunks, length)) = local.upload() {
                request_headers.insert(CONTENT_LENGTH, length.into());
                body = Some(reqwest::Body::wrap_stream(chunks.inspect_ok(move |_| {
                    progress.send_replace(());
                })));
            }
            let mut request = client
                .request(method.clone(), url.clone())
                .headers(request_headers);
            if let Some(body) = body {
                request = request.body(body);
            }
            let response = self
                .idle_bounded(&mut progressed, async {
                    request.send().await.map_err(|e| storage_error(e, strategy))
                })
                .await
                .map_err(|e| (e, None))?;
            let location = response.headers().get(LOCATION);
            if let Some(next) = redirect_target(response.status(), location, &url, &method)
                .map_err(|e| (e, None))?
            {
                if (next.scheme(), next.host_str(), next.port_or_known_default())
                    != (url.scheme(), url.host_str(), url.port_or_known_default())
                {
                    for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION] {
                        headers.remove(name);
                    }
                }
                url = next;
                continue;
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
            return Err(self.http_failure(response, strategy).await);
        }
        Err((
            network("Volume storage request was redirected too many times").with_retryable(false),
            None,
        ))
    }

    /// Writes a GET response body to the download's temporary file, or to its
    /// pipe or device. Bytes a pipe or device already took cannot be taken
    /// back, so a failure after the first write is not retried.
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
                | Destination::New { temp: target, .. } => {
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

    /// Runs one read or write, failing if it takes longer than the idle limit.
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

/// The local side of a transfer, prepared before the first storage request.
enum Local {
    Upload(Upload),
    Download(Download),
    Remove,
}

enum Upload {
    /// The validated file, read by offset for each request.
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

/// A GET into a file downloads to `temp` first, so a failed download leaves
/// the file unchanged.
enum Destination {
    /// Overwritten with a copy of `temp`, keeping the file itself. Without
    /// `temp`, because the folder refuses one, the download writes into it.
    Existing {
        file: std::fs::File,
        temp: Option<std::fs::File>,
    },
    /// `temp`, renamed into place after its path is checked against the
    /// allowed roots again.
    New {
        temp: std::fs::File,
        path: tempfile::TempPath,
        requested: PathBuf,
        roots: Vec<PathBuf>,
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
            let mut file = std::fs::File::open(&path).map_err(local_error)?;
            if metadata.len() > 0 {
                return Ok(Local::Upload(Upload::File {
                    file: Arc::new(file),
                    length: metadata.len(),
                    name,
                }));
            }
            // Files such as procfs entries report no size.
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).map_err(local_error)?;
            Ok(Local::Upload(Upload::Bytes(bytes.into())))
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
                    // Opened here rather than by `tempfile`, which hides the OS code of
                    // a failure. A fixed prefix keeps the name within the OS limit.
                    let (temp, path) = tempfile::Builder::new()
                        .prefix(".volume-get-")
                        .make_in(parent, |path| {
                            let mut file = std::fs::OpenOptions::new();
                            file.write(true).create_new(true);
                            // The mode a newly created file gets, rather than owner-only.
                            #[cfg(unix)]
                            std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o666);
                            file.open(path)
                        })
                        .map_err(local_error)?
                        .into_parts();
                    Destination::New {
                        temp,
                        path,
                        requested,
                        roots,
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
                Destination::New {
                    temp,
                    path,
                    requested,
                    roots,
                } => {
                    drop(temp);
                    let destination = allowed_path(&requested, &roots)?;
                    match path.persist_noclobber(&destination) {
                        // Some filesystems support neither a rename that keeps an existing
                        // file nor hard links, so the download is copied instead.
                        Err(error) if error.error.kind() != std::io::ErrorKind::AlreadyExists => {
                            let mut source =
                                std::fs::File::open(&error.path).map_err(local_error)?;
                            let mut file = std::fs::OpenOptions::new()
                                .write(true)
                                .create_new(true)
                                .open(&destination)
                                .map_err(local_error)?;
                            std::io::copy(&mut source, &mut file)
                                .map(drop)
                                .map_err(|e| {
                                    // A failed GET leaves no new file behind.
                                    let _ = std::fs::remove_file(&destination);
                                    local_error(e)
                                })
                        }
                        result => result.map_err(|e| local_error(e.error)),
                    }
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

/// The URL to follow when a response is a redirect the request should take.
fn redirect_target(
    status: StatusCode,
    location: Option<&HeaderValue>,
    url: &Url,
    method: &Method,
) -> Result<Option<Url>> {
    let follow = match status {
        StatusCode::MOVED_PERMANENTLY
        | StatusCode::FOUND
        | StatusCode::TEMPORARY_REDIRECT
        | StatusCode::PERMANENT_REDIRECT => true,
        // A 303 asks for a GET, which would not upload or delete anything.
        StatusCode::SEE_OTHER => method == Method::GET,
        _ => false,
    };
    let Some(location) = location.filter(|_| follow) else {
        return Ok(None);
    };
    let next = location
        .to_str()
        .ok()
        .and_then(|location| url.join(location).ok())
        .ok_or_else(|| {
            network("Volume storage redirect has an invalid location").with_retryable(false)
        })?;
    if url.scheme() == "https" && next.scheme() != "https" {
        return Err(
            network("Volume storage redirect cannot downgrade HTTPS to HTTP").with_retryable(false),
        );
    }
    Ok(Some(next))
}

fn xml_value<'a>(body: &'a str, tag: &str) -> Option<&'a str> {
    let (_, rest) = body.split_once(&format!("<{tag}>"))?;
    let (value, _) = rest.split_once(&format!("</{tag}>"))?;
    (!value.contains(['<', '>'])).then_some(value)
}

/// The requested path with symlinks resolved, if it is inside an allowed root.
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

/// A PUT needs the length a regular file has. A GET also writes into a pipe
/// or character device (see `is_stream`). A directory gets the error the OS
/// gives for reading or writing one.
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

/// A pipe or character device, which a GET writes as the download arrives.
/// Block devices and sockets are refused.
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
    use crate::ErrorCode;
    use arrow_array::builder::{MapBuilder, StringBuilder};
    use arrow_array::StringArray;
    use tokio::io::AsyncReadExt;
    use wiremock::matchers::{body_bytes, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn storage(max_retries: u32, idle_limit: Option<Duration>) -> Arc<Storage> {
        let retry = RetryConfig {
            max_retries,
            min_wait: Duration::ZERO,
            max_wait: Duration::ZERO,
            ..Default::default()
        };
        Arc::new(Storage::new(
            HttpClientConfig::default(),
            None,
            retry,
            idle_limit,
            tokio::runtime::Handle::current(),
        ))
    }

    /// One execution's transfer state with `root` allowed.
    fn state(storage: &Arc<Storage>, root: &Path) -> Arc<VolumeState> {
        storage.transfer_state(
            Some(VolumeOptions::new(vec![root.to_owned()], false)),
            false,
        )
    }

    /// Runs one execution's transfer of `batch` with `root` allowed.
    async fn run(storage: &Arc<Storage>, batch: RecordBatch, root: &Path) -> Result<()> {
        state(storage, root).complete(Ok(Some(batch))).await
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

    /// Returns once `server` has received a request.
    async fn requested(server: &MockServer) {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    }

    /// True when the process can write where permissions say it cannot.
    #[cfg(unix)]
    fn privileged() -> bool {
        unsafe { libc::geteuid() == 0 }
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
        let without = storage.transfer_state(Some(VolumeOptions::default()), false);
        let error = without.complete(Ok(Some(put.clone()))).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        let bytes = Bytes::from(b"caller bytes".to_vec());
        let options = VolumeOptions::default().with_input_bytes(bytes.clone());
        let with = storage.transfer_state(Some(options), false);
        with.complete(Ok(Some(put))).await.unwrap();
        // The finished transfer no longer holds the upload.
        assert!(bytes.is_unique());
    }

    #[tokio::test]
    async fn a_get_into_a_new_file_leaves_only_that_file() {
        let server = MockServer::start().await;
        let get = ResponseTemplate::new(200).set_body_string("content");
        mount(&server, "GET", "/", get).await;
        let dir = tempfile::tempdir().unwrap();
        let created = dir.path().join("created");
        std::fs::write(&created, b"").unwrap();
        // On Unix, a name near the 255-byte limit still leaves room for the
        // temporary file's.
        let new = dir.path().join(if cfg!(unix) {
            "n".repeat(250)
        } else {
            "new".into()
        });
        let get = instruction("GET", &server.uri(), &new);
        run(&storage(0, None), get, dir.path()).await.unwrap();
        assert_eq!(std::fs::read(&new).unwrap(), b"content");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        // It has the mode any newly created file gets, not the temporary file's.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode();
            assert_eq!(mode(&new), mode(&created));
        }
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
        let read = state.complete(Err(Error::network_error())).await;
        assert!(read.is_err());
        state
            .complete(Ok(Some(remove(&server.uri()))))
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
                .transfer_state(Some(options), false)
                .complete(Ok(Some(remove(&server.uri()))))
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
    async fn redirects_keep_the_method_and_body_except_see_other_for_writes() {
        let server = MockServer::start().await;
        for status in [301, 307] {
            Mock::given(method("PUT"))
                .and(path(format!("/put-{status}")))
                .respond_with(ResponseTemplate::new(status).insert_header("location", "/stored"))
                .mount(&server)
                .await;
        }
        Mock::given(method("PUT"))
            .and(path("/stored"))
            .and(body_bytes(b"payload".to_vec()))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(path("/see-other"))
            .respond_with(ResponseTemplate::new(303).insert_header("location", "/object"))
            .mount(&server)
            .await;
        let get = ResponseTemplate::new(200).set_body_string("redirected");
        mount(&server, "GET", "/object", get).await;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let destination = dir.path().join("destination");
        let storage = storage(0, None);
        for status in [301, 307] {
            let put = instruction("PUT", &format!("{}/put-{status}", server.uri()), &source);
            run(&storage, put, dir.path()).await.unwrap();
        }
        let see_other = format!("{}/see-other", server.uri());
        let get = instruction("GET", &see_other, &destination);
        run(&storage, get, dir.path()).await.unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"redirected");
        let put = instruction("PUT", &see_other, &source);
        let error = run(&storage, put, dir.path()).await.unwrap_err();
        assert_eq!(error.http_status, Some(303));
    }

    #[tokio::test]
    async fn a_cross_origin_redirect_drops_credentials() {
        let server = MockServer::start().await;
        let other = MockServer::start().await;
        Mock::given(wiremock::matchers::header_exists("authorization"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&other)
            .await;
        mount(&other, "PUT", "/object", ResponseTemplate::new(200)).await;
        let moved =
            ResponseTemplate::new(307).insert_header("location", format!("{}/object", other.uri()));
        mount(&server, "PUT", "/", moved).await;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"payload").unwrap();
        let headers = [("Authorization", "secret")];
        let put = instruction_with_headers("PUT", &server.uri(), Some(&source), &headers);
        run(&storage(0, None), put, dir.path()).await.unwrap();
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
        let error = Client::new()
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
    fn redirects_cannot_downgrade_https_to_http() {
        let location = HeaderValue::from_static("http://storage/object");
        let error = redirect_target(
            StatusCode::FOUND,
            Some(&location),
            &Url::parse("https://storage/object").unwrap(),
            &Method::GET,
        )
        .unwrap_err();
        assert!(error.message.contains("downgrade"));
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

    #[tokio::test]
    #[cfg(unix)]
    async fn a_new_destination_is_checked_again_when_it_is_created() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("data")
                    .set_delay(Duration::from_millis(300)),
            )
            .mount(&server)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let get = instruction("GET", &server.uri(), &root.join("sub/file"));
        let swap = async {
            requested(&server).await;
            std::fs::rename(root.join("sub"), dir.path().join("moved")).unwrap();
            std::os::unix::fs::symlink(&outside, root.join("sub")).unwrap();
        };
        let storage = storage(0, None);
        let (result, ()) = tokio::join!(run(&storage, get, &root), swap);
        assert_eq!(
            result.unwrap_err().error_code.as_deref(),
            Some("VOLUME_PATH_NOT_ALLOWED")
        );
        assert!(!outside.join("file").exists());
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn put_sources_without_a_usable_size_upload_their_content() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        // procfs files report size 0 but have content.
        let source = Path::new("/proc/self/cmdline");
        let put = instruction("PUT", &server.uri(), source);
        run(&storage(0, None), put, Path::new("/proc"))
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests[0].body, std::fs::read(source).unwrap());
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
        // The reader opens the pipe only after the download has started.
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
                    accepted.fetch_add(1, Ordering::SeqCst);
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
        assert_eq!(accepted.load(Ordering::SeqCst), 3);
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
        // A folder that refuses a new file reports the OS code and the requested path.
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
            assert!(!error.message.contains(".volume-get-"), "{}", error.message);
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
        // An existing empty file changes length only once the download is put in place.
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
        state.complete(Ok(Some(get))).await.unwrap();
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
                let transfer = state.complete(Ok(Some(get.clone())));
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
            let repeated = state.complete(Ok(Some(get))).await.unwrap_err();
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
            // A retry or redirect starts a new read while an earlier one may still be open.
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
        // Headers may also arrive as a JSON object, and a blank string means none.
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
