use anyhow::Context;
use futures::stream::{self, StreamExt};
use indicatif::ProgressBar;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, IF_RANGE,
    RANGE,
};
use reqwest::StatusCode;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::lock::OutputLock;
use crate::naming::file_name_from_url;
use crate::progress::Progress;
use crate::retry::{HttpStatusError, VerificationFailed};
use crate::route::{is_refusal, ChunkRoute, Step};
use crate::state::{DownloadState, RemoteIdentity, STATE_VERSION};
use crate::verifier::{LengthVerifier, Verifier, VerifyOutcome};

use serde::{Deserialize, Serialize, Serializer};

// --- Summary System ---
/// Represents the final status of a download job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DownloadStatus {
    /// The file was downloaded in this session (retries included).
    Downloaded,
    /// The download reused chunks a previous run left on disk:
    /// [`DownloadSummary::resumed_bytes`] is then above 0.
    Resumed,
    /// The file already existed and was complete, so it was skipped.
    Skipped,
    /// The file was downloaded because force mode was enabled.
    Forced,
    /// The download failed after all retries.
    Failed,
}

/// A summary report for a completed download task.
/// Contains metadata about what was done, how long it took, and where it is.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadSummary {
    /// The URL of the job, as given (before redirects). Empty in logs written before this field
    /// existed.
    #[serde(default)]
    pub url: String,
    /// The final absolute path of the downloaded file.
    pub file_path: PathBuf,
    /// The total size of the file in bytes, if known.
    #[serde(rename = "size")]
    pub total_size: Option<u64>,
    /// How long the download took (wall time), from the first attempt, waits between attempts
    /// included. The checks of the last attempt are not counted.
    #[serde(
        serialize_with = "serialize_duration_as_ms",
        rename = "duration_ms",
        deserialize_with = "deserialize_duration_from_ms"
    )]
    pub duration: Duration,
    /// The outcome of the operation.
    pub status: DownloadStatus,
    /// Whether verification was performed and passed.
    pub verified: bool,
    /// Number of retries attempted.
    pub retries: u32,
    /// Bytes already on disk from a previous run when this download resumed from its saved
    /// state (status [`DownloadStatus::Resumed`]); 0 otherwise.
    #[serde(default)]
    pub resumed_bytes: u64,
    /// Why a saved state was discarded, when one was (for example, the remote file changed):
    /// the download then started over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discarded_state: Option<String>,
    /// Error message if failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn serialize_duration_as_ms<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_u128(duration.as_millis())
}

fn deserialize_duration_from_ms<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let ms = u64::deserialize(deserializer)?;
    Ok(Duration::from_millis(ms))
}

/// A human-readable report of the download: status, file, size, time, verification and
/// speed, on several lines (`println!("{summary}")`).
impl std::fmt::Display for DownloadSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let file_size_display = match self.total_size {
            Some(len) => {
                let mb = len as f64 / 1024.0 / 1024.0;
                if mb > 1024.0 {
                    format!("{:.2} GB", mb / 1024.0)
                } else {
                    format!("{:.2} MB", mb)
                }
            }
            None => "Unknown".to_string(),
        };

        writeln!(f, "\nDownload Summary:")?;
        writeln!(f, "-----------------")?;
        writeln!(f, "Status: {:?}", self.status)?;
        writeln!(
            f,
            "File:   {}",
            self.file_path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
        )?;
        writeln!(f, "URL:    {}", self.url)?;
        writeln!(f, "Size:   {}", file_size_display)?;
        writeln!(f, "Time:   {:.2?}", self.duration)?;
        writeln!(
            f,
            "Verify: {}",
            if self.verified { "Passed" } else { "Skipped" }
        )?;

        if self.resumed_bytes > 0 {
            writeln!(
                f,
                "Resumed: {} bytes from a previous run",
                self.resumed_bytes
            )?;
        }
        if let Some(reason) = &self.discarded_state {
            writeln!(f, "Saved state discarded: {}", reason)?;
        }
        if let Some(len) = self.total_size {
            if self.duration.as_secs_f64() > 0.0 && self.status != DownloadStatus::Skipped {
                // Only the bytes downloaded now: resumed ones were already on disk.
                let downloaded = len.saturating_sub(self.resumed_bytes);
                let speed_mbps =
                    (downloaded as f64 / 1024.0 / 1024.0) / self.duration.as_secs_f64();
                writeln!(f, "Speed:  {:.2} MiB/s", speed_mbps)?;
            }
        }
        write!(f, "-----------------")
    }
}

/// How many bytes a chunk receives between two updates of the state: what a chunk cancelled by
/// the failure of another one loses at most.
const RECORD_BYTES: u64 = 1 << 20;

/// Counts the bytes that have reached the file.
///
/// tokio's `File` may still hold a write in flight after `write_all` returns, and reports its
/// error later: only a flush tells that the bytes are written.
struct CountingWriter<W> {
    inner: W,
    /// Written before the last flush.
    written: u64,
    /// Handed to `inner` since.
    pending: u64,
}

impl<W: AsyncWrite + Unpin> CountingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            written: 0,
            pending: 0,
        }
    }

    async fn write(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.inner.write_all(data).await?;
        self.pending += data.len() as u64;
        Ok(())
    }

    fn pending(&self) -> u64 {
        self.pending
    }

    /// Returns the number of bytes written since the start, once they all are.
    async fn flush(&mut self) -> std::io::Result<u64> {
        self.inner.flush().await?;
        self.written += std::mem::take(&mut self.pending);
        Ok(self.written)
    }
}

// --- Job & Task Architecture ---

/// A segment request was answered with `200 OK` and the whole file: either the server
/// ignores `Range` although HEAD advertised `Accept-Ranges: bytes`, or the file changed
/// since the download started (the `If-Range` validator no longer matches).
#[derive(Debug, thiserror::Error)]
#[error("server sent the whole file instead of a range (status 200)")]
struct RangeIgnored;

/// Whether the local file is already the remote one: same size and, when the server gives
/// `Last-Modified`, the same modification time, which a previous download set (like
/// `wget -N`). Without `Last-Modified`, the size alone decides.
fn is_already_downloaded(
    existing: Option<&std::fs::Metadata>,
    len: u64,
    remote: &RemoteIdentity,
) -> bool {
    let Some(meta) = existing else {
        return false;
    };
    if meta.len() != len {
        return false;
    }
    match remote.last_modified_time() {
        None => true,
        Some(remote_time) => meta
            .modified()
            .is_ok_and(|local_time| same_second(local_time, remote_time)),
    }
}

/// Compares two times to the second: HTTP dates have no sub-second part.
fn same_second(a: SystemTime, b: SystemTime) -> bool {
    let secs = |t: SystemTime| t.duration_since(UNIX_EPOCH).map(|d| d.as_secs()).ok();
    secs(a).is_some() && secs(a) == secs(b)
}

/// Defines parameters for a single file download.
#[derive(Clone)]
pub struct DownloadJob {
    /// The source URL.
    pub url: String,
    /// The optional destination path. If None, derived from URL filename.
    pub output_path: Option<PathBuf>,
    /// A list of verifiers to run after download completes.
    pub verifiers: Vec<Arc<dyn Verifier>>,
    /// Extra request headers, such as `Authorization` for an API: `(name, value)` pairs, sent
    /// with every request of the download (`HEAD`, and every `GET`). Never written to logs,
    /// summaries or the saved state. A redirect to another host drops `Authorization` and
    /// `Cookie`, not the other headers.
    pub headers: Vec<(String, String)>,
}

impl DownloadJob {
    /// The path the file is written to: `output_path`, or else the file name taken from the
    /// URL (see [`file_name_from_url`]), relative to the current directory.
    pub fn resolved_output_path(&self) -> PathBuf {
        self.output_path
            .clone()
            .unwrap_or_else(|| PathBuf::from(file_name_from_url(&self.url)))
    }
}

/// `path` with `suffix` added to its file name: `dir/a.gz` and `.part` give `dir/a.gz.part`.
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

/// Removes the file at `path`, if there is one.
async fn remove_if_exists(path: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(path).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Moves a download that riprendi 0.1 left unfinished to the current layout. That version wrote
/// straight into the final path: a version 1 state means that the file there is partial.
async fn migrate_v1_layout(
    output_path: &Path,
    part_path: &Path,
    state_path: &Path,
) -> anyhow::Result<()> {
    // For a file name without extension, 0.1 named the state `<file>..riprendi`.
    let mut old_state_path = state_path.to_path_buf();
    if !state_path.exists() && output_path.extension().is_none() {
        old_state_path = with_suffix(output_path, "..riprendi");
    }
    // An unreadable state is dealt with (discarded) when the download loads it.
    let Ok(Some(mut state)) = DownloadState::load_from_file(&old_state_path).await else {
        return Ok(());
    };
    if state.version != 1 {
        return Ok(());
    }
    if output_path.exists() {
        tokio::fs::rename(output_path, part_path)
            .await
            .context("Failed to rename the partial file")?;
    }
    state.version = STATE_VERSION;
    state.save_to_file(state_path).await?;
    if old_state_path != state_path {
        tokio::fs::remove_file(&old_state_path).await?;
    }
    Ok(())
}

impl std::fmt::Debug for DownloadJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadJob")
            .field("url", &self.url)
            .field("output_path", &self.output_path)
            .field("verifiers", &format!("{} verifiers", self.verifiers.len()))
            // Names only: values may be secrets.
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

/// A builder for constructing [`DownloadJob`]s cleanly.
pub struct DownloadJobBuilder {
    url: String,
    output_path: Option<PathBuf>,
    output_dir: Option<PathBuf>,
    verifiers: Vec<Arc<dyn Verifier>>,
    headers: Vec<(String, String)>,
}

impl DownloadJobBuilder {
    /// Start building a job for the given URL.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            output_path: None,
            output_dir: None,
            verifiers: Vec::new(),
            headers: Vec::new(),
        }
    }

    /// Add a request header, such as `("Authorization", "Bearer <token>")`: see
    /// [`DownloadJob::headers`]. A name or value that is not a valid header fails the download
    /// at once, without retries.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Set an explicit output path.
    pub fn output_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.output_path = Some(path.into());
        self
    }

    /// Set an explicit output directory.
    ///
    /// The filename will be automatically derived from the URL and appended to this directory,
    /// which must exist.
    /// If `output_path` is also set, this value is ignored (and a warning is printed).
    pub fn output_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.output_dir = Some(path.into());
        self
    }

    /// Add a verifier to the chain (e.g. SHA256, Gzip check).
    ///
    /// Multiple verifiers can be added; they will be executed in order.
    pub fn add_verifier(mut self, verifier: Arc<dyn Verifier>) -> Self {
        self.verifiers.push(verifier);
        self
    }

    /// Consume the builder and return the `DownloadJob`.
    pub fn build(self) -> DownloadJob {
        let final_path = if let Some(path) = self.output_path {
            if self.output_dir.is_some() {
                tracing::warn!(
                    url = %self.url,
                    "both `output_path` and `output_dir` are set: using `output_path`"
                );
            }
            Some(path)
        } else if let Some(dir) = self.output_dir {
            Some(dir.join(file_name_from_url(&self.url)))
        } else {
            None
        };

        DownloadJob {
            url: self.url,
            output_path: final_path,
            verifiers: self.verifiers,
            headers: self.headers,
        }
    }
}

/// Represents the active execution context of a download.
/// Holds references to shared resources (semaphore, client) and specific job details.
/// What the attempts of one [`Session::execute`](crate::Session::execute) call learn about
/// resuming, kept across its retries.
///
/// A retry reloads the state the failed attempt saved: that is not a resume from a previous
/// run, so only the first state loaded that this session did not write counts as one.
#[derive(Debug, Default)]
pub(crate) struct ResumeTracker {
    /// A state from a previous run was reused, and is still the basis of the download.
    pub resumed: bool,
    /// Bytes that state recorded, unfinished chunks included.
    pub resumed_bytes: u64,
    /// Why a saved state was discarded, if one was (the first reason found).
    pub discarded_state: Option<String>,
    /// A state written or taken over by this session exists: loading it is a retry.
    pub state_owned: bool,
    /// The bytes recorded in the state when the download last made progress.
    pub high_water: u64,
    /// The current attempt raised `high_water` (see [`ResumeTracker::record_progress`]): its failure does not count against the
    /// retries in a row. `high_water` only goes back to 0 when a complete file fails its
    /// checks and is downloaded again, which happens once: a download that keeps failing ends.
    pub progressed: bool,
    /// The file already under the final name failed the checks: it must be downloaded, not
    /// skipped again. It stays there until the new file has passed them.
    pub existing_invalid: bool,
    /// Held from the first look at the files on disk to the end of the call, waits between the
    /// attempts included.
    pub output_lock: Option<OutputLock>,
}

impl ResumeTracker {
    /// The state now records `recorded` bytes, after a chunk was completed or received more data.
    ///
    /// Progress is a completed chunk, or [`RECORD_BYTES`] more, whatever the number of attempts
    /// they took. Fewer bytes do not count: a server that cuts every response after a few bytes
    /// would be asked again and again.
    fn record_progress(&mut self, recorded: u64, completed: bool) {
        let minimum = if completed { 1 } else { RECORD_BYTES };
        if recorded >= self.high_water + minimum {
            self.high_water = recorded;
            self.progressed = true;
        }
    }

    /// The bytes of the previous run are not reused after all, for `reason`.
    fn forget_resume(&mut self, reason: &str) {
        if self.resumed {
            self.resumed = false;
            self.resumed_bytes = 0;
            self.discarded_state
                .get_or_insert_with(|| reason.to_string());
        }
    }
}

/// Sends `request`, and sends it again at once if the connection closed before any response.
///
/// This happens when the server closes a keep-alive connection just as the client reuses it:
/// nothing is wrong with the server, and failing the attempt would cancel the other chunks and
/// wait for nothing. Once only: if it happens again, the attempt fails and is retried later.
/// `HEAD` and `GET` can be repeated safely. Timeouts and failures to connect are not resent.
async fn send(request: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
    let again = request.try_clone();
    match (request.send().await, again) {
        (Err(e), Some(again)) if e.is_request() && !e.is_timeout() && !e.is_connect() => {
            tracing::debug!("connection closed before the response: sending the request again");
            again.send().await
        }
        (result, _) => result,
    }
}

/// Checks that a `206` response carries bytes `start` to `end` of a file of `total` bytes,
/// according to its `Content-Range`.
///
/// The header is compared when it can be read: some servers leave it out. A range that stops
/// before `end` is allowed (RFC 9110, 15.3.7): what it holds is kept, and the rest is asked again.
fn check_content_range(
    headers: &HeaderMap,
    start: u64,
    end: u64,
    total: u64,
) -> anyhow::Result<()> {
    let Some(value) = headers.get(CONTENT_RANGE).and_then(|v| v.to_str().ok()) else {
        return Ok(());
    };
    let Some((first, last, size)) = parse_content_range(value) else {
        tracing::debug!(value, "unreadable Content-Range ignored");
        return Ok(());
    };
    anyhow::ensure!(
        first == start && last <= end,
        "the server sent another range than the one requested: asked for bytes {start}-{end}, got {value:?}"
    );
    anyhow::ensure!(
        size.is_none_or(|size| size == total),
        "the file changed on the server: expected {total} bytes, got {value:?}"
    );
    Ok(())
}

/// Reads `bytes <first>-<last>/<size>`. The size is `None` when the server gives `*`.
fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let (unit, rest) = value.trim().split_once(' ')?;
    let (range, size) = rest.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let size = match size.trim() {
        "*" => None,
        size => Some(size.parse().ok()?),
    };
    unit.eq_ignore_ascii_case("bytes").then_some((
        first.trim().parse().ok()?,
        last.trim().parse().ok()?,
        size,
    ))
}

/// Opens or creates the file at `path` and gives it `len` bytes, so that segments can be written
/// at their offsets. `truncate` drops its content first; otherwise it is kept, for a resume.
async fn preallocate(path: &Path, len: u64, truncate: bool) -> anyhow::Result<()> {
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(truncate)
        .open(path)
        .await
        .context("Failed to open file")?;
    file.set_len(len).await.context("Failed to set file length")
}

pub struct DownloadTask {
    pub job: DownloadJob,
    pub client: reqwest::Client,
    pub global_semaphore: Arc<Semaphore>,
    pub concurrency_limit: usize,
    pub chunk_size: u64,
    pub pb: Option<ProgressBar>,
    pub status_signal: Arc<tokio::sync::Mutex<DownloadStatus>>,
    pub save_state_interval: Duration,
    pub force: bool,
    pub(crate) tracker: Arc<std::sync::Mutex<ResumeTracker>>,
    /// The job's headers, checked (see [`check_job`]).
    pub(crate) headers: HeaderMap,
}

/// Checks what can be checked of a job before any request, and returns its headers: the URL can
/// be requested, and the output path can receive a file.
pub(crate) async fn check_job(job: &DownloadJob) -> anyhow::Result<HeaderMap> {
    let url = reqwest::Url::parse(&job.url).map_err(|e| anyhow::anyhow!("invalid URL: {e}"))?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https"),
        "invalid URL: {}:// is not supported, only http:// and https://",
        url.scheme()
    );

    let path = job.resolved_output_path();
    // The final rename would fail, after the whole download.
    if tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_dir()) {
        anyhow::bail!("{} is a directory", path.display());
    }
    // An empty parent is the current directory. Other errors than a missing directory (a network
    // share that does not answer) may pass: the download will tell.
    if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        match tokio::fs::metadata(dir).await {
            Ok(meta) if !meta.is_dir() => anyhow::bail!("{} is not a directory", dir.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                anyhow::bail!("output directory {} does not exist", dir.display())
            }
            _ => {}
        }
    }
    job_headers(job)
}

/// The job's headers as a `HeaderMap`, or the error naming the invalid one (its value is not
/// shown: it may be a secret).
fn job_headers(job: &DownloadJob) -> anyhow::Result<HeaderMap> {
    let mut map = HeaderMap::new();
    for (name, value) in &job.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| anyhow::anyhow!("invalid header name {name:?}"))?;
        let mut header_value = HeaderValue::from_str(value)
            .map_err(|_| anyhow::anyhow!("invalid value for header {name:?}"))?;
        // Kept out of any debug output of the HTTP stack.
        header_value.set_sensitive(true);
        map.append(header_name, header_value);
    }
    Ok(map)
}

impl DownloadTask {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        job: DownloadJob,
        client: reqwest::Client,
        global_semaphore: Arc<Semaphore>,
        concurrency_limit: usize,
        chunk_size: u64,
        pb: Option<ProgressBar>,
        save_state_interval: Duration,
        force: bool,
        tracker: Arc<std::sync::Mutex<ResumeTracker>>,
        headers: HeaderMap,
    ) -> Self {
        Self {
            job,
            client,
            global_semaphore,
            concurrency_limit,
            chunk_size,
            pb,
            status_signal: Arc::new(tokio::sync::Mutex::new(if force {
                DownloadStatus::Forced
            } else {
                DownloadStatus::Downloaded
            })),
            save_state_interval,
            force,
            tracker,
            headers,
        }
    }

    /// Executes the download task.
    ///
    /// This method manages the entire download lifecycle:
    /// 1. HEAD request to determine file size and capabilities.
    /// 2. File pre-allocation and checking existing state.
    /// 3. Decision between segmented vs single-threaded strategy.
    /// 4. Execution of the download loop, into `<file>.part`.
    /// 5. Post-download verification.
    /// 6. Renaming to the final path: a file there is complete and has passed its checks, even
    ///    if the process is killed at any point.
    pub async fn run(self) -> anyhow::Result<DownloadSummary> {
        let start_time = std::time::Instant::now();
        let url = self.job.url.clone();

        // 1. HEAD request: size, range support and identity of the remote file. It counts
        // against the connection limit like any other request: a batch of many files must not
        // open a connection per file at once.
        let head_resp = {
            let _permit = self.global_semaphore.acquire().await?;
            send(self.client.head(&url).headers(self.headers.clone()))
                .await
                .map_err(reqwest::Error::without_url)
                .context("Failed HEAD request")?
        };
        // A transient error (408, 429, 5xx) fails the attempt, to be retried: falling back to
        // a single GET would give up the resume of a large file for a passing overload.
        let head_status = head_resp.status();
        if head_status.is_server_error()
            || head_status == StatusCode::REQUEST_TIMEOUT
            || head_status == StatusCode::TOO_MANY_REQUESTS
        {
            return Err(
                HttpStatusError::new("HEAD request", head_status, head_resp.headers()).into(),
            );
        }
        // Another error status on HEAD is not fatal: some servers refuse HEAD (405) but serve
        // GET. Its headers describe the error page, not the file, so they are ignored and the
        // download falls back to a single GET, whose status decides.
        let head_ok = head_status.is_success();

        let content_length = head_resp
            .headers()
            .get(CONTENT_LENGTH)
            .filter(|_| head_ok)
            .and_then(|val| val.to_str().ok())
            .and_then(|val| val.parse::<u64>().ok());

        if content_length.is_none() {
            let warning = if head_ok {
                "server did not send Content-Length: downloading without resume".to_string()
            } else {
                format!(
                    "HEAD request returned {}: downloading without resume",
                    head_resp.status()
                )
            };
            self.warn(&warning);
        }

        let accept_ranges = head_ok
            && head_resp
                .headers()
                .get(ACCEPT_RANGES)
                .map(|val| val == "bytes")
                .unwrap_or(false);

        let remote = if head_ok {
            RemoteIdentity::from_headers(head_resp.headers())
        } else {
            RemoteIdentity::default()
        };

        // 2. Determine Output Path
        let output_path = self.job.resolved_output_path();
        let part_path = with_suffix(&output_path, ".part");
        let state_path = with_suffix(&output_path, ".riprendi");
        // Not across the `await`: the guard of the tracker cannot be.
        let locked = self.tracker.lock().unwrap().output_lock.is_some();
        if !locked {
            let lock = OutputLock::acquire(with_suffix(&output_path, ".riprendi.lock")).await?;
            self.tracker.lock().unwrap().output_lock = Some(lock);
        }
        migrate_v1_layout(&output_path, &part_path, &state_path).await?;

        // 3. Inspect the existing file, without creating or truncating it yet: if the
        // download fails before any data arrives (e.g. 404), the disk must stay untouched.
        let existing = match tokio::fs::metadata(&output_path).await {
            Ok(meta) => Some(meta),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).context("Failed to read existing file metadata"),
        };
        if let Some(pb) = &self.pb {
            if let Some(len) = content_length {
                pb.set_length(len);
            }
        }

        // A file already there is the remote one, unless a previous attempt found it invalid.
        let already_downloaded = !self.force
            && !self.tracker.lock().unwrap().existing_invalid
            && content_length
                .is_some_and(|len| is_already_downloaded(existing.as_ref(), len, &remote));

        // 4. Download Strategy Selection
        match content_length {
            Some(len) if accept_ranges && len > self.chunk_size => {
                // STRATEGY: Segmented Download (Multi-thread, Resumable)
                // Force mode ignores any existing file, and any state a previous run saved.
                if self.force && !self.tracker.lock().unwrap().state_owned {
                    remove_if_exists(&state_path).await?;
                }
                let state_existed = state_path.exists();
                let part_size = tokio::fs::metadata(&part_path)
                    .await
                    .map_or(0, |meta| meta.len());
                let saved_state = self
                    .load_resumable_state(&state_path, len, &remote, part_size)
                    .await?;

                if let Some(state) = saved_state {
                    // CASE A: the saved state describes this exact download -> resume.
                    {
                        let mut tracker = self.tracker.lock().unwrap();
                        if !tracker.state_owned {
                            // Left by a previous run: this session resumes it, unless that run
                            // was killed before it saved anything (nothing to reuse).
                            tracker.resumed_bytes = state.recorded_bytes();
                            tracker.high_water = tracker.resumed_bytes;
                            tracker.resumed = tracker.resumed_bytes > 0;
                            tracker.state_owned = true;
                        }
                    }
                    preallocate(&part_path, len, false).await?;
                    let state = Arc::new(tokio::sync::Mutex::new(state));
                    self.download_segmented_or_single(&part_path, len, state, &state_path)
                        .await?;
                } else if !state_existed && already_downloaded {
                    // CASE B: no state and the file is already the remote one -> skip.
                    // (A leftover state means that a download meant to replace it was started.)
                    *self.status_signal.lock().await = DownloadStatus::Skipped;
                    if let Some(pb) = &self.pb {
                        pb.finish_with_message("Already downloaded (Verifying...)");
                    }
                } else {
                    // CASE C: fresh start.
                    // 1. Create & Save Initial State
                    let mut state =
                        DownloadState::new(len, self.chunk_size, remote.clone(), self.origin());
                    state.save_to_file(&state_path).await?;
                    self.tracker.lock().unwrap().state_owned = true;

                    // 2. Preallocate
                    preallocate(&part_path, len, true).await?;

                    // 3. Run
                    let state = Arc::new(tokio::sync::Mutex::new(state));
                    self.download_segmented_or_single(&part_path, len, state, &state_path)
                        .await?;
                }
            }
            _ => {
                // FALLBACK / SMALL FILES
                // Single stream download. No resume: the file is rewritten from scratch by
                // `download_single`, once the GET response is known to be successful.
                if already_downloaded {
                    *self.status_signal.lock().await = DownloadStatus::Skipped;
                    if let Some(pb) = &self.pb {
                        pb.finish_with_message("Already downloaded (Verifying...)");
                    }
                } else {
                    self.download_single(&part_path, &state_path).await?;
                }
            }
        }

        // 5. Verification, of the `.part` file unless the download was skipped. The state is kept
        // until the checks pass: a run killed here leaves a complete `.part` file, which the next
        // run only has to check.
        let duration = start_time.elapsed();
        let skipped = *self.status_signal.lock().await == DownloadStatus::Skipped;
        if skipped {
            // Nothing is written any more: other processes may check the same file.
            self.tracker.lock().unwrap().output_lock = None;
        }
        let checked_path = if skipped { &output_path } else { &part_path };
        let mut verified = false;

        // Standard Check: LengthVerifier (Mandatory if content_length known)
        if let Some(expected_len) = content_length {
            let verifier = LengthVerifier::new(expected_len);
            if let VerifyOutcome::Invalid(reason) =
                verifier.verify(checked_path, &Progress::hidden()).await?
            {
                self.discard_invalid(checked_path, &state_path, skipped)
                    .await;
                return Err(VerificationFailed {
                    check: "Length",
                    reason,
                }
                .into());
            }
        }

        // Custom Checks (Gzip, etc.)
        if !self.job.verifiers.is_empty() {
            if let Some(pb) = &self.pb {
                pb.set_message("Verifying...");
            }

            let progress = Progress::new(self.pb.clone());
            for verifier in &self.job.verifiers {
                if let VerifyOutcome::Invalid(reason) =
                    verifier.verify(checked_path, &progress).await?
                {
                    self.discard_invalid(checked_path, &state_path, skipped)
                        .await;
                    return Err(VerificationFailed {
                        check: "Custom",
                        reason,
                    }
                    .into());
                }
            }
            verified = true;
        }

        let mut status = self.status_signal.lock().await.clone();
        let (resumed, resumed_bytes, discarded_state) = {
            let tracker = self.tracker.lock().unwrap();
            (
                tracker.resumed,
                tracker.resumed_bytes,
                tracker.discarded_state.clone(),
            )
        };
        if resumed && status == DownloadStatus::Downloaded {
            status = DownloadStatus::Resumed;
        }

        // 6. Stamp the file with the server's modification time, so that the next run can tell
        // it is already downloaded (see `is_already_downloaded`), then give it its final name.
        if !skipped {
            if let Some(remote_time) = remote.last_modified_time() {
                let path = part_path.clone();
                tokio::task::spawn_blocking(move || {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)?
                        .set_modified(remote_time)
                })
                .await?
                .context("Failed to set the file modification time")?;
            }
            tokio::fs::rename(&part_path, &output_path)
                .await
                .context("Failed to rename the downloaded file to its final name")?;
            remove_if_exists(&state_path).await?;
        }

        if let Some(pb) = &self.pb {
            if verified {
                pb.finish_with_message("Verified");
            } else {
                match status {
                    DownloadStatus::Forced => pb.finish_with_message("Forced"),
                    DownloadStatus::Skipped => pb.finish_with_message("Skipped"),
                    _ => pb.finish_with_message("Downloaded"),
                }
            }
        }

        Ok(DownloadSummary {
            url: self.job.url.clone(),
            file_path: output_path,
            total_size: content_length,
            duration,
            status,
            verified,
            retries: 0,
            resumed_bytes: if resumed { resumed_bytes } else { 0 },
            discarded_state,
            error: None,
        })
    }

    /// Deals with a file that failed a check, so that the next attempt downloads it from scratch.
    ///
    /// A `.part` file is deleted, with the state that describes it: nothing of a previous run is
    /// reused after all. A file under the final name (`skipped`) is never deleted: the check
    /// itself may be wrong, such as a hash badly copied.
    async fn discard_invalid(&self, path: &Path, state_path: &Path, skipped: bool) {
        if skipped {
            self.tracker.lock().unwrap().existing_invalid = true;
            return;
        }
        let _ = tokio::fs::remove_file(path).await;
        let _ = tokio::fs::remove_file(state_path).await;
        self.tracker
            .lock()
            .unwrap()
            .forget_resume("the resumed file failed its checks");
    }

    /// Performs a simple single-threaded download for non-resumable or small files.
    ///
    /// A request that is refused leaves the disk untouched, so that a segmented download left by
    /// a previous run can still resume. Once the server sends the file, `path` is rewritten and
    /// the state goes; a failure then deletes the partial file, as nothing can resume from it.
    async fn download_single(&self, path: &Path, state_path: &Path) -> anyhow::Result<()> {
        // Acquire 1 permit for the whole download
        let _permit = self.global_semaphore.acquire().await?;

        let request = self.client.get(&self.job.url).headers(self.headers.clone());
        let response = send(request)
            .await
            .map_err(reqwest::Error::without_url)
            .context("Failed GET request")?;
        if !response.status().is_success() {
            return Err(
                HttpStatusError::new("GET request", response.status(), response.headers()).into(),
            );
        }
        remove_if_exists(state_path).await?;
        let result = self.write_body(response, path).await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(path).await;
        }
        result
    }

    /// Writes the body of `response` into a new file at `path`.
    async fn write_body(&self, mut response: reqwest::Response, path: &Path) -> anyhow::Result<()> {
        let mut file = tokio::fs::File::create(path)
            .await
            .context("Failed to create file")?;
        if let Some(pb) = &self.pb {
            // The file starts over, and so does the bar of a failed attempt.
            pb.set_position(0);
        }

        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            let len = chunk.len() as u64;
            file.write_all(&chunk).await?;
            if let Some(pb) = &self.pb {
                pb.inc(len);
            }
        }

        file.flush().await?;
        Ok(())
    }

    /// Loads the saved state if the download can resume from it: the state must describe
    /// this exact download (format version, sizes, remote file identity) and the partial
    /// file must still hold every byte recorded. Any other state file is
    /// deleted with a warning, so that a stale state never marks unwritten bytes as done.
    async fn load_resumable_state(
        &self,
        state_path: &Path,
        total_len: u64,
        remote: &RemoteIdentity,
        part_size: u64,
    ) -> anyhow::Result<Option<DownloadState>> {
        let origin = self.origin();
        let reason = match DownloadState::load_from_file(state_path).await {
            Ok(None) => return Ok(None),
            Ok(Some(state)) if !state.matches(total_len, self.chunk_size, remote, &origin) => {
                "it does not match this download (size, chunk size or remote file changed)"
                    .to_string()
            }
            Ok(Some(state)) if state.recorded_end() > part_size => {
                "the partial file is missing or truncated".to_string()
            }
            Ok(Some(mut state)) => {
                if state.adopt(remote, &origin) {
                    self.warn(&format!(
                        "resuming {} from another server (same size and Last-Modified)",
                        state_path.display()
                    ));
                }
                return Ok(Some(state));
            }
            Err(e) => format!("it is unreadable ({:#})", e),
        };
        self.warn(&format!(
            "discarding {}: {}; restarting from scratch",
            state_path.display(),
            reason
        ));
        self.tracker
            .lock()
            .unwrap()
            .discarded_state
            .get_or_insert(reason);
        tokio::fs::remove_file(state_path).await?;
        Ok(None)
    }

    /// The origin (scheme, host, port) of the job's URL: which server a state comes from.
    fn origin(&self) -> String {
        reqwest::Url::parse(&self.job.url)
            .map(|url| url.origin().ascii_serialization())
            .unwrap_or_else(|_| self.job.url.clone())
    }

    /// Emits a `WARN` tracing event for this download, with the progress bars hidden while it is
    /// written (a subscriber writing to the terminal would otherwise break them).
    fn warn(&self, message: &str) {
        let emit = || tracing::warn!(url = %self.job.url, "{}", message);
        match &self.pb {
            Some(pb) => pb.suspend(emit),
            None => emit(),
        }
    }

    /// Runs the segmented download, and falls back to a single stream if the server
    /// sends the whole file instead of a range (Range ignored, or file changed).
    async fn download_segmented_or_single(
        &self,
        path: &Path,
        total_len: u64,
        state: Arc<tokio::sync::Mutex<DownloadState>>,
        state_path: &Path,
    ) -> anyhow::Result<()> {
        match self
            .download_segmented(path, total_len, state, state_path)
            .await
        {
            Err(e) if e.is::<RangeIgnored>() => {
                self.warn("server sent the whole file instead of a range (Range ignored, or file changed since the download started): falling back to a single stream");
                // The partial state no longer describes anything: the file is rewritten whole.
                remove_if_exists(state_path).await?;
                self.tracker
                    .lock()
                    .unwrap()
                    .forget_resume("the server sent the whole file instead of a range");
                self.download_single(path, state_path).await
            }
            other => other,
        }
    }

    /// Requests bytes `start` to `end` of a file of `total` bytes, and returns the `206` response
    /// with the connection permit it uses.
    ///
    /// The first chunk asks the job's URL. If that redirects, the others go straight to the URL
    /// it led to, until it is refused (a signed URL expires): one chunk then asks the job's URL
    /// again. This is not a retry. An error from the job's URL itself fails the attempt.
    async fn request_chunk(
        &self,
        route: &ChunkRoute,
        (start, end): (u64, u64),
        total: u64,
        if_range: Option<&str>,
    ) -> anyhow::Result<(reqwest::Response, SemaphorePermit<'_>)> {
        let mut permit = self.global_semaphore.acquire().await?;
        loop {
            let step = route.next();
            let (request, target) = match &step {
                Step::Wait => {
                    // Without the permit: other downloads can use the connection meanwhile.
                    drop(permit);
                    route.wait().await;
                    permit = self.global_semaphore.acquire().await?;
                    continue;
                }
                Step::Ask | Step::Direct => {
                    let request = self.client.get(&self.job.url);
                    (request.headers(self.headers.clone()), None)
                }
                Step::Redirected(target) => {
                    let request = self.client.get(target.url.clone());
                    (request.headers(target.headers.clone()), Some(target))
                }
            };
            let mut request = request.header(RANGE, format!("bytes={start}-{end}"));
            // If the file changed since the download started, the server then answers 200
            // with the whole new file instead of a range of it (handled as `RangeIgnored`).
            if let Some(validator) = if_range {
                request = request.header(IF_RANGE, validator);
            }
            let resp = send(request)
                .await
                .map_err(reqwest::Error::without_url)
                .context("Failed to download chunk")?;

            // Only 206 means the server honoured the range. A 200 carries the whole file:
            // writing it at the chunk's offset would corrupt the following segments.
            match (resp.status(), target) {
                (StatusCode::PARTIAL_CONTENT, _) => {
                    check_content_range(resp.headers(), start, end, total)?;
                    if matches!(step, Step::Ask) {
                        route.answered(&self.job.url, &self.headers, resp.url());
                    }
                    return Ok((resp, permit));
                }
                (StatusCode::OK, _) => return Err(RangeIgnored.into()),
                (status, Some(target)) if is_refusal(status) => {
                    tracing::debug!(%status, "kept redirect refused: asking the job's URL again");
                    route.refused(target);
                }
                (status, _) => {
                    return Err(
                        HttpStatusError::new("Chunk download", status, resp.headers()).into(),
                    )
                }
            }
        }
    }

    /// Orchestrates segmented parallel downloads.
    /// Uses bounded concurrency to prevent spawning too many tasks.
    async fn download_segmented(
        &self,
        path: &Path,
        total_len: u64,
        state: Arc<tokio::sync::Mutex<DownloadState>>,
        state_path: &Path,
    ) -> anyhow::Result<()> {
        let chunk_size = self.chunk_size;
        let chunks_count = total_len.div_ceil(chunk_size);

        // Snapshot taken once, to avoid locking inside the loop setup.
        let (received_snapshot, if_range) = {
            let s = state.lock().await;
            if let Some(pb) = &self.pb {
                // Set rather than added: a retry goes on with the bar of the failed attempt.
                pb.set_position(s.recorded_bytes());
            }
            (
                (0..chunks_count).map(|i| s.received(i)).collect::<Vec<_>>(),
                s.remote.if_range().map(str::to_string),
            )
        };

        let save_interval = self.save_state_interval;

        // Bounded number of segment futures in flight, so that a large file split into small
        // chunks does not create them all at once. Twice the connection limit keeps a segment
        // ready to take each permit as soon as one is released.
        let max_concurrent_tasks = std::cmp::max(self.concurrency_limit * 2, 32);

        let route = ChunkRoute::new();
        let tasks = stream::iter(0..chunks_count).map(|i| {
            let start = i * chunk_size;
            let end = std::cmp::min(start + chunk_size - 1, total_len - 1);

            let expected = end - start + 1;
            let already_received = received_snapshot[i as usize];

            let route = &route;
            let path_clone = path.to_path_buf();
            let pb_clone = self.pb.clone();
            let state_clone = state.clone();
            let state_path_clone = state_path.to_path_buf();
            let if_range = if_range.clone();
            let tracker = self.tracker.clone();

            // Plain futures rather than `tokio::spawn`: when one segment fails, dropping the
            // stream cancels the others, so no detached task keeps writing into the file
            // while a retry or the single-stream fallback rewrites it.
            async move {
                if already_received == expected {
                    return Ok::<(), anyhow::Error>(());
                }

                let start = start + already_received;
                // The permit is held until the chunk is written.
                let (resp, _permit) = self
                    .request_chunk(route, (start, end), total_len, if_range.as_deref())
                    .await?;

                // Each segment opens its own handle, so segments write at their offsets independently.
                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&path_clone)
                    .await
                    .context("Failed to open file for chunk")?;

                file.seek(std::io::SeekFrom::Start(start)).await?;
                let mut file = CountingWriter::new(file);

                // Records what the file holds of this chunk, and saves the state if the save
                // interval has elapsed.
                let record = |written: u64| {
                    let (state, state_path) = (&state_clone, &state_path_clone);
                    let tracker = &tracker;
                    async move {
                        let mut s = state.lock().await;
                        let completed = s.record(i, already_received + written);
                        tracker
                            .lock()
                            .unwrap()
                            .record_progress(s.recorded_bytes(), completed);
                        if s.last_saved.elapsed() >= save_interval {
                            s.save_to_file(state_path).await?;
                        }
                        anyhow::Ok(())
                    }
                };

                let mut received = already_received;
                let mut last_recorded = Instant::now();
                let mut stream = resp.bytes_stream();
                let ended = loop {
                    let chunk_data = match stream.next().await {
                        None => break Ok(()),
                        Some(Err(e)) => break Err(e.without_url()),
                        Some(Ok(chunk_data)) => chunk_data,
                    };
                    let len = chunk_data.len() as u64;
                    // Never write past the segment: that would overwrite the next one.
                    if received + len > expected {
                        // Not the range that was asked for: do not trust what came before.
                        state_clone.lock().await.record(i, 0);
                        anyhow::bail!(
                            "Segment {} too long: expected {} bytes, server sent more",
                            i,
                            expected
                        );
                    }
                    file.write(&chunk_data).await?;
                    received += len;
                    if let Some(pb) = &pb_clone {
                        pb.inc(len);
                    }
                    if file.pending() >= RECORD_BYTES || last_recorded.elapsed() >= save_interval {
                        record(file.flush().await?).await?;
                        last_recorded = Instant::now();
                    }
                };
                // Also when the response was cut: the next attempt goes on from there.
                record(
                    file.flush()
                        .await
                        .context("Failed to write chunk to disk")?,
                )
                .await?;
                ended?;
                if received != expected {
                    anyhow::bail!(
                        "Segment {} incomplete: expected {} bytes, received {}",
                        i,
                        expected,
                        received
                    );
                }

                Ok::<(), anyhow::Error>(())
            }
        });

        // Buffer unordered limits the number of concurrent futures being polled
        let mut stream = tasks.buffer_unordered(max_concurrent_tasks);

        while let Some(result) = stream.next().await {
            if let Err(e) = result {
                // Cancels the other segments, and releases the state lock one of them may hold.
                drop(stream);
                // Keep what was recorded since the last save: the retry resumes from there.
                if let Err(save_error) = state.lock().await.save_to_file(state_path).await {
                    self.warn(&format!(
                        "could not save {}: {:#}",
                        state_path.display(),
                        save_error
                    ));
                }
                return Err(e);
            }
        }

        // Every chunk is done: a run killed during the checks resumes from there.
        state.lock().await.save_to_file(state_path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// Like tokio's `File` on a full disk: accepts a write, and reports its failure later.
    struct FailsOnFlush {
        fail: bool,
    }

    impl AsyncWrite for FailsOnFlush {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(data.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(if self.fail {
                Err(std::io::ErrorKind::StorageFull.into())
            } else {
                Ok(())
            })
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn bytes_of_a_failed_write_are_not_counted() {
        let mut file = CountingWriter::new(FailsOnFlush { fail: false });
        file.write(b"12345").await.unwrap();
        assert_eq!(file.flush().await.unwrap(), 5);
        file.inner.fail = true;
        file.write(b"678").await.unwrap();
        assert!(file.flush().await.is_err());
        assert_eq!(file.written, 5);
    }

    #[tokio::test]
    async fn bar_of_a_single_stream_starts_over_with_the_file() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("0123456789"))
            .mount(&server)
            .await;
        let dir = std::env::temp_dir().join("riprendi_single_stream_bar");
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let bar = ProgressBar::hidden();
        let task = DownloadTask::new(
            DownloadJobBuilder::new(server.uri()).build(),
            reqwest::Client::new(),
            Arc::new(Semaphore::new(1)),
            1,
            10,
            Some(bar.clone()),
            Duration::from_secs(5),
            false,
            Default::default(),
            HeaderMap::new(),
        );
        // What a failed attempt left on the bar.
        bar.inc(7);
        task.download_single(&dir.join("f.part"), &dir.join("f.riprendi"))
            .await
            .unwrap();
        assert_eq!(bar.position(), 10);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn content_range_is_compared_with_the_request() {
        let check = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_RANGE, HeaderValue::from_str(value).unwrap());
            check_content_range(&headers, 10, 19, 45)
        };
        for accepted in [
            "bytes 10-19/45",
            "Bytes 10-19/45",
            "bytes 10-19/*",
            "bytes 10-14/45",
            "10-19",
        ] {
            assert!(check(accepted).is_ok(), "{accepted}");
        }
        for refused in [
            "bytes 0-9/45",
            "bytes 11-19/45",
            "bytes 10-20/45",
            "bytes 10-19/46",
        ] {
            assert!(check(refused).is_err(), "{refused}");
        }
        assert!(check_content_range(&HeaderMap::new(), 10, 19, 45).is_ok());
    }

    #[test]
    fn small_gains_add_up_to_progress() {
        let mut tracker = ResumeTracker::default();
        tracker.record_progress(RECORD_BYTES - 1, false);
        assert!(!tracker.progressed);
        tracker.record_progress(RECORD_BYTES, false);
        assert!(std::mem::take(&mut tracker.progressed));
        tracker.record_progress(RECORD_BYTES + 1, false);
        assert!(!tracker.progressed);
        tracker.record_progress(RECORD_BYTES + 2, true);
        assert!(tracker.progressed, "a completed chunk is progress");
    }
}
