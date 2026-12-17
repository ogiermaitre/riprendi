use anyhow::Context;
use futures::stream::{self, StreamExt};
use indicatif::ProgressBar;
use reqwest::header::{ACCEPT_RANGES, CONTENT_LENGTH, IF_RANGE, RANGE};
use reqwest::StatusCode;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Semaphore;

use crate::state::{DownloadState, RemoteIdentity};
use crate::verifier::{LengthVerifier, Verifier, VerifyOutcome};

use serde::{Deserialize, Serialize, Serializer};

// --- Summary System ---
/// Represents the final status of a download job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DownloadStatus {
    /// The file was successfully downloaded from scratch or resumed to completion.
    Downloaded,
    /// The file was resumed (distinction currently unused, often folded into Downloaded).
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
    /// The final absolute path of the downloaded file.
    pub file_path: PathBuf,
    /// The total size of the file in bytes, if known.
    #[serde(rename = "size")]
    pub total_size: Option<u64>,
    /// How long the download took (wall time).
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

impl DownloadSummary {
    /// Prints a human-readable summary of the download to stdout.
    ///
    /// Includes inputs like:
    /// - Status (Downloaded/Skipped)
    /// - Metadata (Size, Path)
    /// - Performance (Duration, Speed)
    /// - Verification results
    pub fn print(&self) {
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

        println!("\nDownload Summary:");
        println!("-----------------");
        println!("Status: {:?}", self.status);
        println!(
            "File:   {}",
            self.file_path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
        );
        println!("Size:   {}", file_size_display);
        println!("Time:   {:.2?}", self.duration);

        if self.verified {
            println!("Verify: Passed");
        } else {
            println!("Verify: Skipped");
        }

        if let Some(len) = self.total_size {
            if self.duration.as_secs_f64() > 0.0 && self.status != DownloadStatus::Skipped {
                let speed_mbps = (len as f64 / 1024.0 / 1024.0) / self.duration.as_secs_f64();
                println!("Speed:  {:.2} MiB/s", speed_mbps);
            }
        }
        println!("-----------------");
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
}

impl std::fmt::Debug for DownloadJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadJob")
            .field("url", &self.url)
            .field("output_path", &self.output_path)
            .field("verifiers", &format!("{} verifiers", self.verifiers.len()))
            .finish()
    }
}

/// A builder for constructing [`DownloadJob`]s cleanly.
pub struct DownloadJobBuilder {
    url: String,
    output_path: Option<PathBuf>,
    output_dir: Option<PathBuf>,
    verifiers: Vec<Arc<dyn Verifier>>,
}

impl DownloadJobBuilder {
    /// Start building a job for the given URL.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            output_path: None,
            output_dir: None,
            verifiers: Vec::new(),
        }
    }

    /// Set an explicit output path.
    pub fn output_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.output_path = Some(path.into());
        self
    }

    /// Set an explicit output directory.
    ///
    /// The filename will be automatically derived from the URL and appended to this directory.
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
                eprintln!(
                    "Warning: Both `output_path` and `output_dir` are set for URL '{}'. Using `output_path` and ignoring `output_dir`.",
                    self.url
                );
            }
            Some(path)
        } else if let Some(dir) = self.output_dir {
            let file_name = self.url.split('/').last().unwrap_or("downloaded_file");
            let file_name = if file_name.is_empty() {
                "index.html"
            } else {
                file_name
            };
            Some(dir.join(file_name))
        } else {
            None
        };

        DownloadJob {
            url: self.url,
            output_path: final_path,
            verifiers: self.verifiers,
        }
    }
}

/// Represents the active execution context of a download.
/// Holds references to shared resources (semaphore, client) and specific job details.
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
        }
    }

    /// Executes the download task.
    ///
    /// This method manages the entire download lifecycle:
    /// 1. HEAD request to determine file size and capabilities.
    /// 2. File pre-allocation and checking existing state.
    /// 3. Decision between segmented vs single-threaded strategy.
    /// 4. Execution of the download loop.
    /// 5. Post-download verification.
    pub async fn run(self) -> anyhow::Result<(DownloadSummary, Option<ProgressBar>)> {
        let start_time = std::time::Instant::now();
        let url = self.job.url.clone();

        // 1. Head Request to get info
        // We need content-length to know if we can do segmented download
        let head_resp = self
            .client
            .head(&url)
            .send()
            .await
            .context("Failed HEAD request")?;
        // An error status on HEAD is not fatal: some servers refuse HEAD (405) but serve GET.
        // Its headers describe the error page, not the file, so they are ignored and the
        // download falls back to a single GET, whose status decides.
        let head_ok = head_resp.status().is_success();

        let content_length = head_resp
            .headers()
            .get(CONTENT_LENGTH)
            .filter(|_| head_ok)
            .and_then(|val| val.to_str().ok())
            .and_then(|val| val.parse::<u64>().ok());

        if content_length.is_none() {
            let warning = if head_ok {
                "Warning: Server did not provide Content-Length. Resume capabilities disabled."
                    .to_string()
            } else {
                format!(
                    "Warning: HEAD request returned {}. Resume capabilities disabled.",
                    head_resp.status()
                )
            };
            if let Some(pb) = &self.pb {
                pb.suspend(|| eprintln!("{}", warning));
            } else {
                eprintln!("{}", warning);
            }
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
        let output_path = self.job.output_path.clone().unwrap_or_else(|| {
            let file_name = url.split('/').last().unwrap_or("downloaded_file");
            if file_name.is_empty() {
                PathBuf::from("index.html")
            } else {
                PathBuf::from(file_name)
            }
        });

        // 3. Inspect the existing file, without creating or truncating it yet: if the
        // download fails before any data arrives (e.g. 404), the disk must stay untouched.
        let existing = match tokio::fs::metadata(&output_path).await {
            Ok(meta) => Some(meta),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).context("Failed to read existing file metadata"),
        };
        let current_file_size = existing.as_ref().map_or(0, |meta| meta.len());

        if let Some(pb) = &self.pb {
            if let Some(len) = content_length {
                pb.set_length(len);
            }
        }

        // 4. Download Strategy Selection
        match content_length {
            Some(len) if accept_ranges && len > self.chunk_size => {
                // STRATEGY: Segmented Download (Multi-thread, Resumable)
                // HEAD succeeded with a size and range support: the file can be created now.
                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false) // keep existing data for resume
                    .open(&output_path)
                    .await
                    .context("Failed to open file")?;

                let state_path = output_path.with_extension(format!(
                    "{}{}",
                    output_path
                        .extension()
                        .map(|e| e.to_string_lossy())
                        .unwrap_or_default(),
                    ".reprise"
                ));

                // Force mode ignores any saved state and any existing file.
                if self.force && state_path.exists() {
                    tokio::fs::remove_file(&state_path).await?;
                }
                let state_existed = state_path.exists();
                let saved_state = self
                    .load_resumable_state(&state_path, len, &remote, current_file_size)
                    .await?;

                if let Some(state) = saved_state {
                    // CASE A: the saved state describes this exact download -> resume.
                    if current_file_size < len {
                        file.set_len(len)
                            .await
                            .context("Failed to set file length")?;
                    }
                    let state = Arc::new(tokio::sync::Mutex::new(state));
                    self.download_segmented_or_single(&output_path, len, state, &state_path)
                        .await?;
                } else if !self.force
                    && !state_existed
                    && is_already_downloaded(existing.as_ref(), len, &remote)
                {
                    // CASE B: no state and the file is already the remote one -> skip.
                    // (With a leftover state, a full-size file is a preallocated partial one.)
                    *self.status_signal.lock().await = DownloadStatus::Skipped;
                    if let Some(pb) = &self.pb {
                        pb.finish_with_message("Already downloaded (Verifying...)");
                    }
                } else {
                    // CASE C: fresh start.
                    if current_file_size > 0 {
                        file.set_len(0).await?;
                        file.rewind().await?;
                    }

                    // 1. Create & Save Initial State
                    let mut state = DownloadState::new(len, self.chunk_size, remote.clone());
                    state.save_to_file(&state_path).await?;

                    // 2. Preallocate
                    file.set_len(len)
                        .await
                        .context("Failed to set file length")?;

                    // 3. Run
                    let state = Arc::new(tokio::sync::Mutex::new(state));
                    self.download_segmented_or_single(&output_path, len, state, &state_path)
                        .await?;
                }

                // Cleanup state file on success
                if state_path.exists() {
                    tokio::fs::remove_file(state_path).await?;
                }
            }
            _ => {
                // FALLBACK / SMALL FILES
                // Single stream download. No resume: the file is rewritten from scratch by
                // `download_single`, once the GET response is known to be successful.
                let already_downloaded = !self.force
                    && content_length
                        .is_some_and(|len| is_already_downloaded(existing.as_ref(), len, &remote));

                if already_downloaded {
                    *self.status_signal.lock().await = DownloadStatus::Skipped;
                    if let Some(pb) = &self.pb {
                        pb.finish_with_message("Already downloaded (Verifying...)");
                    }
                } else {
                    self.download_single(&output_path).await?;
                }
            }
        }

        // 5. Verification
        let duration = start_time.elapsed();
        let mut verified = false;

        // Standard Check: LengthVerifier (Mandatory if content_length known)
        if let Some(expected_len) = content_length {
            let verifier = LengthVerifier::new(expected_len);
            if let VerifyOutcome::Invalid(reason) = verifier.verify(&output_path, None).await? {
                // cleanup corrupted file
                let _ = tokio::fs::remove_file(&output_path).await;
                anyhow::bail!("Length verification failed: {}", reason);
            }
        }

        // Custom Checks (Gzip, etc.)
        if !self.job.verifiers.is_empty() {
            if let Some(pb) = &self.pb {
                pb.set_message("Verifying...");
            }

            for verifier in &self.job.verifiers {
                if let VerifyOutcome::Invalid(reason) =
                    verifier.verify(&output_path, self.pb.as_ref()).await?
                {
                    // cleanup corrupted file
                    let _ = tokio::fs::remove_file(&output_path).await;
                    anyhow::bail!("Custom verification failed: {}", reason);
                }
            }
            verified = true;
        }

        let status = self.status_signal.lock().await.clone();

        // Stamp the file with the server's modification time, so that the next run can tell
        // it is already downloaded (see `is_already_downloaded`).
        if status != DownloadStatus::Skipped {
            if let Some(remote_time) = remote.last_modified_time() {
                let path = output_path.clone();
                tokio::task::spawn_blocking(move || {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)?
                        .set_modified(remote_time)
                })
                .await?
                .context("Failed to set the file modification time")?;
            }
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

        Ok((
            DownloadSummary {
                file_path: output_path,
                total_size: content_length,
                duration,
                status,
                verified,
                retries: 0,
                error: None,
            },
            self.pb,
        ))
    }

    /// Performs a simple single-threaded download for non-resumable or small files.
    async fn download_single(&self, path: &Path) -> anyhow::Result<()> {
        // Acquire 1 permit for the whole download
        let _permit = self.global_semaphore.acquire().await?;

        let mut response = self
            .client
            .get(&self.job.url)
            .send()
            .await
            .context("Failed GET request")?;
        if !response.status().is_success() {
            anyhow::bail!("GET request failed with status {}", response.status());
        }
        // Created (and truncated) only now that the response is known to be successful.
        let mut file = tokio::fs::File::create(path)
            .await
            .context("Failed to create file")?;

        while let Some(chunk) = response.chunk().await? {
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
    /// file must still hold every chunk marked as done. Any other state file is
    /// deleted with a warning, so that a stale state never marks unwritten bytes as done.
    async fn load_resumable_state(
        &self,
        state_path: &Path,
        total_len: u64,
        remote: &RemoteIdentity,
        current_file_size: u64,
    ) -> anyhow::Result<Option<DownloadState>> {
        let reason = match DownloadState::load_from_file(state_path).await {
            Ok(None) => return Ok(None),
            Ok(Some(state)) if !state.matches(total_len, self.chunk_size, remote) => {
                "it does not match this download (size, chunk size or remote file changed)"
                    .to_string()
            }
            Ok(Some(state)) if state.completed_end() > current_file_size => {
                "the partial file is missing or truncated".to_string()
            }
            Ok(Some(state)) => return Ok(Some(state)),
            Err(e) => format!("it is unreadable ({:#})", e),
        };
        self.warn(&format!(
            "Warning: discarding {}: {}. Restarting from scratch.",
            state_path.display(),
            reason
        ));
        tokio::fs::remove_file(state_path).await?;
        Ok(None)
    }

    /// Prints a warning to stderr without breaking the progress bar.
    fn warn(&self, message: &str) {
        match &self.pb {
            Some(pb) => pb.suspend(|| eprintln!("{}", message)),
            None => eprintln!("{}", message),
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
                self.warn("Warning: Server sent the whole file instead of a range (Range ignored, or file changed since the download started). Falling back to a single-stream download.");
                if let Some(pb) = &self.pb {
                    pb.set_position(0);
                }
                // The partial state no longer describes anything: the file is rewritten whole.
                if state_path.exists() {
                    tokio::fs::remove_file(state_path).await?;
                }
                self.download_single(path).await
            }
            other => other,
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
        let chunks_count = (total_len + chunk_size - 1) / chunk_size;

        // We snapshot the completed chunks to avoid locking inside the loop setup
        // Snapshot taken once, to avoid locking inside the loop setup. The chunk count was
        // checked when the state was loaded (`DownloadState::matches`).
        let (completed_snapshot, if_range) = {
            let s = state.lock().await;
            (
                s.chunks_completed.clone(),
                s.remote.if_range().map(str::to_string),
            )
        };

        let save_interval = self.save_state_interval;

        // Bounded concurrency to prevent "Spawn Bomb" on large files/small chunks
        // This limits the number of tasks spawned and waiting on the semaphore.
        // We multiply by 2 to ensure we always have pending tasks ready to grab a permit (pipeline saturation).
        let max_concurrent_tasks = std::cmp::max(self.concurrency_limit * 2, 32);

        let tasks = stream::iter(0..chunks_count).map(|i| {
            let start = i * chunk_size;
            let end = std::cmp::min(start + chunk_size - 1, total_len - 1);

            let is_completed = if (i as usize) < completed_snapshot.len() {
                completed_snapshot[i as usize]
            } else {
                false
            };

            // Clone for closure
            let client = self.client.clone();
            let url = self.job.url.clone();
            let semaphore = self.global_semaphore.clone();
            let path_clone = path.to_path_buf();
            let pb_clone = self.pb.clone();
            let state_clone = state.clone();
            let state_path_clone = state_path.to_path_buf();
            let if_range = if_range.clone();

            // Plain futures rather than `tokio::spawn`: when one segment fails, dropping the
            // stream cancels the others, so no detached task keeps writing into the file
            // while a retry or the single-stream fallback rewrites it.
            async move {
                if is_completed {
                    if let Some(pb) = &pb_clone {
                        pb.inc(end - start + 1);
                    }
                    return Ok::<(), anyhow::Error>(());
                }

                // Limit concurrent connections using the global semaphore
                let _permit = semaphore.acquire().await.expect("Semaphore closed");

                let range_header = format!("bytes={}-{}", start, end);
                let mut request = client.get(&url).header(RANGE, range_header);
                // If the file changed since the download started, the server then answers 200
                // with the whole new file instead of a range of it (handled as `RangeIgnored`).
                if let Some(validator) = &if_range {
                    request = request.header(IF_RANGE, validator.as_str());
                }
                let resp = request.send().await.context("Failed to download chunk")?;

                // Only 206 means the server honoured the range. A 200 carries the whole file:
                // writing it at `start` would corrupt the following segments.
                match resp.status() {
                    StatusCode::PARTIAL_CONTENT => {}
                    StatusCode::OK => return Err(RangeIgnored.into()),
                    status => anyhow::bail!("Chunk download failed with status {}", status),
                }

                // Open file for each chunk (thread-safe os-level sharing) (potentially expensive but safe)
                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&path_clone)
                    .await
                    .context("Failed to open file for chunk")?;

                file.seek(std::io::SeekFrom::Start(start)).await?;

                let expected = end - start + 1;
                let mut received = 0u64;
                let mut stream = resp.bytes_stream();
                while let Some(item) = stream.next().await {
                    let chunk_data = item?;
                    let len = chunk_data.len() as u64;
                    // Never write past the segment: that would overwrite the next one.
                    if received + len > expected {
                        anyhow::bail!(
                            "Segment {} too long: expected {} bytes, server sent more",
                            i,
                            expected
                        );
                    }
                    file.write_all(&chunk_data).await?;
                    received += len;
                    if let Some(pb) = &pb_clone {
                        pb.inc(len);
                    }
                }
                if received != expected {
                    anyhow::bail!(
                        "Segment {} incomplete: expected {} bytes, received {}",
                        i,
                        expected,
                        received
                    );
                }
                // tokio's `File` may still hold a write in flight after `write_all` returns;
                // dropping it would lose that write's error. Flush before the chunk counts as done.
                file.flush()
                    .await
                    .context("Failed to write chunk to disk")?;

                // Update State atomically-ish
                {
                    let mut s = state_clone.lock().await;
                    if (i as usize) < s.chunks_completed.len() {
                        s.chunks_completed[i as usize] = true;

                        if s.last_saved.elapsed() >= save_interval {
                            s.save_to_file(&state_path_clone).await?;
                        }
                    }
                }

                Ok::<(), anyhow::Error>(())
            }
        });

        // Buffer unordered limits the number of concurrent futures being polled
        let mut stream = tasks.buffer_unordered(max_concurrent_tasks);

        while let Some(result) = stream.next().await {
            result?;
        }

        Ok(())
    }
}
