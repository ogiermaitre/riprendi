use futures::stream::{FuturesUnordered, Stream};
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;

use crate::naming::file_name_from_url;
use crate::retry::{http_status_error, is_permanent, is_verification_failure, RetryPolicy};

/// User-Agent sent when none is configured: `riprendi/<version>`.
pub const DEFAULT_USER_AGENT: &str = concat!("riprendi/", env!("CARGO_PKG_VERSION"));
use crate::task::{DownloadJob, DownloadStatus, DownloadSummary, DownloadTask, ResumeTracker};
use crate::verifier::{Bz2Verifier, GzVerifier, Verifier};

/// The central manager for download operations.
/// Holds shared resources (like the HTTP client and connection semaphore) and configuration
/// that applies to all downloads initiated from it.
pub struct Session {
    /// Reusable HTTP client (internally manages connection pooling).
    pub(crate) client: reqwest::Client,
    /// Global semaphore to limit concurrent TCP connections across all tasks.
    pub(crate) global_semaphore: Arc<Semaphore>,
    /// Limits the downloads in progress at once, if set (see
    /// [`SessionBuilder::max_concurrent_downloads`]).
    pub(crate) download_slots: Option<Arc<Semaphore>>,
    /// Minimum time between two saves of the state file (see [`SessionBuilder::save_state_interval`]).
    pub(crate) save_state_interval: Duration,

    /// Default chunk size for segmented downloads in bytes.
    pub(crate) chunk_size: u64,
    /// Whether to display a progress bar (using `indicatif`).
    pub(crate) show_progress: bool,
    /// Whether to print a summary to stdout after completion.
    pub(crate) show_summary: bool,
    /// Multi-progress bar manager for handling multiple concurrent progress bars.
    pub(crate) multi_progress: Option<MultiProgress>,
    /// The maximum number of concurrent connections allowed globally.
    pub(crate) global_max_connections: usize,
    /// Whether to automatically verify known formats (e.g. gzip) after download.
    pub(crate) verify_formats: bool,
    /// Maximum number of retries in a row without progress, per job.
    pub(crate) retries: u32,
    /// Waits between attempts.
    pub(crate) retry_policy: RetryPolicy,
    /// Whether to force download (overwrite existing files and ignore state).
    pub(crate) force_download: bool,
}

/// Builder for customization of a `Session`.
pub struct SessionBuilder {
    user_agent: String,
    global_max_connections: usize,
    max_concurrent_downloads: usize,
    chunk_size: u64,
    save_state_interval: Duration,
    follow_redirects: bool,
    show_progress: bool,
    show_summary: bool,
    verify_formats: bool,
    retries: u32,
    retry_wait: Duration,
    max_retry_wait: Duration,
    connect_timeout: Duration,
    read_timeout: Duration,
    force_download: bool,
}

/// How long an idle connection is kept for reuse. Shorter than the keep-alive timeout of common
/// servers (5 s for Apache), so that a connection is rarely reused while the server closes it.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(3);

impl Default for SessionBuilder {
    fn default() -> Self {
        Self {
            user_agent: DEFAULT_USER_AGENT.to_string(),
            global_max_connections: 10,
            max_concurrent_downloads: 0,
            chunk_size: 1024 * 1024 * 5, // 5MB default
            save_state_interval: Duration::from_secs(5),
            follow_redirects: true,
            show_progress: false,
            show_summary: false,
            verify_formats: false,
            retries: 5,
            retry_wait: Duration::from_secs(10),
            max_retry_wait: Duration::from_secs(300),
            connect_timeout: Duration::from_secs(30),
            read_timeout: Duration::from_secs(60),
            force_download: false,
        }
    }
}

impl SessionBuilder {
    /// Creates a new `SessionBuilder` with default values.
    ///
    /// # Defaults
    /// - `global_max_connections`: 10
    /// - `max_concurrent_downloads`: 0 (no limit)
    /// - `chunk_size`: 5MB
    /// - `save_state_interval`: 5 s
    /// - `follow_redirects`: true
    /// - `show_progress`: false
    /// - `retries`: 5, `retry_wait`: 10 s, `max_retry_wait`: 300 s
    /// - `connect_timeout`: 30 s, `read_timeout`: 60 s
    /// - `force_download`: false
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the User-Agent header string.
    pub fn user_agent(mut self, ua: impl Into<String>) -> Self {
        self.user_agent = ua.into();
        self
    }

    /// Set the maximum number of concurrent connections allowed globally for this session.
    ///
    /// This semaphore is shared across all downloads initiated by the session.
    pub fn global_max_connections(mut self, max: usize) -> Self {
        self.global_max_connections = max;
        self
    }

    /// Set how many downloads of a batch may be in progress at once (0, the default: no limit).
    ///
    /// Without a limit, every download of a batch starts at once and they share the
    /// connections: all the files progress together, and none is complete before the end of
    /// the batch. With a limit, downloads start in the order of the batch and the first ones
    /// complete first; an interruption leaves at most this many partial files. A download
    /// keeps its place while it waits between two attempts.
    pub fn max_concurrent_downloads(mut self, max: usize) -> Self {
        self.max_concurrent_downloads = max;
        self
    }

    /// Set the chunk size for segmented downloads.
    pub fn chunk_size(mut self, size: u64) -> Self {
        self.chunk_size = size;
        self
    }

    /// Set the minimum time between two saves of the resume state (default 5 s).
    ///
    /// The state is written when the segmented download starts, then when a chunk completes
    /// and at least this long has passed since the last save. An interrupted download
    /// downloads again the chunks completed since the last save.
    pub fn save_state_interval(mut self, interval: Duration) -> Self {
        self.save_state_interval = interval;
        self
    }

    /// Whether to follow HTTP redirects.
    pub fn follow_redirects(mut self, follow: bool) -> Self {
        self.follow_redirects = follow;
        self
    }

    /// Enable visual progress bars suitable for CLI usage.
    pub fn show_progress(mut self, show: bool) -> Self {
        self.show_progress = show;
        self
    }

    /// Enable printing success summaries to stdout.
    pub fn show_summary(mut self, show: bool) -> Self {
        self.show_summary = show;
        self
    }

    /// Enable automatic verification of known formats
    pub fn verify_formats(mut self, verify: bool) -> Self {
        self.verify_formats = verify;
        self
    }

    /// Set how many times in a row a failed download is retried before it is reported as
    /// failed (default 5).
    ///
    /// An attempt that adds completed chunks to the saved state resets the count: a long
    /// download over a flaky connection fails only when it stops making progress. Permanent
    /// errors (404, 410 and other 4xx except 408 and 429, a redirect that is not followed, an
    /// invalid URL, an output directory that is missing or not writable) are not retried.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Set the wait before the first retry (default 10 s). It doubles at each further failure
    /// in a row, up to [`SessionBuilder::max_retry_wait`]. A server's `Retry-After` (on 429 or
    /// 503) lengthens the wait.
    pub fn retry_wait(mut self, wait: Duration) -> Self {
        self.retry_wait = wait;
        self
    }

    /// Set the longest wait between two attempts (default 300 s), `Retry-After` included.
    pub fn max_retry_wait(mut self, wait: Duration) -> Self {
        self.max_retry_wait = wait;
        self
    }

    /// Set the time allowed to open a connection: DNS, TCP and TLS (default 30 s).
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Set how long a request may wait for data, for the response headers or between two
    /// reads of the body (default 60 s). A stalled connection then fails the attempt, which is
    /// retried. There is no limit on the total duration of a request: a large file may take
    /// hours.
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Force download to overwrite existing files and ignore resume state.
    pub fn force_download(mut self, force: bool) -> Self {
        self.force_download = force;
        self
    }

    /// Finalize the builder and create the `Session`.
    ///
    /// Fails if `chunk_size` or `global_max_connections` is 0: a zero chunk size cannot
    /// split a file, and a zero connection limit would make every download wait forever.
    pub fn build(self) -> anyhow::Result<Session> {
        anyhow::ensure!(self.chunk_size > 0, "chunk_size must be greater than 0");
        anyhow::ensure!(
            self.global_max_connections > 0,
            "global_max_connections must be greater than 0"
        );

        let policy = if self.follow_redirects {
            reqwest::redirect::Policy::default()
        } else {
            reqwest::redirect::Policy::none()
        };

        let client = reqwest::Client::builder()
            .user_agent(self.user_agent)
            .redirect(policy)
            .connect_timeout(self.connect_timeout)
            .read_timeout(self.read_timeout)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build()?;

        Ok(Session {
            client,
            global_semaphore: Arc::new(Semaphore::new(self.global_max_connections)),
            download_slots: (self.max_concurrent_downloads > 0)
                .then(|| Arc::new(Semaphore::new(self.max_concurrent_downloads))),
            global_max_connections: self.global_max_connections,
            save_state_interval: self.save_state_interval,

            chunk_size: self.chunk_size,
            show_progress: self.show_progress,
            show_summary: self.show_summary,
            multi_progress: if self.show_progress {
                Some(MultiProgress::new())
            } else {
                None
            },
            verify_formats: self.verify_formats,
            retries: self.retries,
            retry_policy: RetryPolicy {
                retry_wait: self.retry_wait,
                max_retry_wait: self.max_retry_wait,
            },
            force_download: self.force_download,
        })
    }
}

impl Session {
    /// Returns the configured chunk size in bytes.
    pub fn chunk_size(&self) -> u64 {
        self.chunk_size
    }

    /// Returns the interval for saving state.
    pub fn save_state_interval(&self) -> Duration {
        self.save_state_interval
    }

    /// Returns the global maximum number of concurrent connections.
    pub fn global_max_connections(&self) -> usize {
        self.global_max_connections
    }
    /// Executes a fully configured [`DownloadJob`].
    ///
    /// This is the most flexible way to start a download, allowing full control over
    /// verification strategies, output paths, and per-job settings.
    ///
    /// A download that fails after all its retries is returned as `Ok`, with
    /// [`DownloadStatus::Failed`] and the error in the summary: check `summary.status`.
    pub async fn execute(&self, job: DownloadJob) -> anyhow::Result<DownloadSummary> {
        let pb = if self.show_progress {
            let pb = ProgressBar::new(0); // Will set length later
            pb.set_style(ProgressStyle::default_bar()
                .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta}) {msg}")?
                .progress_chars("#>-"));

            if let Some(mp) = &self.multi_progress {
                Some(mp.add(pb))
            } else {
                Some(pb)
            }
        } else {
            None
        };

        // All retries of this call, for the summary.
        let mut attempts = 0;
        // Failures since the last attempt that made progress: this is what `retries` bounds.
        let mut failures_in_a_row = 0;
        // Files that failed their checks: downloaded again once, not more.
        let mut verification_failures = 0;
        let max_retries = self.retries;
        // Held until the download ends, waits between attempts included: a download that
        // fails for a while keeps its place instead of going behind the rest of the batch
        // with its partial file. Taken before the clock starts: waiting for a place is not
        // download time.
        let _slot = match &self.download_slots {
            Some(slots) => Some(slots.acquire().await.expect("semaphore never closed")),
            None => None,
        };
        // What is wrong with the job itself will not get better: fail at once, without retries.
        // Checked once the place is taken: the check reads the disk, and downloads that wait for
        // it before queuing would start out of the batch's order.
        let headers = match crate::task::check_job(&job).await {
            Ok(headers) => headers,
            Err(e) => {
                if let Some(pb) = &pb {
                    pb.finish_and_clear();
                }
                return Ok(self.not_run_summary(&job, format!("{e:#}")));
            }
        };
        // Measured across all attempts, so a failure summary reports the time actually spent.
        let start_time = std::time::Instant::now();
        // Shared by the attempts, so that a retry is not taken for a resume from a previous run.
        let tracker = Arc::new(std::sync::Mutex::new(ResumeTracker::default()));

        loop {
            let previous_attempts = start_time.elapsed();
            let task = DownloadTask::new(
                job.clone(),
                self.client.clone(),
                self.global_semaphore.clone(),
                self.global_max_connections,
                self.chunk_size,
                pb.clone(),
                self.save_state_interval,
                self.force_download,
                tracker.clone(),
                headers.clone(),
            );

            match task.run().await {
                Ok(mut summary) => {
                    summary.retries = attempts;
                    // The task only timed its own attempt.
                    summary.duration += previous_attempts;

                    if self.show_summary {
                        if let Some(mp) = &self.multi_progress {
                            mp.suspend(|| println!("{summary}"));
                        } else {
                            println!("{summary}");
                        }
                    }

                    return Ok(summary);
                }
                Err(e) => {
                    let permanent = is_permanent(&e);
                    let retry_after = http_status_error(&e).and_then(|s| s.retry_after);
                    let progressed = std::mem::take(&mut tracker.lock().unwrap().progressed);
                    let give_up = if is_verification_failure(&e) {
                        // A complete file that fails its checks is not progress. It is
                        // downloaded again from zero: the chunks of that
                        // new download count as progress (`verification_failures` bounds it).
                        tracker.lock().unwrap().high_water = 0;
                        verification_failures += 1;
                        verification_failures > 1
                    } else {
                        if progressed {
                            failures_in_a_row = 0;
                        }
                        permanent
                    };
                    if !give_up && failures_in_a_row < max_retries {
                        attempts += 1;
                        failures_in_a_row += 1;
                        let delay = self.retry_policy.delay(failures_in_a_row, retry_after);
                        let message = format!(
                            "attempt failed ({:#}): retry {}/{} in {:.0?}",
                            e, failures_in_a_row, max_retries, delay
                        );
                        let warn = || tracing::warn!(url = %job.url, "{}", message);
                        match &pb {
                            Some(p) => {
                                p.suspend(warn);
                                p.set_message(format!(
                                    "Retry {}/{} in {:.0?}...",
                                    failures_in_a_row, max_retries, delay
                                ));
                            }
                            None => warn(),
                        }
                        tokio::time::sleep(delay).await;
                        continue;
                    } else {
                        // Max retries reached. Return Failed summary.
                        let fail_summary = DownloadSummary {
                            url: job.url.clone(),
                            file_path: job.resolved_output_path(),
                            total_size: None,
                            duration: start_time.elapsed(),
                            status: DownloadStatus::Failed,
                            verified: false,
                            retries: attempts,
                            resumed_bytes: 0,
                            discarded_state: tracker.lock().unwrap().discarded_state.clone(),
                            // `{:#}` keeps the cause chain ("Failed HEAD request: connection refused").
                            error: Some(format!("{:#}", e)),
                        };

                        if self.show_summary {
                            if let Some(mp) = &self.multi_progress {
                                mp.suspend(|| println!("Download Failed: {:?}", e));
                            } else {
                                println!("Download Failed: {:?}", e);
                            }
                        }

                        // Final failures are reported as `Ok` with `DownloadStatus::Failed`, not `Err`,
                        // so that callers get a summary (retries, error) to log, e.g. in a `SessionLog`.
                        // Callers must check `summary.status`.
                        return Ok(fail_summary);
                    }
                }
            }
        }
    }

    /// Executes multiple jobs concurrently, respecting the global connection limit.
    ///
    /// Jobs that would write to the same file are not run concurrently: the first job for a path
    /// runs, and each later one is returned as `Ok` with [`DownloadStatus::Failed`] and an error
    /// naming the URL that owns the path. Results are in the order of `jobs`.
    pub async fn execute_all(
        &self,
        jobs: Vec<DownloadJob>,
    ) -> Vec<anyhow::Result<DownloadSummary>> {
        futures::future::join_all(self.batch(jobs)).await
    }

    /// Like [`Session::execute_all`], but yields each result as soon as its job ends, in
    /// completion order. Use [`DownloadSummary::url`] to tell the results apart.
    ///
    /// Jobs start when the stream is first polled. Jobs rejected because another job of the batch
    /// owns their path come first.
    pub fn execute_stream(
        &self,
        jobs: Vec<DownloadJob>,
    ) -> impl Stream<Item = anyhow::Result<DownloadSummary>> + '_ {
        self.batch(jobs).collect::<FuturesUnordered<_>>()
    }

    /// One future per job of a batch: the job itself, or its rejection when an earlier job of
    /// the batch writes to the same file.
    fn batch(
        &self,
        jobs: Vec<DownloadJob>,
    ) -> impl Iterator<Item = impl Future<Output = anyhow::Result<DownloadSummary>> + '_> + '_ {
        let conflicts = output_path_conflicts(&jobs);
        jobs.into_iter()
            .zip(conflicts)
            .map(move |(job, conflict)| async move {
                match conflict {
                    Some(error) => Ok(self.not_run_summary(&job, error)),
                    None => self.execute(job).await,
                }
            })
    }

    /// The summary of a job that was not run: another job of the batch owns its path, or its
    /// URL, headers or output path cannot be used.
    fn not_run_summary(&self, job: &DownloadJob, error: String) -> DownloadSummary {
        if self.show_summary {
            let print = || println!("Download Failed: {}", error);
            match &self.multi_progress {
                Some(mp) => mp.suspend(print),
                None => print(),
            }
        }
        DownloadSummary {
            url: job.url.clone(),
            file_path: job.resolved_output_path(),
            total_size: None,
            duration: Duration::ZERO,
            status: DownloadStatus::Failed,
            verified: false,
            retries: 0,
            resumed_bytes: 0,
            discarded_state: None,
            error: Some(error),
        }
    }

    /// Helper to download a single URL to an optional path (convenience wrapper).
    ///
    /// This constructs a default [`DownloadJob`] from the arguments and executes it.
    ///
    /// # Arguments
    /// * `url` - The target URL.
    /// * `output_path` - Optional local path. If `None`, derived from the URL's file name.
    pub async fn download(
        &self,
        url: String,
        output_path: Option<PathBuf>,
    ) -> anyhow::Result<DownloadSummary> {
        self.execute(self.job(url, output_path)).await
    }

    /// The job [`Session::download`] runs: the URL, the output path, and the session's format
    /// verifiers chosen by file name. Add verifiers to it (such as a [`HashVerifier`]) before
    /// passing it to [`Session::execute`].
    ///
    /// [`HashVerifier`]: crate::HashVerifier
    pub fn job(&self, url: impl Into<String>, output_path: Option<PathBuf>) -> DownloadJob {
        let url = url.into();
        let mut verifiers: Vec<Arc<dyn Verifier>> = Vec::new();

        if self.verify_formats {
            let filename = if let Some(path) = &output_path {
                path.to_string_lossy().to_string()
            } else {
                file_name_from_url(&url)
            };

            if filename.ends_with(".gz") {
                verifiers.push(Arc::new(GzVerifier::new()));
            } else if filename.ends_with(".bz2") {
                verifiers.push(Arc::new(Bz2Verifier::new()));
            }
        }

        DownloadJob {
            url,
            output_path,
            verifiers,
            headers: Vec::new(),
        }
    }

    /// Helper to download multiple URL/Path pairs.
    ///
    /// Pairs that would write to the same file are handled as in [`Session::execute_all`].
    pub async fn download_all(
        &self,
        jobs: Vec<(String, Option<PathBuf>)>,
    ) -> Vec<anyhow::Result<DownloadSummary>> {
        let jobs = jobs
            .into_iter()
            .map(|(url, path)| self.job(url, path))
            .collect();
        self.execute_all(jobs).await
    }

    /// Helper to download multiple URL/Path pairs, yielding each result as soon as its download
    /// ends (see [`Session::execute_stream`]).
    pub fn download_stream(
        &self,
        jobs: Vec<(String, Option<PathBuf>)>,
    ) -> impl Stream<Item = anyhow::Result<DownloadSummary>> + '_ {
        let jobs = jobs
            .into_iter()
            .map(|(url, path)| self.job(url, path))
            .collect();
        self.execute_stream(jobs)
    }
}

/// A log of a download session, containing summaries of all jobs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionLog {
    /// The list of job summaries.
    pub jobs: Vec<DownloadSummary>,
}

impl SessionLog {
    /// Creates a new `SessionLog` from a list of summaries.
    pub fn new(jobs: Vec<DownloadSummary>) -> Self {
        Self { jobs }
    }

    /// Saves the session log to a JSON file at the specified path.
    pub async fn save_to_file(&self, path: impl AsRef<Path>) -> anyhow::Result<()> {
        let json = serde_json::to_string_pretty(self)?;
        let mut file = tokio::fs::File::create(path).await?;
        file.write_all(json.as_bytes()).await?;
        file.flush().await?;
        Ok(())
    }
}

/// For each job, `None` if it may run, or the error explaining which earlier job of the batch
/// writes to the same file.
///
/// Paths are compared once made absolute, so `a.gz` and `./a.gz` collide. Symbolic links and
/// case-insensitive file systems are not taken into account.
fn output_path_conflicts(jobs: &[DownloadJob]) -> Vec<Option<String>> {
    let mut owners: HashMap<PathBuf, &str> = HashMap::new();
    jobs.iter()
        .map(|job| {
            let path = job.resolved_output_path();
            let key = std::path::absolute(&path).unwrap_or_else(|_| path.clone());
            match owners.get(&key) {
                Some(owner) => Some(format!(
                    "output path {} is already used by {}",
                    path.display(),
                    owner
                )),
                None => {
                    owners.insert(key, &job.url);
                    None
                }
            }
        })
        .collect()
}
