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
    /// Maximum number of retries per job.
    pub(crate) retries: u32,
    /// Whether to force download (overwrite existing files and ignore state).
    pub(crate) force_download: bool,
}

/// Builder for customization of a `Session`.
pub struct SessionBuilder {
    user_agent: String,
    global_max_connections: usize,
    chunk_size: u64,
    save_state_interval: Duration,
    follow_redirects: bool,
    show_progress: bool,
    show_summary: bool,
    verify_formats: bool,
    retries: u32,
    force_download: bool,
}

impl Default for SessionBuilder {
    fn default() -> Self {
        Self {
            user_agent: DEFAULT_USER_AGENT.to_string(),
            global_max_connections: 10,
            chunk_size: 1024 * 1024 * 5, // 5MB default
            save_state_interval: Duration::from_secs(60),
            follow_redirects: true,
            show_progress: false,
            show_summary: false,
            verify_formats: false,
            retries: 2,
            force_download: false,
        }
    }
}

impl SessionBuilder {
    /// Creates a new `SessionBuilder` with default values.
    ///
    /// # Defaults
    /// - `global_max_connections`: 10
    /// - `chunk_size`: 5MB
    /// - `follow_redirects`: true
    /// - `show_progress`: false
    /// - `retries`: 2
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

    /// Set the chunk size for segmented downloads.
    pub fn chunk_size(mut self, size: u64) -> Self {
        self.chunk_size = size;
        self
    }

    /// Set the minimum time between two saves of the resume state (default 60 s).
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

    /// Set the maximum number of retries for failed downloads.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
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
            .build()?;

        Ok(Session {
            client,
            global_semaphore: Arc::new(Semaphore::new(self.global_max_connections)),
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

        let mut attempts = 0;
        let max_retries = self.retries;
        // Measured across all attempts, so a failure summary reports the time actually spent.
        let start_time = std::time::Instant::now();
        // Shared by the attempts, so that a retry is not taken for a resume from a previous run.
        let tracker = Arc::new(std::sync::Mutex::new(ResumeTracker::default()));

        loop {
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
            );

            match task.run().await {
                Ok(mut summary) => {
                    summary.retries = attempts;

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
                    if attempts < max_retries {
                        attempts += 1;
                        // Reset progress bar message if it exists
                        if let Some(p) = &pb {
                            p.set_message(format!("Retry {}/{}...", attempts, max_retries));
                        }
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
                    Some(error) => Ok(self.conflict_summary(&job, error)),
                    None => self.execute(job).await,
                }
            })
    }

    /// The summary of a job that was not run because another job of the batch owns its path.
    fn conflict_summary(&self, job: &DownloadJob, error: String) -> DownloadSummary {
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
        self.execute(self.default_job(url, output_path)).await
    }

    /// The job [`Session::download`] runs: the session's format verifiers, chosen by file name.
    fn default_job(&self, url: String, output_path: Option<PathBuf>) -> DownloadJob {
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
            .map(|(url, path)| self.default_job(url, path))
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
            .map(|(url, path)| self.default_job(url, path))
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
