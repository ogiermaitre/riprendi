use futures::stream::StreamExt;
use pyo3::prelude::*;
use riprendi_core::SessionBuilder;
use riprendi_core::{DownloadJob, DownloadStatus, DownloadSummary, HashVerifier};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| Runtime::new().unwrap())
}

/// A task of the Tokio runtime that stops when this handle is dropped. Cancelling a Python task
/// drops the coroutine's future, and with it this handle; a bare `JoinHandle` would let the
/// download go on in the background.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs `future` on the Tokio runtime until it ends, or until the returned future is dropped.
/// Awaiting it suspends the Python coroutine.
async fn run<F>(future: F) -> PyResult<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let mut task = AbortOnDrop(runtime().spawn(future));
    (&mut task.0)
        .await
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))
}

#[pyclass(name = "DownloadStatus", eq, eq_int)]
#[derive(Clone, Copy, PartialEq)]
pub enum PyDownloadStatus {
    Downloaded,
    Resumed,
    Skipped,
    Forced,
    Failed,
}

#[pymethods]
impl PyDownloadStatus {
    /// The status without its type, such as `"Downloaded"`.
    #[getter]
    fn name(&self) -> &'static str {
        match self {
            PyDownloadStatus::Downloaded => "Downloaded",
            PyDownloadStatus::Resumed => "Resumed",
            PyDownloadStatus::Skipped => "Skipped",
            PyDownloadStatus::Forced => "Forced",
            PyDownloadStatus::Failed => "Failed",
        }
    }

    /// The hash of the status number: `eq_int` makes them equal, so their hashes must be too.
    fn __hash__(&self) -> isize {
        *self as isize
    }
}

impl From<DownloadStatus> for PyDownloadStatus {
    fn from(status: DownloadStatus) -> Self {
        match status {
            DownloadStatus::Downloaded => PyDownloadStatus::Downloaded,
            DownloadStatus::Resumed => PyDownloadStatus::Resumed,
            DownloadStatus::Skipped => PyDownloadStatus::Skipped,
            DownloadStatus::Forced => PyDownloadStatus::Forced,
            DownloadStatus::Failed => PyDownloadStatus::Failed,
        }
    }
}

#[pyclass(name = "DownloadSummary")]
pub struct PyDownloadSummary {
    #[pyo3(get)]
    url: String,
    #[pyo3(get)]
    file_path: String,
    #[pyo3(get)]
    total_size: Option<u64>,
    #[pyo3(get)]
    duration_ms: u128,
    #[pyo3(get)]
    status: PyDownloadStatus,
    #[pyo3(get)]
    verified: bool,
    #[pyo3(get)]
    retries: u32,
    #[pyo3(get)]
    resumed_bytes: u64,
    #[pyo3(get)]
    discarded_state: Option<String>,
    #[pyo3(get)]
    error: Option<String>,
}

impl From<DownloadSummary> for PyDownloadSummary {
    fn from(s: DownloadSummary) -> Self {
        PyDownloadSummary {
            url: s.url,
            file_path: s.file_path.to_string_lossy().to_string(),
            total_size: s.total_size,
            duration_ms: s.duration.as_millis(),
            status: s.status.into(),
            verified: s.verified,
            retries: s.retries,
            resumed_bytes: s.resumed_bytes,
            discarded_state: s.discarded_state,
            error: s.error,
        }
    }
}

/// A `Failed` summary for an error the core returned instead of a summary. `url` is empty when
/// the job is not known (in a stream).
fn create_fail_summary(url: String, error: String) -> PyDownloadSummary {
    PyDownloadSummary {
        url,
        file_path: "".to_string(),
        total_size: None,
        duration_ms: 0,
        status: PyDownloadStatus::Failed,
        verified: false,
        retries: 0,
        resumed_bytes: 0,
        discarded_state: None,
        error: Some(error),
    }
}

#[pyclass(name = "DownloadStream")]
pub struct PyDownloadStream {
    rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<PyDownloadSummary>>>,
    /// The downloads stop when Python drops the stream.
    _task: AbortOnDrop<()>,
}

#[pymethods]
impl PyDownloadStream {
    fn __aiter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    async fn next(&self) -> PyResult<PyDownloadSummary> {
        let mut rx = self.rx.lock().await;
        match rx.recv().await {
            Some(summary) => Ok(summary),
            None => Err(PyErr::new::<pyo3::exceptions::PyStopAsyncIteration, _>(
                "stream exhausted",
            )),
        }
    }
}

#[pyclass(name = "Session")]
pub struct PySession {
    inner: Arc<riprendi_core::Session>,
}

/// Request headers for every job of a call, such as `{"Authorization": "Bearer <token>"}`.
type Headers = Option<std::collections::HashMap<String, String>>;

/// One job of `download_all` / `download_stream`: `(url, output_path)` or
/// `(url, output_path, hash)`.
#[derive(FromPyObject)]
enum JobArg {
    WithHash(String, Option<PathBuf>, Option<String>),
    Plain(String, Option<PathBuf>),
}

/// A Python number of seconds as a `Duration`; ValueError if negative or not finite.
fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|_| {
        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "{name} must be a finite number of seconds >= 0, got {value}"
        ))
    })
}

impl PySession {
    /// The session's job for `url`, with a [`HashVerifier`] first when `hash` is given, and
    /// `headers` on every request; ValueError for a malformed hash, before anything is
    /// downloaded.
    fn job(
        &self,
        url: String,
        output_path: Option<PathBuf>,
        hash: Option<String>,
        headers: &Headers,
    ) -> PyResult<DownloadJob> {
        let mut job = self.inner.job(url, output_path);
        job.headers = headers.clone().unwrap_or_default().into_iter().collect();
        if let Some(hash) = hash {
            let verifier = HashVerifier::parse(&hash)
                .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(format!("{e:#}")))?;
            // Before the format verifiers: it is faster, and decisive.
            job.verifiers.insert(0, Arc::new(verifier));
        }
        Ok(job)
    }

    fn jobs(&self, jobs: Vec<JobArg>, headers: &Headers) -> PyResult<Vec<DownloadJob>> {
        jobs.into_iter()
            .map(|job| match job {
                JobArg::WithHash(url, path, hash) => self.job(url, path, hash, headers),
                JobArg::Plain(url, path) => self.job(url, path, None, headers),
            })
            .collect()
    }
}

#[pymethods]
impl PySession {
    #[new]
    #[pyo3(signature = (
        user_agent=riprendi_core::DEFAULT_USER_AGENT,
        global_max_connections=10,
        chunk_size=5242880, // 5MB
        save_state_interval=5,
        follow_redirects=true,
        show_progress=false,
        show_summary=false,
        verify_formats=false,
        retries=5,
        force_download=false,
        retry_wait=10.0,
        max_retry_wait=300.0,
        connect_timeout=30.0,
        read_timeout=60.0,
        max_concurrent_downloads=0
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        user_agent: &str,
        global_max_connections: usize,
        chunk_size: u64,
        save_state_interval: u64,
        follow_redirects: bool,
        show_progress: bool,
        show_summary: bool,
        verify_formats: bool,
        retries: u32,
        force_download: bool,
        retry_wait: f64,
        max_retry_wait: f64,
        connect_timeout: f64,
        read_timeout: f64,
        max_concurrent_downloads: usize,
    ) -> PyResult<Self> {
        let session = SessionBuilder::new()
            .user_agent(user_agent)
            .global_max_connections(global_max_connections)
            .chunk_size(chunk_size)
            .save_state_interval(Duration::from_secs(save_state_interval))
            .follow_redirects(follow_redirects)
            .show_progress(show_progress)
            .show_summary(show_summary)
            .verify_formats(verify_formats)
            .retries(retries)
            .force_download(force_download)
            .retry_wait(seconds("retry_wait", retry_wait)?)
            .max_retry_wait(seconds("max_retry_wait", max_retry_wait)?)
            .connect_timeout(seconds("connect_timeout", connect_timeout)?)
            .read_timeout(seconds("read_timeout", read_timeout)?)
            .max_concurrent_downloads(max_concurrent_downloads)
            .build()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        Ok(PySession {
            inner: Arc::new(session),
        })
    }

    #[pyo3(signature = (url, output_path=None, hash=None, headers=None))]
    async fn download(
        &self,
        url: String,
        output_path: Option<PathBuf>,
        hash: Option<String>,
        headers: Headers,
    ) -> PyResult<PyDownloadSummary> {
        let session = self.inner.clone();
        let job = self.job(url, output_path, hash, &headers)?;

        let result = run(async move { session.execute(job).await }).await?;

        match result {
            Ok(summary) => Ok(PyDownloadSummary::from(summary)),
            Err(e) => Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                e.to_string(),
            )),
        }
    }

    #[pyo3(signature = (jobs, headers=None))]
    async fn download_all(
        &self,
        jobs: Vec<JobArg>,
        headers: Headers,
    ) -> PyResult<Vec<PyDownloadSummary>> {
        let session = self.inner.clone();
        let jobs = self.jobs(jobs, &headers)?;
        let urls: Vec<String> = jobs.iter().map(|job| job.url.clone()).collect();

        let results = run(async move { session.execute_all(jobs).await }).await?;

        Ok(results
            .into_iter()
            .zip(urls)
            .map(|(result, url)| match result {
                Ok(summary) => PyDownloadSummary::from(summary),
                Err(e) => create_fail_summary(url, e.to_string()),
            })
            .collect())
    }

    #[pyo3(signature = (jobs, headers=None))]
    async fn download_stream(
        &self,
        jobs: Vec<JobArg>,
        headers: Headers,
    ) -> PyResult<PyDownloadStream> {
        let session = self.inner.clone();
        let jobs = self.jobs(jobs, &headers)?;

        let (tx, rx) = tokio::sync::mpsc::channel(100);

        // Spawn on Tokio runtime. The core stream checks that no two jobs write to the same file.
        let task = runtime().spawn(async move {
            let mut stream = std::pin::pin!(session.execute_stream(jobs));

            while let Some(result) = stream.next().await {
                let summary = match result {
                    Ok(summary) => PyDownloadSummary::from(summary),
                    Err(e) => create_fail_summary(String::new(), e.to_string()),
                };

                if tx.send(summary).await.is_err() {
                    break;
                }
            }
        });

        Ok(PyDownloadStream {
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
            _task: AbortOnDrop(task),
        })
    }
}

#[pymodule]
fn _riprendi(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // The core reports warnings through `tracing`; with no tracing subscriber its "log" feature
    // turns them into `log` records, which this logger hands to Python's `logging` (logger
    // `riprendi.task`, ...). Only warnings cross, so that the debug records of the HTTP stack do
    // not take the GIL. They are rare, so the Python logger levels are read on each record rather
    // than cached: a `logging` configuration made after the import is still honoured.
    pyo3_log::Logger::new(m.py(), pyo3_log::Caching::Nothing)?
        .filter(log::LevelFilter::Warn)
        .install()
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
    m.add_class::<PyDownloadStatus>()?;
    m.add_class::<PyDownloadSummary>()?;
    m.add_class::<PyDownloadStream>()?;
    m.add_class::<PySession>()?;
    Ok(())
}
