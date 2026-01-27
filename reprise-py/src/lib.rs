use pyo3::prelude::*;
use reprise_core::SessionBuilder;
use reprise_core::{DownloadStatus, DownloadSummary};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::runtime::Runtime;

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| Runtime::new().unwrap())
}

#[pyclass(name = "DownloadStatus", eq, eq_int)]
#[derive(Clone, PartialEq)]
pub enum PyDownloadStatus {
    Downloaded,
    Resumed,
    Skipped,
    Failed,
}

impl From<DownloadStatus> for PyDownloadStatus {
    fn from(status: DownloadStatus) -> Self {
        match status {
            DownloadStatus::Downloaded => PyDownloadStatus::Downloaded,
            DownloadStatus::Resumed => PyDownloadStatus::Resumed,
            DownloadStatus::Skipped => PyDownloadStatus::Skipped,
            DownloadStatus::Failed => PyDownloadStatus::Failed,
        }
    }
}

#[pyclass(name = "DownloadSummary")]
pub struct PyDownloadSummary {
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
    error: Option<String>,
}

impl From<DownloadSummary> for PyDownloadSummary {
    fn from(s: DownloadSummary) -> Self {
        PyDownloadSummary {
            file_path: s.file_path.to_string_lossy().to_string(),
            total_size: s.total_size,
            duration_ms: s.duration.as_millis(),
            status: s.status.into(),
            verified: s.verified,
            retries: s.retries,
            error: s.error,
        }
    }
}

#[pyclass(name = "Session")]
pub struct PySession {
    inner: Arc<reprise_core::Session>,
}

#[pymethods]
impl PySession {
    #[new]
    #[pyo3(signature = (
        user_agent="reprise/0.1.0",
        global_max_connections=10,
        chunk_size=5242880, // 5MB
        save_state_interval=60,
        follow_redirects=true,
        show_progress=false,
        show_summary=false,
        verify_formats=false,
        retries=2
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
            .build()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        Ok(PySession {
            inner: Arc::new(session),
        })
    }

    #[pyo3(signature = (url, output_path=None))]
    async fn download(
        &self,
        url: String,
        output_path: Option<String>,
    ) -> PyResult<PyDownloadSummary> {
        let session = self.inner.clone();
        let path = output_path.map(PathBuf::from);

        // Spawn on Tokio runtime
        let handle = runtime().spawn(async move { session.download(url, path).await });

        // Wait for the spawned task to complete
        // Since we are in an async fn controlled by pyo3, awaiting the JoinHandle
        // will suspend the Python coroutine until the Tokio task completes.
        let result = handle
            .await
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        match result {
            Ok((summary, _pb)) => Ok(PyDownloadSummary::from(summary)),
            Err(e) => Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                e.to_string(),
            )),
        }
    }

    async fn download_all(
        &self,
        jobs: Vec<(String, Option<String>)>,
    ) -> PyResult<Vec<PyDownloadSummary>> {
        let session = self.inner.clone();
        let mapped_jobs: Vec<(String, Option<PathBuf>)> = jobs
            .into_iter()
            .map(|(url, path)| (url, path.map(PathBuf::from)))
            .collect();

        // Spawn on Tokio runtime
        let handle = runtime().spawn(async move { session.download_all(mapped_jobs).await });

        let results = handle
            .await
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;

        let mut py_summaries = Vec::new();
        for res in results {
            match res {
                Ok((summary, _)) => py_summaries.push(PyDownloadSummary::from(summary)),
                Err(e) => {
                    let fail_summary = PyDownloadSummary {
                        file_path: "".to_string(), // Unknown
                        total_size: None,
                        duration_ms: 0,
                        status: PyDownloadStatus::Failed,
                        verified: false,
                        retries: 0,
                        error: Some(e.to_string()),
                    };
                    py_summaries.push(fail_summary);
                }
            }
        }
        Ok(py_summaries)
    }
}

#[pymodule]
fn _reprise(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyDownloadStatus>()?;
    m.add_class::<PyDownloadSummary>()?;
    m.add_class::<PySession>()?;
    Ok(())
}
