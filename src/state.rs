use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Instant;

/// Represents the persistent state of a segmented download.
/// Used to track which chunks have been successfully downloaded to allow for resumption.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DownloadState {
    /// Total size of the file in bytes.
    pub total_size: Option<u64>,
    /// Total bytes currently downloaded (informational, not strictly used for logic).
    pub downloaded_size: u64,
    /// Boolean vector tracking completion status of each chunk index.
    pub chunks_completed: Vec<bool>,

    #[serde(skip)]
    #[serde(default = "Instant::now")]
    pub last_saved: Instant,
}

impl DownloadState {
    /// Creates a new, empty download state for a file of `total_size` split into `chunk_size` segments.
    pub fn new(total_size: u64, chunk_size: u64) -> Self {
        // Calculate number of chunks needed, rounding up.
        let chunks_count = ((total_size as f64) / (chunk_size as f64)).ceil() as usize;
        Self {
            total_size: Some(total_size),
            downloaded_size: 0,
            chunks_completed: vec![false; chunks_count],
            last_saved: Instant::now(),
        }
    }

    /// Attempts to load the download state from a JSON file at `path`.
    /// Returns `Ok(None)` if the file does not exist.
    pub async fn load_from_file(path: &Path) -> anyhow::Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let content = tokio::fs::read_to_string(path).await?;
        let state = serde_json::from_str(&content)?;
        Ok(Some(state))
    }

    /// Atomically saves the current state to a JSON file at `path`.
    /// Note: Currently this is not strictly atomic (direct write), but could be improved with rename-atomic.
    pub async fn save_to_file(&mut self, path: &Path) -> anyhow::Result<()> {
        let content = serde_json::to_string(self)?;
        tokio::fs::write(path, content).await?;
        self.last_saved = Instant::now();
        Ok(())
    }
}
