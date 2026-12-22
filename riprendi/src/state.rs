use reqwest::header::{HeaderMap, ETAG, LAST_MODIFIED};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Instant, SystemTime};

/// Version of the `.riprendi` file format. A state file with another version is discarded
/// rather than misread.
///
/// Version 2: the partial data is in `<file>.part`. In version 1 (riprendi 0.1) it was in the
/// file itself; such a download is moved to the new layout when it resumes.
pub const STATE_VERSION: u32 = 2;

/// Identifies the remote file, from the validators of the HEAD response.
///
/// Used to detect that the file changed on the server between two runs (state discarded)
/// or during a run (`If-Range` makes the server send the whole file instead of a range).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteIdentity {
    /// The `ETag` header, as sent.
    pub etag: Option<String>,
    /// The `Last-Modified` header, as sent (HTTP date).
    pub last_modified: Option<String>,
}

impl RemoteIdentity {
    /// Reads `ETag` and `Last-Modified` from response headers.
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let get = |name| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        Self {
            etag: get(ETAG),
            last_modified: get(LAST_MODIFIED),
        }
    }

    /// The value to send in `If-Range`: the ETag if it is strong, else `Last-Modified`.
    /// A weak ETag (`W/"…"`) is not allowed in `If-Range` (RFC 9110, 13.1.5).
    pub fn if_range(&self) -> Option<&str> {
        self.etag
            .as_deref()
            .filter(|etag| !etag.starts_with("W/"))
            .or(self.last_modified.as_deref())
    }

    /// Whether a file this identity describes on another server is the same file: both
    /// servers give the same `Last-Modified` (mirrors keep the time of the file they copy).
    /// ETags cannot be compared across servers: each server makes its own.
    fn same_file_elsewhere(&self, other: &RemoteIdentity) -> bool {
        self.last_modified_time()
            .is_some_and(|time| other.last_modified_time() == Some(time))
    }

    /// `Last-Modified` parsed as a time, if present and valid.
    ///
    /// A date ending in `UTC` instead of `GMT` is accepted: the Wikimedia Enterprise API sends
    /// `Last-Modified: Tue, 22 Dec 2026 03:45:27 UTC`.
    pub fn last_modified_time(&self) -> Option<SystemTime> {
        let value = self.last_modified.as_deref()?;
        httpdate::parse_http_date(value).ok().or_else(|| {
            let gmt = format!("{} GMT", value.strip_suffix(" UTC")?);
            httpdate::parse_http_date(&gmt).ok()
        })
    }
}

/// Represents the persistent state of a segmented download.
///
/// This struct is serialized to JSON (the `.riprendi` file) and saved periodically.
/// It tracks which chunks have been downloaded, and how far the others got, allowing the process
/// to be killed and resumed later without losing progress. It records everything a
/// chunk index depends on (sizes, remote file identity), so that a state written for
/// another download is detected and discarded instead of marking unwritten bytes as done.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DownloadState {
    /// Format version, see [`STATE_VERSION`].
    pub version: u32,
    /// Total size of the file in bytes.
    pub total_size: u64,
    /// Chunk size the chunk indices refer to.
    pub chunk_size: u64,
    /// Identity of the remote file when the download started.
    pub remote: RemoteIdentity,
    /// Origin (scheme, host, port) of the server `remote` comes from. Absent in states written
    /// before it existed: those are only reused on a strict match of `remote`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// Boolean vector tracking completion status of each chunk index.
    pub chunks_completed: Vec<bool>,
    /// Bytes written so far, from the start of the chunk, for the chunks begun but not completed.
    /// Never more than what is in the file: a hole would only be caught by a hash.
    ///
    /// Added without a new format version: riprendi 0.2.0 ignores it, and downloads these
    /// chunks again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub chunks_partial: BTreeMap<u64, u64>,

    #[serde(skip, default = "Instant::now")]
    pub last_saved: Instant,
}

impl DownloadState {
    /// Creates a new, empty download state for a file of `total_size` split into `chunk_size` segments.
    pub fn new(total_size: u64, chunk_size: u64, remote: RemoteIdentity, origin: String) -> Self {
        Self {
            version: STATE_VERSION,
            total_size,
            chunk_size,
            remote,
            origin: Some(origin),
            chunks_completed: vec![false; total_size.div_ceil(chunk_size) as usize],
            chunks_partial: BTreeMap::new(),
            last_saved: Instant::now(),
        }
    }

    /// Whether this state describes the download of `total_size` bytes in `chunk_size`
    /// chunks of the remote file `remote`, served from `origin`, so that its completed chunks
    /// can be trusted.
    ///
    /// On the same server, `ETag` and `Last-Modified` must not have changed. On another server
    /// (a mirror of the same file), the same size and `Last-Modified` suffice: see
    /// [`DownloadState::adopt`].
    pub fn matches(
        &self,
        total_size: u64,
        chunk_size: u64,
        remote: &RemoteIdentity,
        origin: &str,
    ) -> bool {
        let same_file = match self.origin.as_deref() {
            Some(saved) if saved != origin => self.remote.same_file_elsewhere(remote),
            _ => self.remote == *remote,
        };
        self.version == STATE_VERSION
            && self.total_size == total_size
            && self.chunk_size == chunk_size
            && self.chunks_completed.len() as u64 == total_size.div_ceil(chunk_size)
            && self.chunks_partial.iter().all(|(i, received)| {
                self.chunks_completed.get(*i as usize) == Some(&false)
                    && *received < self.chunk_len(*i)
            })
            && same_file
    }

    /// Makes a state that [`DownloadState::matches`] accepted describe the server it now
    /// continues from. Returns whether that server is another one than the state's: the
    /// chunk requests must then carry this server's validator in `If-Range`, not the
    /// previous one's, which it would not recognize.
    pub fn adopt(&mut self, remote: &RemoteIdentity, origin: &str) -> bool {
        let moved = self.origin.as_deref().is_some_and(|saved| saved != origin);
        self.remote = remote.clone();
        self.origin = Some(origin.to_string());
        moved
    }

    /// Length of chunk `index`: `chunk_size`, or less for the last one.
    fn chunk_len(&self, index: u64) -> u64 {
        self.chunk_size
            .min(self.total_size.saturating_sub(index * self.chunk_size))
    }

    /// Bytes of chunk `index` that are in the partial file, from its start.
    pub fn received(&self, index: u64) -> u64 {
        if self.chunks_completed[index as usize] {
            self.chunk_len(index)
        } else {
            self.chunks_partial.get(&index).copied().unwrap_or(0)
        }
    }

    /// Records that the first `received` bytes of chunk `index` are written to the partial
    /// file. Returns whether the chunk is complete.
    pub fn record(&mut self, index: u64, received: u64) -> bool {
        let complete = received >= self.chunk_len(index);
        if complete {
            self.chunks_completed[index as usize] = true;
        }
        if complete || received == 0 {
            self.chunks_partial.remove(&index);
        } else {
            self.chunks_partial.insert(index, received);
        }
        complete
    }

    /// Number of bytes recorded: completed chunks, and what unfinished ones have received.
    pub fn recorded_bytes(&self) -> u64 {
        let completed = (0u64..)
            .zip(&self.chunks_completed)
            .filter(|(_, done)| **done)
            .map(|(i, _)| self.chunk_len(i));
        completed.chain(self.chunks_partial.values().copied()).sum()
    }

    /// End offset of the last byte recorded: the partial file must be at least this long for
    /// the recorded bytes to still be on disk.
    pub fn recorded_end(&self) -> u64 {
        let completed = self.chunks_completed.iter().rposition(|done| *done);
        let partial = self.chunks_partial.last_key_value().map(|(i, _)| *i);
        completed
            .map(|i| i as u64)
            .into_iter()
            .chain(partial)
            .map(|i| i * self.chunk_size + self.received(i))
            .max()
            .unwrap_or(0)
    }

    /// Attempts to load the download state from a JSON file at `path`.
    ///
    /// Returns `Ok(None)` if the file does not exist, implying a fresh download or
    /// that the previous state was cleaned up, and `Err` if it cannot be read or parsed.
    pub async fn load_from_file(path: &Path) -> anyhow::Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let content = tokio::fs::read_to_string(path).await?;
        let state = serde_json::from_str(&content)?;
        Ok(Some(state))
    }

    /// Saves the current state to a JSON file at `path`, atomically: the state is written
    /// to a temporary file next to it, then renamed over it, so that a crash during the
    /// write leaves the previous state intact rather than a truncated file.
    ///
    /// A save goes on in the blocking thread pool even when its future is dropped (a failed
    /// chunk cancels the others), so it may still run while a retry saves the same state.
    /// Hence one blocking job for the write and the rename, and one save at a time: two saves
    /// never rename each other's file away. Other processes are kept out by the output lock.
    ///
    /// The temporary file always has the same name, so that the one a killed process leaves is
    /// overwritten by the next save, or deleted with the state.
    pub async fn save_to_file(&mut self, path: &Path) -> anyhow::Result<()> {
        static SAVING: Mutex<()> = Mutex::new(());
        let content = serde_json::to_string(self)?;
        let tmp_path = temporary_path(path);
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            // The lock guards no data: a save that panicked leaves nothing to distrust.
            let _saving = SAVING.lock().unwrap_or_else(|e| e.into_inner());
            std::fs::write(&tmp_path, content)?;
            std::fs::rename(&tmp_path, &path)
        })
        .await??;
        self.last_saved = Instant::now();
        Ok(())
    }
}

/// Where the state saved at `path` is written before it is renamed.
fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    path.with_file_name(name)
}

/// Deletes the state saved at `path`, if there is one, and the temporary file of a save that
/// was killed.
pub async fn remove_state(path: &Path) -> std::io::Result<()> {
    for path in [path, &temporary_path(path)] {
        match tokio::fs::remove_file(path).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 25 bytes in chunks of 10.
    fn state() -> DownloadState {
        DownloadState::new(25, 10, RemoteIdentity::default(), "https://a".into())
    }

    fn matches(state: &DownloadState) -> bool {
        state.matches(25, 10, &RemoteIdentity::default(), "https://a")
    }

    #[test]
    fn records_partial_and_completed_chunks() {
        let mut s = state();
        assert_eq!((s.recorded_bytes(), s.recorded_end()), (0, 0));
        assert!(!s.record(1, 4));
        assert_eq!((s.recorded_bytes(), s.recorded_end()), (4, 14));
        assert!(s.record(0, 10));
        assert_eq!((s.recorded_bytes(), s.recorded_end()), (14, 14));
        assert!(s.record(2, 5), "the last chunk is shorter");
        assert_eq!((s.recorded_bytes(), s.recorded_end()), (19, 25));
        assert!(s.record(1, 10));
        assert!(s.chunks_partial.is_empty());
        assert_eq!(s.recorded_bytes(), 25);
    }

    #[test]
    fn a_state_with_impossible_partial_chunks_does_not_match() {
        let mut s = state();
        s.record(0, 10);
        s.record(1, 4);
        assert!(matches(&s));
        // A completed chunk, a full one, a short last one, one that does not exist.
        for (index, received) in [(0, 3), (1, 10), (2, 5), (3, 1), (u64::MAX, 1)] {
            let mut bad = s.clone();
            bad.chunks_partial.insert(index, received);
            assert!(!matches(&bad), "{index}: {received}");
        }
    }
}
