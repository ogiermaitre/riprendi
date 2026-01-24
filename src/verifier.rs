use async_compression::tokio::bufread::{BzDecoder, GzipDecoder};
use async_trait::async_trait;
use indicatif::ProgressBar;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncRead;

/// A trait defining the interface for file verification strategies.
/// Implementors can perform checks such as length validation, hash verification, or archive integrity checks.
#[async_trait]
pub trait Verifier: Send + Sync {
    /// Verifies the file at the given path.
    ///
    /// Returns `Ok(true)` if verification succeeds, `Ok(false)` if checks fail (e.g. hash mismatch),
    /// and `Err` if a systemic error occurs (e.g. file not found).
    ///
    /// # Arguments
    /// * `path` - The path to the file to verify.
    /// * `pb` - Optional progress bar to update during verification.
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<bool>;
}

/// A wrapper around an AsyncRead that updates a progress bar.
pub struct ProgressReader<R> {
    inner: R,
    pb: Option<ProgressBar>,
}

impl<R> ProgressReader<R> {
    pub fn new(inner: R, pb: Option<ProgressBar>) -> Self {
        Self { inner, pb }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for ProgressReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        let after = buf.filled().len();

        if let Some(pb) = &self.pb {
            let n = after - before;
            if n > 0 {
                pb.inc(n as u64);
            }
        }

        poll
    }
}

/// A verifier that strictly matches the file size on disk against an expected value.
///
/// Primarily used to verify `Content-Length` headers from HTTP responses.
pub struct LengthVerifier {
    expected_length: u64,
}

impl LengthVerifier {
    /// Creates a new `LengthVerifier` for the given expected size in bytes.
    pub fn new(expected_length: u64) -> Self {
        Self { expected_length }
    }
}

#[async_trait]
impl Verifier for LengthVerifier {
    async fn verify(&self, path: &Path, _pb: Option<&ProgressBar>) -> anyhow::Result<bool> {
        let metadata = tokio::fs::metadata(path).await?;
        Ok(metadata.len() == self.expected_length)
    }
}

/// A stub verifier for generic archive checks.
///
/// **Note**: This is currently a stub and always returns true.
pub struct ArchiveVerifier {
    // Stub for now
}

impl ArchiveVerifier {
    pub fn new() -> Self {
        Self {}
    }
}

impl Default for ArchiveVerifier {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Verifier for ArchiveVerifier {
    async fn verify(&self, _path: &Path, _pb: Option<&ProgressBar>) -> anyhow::Result<bool> {
        Ok(true)
    }
}

/// A verifier that attempts to decompress a Gzip file to ensure its integrity.
///
/// It streams the file through a [`GzipDecoder`] (using `async-compression`)
/// and discards the output. If the stream completes successfully without errors,
/// the file is considered valid.
pub struct GzVerifier;

impl GzVerifier {
    pub fn new() -> Self {
        Self
    }
}

impl Default for GzVerifier {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Verifier for GzVerifier {
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<bool> {
        let file = tokio::fs::File::open(path).await?;
        let len = file.metadata().await?.len();

        if let Some(pb) = pb {
            pb.set_message("Verifying (Gzip)...");
            pb.set_length(len);
            pb.set_position(0);
        }

        let reader = tokio::io::BufReader::new(file);
        // Wrap reader in progress
        let prog_reader = ProgressReader::new(reader, pb.cloned());
        let buf_prog = tokio::io::BufReader::new(prog_reader);

        let mut decoder = GzipDecoder::new(buf_prog);
        let mut sink = tokio::io::sink();

        // We discard the output (copy to sink) just to check if it reads without error.
        match tokio::io::copy(&mut decoder, &mut sink).await {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }
}

/// A verifier that attempts to decompress a Bzip2 file to ensure its integrity.
///
/// Similar to [`GzVerifier`], but for `.bz2` files.
pub struct Bz2Verifier;

impl Bz2Verifier {
    pub fn new() -> Self {
        Self
    }
}

impl Default for Bz2Verifier {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Verifier for Bz2Verifier {
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<bool> {
        let file = tokio::fs::File::open(path).await?;
        let len = file.metadata().await?.len();

        if let Some(pb) = pb {
            pb.set_message("Verifying (Bz2)...");
            pb.set_length(len);
            pb.set_position(0);
        }

        let reader = tokio::io::BufReader::new(file);
        let prog_reader = ProgressReader::new(reader, pb.cloned());
        let buf_prog = tokio::io::BufReader::new(prog_reader);

        let mut decoder = BzDecoder::new(buf_prog);
        let mut sink = tokio::io::sink();

        match tokio::io::copy(&mut decoder, &mut sink).await {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }
}
