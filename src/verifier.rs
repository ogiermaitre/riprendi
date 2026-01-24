use async_compression::tokio::bufread::GzipDecoder;
use async_trait::async_trait;
use std::path::Path;

/// A trait defining the interface for file verification strategies.
/// Implementors can perform checks such as length validation, hash verification, or archive integrity checks.
#[async_trait]
pub trait Verifier: Send + Sync {
    /// Verifies the file at the given path.
    ///
    /// Returns `Ok(true)` if verification succeeds, `Ok(false)` if checks fail (e.g. hash mismatch),
    /// and `Err` if a systemic error occurs (e.g. file not found).
    async fn verify(&self, path: &Path) -> anyhow::Result<bool>;
}

/// A verifier that strictly matches the file size on disk against an expected value.
/// Primarily used to verify `Content-Length`.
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
    async fn verify(&self, path: &Path) -> anyhow::Result<bool> {
        let metadata = tokio::fs::metadata(path).await?;
        Ok(metadata.len() == self.expected_length)
    }
}

/// A stub verifier for generic archive checks.
/// Currently just returns true.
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
    async fn verify(&self, _path: &Path) -> anyhow::Result<bool> {
        Ok(true)
    }
}

/// A verifier that attempts to decompress a Gzip file to ensure its integrity.
/// It streams the file through a Gzip decoder; if the stream completes successfully, the file is valid.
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
    async fn verify(&self, path: &Path) -> anyhow::Result<bool> {
        let file = tokio::fs::File::open(path).await?;
        let reader = tokio::io::BufReader::new(file);
        let mut decoder = GzipDecoder::new(reader);
        let mut sink = tokio::io::sink();

        // We discard the output (copy to sink) just to check if it reads without error.
        match tokio::io::copy(&mut decoder, &mut sink).await {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }
}
