use async_compression::tokio::bufread::{BzDecoder, GzipDecoder};
use async_trait::async_trait;
use indicatif::ProgressBar;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, BufReader};

/// The result of a check that could be carried out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyOutcome {
    /// The file passed the check.
    Valid,
    /// The file failed the check. The reason says what was found, for the error message.
    Invalid(String),
}

impl VerifyOutcome {
    /// Whether the file passed the check.
    pub fn is_valid(&self) -> bool {
        matches!(self, VerifyOutcome::Valid)
    }
}

/// A trait defining the interface for file verification strategies.
/// Implementors can perform checks such as length validation, hash verification, or archive integrity checks.
#[async_trait]
pub trait Verifier: Send + Sync {
    /// Verifies the file at the given path.
    ///
    /// Returns `Ok(VerifyOutcome::Valid)` if the file passes, `Ok(VerifyOutcome::Invalid(reason))`
    /// if it fails the check (e.g. hash mismatch, corrupted archive), and `Err` if the check
    /// could not be carried out (e.g. file not found).
    ///
    /// # Arguments
    /// * `path` - The path to the file to verify.
    /// * `pb` - Optional progress bar to update during verification.
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<VerifyOutcome>;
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
    async fn verify(
        &self,
        path: &Path,
        _pb: Option<&ProgressBar>,
    ) -> anyhow::Result<VerifyOutcome> {
        let actual = tokio::fs::metadata(path).await?.len();
        Ok(if actual == self.expected_length {
            VerifyOutcome::Valid
        } else {
            VerifyOutcome::Invalid(format!(
                "expected {} bytes, found {}",
                self.expected_length, actual
            ))
        })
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
    async fn verify(
        &self,
        _path: &Path,
        _pb: Option<&ProgressBar>,
    ) -> anyhow::Result<VerifyOutcome> {
        Ok(VerifyOutcome::Valid)
    }
}

/// Opens `path` for decoding: a buffered reader that advances `pb` (reset to the file size
/// and labelled `message`) as the compressed bytes are read.
async fn open_for_decoding(
    path: &Path,
    pb: Option<&ProgressBar>,
    message: &'static str,
) -> anyhow::Result<BufReader<ProgressReader<BufReader<tokio::fs::File>>>> {
    let file = tokio::fs::File::open(path).await?;
    let len = file.metadata().await?.len();
    if let Some(pb) = pb {
        pb.set_message(message);
        pb.set_length(len);
        pb.set_position(0);
    }
    Ok(BufReader::new(ProgressReader::new(
        BufReader::new(file),
        pb.cloned(),
    )))
}

/// Decodes everything `decoder` yields, discarding the output. Any decoding error (corrupted
/// data, truncated stream, trailing data that is not a valid stream) makes the file invalid.
async fn decode_all<D: AsyncRead + Unpin>(mut decoder: D, format: &str) -> VerifyOutcome {
    match tokio::io::copy(&mut decoder, &mut tokio::io::sink()).await {
        Ok(_) => VerifyOutcome::Valid,
        Err(e) => VerifyOutcome::Invalid(format!("invalid {} data: {}", format, e)),
    }
}

/// A verifier that decompresses a Gzip file to ensure its integrity.
///
/// It streams the whole file through a [`GzipDecoder`] (using `async-compression`) and
/// discards the output. Every member of a multi-member file is decoded, and data after the
/// last member makes the file invalid.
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
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<VerifyOutcome> {
        let reader = open_for_decoding(path, pb, "Verifying (Gzip)...").await?;
        let mut decoder = GzipDecoder::new(reader);
        // By default the decoder stops after the first member and ignores the rest of the file.
        decoder.multiple_members(true);
        Ok(decode_all(decoder, "gzip").await)
    }
}

/// A verifier that decompresses a Bzip2 file to ensure its integrity.
///
/// Similar to [`GzVerifier`], but for `.bz2` files. Every stream of a multi-stream file
/// (such as Wikimedia's `*-multistream.xml.bz2` dumps) is decoded.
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
    async fn verify(&self, path: &Path, pb: Option<&ProgressBar>) -> anyhow::Result<VerifyOutcome> {
        let reader = open_for_decoding(path, pb, "Verifying (Bz2)...").await?;
        let mut decoder = BzDecoder::new(reader);
        // By default the decoder stops after the first stream and ignores the rest of the file.
        decoder.multiple_members(true);
        Ok(decode_all(decoder, "bzip2").await)
    }
}
