use async_compression::tokio::bufread::{BzDecoder, GzipDecoder};
use async_trait::async_trait;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, BufReader};

use crate::progress::Progress;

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
    /// * `path` - The path to the file to verify. A file just downloaded still has its temporary
    ///   name, `<file>.part`: do not rely on the extension.
    /// * `progress` - Where to report how much of the file has been checked (see [`Progress`]).
    async fn verify(&self, path: &Path, progress: &Progress) -> anyhow::Result<VerifyOutcome>;
}

/// A wrapper around an AsyncRead that reports the bytes read to a [`Progress`].
struct ProgressReader<R> {
    inner: R,
    progress: Progress,
}

impl<R> ProgressReader<R> {
    fn new(inner: R, progress: Progress) -> Self {
        Self { inner, progress }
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

        let n = after - before;
        if n > 0 {
            self.progress.inc(n as u64);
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
    async fn verify(&self, path: &Path, _progress: &Progress) -> anyhow::Result<VerifyOutcome> {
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

/// Opens `path` for decoding: a buffered reader that advances `progress` (reset to the file
/// size and labelled `message`) as the compressed bytes are read.
async fn open_for_decoding(
    path: &Path,
    progress: &Progress,
    message: &'static str,
) -> anyhow::Result<BufReader<ProgressReader<BufReader<tokio::fs::File>>>> {
    let file = tokio::fs::File::open(path).await?;
    let len = file.metadata().await?.len();
    progress.set_message(message);
    progress.set_length(len);
    Ok(BufReader::new(ProgressReader::new(
        BufReader::new(file),
        progress.clone(),
    )))
}

/// Decodes everything `decoder` yields, discarding the output. Any decoding error (corrupted
/// data, truncated stream, trailing data that is not a valid stream) makes the file invalid.
/// An error of the operating system does not: the file could not be read, which says nothing
/// about its content.
async fn decode_all<D: AsyncRead + Unpin>(
    mut decoder: D,
    format: &str,
) -> anyhow::Result<VerifyOutcome> {
    match tokio::io::copy(&mut decoder, &mut tokio::io::sink()).await {
        Ok(_) => Ok(VerifyOutcome::Valid),
        Err(e) if e.raw_os_error().is_some() => Err(e.into()),
        Err(e) => Ok(VerifyOutcome::Invalid(format!(
            "invalid {format} data: {e}"
        ))),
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
    async fn verify(&self, path: &Path, progress: &Progress) -> anyhow::Result<VerifyOutcome> {
        let reader = open_for_decoding(path, progress, "Verifying (Gzip)...").await?;
        let mut decoder = GzipDecoder::new(reader);
        // By default the decoder stops after the first member and ignores the rest of the file.
        decoder.multiple_members(true);
        decode_all(decoder, "gzip").await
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
    async fn verify(&self, path: &Path, progress: &Progress) -> anyhow::Result<VerifyOutcome> {
        let reader = open_for_decoding(path, progress, "Verifying (Bz2)...").await?;
        let mut decoder = BzDecoder::new(reader);
        // By default the decoder stops after the first stream and ignores the rest of the file.
        decoder.multiple_members(true);
        decode_all(decoder, "bzip2").await
    }
}

/// A hash function [`HashVerifier`] can check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashAlgorithm {
    Md5,
    Sha1,
    Sha256,
}

impl HashAlgorithm {
    /// The name used in `algorithm:hex` strings: `md5`, `sha1`, `sha256`.
    pub fn name(self) -> &'static str {
        match self {
            HashAlgorithm::Md5 => "md5",
            HashAlgorithm::Sha1 => "sha1",
            HashAlgorithm::Sha256 => "sha256",
        }
    }

    /// Length of the digest in hex digits.
    fn hex_len(self) -> usize {
        match self {
            HashAlgorithm::Md5 => 32,
            HashAlgorithm::Sha1 => 40,
            HashAlgorithm::Sha256 => 64,
        }
    }
}

impl std::str::FromStr for HashAlgorithm {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> anyhow::Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "md5" => Ok(HashAlgorithm::Md5),
            "sha1" => Ok(HashAlgorithm::Sha1),
            "sha256" => Ok(HashAlgorithm::Sha256),
            other => anyhow::bail!("unknown hash algorithm {other:?} (md5, sha1 or sha256)"),
        }
    }
}

/// A verifier that compares the file's hash with an expected value, such as the md5 Wikimedia
/// publishes for each dump (`<wiki>-<date>-md5sums.txt`).
///
/// It proves the file is the one published, which decoding (as [`GzVerifier`] does) cannot,
/// and reads the file at disk speed.
pub struct HashVerifier {
    algorithm: HashAlgorithm,
    /// Lowercase hex.
    expected: String,
}

impl HashVerifier {
    /// A verifier expecting `expected` (hex, any case) as the `algorithm` hash of the file.
    ///
    /// Fails if `expected` is not a hex digest of the algorithm's length.
    pub fn new(algorithm: HashAlgorithm, expected: &str) -> anyhow::Result<Self> {
        let expected = expected.trim().to_ascii_lowercase();
        anyhow::ensure!(
            expected.len() == algorithm.hex_len()
                && expected.bytes().all(|b| b.is_ascii_hexdigit()),
            "{:?} is not a {} digest ({} hex digits)",
            expected,
            algorithm.name(),
            algorithm.hex_len()
        );
        Ok(Self {
            algorithm,
            expected,
        })
    }

    /// Parses `algorithm:hex`, such as `md5:5d41402abc4b2a76b9719d911017c592` (the form pip
    /// uses for `--hash`).
    pub fn parse(spec: &str) -> anyhow::Result<Self> {
        let (algorithm, hex) = spec
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("expected algorithm:hex, got {spec:?}"))?;
        Self::new(algorithm.parse()?, hex)
    }
}

/// The hex digest of the file at `path`, read in 8 MiB blocks, advancing `progress`.
fn hash_file<D: sha2::Digest>(path: &Path, progress: &Progress) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = D::new();
    let mut buf = vec![0u8; 8 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        progress.inc(n as u64);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

#[async_trait]
impl Verifier for HashVerifier {
    async fn verify(&self, path: &Path, progress: &Progress) -> anyhow::Result<VerifyOutcome> {
        let len = tokio::fs::metadata(path).await?.len();
        progress.set_message(match self.algorithm {
            HashAlgorithm::Md5 => "Verifying (md5)...",
            HashAlgorithm::Sha1 => "Verifying (sha1)...",
            HashAlgorithm::Sha256 => "Verifying (sha256)...",
        });
        progress.set_length(len);
        let (algorithm, path, progress) = (self.algorithm, path.to_path_buf(), progress.clone());
        // Hashing is CPU-bound: keep it off the async workers.
        let actual = tokio::task::spawn_blocking(move || match algorithm {
            HashAlgorithm::Md5 => hash_file::<md5::Md5>(&path, &progress),
            HashAlgorithm::Sha1 => hash_file::<sha1::Sha1>(&path, &progress),
            HashAlgorithm::Sha256 => hash_file::<sha2::Sha256>(&path, &progress),
        })
        .await??;
        Ok(if actual == self.expected {
            VerifyOutcome::Valid
        } else {
            VerifyOutcome::Invalid(format!(
                "{} mismatch: expected {}, found {}",
                self.algorithm.name(),
                self.expected,
                actual
            ))
        })
    }
}
