use async_trait::async_trait;
use bzip2::bufread::MultiBzDecoder;
use flate2::bufread::MultiGzDecoder;
use std::io::{BufReader, Read};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::sync::Semaphore;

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

/// Limits the checks that run at once, in the whole process, to the number of cores: each one
/// keeps a core busy. The others wait for their turn.
static CHECKS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    Arc::new(Semaphore::new(cores))
});

/// The file being checked: reading it advances a [`Progress`], and fails once the check is
/// abandoned, which ends the blocking job.
struct CheckedFile {
    file: std::fs::File,
    progress: Progress,
    abandoned: Arc<AtomicBool>,
}

impl Read for CheckedFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.abandoned.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("check abandoned"));
        }
        let n = self.file.read(buf)?;
        self.progress.inc(n as u64);
        Ok(n)
    }
}

/// Sets its flag when dropped.
struct AbandonOnDrop(Arc<AtomicBool>);

impl Drop for AbandonOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Runs `check` on the file at `path` in the blocking thread pool: checks are CPU-bound, and
/// would hold up the downloads if they ran on the async workers. `progress` is labelled `message`
/// and counts the bytes read. Dropping the future stops the check at its next read.
async fn run_check<T, F>(
    path: &Path,
    progress: &Progress,
    message: &'static str,
    check: F,
) -> anyhow::Result<T>
where
    T: Send + 'static,
    F: FnOnce(CheckedFile) -> std::io::Result<T> + Send + 'static,
{
    // Held by the job itself: an abandoned one keeps its place until it has really stopped.
    let permit = CHECKS.clone().acquire_owned().await?;
    let abandoned = Arc::new(AtomicBool::new(false));
    let _guard = AbandonOnDrop(abandoned.clone());
    let (path, progress) = (path.to_path_buf(), progress.clone());
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let file = std::fs::File::open(path)?;
        progress.set_message(message);
        progress.set_length(file.metadata()?.len());
        check(CheckedFile {
            file,
            progress,
            abandoned,
        })
    })
    .await?;
    Ok(result?)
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

/// Reads `file` in blocks large enough for the reads to cost nothing next to the decoding.
fn buffered(file: CheckedFile) -> BufReader<CheckedFile> {
    BufReader::with_capacity(256 << 10, file)
}

/// Decodes everything `decoder` yields, discarding the output. Any decoding error (corrupted
/// data, truncated stream, trailing data that is not a valid stream) makes the file invalid.
/// An error of the operating system does not: the file could not be read, which says nothing
/// about its content.
fn decode_all(mut decoder: impl Read, format: &str) -> std::io::Result<VerifyOutcome> {
    let mut buf = vec![0u8; 128 << 10];
    loop {
        match decoder.read(&mut buf) {
            Ok(0) => return Ok(VerifyOutcome::Valid),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) if e.raw_os_error().is_some() => return Err(e),
            Err(e) => {
                return Ok(VerifyOutcome::Invalid(format!(
                    "invalid {format} data: {e}"
                )))
            }
        }
    }
}

/// A verifier that decompresses a Gzip file to ensure its integrity.
///
/// It decodes the whole file and discards the output. Every member of a multi-member file is decoded, and data after the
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
        run_check(path, progress, "Verifying (Gzip)...", |file| {
            // `GzDecoder` would stop after the first member and ignore the rest of the file.
            decode_all(MultiGzDecoder::new(buffered(file)), "gzip")
        })
        .await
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
        run_check(path, progress, "Verifying (Bz2)...", |file| {
            // `BzDecoder` would stop after the first stream and ignore the rest of the file.
            decode_all(MultiBzDecoder::new(buffered(file)), "bzip2")
        })
        .await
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

/// The hex digest of `file`, read in 8 MiB blocks.
fn hash_file<D: sha2::Digest>(mut file: CheckedFile) -> std::io::Result<String> {
    let mut hasher = D::new();
    let mut buf = vec![0u8; 8 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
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
        let message = match self.algorithm {
            HashAlgorithm::Md5 => "Verifying (md5)...",
            HashAlgorithm::Sha1 => "Verifying (sha1)...",
            HashAlgorithm::Sha256 => "Verifying (sha256)...",
        };
        let hash = match self.algorithm {
            HashAlgorithm::Md5 => hash_file::<md5::Md5>,
            HashAlgorithm::Sha1 => hash_file::<sha1::Sha1>,
            HashAlgorithm::Sha256 => hash_file::<sha2::Sha256>,
        };
        let actual = run_check(path, progress, message, hash).await?;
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
