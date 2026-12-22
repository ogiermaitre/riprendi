//! # riprendi
//!
//! Resumable, segmented HTTP downloads with integrity checks. The same crate provides the
//! `rpd` command-line tool.
//!
//! A file whose server accepts ranges is downloaded in chunks, over several connections. The
//! data goes to `<file>.part` and the chunks already written are recorded in a state file
//! (`<file>.riprendi`), so an interrupted download resumes where it stopped. After the
//! download, the file length is checked against `Content-Length`, and optional verifiers check
//! its content (every stream of a gzip or bzip2 file is decoded). Only then does the file get
//! its final name.
//!
//! ## Core components
//!
//! - [`SessionBuilder`] / [`Session`]: configuration shared by all downloads (HTTP client,
//!   global connection limit, chunk size, retries), and the methods that run them.
//! - [`DownloadJobBuilder`] / [`DownloadJob`]: one download: URL, output path, verifiers.
//! - [`DownloadSummary`]: the result of a download, with its [`DownloadStatus`].
//! - [`Verifier`]: trait for content checks ([`GzVerifier`], [`Bz2Verifier`]), which report
//!   their advance through a [`Progress`].
//!
//! A download that fails after all its retries is returned as `Ok` with
//! [`DownloadStatus::Failed`] and the error in [`DownloadSummary::error`]: check the status.
//!
//! ## Example
//!
//! ```rust,no_run
//! use riprendi::{DownloadStatus, SessionBuilder};
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let session = SessionBuilder::new()
//!         .chunk_size(10 * 1024 * 1024) // 10 MiB chunks
//!         .build()?;
//!
//!     let summary = session
//!         .download("https://example.com/file.zip".to_string(), None)
//!         .await?;
//!     match summary.status {
//!         DownloadStatus::Failed => eprintln!("failed: {:?}", summary.error),
//!         status => println!("{:?}: {}", status, summary.file_path.display()),
//!     }
//!     Ok(())
//! }
//! ```

// Compiles the README's examples as doctests, so that they keep up with the API.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

mod lock;
mod naming;
mod progress;
mod retry;
mod route;
mod session;
mod state;
mod task;
mod verifier;

// Re-exports for convenience
pub use naming::{file_name_from_url, DEFAULT_FILE_NAME};
pub use progress::Progress;
pub use session::{Session, SessionBuilder, SessionLog, DEFAULT_USER_AGENT};
// DownloadTask is internal engine, not for public use.
pub use task::{DownloadJob, DownloadJobBuilder, DownloadStatus, DownloadSummary};
pub use verifier::{
    Bz2Verifier, GzVerifier, HashAlgorithm, HashVerifier, LengthVerifier, Verifier, VerifyOutcome,
};
