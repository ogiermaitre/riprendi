//! # Riprendi Library
//!
//! `riprendi` is a robust, high-performance download utility and library designed for reliability and integrity.
//! It supports segmented downloading, automatic resumption, and strict verification mechanisms.
//!
//! ## Modules
//!
//!
//! ## Core Components
//!
//! - [`Session`]: The main entry point for configuring and executing downloads.
//! - [`DownloadJob`]: Defines the work to be done.
//! - [`DownloadSummary`]: The result of a completed download.
//! - [`Verifier`]: Trait for file integrity checking (e.g., [`LengthVerifier`], [`GzVerifier`]).
//!
//!
//! ## Example
//!
//! ```rust,no_run
//! use riprendi::SessionBuilder;
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let session = SessionBuilder::new()
//!         .chunk_size(10 * 1024 * 1024) // 10MB chunks
//!         .build()?;
//!
//!     let summary = session.download("https://example.com/file.zip".to_string(), None).await?;
//!     println!("Downloaded to: {:?}", summary.file_path);
//!     Ok(())
//! }
//! ```

mod naming;
mod session;
mod state;
mod task;
mod verifier;

// Re-exports for convenience
pub use naming::{file_name_from_url, DEFAULT_FILE_NAME};
pub use session::{Session, SessionBuilder, SessionLog};
pub use state::{DownloadState, RemoteIdentity, STATE_VERSION};
// DownloadTask is internal engine, not for public use.
pub use task::{DownloadJob, DownloadJobBuilder, DownloadStatus, DownloadSummary};
pub use verifier::{
    ArchiveVerifier, Bz2Verifier, GzVerifier, LengthVerifier, Verifier, VerifyOutcome,
};
