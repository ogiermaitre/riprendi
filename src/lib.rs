//! # Reprise Library
//!
//! `reprise` is a robust, high-performance download utility and library designed for reliability and integrity.
//! It supports segmented downloading, automatic resumption, and strict verification mechanisms.
//!
//! ## Modules
//!
//! - [`session`]: The main entry point for configuring and executing downloads.
//! - [`task`]: Defines the units of work (`DownloadJob`, `DownloadTask`) and their results (`DownloadSummary`).
//! - [`verifier`]: Traits and implementations for file integrity checking (e.g., Size, Gzip).
//! - [`state`]: Internal state management for download resumption.
//!
//! ## Example
//!
//! ```rust,no_run
//! use reprise::SessionBuilder;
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

pub mod session;
pub mod state;
pub mod task;
pub mod verifier;

// Re-exports for convenience
pub use session::{Session, SessionBuilder};
pub use state::DownloadState;
pub use task::{DownloadJob, DownloadJobBuilder, DownloadStatus, DownloadSummary, DownloadTask};
pub use verifier::{ArchiveVerifier, Bz2Verifier, GzVerifier, LengthVerifier, Verifier};
