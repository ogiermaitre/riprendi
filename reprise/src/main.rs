//! # Reprise CLI
//!
//! Command-line interface for the `reprise` download utility.
//! Supports single and batch downloads with resuming and parallelism.

use clap::{ArgGroup, Parser};
use reprise::SessionBuilder;
use std::path::PathBuf;

/// Command-line arguments definition.
///
/// Uses `clap` to parse arguments and create a help message.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
#[command(group(
    ArgGroup::new("input")
        .required(true)
        .args(["urls", "input_file"]),
))]
struct Args {
    /// URLs to download (space separated).
    #[arg(required = false)]
    urls: Vec<String>,

    /// Rename the output file (only valid for single URL).
    /// If not specified, the filename is derived from the URL.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// File containing a list of URLs to download (one per line).
    #[arg(short, long)]
    input_file: Option<PathBuf>,

    /// Global maximum number of concurrent TCP connections.
    /// This limits the load on the network/server across all downloads.
    #[arg(long, default_value_t = 10)]
    max_connections: usize,

    /// Chunk size in bytes for segmented downloads.
    /// Defaults to 5MB.
    #[arg(long, default_value_t = 5242880)] // 5MB
    chunk_size: u64,

    /// Show detailed summary for each download.
    #[arg(long, short = 'v', default_value_t = false)]
    verbose: bool,

    /// Hide progress bars.
    #[arg(long, default_value_t = false)]
    hide_progress: bool,

    /// Verify known file formats (gz, bz2) after download.
    #[arg(long, default_value_t = false)]
    verify: bool,

    /// Force download, overwriting existing files and ignoring resume state.
    #[arg(short, long, default_value_t = false)]
    force: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Safety Check: Ambiguous renaming
    // We cannot rename 10 files to the same "output.txt", so block it.
    if args.urls.len() > 1 && args.output.is_some() {
        anyhow::bail!("Cannot use --output when multiple URLs are provided.");
    }

    // Checking ambiguity for file input as well.
    if args.input_file.is_some() && args.output.is_some() {
        anyhow::bail!("Cannot use --output with --input-file (batch mode).");
    }

    // Initialize Session
    // This builder constructs the http client and semaphore.
    let session = SessionBuilder::new()
        .global_max_connections(args.max_connections)
        .chunk_size(args.chunk_size)
        // Enable progress bars and summary for CLI usage
        .show_progress(!args.hide_progress)
        .show_summary(args.verbose)
        .verify_formats(args.verify)
        .force_download(args.force)
        .build()?;

    println!("Session initialized successfully.");

    let jobs: Vec<(String, Option<PathBuf>)> = if !args.urls.is_empty() {
        if args.urls.len() == 1 {
            // Single URL, possibly with output rename
            vec![(args.urls[0].clone(), args.output)]
        } else {
            // Multiple URLs, no rename allowed (checked above)
            args.urls.into_iter().map(|u| (u, None)).collect()
        }
    } else if let Some(input_path) = args.input_file {
        println!("Reading targets from: {:?}", input_path);
        let content = tokio::fs::read_to_string(&input_path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read input file: {}", e))?;

        content
            .lines()
            .map(|line| line.trim().to_string())
            .filter(|line| !line.is_empty())
            .map(|url| (url, None))
            .collect()
    } else {
        // Should be unreachable due to clap required group, but safe fallback
        Vec::new()
    };

    if jobs.is_empty() {
        println!("No valid URLs found to download.");
        return Ok(());
    }

    println!("Starting {} download(s)...", jobs.len());
    let start_time = std::time::Instant::now();
    let results = session.download_all(jobs.clone()).await;
    let total_duration = start_time.elapsed();

    // Process results
    let mut success_count = 0;
    let mut verified_count = 0;
    let mut fail_count = 0;
    let mut total_bytes = 0u64;
    let mut failed_urls = Vec::new();

    for (i, res) in results.into_iter().enumerate() {
        match res {
            Ok((summary, _)) => {
                if summary.status != reprise::DownloadStatus::Skipped {
                    total_bytes += summary.total_size.unwrap_or(0);
                } else if let Some(size) = summary.total_size {
                    // Even if skipped, we might want to count the bytes of the file on disk?
                    // Usually "Total Downloaded" implies transferred bytes.
                    // Let's count only transferred bytes (implied by non-skipped, though resume is partial).
                    // Actually summary doesn't give "bytes_transferred", only "total_size".
                    // For now, let's just sum total_size of successful files for "Total Data"
                    total_bytes += size;
                }
                if summary.verified {
                    verified_count += 1;
                }
                success_count += 1;
            }
            Err(e) => {
                // If we are showing progress, the bar might have messed up the output line
                // But indicatif usually handles it.
                // We'll print errors at the end or if verbose?
                // Let's print error immediately but cleaner if possible.
                // For now, keep simple.
                if args.verbose {
                    eprintln!("\n[ERROR] Download failed for {}: {:#}", jobs[i].0, e);
                }
                fail_count += 1;
                failed_urls.push((jobs[i].0.clone(), e.to_string()));
            }
        }
    }

    println!("\n=== Batch Summary ===");
    println!("Duration:       {:.2?}", total_duration);
    println!("Success:        {}", success_count);
    println!("Failed:         {}", fail_count);
    if args.verify {
        println!("Verified:       {}", verified_count);
    }

    let mb = total_bytes as f64 / 1024.0 / 1024.0;
    if mb > 1024.0 {
        println!("Total Size:     {:.2} GB", mb / 1024.0);
    } else {
        println!("Total Size:     {:.2} MB", mb);
    }

    if total_duration.as_secs_f64() > 0.0 {
        let avg_speed = (total_bytes as f64 / 1024.0 / 1024.0) / total_duration.as_secs_f64();
        println!("Average Speed:  {:.2} MiB/s", avg_speed);
    }

    if !failed_urls.is_empty() {
        println!("\n[FAILED DOWNLOADS]");
        for (url, err) in failed_urls {
            println!(" - {}: {}", url, err);
        }
        std::process::exit(1);
    }

    Ok(())
}
