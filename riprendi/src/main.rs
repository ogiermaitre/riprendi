//! # Riprendi CLI
//!
//! Command-line interface for the `riprendi` download utility.
//! Supports single and batch downloads with resuming and parallelism.

use clap::{ArgGroup, Parser};
use riprendi::{HashVerifier, SessionBuilder};
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Command-line arguments definition.
///
/// Uses `clap` to parse arguments and create a help message.
#[derive(Parser, Debug)]
#[command(name = "rpd", author, version, about, long_about = None)]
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

    /// Downloads in progress at once, started in the order given (0: no limit).
    #[arg(long, default_value_t = 0)]
    max_concurrent_downloads: usize,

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

    /// Retries in a row before a download is reported as failed. An attempt that makes
    /// progress resets the count; permanent errors (404, 410, ...) are not retried.
    #[arg(long, default_value_t = 5)]
    retries: u32,

    /// Seconds to wait before the first retry; doubled at each further failure in a row.
    #[arg(long, default_value_t = 10.0, value_parser = parse_seconds)]
    retry_wait: f64,

    /// Longest wait between two attempts, in seconds (server's Retry-After included).
    #[arg(long, default_value_t = 300.0, value_parser = parse_seconds)]
    max_retry_wait: f64,

    /// Seconds allowed to open a connection (DNS, TCP, TLS).
    #[arg(long, default_value_t = 30.0, value_parser = parse_seconds)]
    connect_timeout: f64,

    /// Seconds a request may wait for data before the attempt fails (a stalled connection).
    #[arg(long, default_value_t = 60.0, value_parser = parse_seconds)]
    read_timeout: f64,

    /// Expected hash of the file, as algorithm:hex (md5, sha1 or sha256). Only with a single URL.
    #[arg(long)]
    hash: Option<String>,

    /// Extra request header, "Name: value", sent with every request (repeatable), e.g.
    /// -H "Authorization: Bearer <token>". A redirect to another host drops Authorization.
    #[arg(short = 'H', long = "header", value_parser = parse_header)]
    headers: Vec<(String, String)>,
}

/// A header given as "Name: value".
fn parse_header(value: &str) -> Result<(String, String), String> {
    let (name, value) = value
        .split_once(':')
        .ok_or_else(|| "expected \"Name: value\"".to_string())?;
    Ok((name.trim().to_string(), value.trim().to_string()))
}

/// A number of seconds, finite and not negative.
fn parse_seconds(value: &str) -> Result<f64, String> {
    let seconds: f64 = value.parse().map_err(|e| format!("{e}"))?;
    Duration::try_from_secs_f64(seconds)
        .map(|_| seconds)
        .map_err(|_| format!("{value} is not a number of seconds >= 0"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // The library reports its warnings as tracing events: print them on stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        // Colours only on a terminal, not in a redirected log.
        .with_ansi(std::io::stderr().is_terminal())
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .without_time()
        .init();

    // `--output` names one file: it cannot apply to several URLs.
    if args.urls.len() > 1 && args.output.is_some() {
        anyhow::bail!("Cannot use --output when multiple URLs are provided.");
    }

    // Checking ambiguity for file input as well.
    if args.input_file.is_some() && args.output.is_some() {
        anyhow::bail!("Cannot use --output with --input-file (batch mode).");
    }

    // `--hash` describes one file.
    if args.hash.is_some() && (args.urls.len() != 1 || args.input_file.is_some()) {
        anyhow::bail!("--hash needs a single URL.");
    }
    let hash = args.hash.as_deref().map(HashVerifier::parse).transpose()?;

    // Initialize Session
    // This builder constructs the http client and semaphore.
    let session = SessionBuilder::new()
        .global_max_connections(args.max_connections)
        .max_concurrent_downloads(args.max_concurrent_downloads)
        .chunk_size(args.chunk_size)
        // Enable progress bars and summary for CLI usage
        .show_progress(!args.hide_progress)
        .show_summary(args.verbose)
        .verify_formats(args.verify)
        .force_download(args.force)
        .retries(args.retries)
        .retry_wait(Duration::from_secs_f64(args.retry_wait))
        .max_retry_wait(Duration::from_secs_f64(args.max_retry_wait))
        .connect_timeout(Duration::from_secs_f64(args.connect_timeout))
        .read_timeout(Duration::from_secs_f64(args.read_timeout))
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
        // The clap group requires `urls` or `--input-file`.
        unreachable!("clap requires URLs or an input file")
    };

    if jobs.is_empty() {
        println!("No valid URLs found to download.");
        return Ok(());
    }

    println!("Starting {} download(s)...", jobs.len());
    let start_time = std::time::Instant::now();
    let mut download_jobs: Vec<_> = jobs
        .iter()
        .map(|(url, path)| {
            let mut job = session.job(url.clone(), path.clone());
            job.headers = args.headers.clone();
            job
        })
        .collect();
    if let Some(hash) = hash {
        download_jobs[0].verifiers.insert(0, Arc::new(hash));
    }
    let results = session.execute_all(download_jobs).await;
    let total_duration = start_time.elapsed();

    // Process results
    let mut success_count = 0;
    let mut verified_count = 0;
    let mut fail_count = 0;
    let mut total_bytes = 0u64;
    let mut downloaded_bytes = 0u64;
    let mut failed_urls = Vec::new();

    for (i, res) in results.into_iter().enumerate() {
        // A download that failed after all retries comes back as `Ok` with status `Failed`;
        // `Err` is only returned for errors outside the download itself.
        let failure = match res {
            Ok(summary) if summary.status == riprendi::DownloadStatus::Failed => {
                Some(summary.error.unwrap_or_else(|| "unknown error".to_string()))
            }
            Ok(summary) => {
                // Sizes of the files obtained, skipped ones included; the speed only counts
                // the bytes downloaded now (not skipped files, not resumed bytes).
                let size = summary.total_size.unwrap_or(0);
                total_bytes += size;
                if summary.status != riprendi::DownloadStatus::Skipped {
                    downloaded_bytes += size.saturating_sub(summary.resumed_bytes);
                }
                if summary.verified {
                    verified_count += 1;
                }
                success_count += 1;
                None
            }
            Err(e) => Some(format!("{:#}", e)),
        };

        if let Some(err) = failure {
            if args.verbose {
                eprintln!("\n[ERROR] Download failed for {}: {}", jobs[i].0, err);
            }
            fail_count += 1;
            failed_urls.push((jobs[i].0.clone(), err));
        }
    }

    println!("\n=== Batch Summary ===");
    println!("Duration:       {:.2?}", total_duration);
    println!("Success:        {}", success_count);
    println!("Failed:         {}", fail_count);
    if args.verify || args.hash.is_some() {
        println!("Verified:       {}", verified_count);
    }

    let mb = total_bytes as f64 / 1024.0 / 1024.0;
    if mb > 1024.0 {
        println!("Total Size:     {:.2} GB", mb / 1024.0);
    } else {
        println!("Total Size:     {:.2} MB", mb);
    }

    if total_duration.as_secs_f64() > 0.0 {
        let avg_speed = (downloaded_bytes as f64 / 1024.0 / 1024.0) / total_duration.as_secs_f64();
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
