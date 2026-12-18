# Riprendi (Core)

**Riprendi** is a high-performance, robust download utility and library for Rust, designed to handle large file downloads with extreme reliability. It prioritizes data integrity and correctness, featuring a smart resume mechanism and strict verification options.

This crate (`riprendi`) contains both the library logic and the CLI binary, `rpd`.

## Features

- **Robust Resumption**: Never restart a large download again. Riprendi tracks progress in a lightweight sidecar file (`.riprendi`, see below) and automatically resumes from where it left off.
- **Data Integrity**: Enforces strict `Content-Length` checks and offers optional content verification (e.g., Gzip stream validation) to ensure downloaded files are not corrupted.
- **Parallel Segmented Downloading**: Splits large files into concurrently downloaded chunks to maximize throughput.
- **Smart Rewind**: Safely rewinds a few bytes on resume to prevent data corruption at the interruption boundary.

### The `.riprendi` State File
When a download starts, Riprendi creates a sidecar file with the extension `.riprendi` (e.g., `file.zip.riprendi`). This JSON file contains the download state, including which chunks have been successfully downloaded. 

If a download is interrupted, simply running the command again will detect this file and resume automatically. The `.riprendi` file is automatically deleted upon successful completion and verification.

## CLI Usage

### Installation

```bash
cargo install --path .
```

### Basic Usage

**Download a single file:**
```bash
rpd https://example.com/huge-dataset.zip
```

**Rename output file:**
```bash
rpd https://example.com/legacy-name.zip --output new-dataset.zip
```

### Batch Downloading

You can download multiple files in parallel (up to the global connection limit).

**From arguments:**
```bash
rpd https://site.com/file1.zip https://site.com/file2.zip
```

**From an input file:**
Create a file `urls.txt` with one URL per line:
```
https://site.com/part1.gz
https://site.com/part2.gz
```
Then run:
```bash
rpd --input-file urls.txt
```

### Options & Flags

| Flag | Description | Default |
|------|-------------|---------|
| `--output`, `-o` | Rename output file (single URL only). | Derived from URL |
| `--input-file` | Path to a file containing a list of URLs. | None |
| `--max-connections` | Global maximum number of concurrent TCP connections. | 10 |
| `--chunk-size` | Size of download segments in bytes. | 5MB |
| `--verify` | Enable content integrity verification (e.g., Gzip checks). | Disabled |
| `--verbose`, `-v` | Show detailed summary for each download. | False |
| `--hide-progress` | Hide progress bars (useful for logs). | False |

### Verification Example
To ensure that a downloaded Gzip file is valid (structurally intact) before marking it as "Success":

```bash
rpd https://example.com/data.tar.gz --verify
```
If the file is corrupted on the server or during transit (in a way that checksums miss but structure reveals), Riprendi will report an error.

## Library Usage

Add Riprendi to your `Cargo.toml`:

```toml
[dependencies]
riprendi = { path = "." } # Or version from crates.io
tokio = { version = "1", features = ["full"] }
anyhow = "1.0"
```

### Basic Example

```rust
use riprendi::SessionBuilder;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 1. Configure the session (global settings)
    let session = SessionBuilder::new()
        .global_max_connections(4) // Limit total concurrency
        .chunk_size(10 * 1024 * 1024) // 10MB chunks
        .show_progress(true)
        .build()?;

    // 2. Start a download
    let url = "https://example.com/file.zip".to_string();
    let summary = session.download(url, None).await?;

    println!("Download completed: {:?}", summary.file_path);
    Ok(())
}
```

### Advanced: Custom Verification

You can attach specific verifiers to a download job. For example, to enforce Gzip integrity checking programmatically:

```rust
use riprendi::{SessionBuilder, DownloadJobBuilder, GzVerifier, Verifier};
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let session = SessionBuilder::new().build()?;

    let job = DownloadJobBuilder::new("https://example.com/archive.gz".to_string())
        // Add Gzip verifier
        .add_verifier(Arc::new(GzVerifier::new())) 
        .build();

    let (summary, _) = session.execute(job).await?;
    
    if summary.verified {
        println!("File verified successfully!");
    }

    Ok(())
}
```
