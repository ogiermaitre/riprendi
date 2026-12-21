# riprendi

Resumable, segmented HTTP downloads with integrity checks, as a Rust library and as a command-line tool, `rpd`.

riprendi is made for large files that must arrive intact: a download that stops resumes where it stopped, a file that is already complete is not downloaded again, and a file that is truncated or corrupt is reported as failed instead of being kept.

## How it works

- **Segmented download.** When the server announces the file size and accepts ranges (`Accept-Ranges: bytes`), and the file is larger than one chunk, it is split into chunks (5 MiB by default) downloaded over several connections. Every chunk must come back as `206 Partial Content` with exactly the requested length. If the server sends the whole file instead (it ignores `Range`), riprendi falls back to a single stream. Otherwise the file is downloaded in a single stream.
- **Resume.** During a segmented download, the chunks already written are recorded in a state file next to the download, `<file>.riprendi` (JSON). Running the same download again resumes from it. The state is only used if it describes the same download: same size, same chunk size, and same remote file (`ETag` and `Last-Modified` from the server). Otherwise it is discarded with a warning and the download starts over. Chunk requests carry `If-Range`, so a file that changes on the server during the download is detected too. The state file is deleted once the download succeeds.
- **Files already present.** Without a state file, an existing file counts as complete when it has the remote size and, if the server sends `Last-Modified`, the same modification time. riprendi gives the files it downloads the server's `Last-Modified` time (like `wget -N`), so the next run recognizes them. A file with the right size but another date is downloaded again.
- **Checks.** After every download, and for files skipped as already present, the file length must match `Content-Length`. Optional verifiers then decode the content: gzip and bzip2 files are decoded through every stream (files made of several concatenated streams included), so a truncated or corrupt file is detected. A file that fails a check is deleted.
- **Bytes as served.** No `Accept-Encoding` is sent and nothing is decompressed on the fly: the file on disk is the file on the server.
- **File names.** Without an explicit output path, the name is the last segment of the URL path, percent-decoded, without the query string (`https://host/data.gz?token=x` gives `data.gz`). A URL with no file name gives `index.html`. In a batch, two downloads that would write to the same file are not run together: the first one runs, the later ones fail.
- **Failures.** An HTTP error status (`404`, `500`, …) fails the download; when the server refuses the file from the first request, nothing is written to disk. Each download is retried (2 retries by default) before it is reported as failed.

## Command line: `rpd`

### Installation

From a clone of the repository:

```bash
cargo install --path riprendi
```

This installs the `rpd` command.

### Usage

```bash
# One file, named after the URL
rpd https://example.com/huge-dataset.zip

# One file, with another name
rpd https://example.com/legacy-name.zip --output new-dataset.zip

# Several files, downloaded concurrently within the global connection limit
rpd https://site.com/file1.zip https://site.com/file2.zip

# URLs read from a file, one per line (blank lines are ignored)
rpd --input-file urls.txt

# Check the content of .gz and .bz2 files after download
rpd https://example.com/data.tar.gz --verify
```

At the end, `rpd` prints a summary and lists the downloads that failed, with the reason. It exits with status 1 if any download failed.

### Options

| Flag | Description | Default |
|------|-------------|---------|
| `-o`, `--output <PATH>` | Output file (only with a single URL). | Name taken from the URL |
| `-i`, `--input-file <PATH>` | File listing the URLs to download, one per line. | |
| `--max-connections <N>` | Maximum number of concurrent connections, across all downloads. | 10 |
| `--chunk-size <BYTES>` | Chunk size for segmented downloads. | 5242880 (5 MiB) |
| `--verify` | Decode `.gz` and `.bz2` files after download to check their content. | Off |
| `-f`, `--force` | Download again, ignoring existing files and saved states. | Off |
| `-v`, `--verbose` | Print a summary for each download. | Off |
| `--hide-progress` | Hide the progress bars. | Off |

## Library

```toml
[dependencies]
riprendi = { git = "https://github.com/ogiermaitre/riprendi", branch = "main" }
tokio = { version = "1", features = ["full"] }
anyhow = "1"
```

The library also builds without the command-line tool: `default-features = false` leaves out the `cli` feature (`clap` and `tracing-subscriber`).

The library prints nothing on its own, except the summaries asked for with `show_summary`. Its warnings (a saved state discarded, a server that ignores `Range`, a failed `HEAD` request) are [`tracing`](https://docs.rs/tracing) events at the `WARN` level: install a subscriber, such as `tracing_subscriber::fmt().init()`, to see them.

### Download one file

```rust no_run
use riprendi::{DownloadStatus, SessionBuilder};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let session = SessionBuilder::new()
        .global_max_connections(4)
        .chunk_size(10 * 1024 * 1024) // 10 MiB
        .show_progress(true)
        .build()?;

    let summary = session
        .download("https://example.com/file.zip".to_string(), None)
        .await?;

    // A download that failed after all its retries comes back as `Ok`, with status `Failed`.
    match summary.status {
        DownloadStatus::Failed => eprintln!("failed: {:?}", summary.error),
        status => println!("{:?}: {}", status, summary.file_path.display()),
    }
    Ok(())
}
```

`summary.status` is `Downloaded`, `Resumed` (continued from the state a previous run left; `summary.resumed_bytes` says how much was reused), `Skipped` (already present), `Forced` (downloaded with `force_download` set) or `Failed`. When a saved state could not be used, `summary.discarded_state` says why. A retry within the same call is not a resume: it shows in `summary.retries`.

### Jobs with verifiers

A `DownloadJob` sets the output path or directory and the verifiers of one download. `execute_all` runs several jobs concurrently and returns their results in the same order. `execute_stream` runs them the same way but yields each result as soon as its job ends; `summary.url` tells which job it is. `download_all` and `download_stream` do the same for `(url, output_path)` pairs.

```rust no_run
use riprendi::{Bz2Verifier, DownloadJobBuilder, SessionBuilder};
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let session = SessionBuilder::new().retries(5).build()?;

    let jobs = ["2026-10", "2026-11"]
        .iter()
        .map(|month| {
            DownloadJobBuilder::new(format!("https://example.com/dumps/{month}.bz2"))
                .output_dir("dumps")
                .add_verifier(Arc::new(Bz2Verifier::new()))
                .build()
        })
        .collect();

    for result in session.execute_all(jobs).await {
        let summary = result?;
        println!("{:?} {:?} verified={}", summary.status, summary.file_path, summary.verified);
    }
    Ok(())
}
```

Other verifiers can be written by implementing the `Verifier` trait: `verify` returns `VerifyOutcome::Invalid(reason)` for a file that is not valid, and an error only when the check itself could not run (for example, the file cannot be read). It receives a `Progress` to report how much of the file it has checked; `Progress::hidden()` serves when calling a verifier directly.

`SessionLog` gathers summaries into a JSON report, and `file_name_from_url` gives the file name riprendi derives from a URL.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
