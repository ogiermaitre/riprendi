# riprendi

Resumable, segmented HTTP downloads with integrity checks, as a Rust library and as a command-line tool, `rpd`.

riprendi is made for large files that must arrive intact: a download that stops resumes where it stopped, a file that is already complete is not downloaded again, and a file that is truncated or corrupt is reported as failed instead of being taken for a good one.

## How it works

- **Segmented download.** When the server announces the file size and accepts ranges (`Accept-Ranges: bytes`), and the file is larger than one chunk, it is split into chunks (5 MiB by default) downloaded over several connections. Every chunk must come back as `206 Partial Content` with exactly the requested length, and its `Content-Range`, when the server sends one, must give the requested range and the same file size as the `HEAD`. If the server sends the whole file instead (it ignores `Range`), riprendi falls back to a single stream. Otherwise the file is downloaded in a single stream.
- **Final name.** A download is written to `<file>.part`, and renamed to `<file>` once it is complete and has passed its checks. So a file under its final name is complete and checked, even if the process was killed (a power failure is another matter: riprendi does not force the data to disk before the rename). When a download replaces a file, the previous one stays intact until then: the disk must have room for both, and a download that fails leaves it as it was. If the path is a symbolic link, the link is replaced, not the file it points to.
- **Resume.** During a segmented download, what is already written is recorded in a state file next to it, `<file>.riprendi` (JSON), saved at most every 5 s (`save_state_interval`): the completed chunks, and how far the others got. A killed process loses only what it received since the last save, about 5 s of data, whatever the chunk size. Running the same download again resumes from it, inside the unfinished chunks too. The state is only used if it describes the same download: same size, same chunk size, and same remote file (`ETag` and `Last-Modified` from the server). When the download continues from another server (a mirror), whose `ETag` cannot be compared, the same size and `Last-Modified` suffice. Otherwise the state is discarded with a warning and the download starts over. Chunk requests carry `If-Range`, so a file that changes on the server during the download is detected too. The state file is deleted once the file has its final name: a process killed during the checks leaves a complete `<file>.part`, which the next run checks without downloading it again. A download in a single stream has no state file and cannot be resumed: it starts over. A download that riprendi 0.1 left unfinished (it wrote straight to `<file>`) is resumed too.
- **One download per file.** Two downloads of the same file at the same time, such as a cron job that overlaps the previous one, would damage each other's `<file>.part`. A download holds a lock on `<file>.riprendi.lock` until it ends, and a second one fails at once, without retries. The system releases the lock when a process ends, even killed: a lock file left behind blocks nothing, and the next run removes it. On a network share, if the machine itself crashes or loses the network, the server may keep the lock until the session expires, and new downloads of that file are refused until then. On a file system without locks (some network shares), downloads run unprotected.
- **Files already present.** Without a state file, an existing file counts as complete when it has the remote size and, if the server sends `Last-Modified`, the same modification time. riprendi gives the files it downloads the server's `Last-Modified` time (like `wget -N`), so the next run recognizes them. A file with the right size but another date is downloaded again.
- **Checks.** After every download, and for files skipped as already present, the file length must match `Content-Length`. Optional verifiers then check the content: a hash (md5, sha1 or sha256) compared with the published one, or gzip and bzip2 files decoded through every stream (files made of several concatenated streams included), so a truncated or corrupt file is detected. The files of a batch are checked in parallel, at most one per core. A downloaded file that fails a check is deleted and downloaded again once; if it fails again, the download fails. A file already present that fails a check is downloaded once too, but it is not deleted: it stays in place, even if it is corrupt, until a new file passes the checks (the expected hash may be the one that is wrong).
- **Bytes as served.** No `Accept-Encoding` is sent and nothing is decompressed on the fly: the file on disk is the file on the server.
- **File names.** Without an explicit output path, the name is the last segment of the URL path, percent-decoded, without the query string (`https://host/data.gz?token=x` gives `data.gz`). A URL with no file name gives `index.html`. On Windows, characters that a file name cannot have are percent-encoded (`a:b` gives `a%3Ab`), and device names get an underscore (`NUL.txt` gives `_NUL.txt`). In a batch, two downloads that would write to the same file are not run together: the first one runs, the later ones fail.
- **Stalls.** A request fails when no data arrives for 60 s (`read_timeout`), waiting for the response headers or between two reads of the body, and when a connection cannot be opened in 30 s (`connect_timeout`). The total duration of a request is not limited: a large file may take hours. A stall fails the attempt like any other network error, and the attempt is retried.
- **Closed connections.** When the server closes a connection before answering a request (it can happen when a keep-alive connection is reused), the request is sent again at once, one time, on another connection. This does not count as a retry.
- **Failures.** When the server refuses the file from the first request, nothing is written to disk. A permanent error (`404`, `410`, and other `4xx` except `408` and `429`) fails the download at once, without retries, so that the caller can try another mirror. So do a redirect when `follow_redirects` is off, an invalid URL, and an output directory that does not exist (riprendi does not create it) or that cannot be written to. Network errors, stalls, `408`, `429` and `5xx` (on `HEAD` too) are retried, after a wait: 10 s before the first retry, doubled at each further failure in a row, at most 300 s, and at least the server's `Retry-After` within that maximum. A download fails after 5 failures in a row (`retries`); an attempt that completes a chunk or receives at least 1 MiB resets the count, so a long download over a flaky connection fails only when it stops making progress. When an attempt fails, the state is saved first: neither the retry nor the next run downloads again what was received, apart from up to 1 MiB for each of the other chunks in progress.
- **APIs that redirect to short-lived URLs.** Some APIs (the Wikimedia Enterprise snapshots, for example) take a token in a header and answer every `GET` with a redirect to a signed URL valid for a short time (a minute, for example). Give riprendi the API URL and the header (`DownloadJobBuilder::header`, `headers=` in Python, `-H` for `rpd`), not a signed URL: the `HEAD` and the first chunk request go to the API, and the other chunks go straight to the signed URL it redirected to. When that URL is refused (`401`, `403`, `404` or `410`, usually because it expired), one chunk asks the API for a new one and the others use it; this does not count as a retry. So the number of calls to the API depends on how long a signed URL lives, not on the number of chunks. `Range` and `If-Range` go to the signed URL; `Authorization` and `Cookie` do not when it is on another host (other headers do). A request already started goes on after its URL expires. Headers and signed URLs never appear in logs, summaries, errors or the saved state: a signed URL is a credential too. A token that expires during a download fails it when a new signed URL is needed (`401` from the API is permanent), with its state saved: running it again with a new token resumes it. This applies to any URL that redirects. To know whether it does, the other chunks wait for the response headers of the first one.
- **Connections.** `global_max_connections` bounds the requests in flight across all the downloads of a session, `HEAD` requests included. Without `max_concurrent_downloads`, every download of a batch starts at once and they share the connections, so all the files progress together; with it, downloads start in the order of the batch, a few at a time, and the first ones complete first.

## Command line: `rpd`

### Installation

```bash
cargo install riprendi
```

This installs the `rpd` command. From a clone of the repository: `cargo install --path riprendi`.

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
| `--max-concurrent-downloads <N>` | Downloads in progress at once, started in the order given; 0 for no limit. | 0 |
| `--chunk-size <BYTES>` | Chunk size for segmented downloads. | 5242880 (5 MiB) |
| `--verify` | Decode `.gz` and `.bz2` files after download to check their content. | Off |
| `-f`, `--force` | Download again, ignoring existing files and saved states. | Off |
| `-H`, `--header <"NAME: VALUE">` | Extra request header for every request, repeatable (`-H "Authorization: Bearer <token>"`). | |
| `--hash <ALGO:HEX>` | Expected hash of the file (`md5`, `sha1` or `sha256`), only with a single URL. | |
| `--retries <N>` | Failures in a row before a download is reported as failed. | 5 |
| `--retry-wait <SECONDS>` | Wait before the first retry, doubled at each further failure in a row. | 10 |
| `--max-retry-wait <SECONDS>` | Longest wait between two attempts, `Retry-After` included. | 300 |
| `--connect-timeout <SECONDS>` | Time allowed to open a connection. | 30 |
| `--read-timeout <SECONDS>` | Time without data before an attempt fails. | 60 |
| `-v`, `--verbose` | Print a summary for each download. | Off |
| `--hide-progress` | Hide the progress bars. | Off |

## Library

```toml
[dependencies]
riprendi = "0.2"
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

`DownloadJobBuilder::header(name, value)` adds a request header, such as a token for an API.

`HashVerifier::parse("md5:<hex>")` checks a file against a published checksum. `session.job(url, path)` gives the job `download` would run, with the session's format verifiers, to add one to:

```rust no_run
use riprendi::{HashVerifier, SessionBuilder};
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let session = SessionBuilder::new().global_max_connections(2).build()?;
    let mut job = session.job("https://example.com/dump.sql.gz", None);
    job.verifiers.push(Arc::new(HashVerifier::parse(
        "md5:5d41402abc4b2a76b9719d911017c592",
    )?));
    let summary = session.execute(job).await?;
    println!("{:?} verified={}", summary.status, summary.verified);
    Ok(())
}
```

Other verifiers can be written by implementing the `Verifier` trait: `verify` returns `VerifyOutcome::Invalid(reason)` for a file that is not valid, and an error only when the check itself could not run (for example, the file cannot be read). It receives a `Progress` to report how much of the file it has checked; `Progress::hidden()` serves when calling a verifier directly.

`SessionLog` gathers summaries into a JSON report, and `file_name_from_url` gives the file name riprendi derives from a URL.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
