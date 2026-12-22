# riprendi for Python

Python bindings for [riprendi](https://github.com/ogiermaitre/riprendi): resumable, segmented HTTP downloads with integrity checks. The downloads run in Rust; the API is `asyncio`.

See the [riprendi README](https://github.com/ogiermaitre/riprendi/blob/main/riprendi/README.md#how-it-works) for how downloads are resumed, skipped and checked: the behaviour is the same from Python.

The Python API covers part of the Rust one: it downloads URLs to a path or to a file name taken from the URL, checks each file against an expected hash (`hash="md5:<hex>"`), and checks `.gz` and `.bz2` files with `verify_formats`. It has no jobs with an output directory and no custom verifiers: use the Rust library for those.

## Installation

```bash
pip install riprendi
# or, in a uv project
uv add riprendi
```

Wheels are published for Linux (x86_64, aarch64), macOS (x86_64, arm64) and Windows (x64), for Python 3.10 and later. Elsewhere, pip builds the extension from the source distribution, which needs a Rust toolchain (see [Building from source](#building-from-source)).

## Usage

```python
import asyncio

from riprendi import DownloadStatus, Session


async def main():
    session = Session(
        user_agent="MyDownloader/1.0 (contact@example.com)",
        global_max_connections=5,
        verify_formats=True,  # decode .gz and .bz2 files after download
    )

    summary = await session.download(
        "https://example.com/huge-file.gz",
        output_path="data.gz",
        hash="md5:5d41402abc4b2a76b9719d911017c592",  # optional: the published checksum
    )
    if summary.status == DownloadStatus.Failed:
        print(f"failed: {summary.error}")
    else:
        print(f"{summary.status}: {summary.file_path}")

    # Several files: summaries in the order of the jobs
    summaries = await session.download_all([
        ("https://example.com/a.bz2", None),  # file name taken from the URL
        ("https://example.com/b.bz2", "b-copy.bz2"),
        ("https://example.com/c.bz2", None, "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"),
    ])

    # Or one summary at a time, as each download ends
    stream = await session.download_stream([("https://example.com/c.bz2", None)])
    async for summary in stream:
        print(summary.url, summary.status)


asyncio.run(main())
```

## Session parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `user_agent` | `User-Agent` header. Some servers (Wikimedia) require a contact address in it. | `riprendi/<version>` |
| `global_max_connections` | Maximum number of concurrent connections, across all downloads. | 10 |
| `max_concurrent_downloads` | Downloads of a batch in progress at once, started in the order of the batch; 0 for no limit. Without a limit, all the files progress together and none is complete before the end. | 0 |
| `chunk_size` | Chunk size in bytes for segmented downloads. | 5242880 (5 MiB) |
| `save_state_interval` | Minimum seconds between two saves of the resume state. A killed process fetches again what it received since the last save. | 5 |
| `follow_redirects` | Follow HTTP redirects. | `True` |
| `show_progress` | Show progress bars on the terminal. | `False` |
| `show_summary` | Print a summary for each download. | `False` |
| `verify_formats` | Decode `.gz` and `.bz2` files after download to check their content. | `False` |
| `retries` | Retries in a row before a download is reported as failed. An attempt that completes a chunk or receives at least 1 MiB resets the count. | 5 |
| `retry_wait` | Seconds before the first retry, doubled at each further failure in a row. | 10.0 |
| `max_retry_wait` | Longest wait between two attempts, in seconds, the server's `Retry-After` included. | 300.0 |
| `connect_timeout` | Seconds allowed to open a connection (DNS, TCP, TLS). | 30.0 |
| `read_timeout` | Seconds a request may wait for data (headers, or between two reads of the body) before the attempt fails. No limit on the total duration. | 60.0 |
| `force_download` | Download again, ignoring existing files and saved states (status `Forced`). | `False` |

`output_path` is a `str` or a `pathlib.Path`. The directory must exist.

`headers` (in `download`, `download_all` and `download_stream`) is a dict of request headers sent with every request of the call, such as `{"Authorization": f"Bearer {token}"}` for an API. For an API that redirects to short-lived signed URLs (Wikimedia Enterprise), pass the API URL: riprendi reuses the signed URL for all the chunks, and asks the API for a new one when it is refused (see the riprendi README). Header values and signed URLs never appear in logs or summaries.

`hash` (in `download`, or as a third element of a job) is `algorithm:hex` with `md5`, `sha1` or `sha256`. A file that does not match is downloaded again once; if it still does not match, the download fails. A file that was already there is kept in that case. A malformed hash raises `ValueError` before anything is downloaded.

In `download_all` and `download_stream`, two jobs that would write to the same file are not run together: the first one runs, the later ones get the status `Failed`.

A download that fails after its retries does not raise: its summary has the status `DownloadStatus.Failed` and the reason in `error`. `RuntimeError` is raised only for errors outside the download itself. A permanent error (404, 410, other 4xx except 408 and 429) fails at once, without retries: a caller can then try another mirror. So do an invalid URL, an output directory that does not exist, and a file that another process is already downloading.

Cancelling a download (`task.cancel()`, `asyncio.wait_for` that expires) stops it, and so does dropping the stream of `download_stream` before its end. The chunks recorded in the saved state are kept: downloading the same file again resumes from them.

## Warnings

Warnings (a failed attempt and the wait before the next one, a saved state discarded, a server that ignores `Range`, a failed `HEAD` request) go to the standard `logging` module, under the `riprendi` logger (`riprendi.task`, ...), at the `WARNING` level. With no logging configuration, Python prints them on stderr. To silence them:

```python
import logging

logging.getLogger("riprendi").setLevel(logging.ERROR)
```

## Building from source

The extension is built with [maturin](https://www.maturin.rs). It needs a Rust toolchain and Python 3.10 or later. The extension uses Python's stable ABI (abi3): one wheel per platform serves every Python version from 3.10.

From the `riprendi-py/` directory:

```bash
uv venv
source .venv/bin/activate
uv pip install maturin

# Build and install into the virtual environment
maturin develop

# Or build a wheel
maturin build --release
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
