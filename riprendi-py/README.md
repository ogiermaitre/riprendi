# riprendi for Python

Python bindings for [riprendi](https://github.com/ogiermaitre/riprendi): resumable, segmented HTTP downloads with integrity checks. The downloads run in Rust; the API is `asyncio`.

See the [riprendi README](https://github.com/ogiermaitre/riprendi/blob/main/riprendi/README.md#how-it-works) for how downloads are resumed, skipped and checked: the behaviour is the same from Python.

The Python API covers part of the Rust one: it downloads URLs to a path or to a file name taken from the URL, and checks `.gz` and `.bz2` files with `verify_formats`. It has no jobs with an output directory and no custom verifiers: use the Rust library for those.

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

    summary = await session.download("https://example.com/huge-file.gz", output_path="data.gz")
    if summary.status == DownloadStatus.Failed:
        print(f"failed: {summary.error}")
    else:
        print(f"{summary.status}: {summary.file_path}")

    # Several files: summaries in the order of the jobs
    summaries = await session.download_all([
        ("https://example.com/a.bz2", None),  # file name taken from the URL
        ("https://example.com/b.bz2", "b-copy.bz2"),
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
| `chunk_size` | Chunk size in bytes for segmented downloads. | 5242880 (5 MiB) |
| `save_state_interval` | Minimum seconds between two saves of the resume state. | 60 |
| `follow_redirects` | Follow HTTP redirects. | `True` |
| `show_progress` | Show progress bars on the terminal. | `False` |
| `show_summary` | Print a summary for each download. | `False` |
| `verify_formats` | Decode `.gz` and `.bz2` files after download to check their content. | `False` |
| `retries` | Retries after a failed attempt. | 2 |
| `force_download` | Download again, ignoring existing files and saved states (status `Forced`). | `False` |

In `download_all` and `download_stream`, two jobs that would write to the same file are not run together: the first one runs, the later ones get the status `Failed`.

A download that fails after its retries does not raise: its summary has the status `DownloadStatus.Failed` and the reason in `error`. `RuntimeError` is raised only for errors outside the download itself.

## Warnings

Warnings (a saved state discarded, a server that ignores `Range`, a failed `HEAD` request) go to the standard `logging` module, under the `riprendi` logger (`riprendi.task`, ...), at the `WARNING` level. With no logging configuration, Python prints them on stderr. To silence them:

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
