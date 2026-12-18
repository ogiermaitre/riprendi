# Riprendi Python Bindings (`riprendi-py`)

This crate provides Python bindings for the `riprendi` high-performance download library. It exposes the core functionality of Riprendi to Python asynchronous applications.

## High-Level Features

- **Asyncio Support**: Native integration with Python's `asyncio` for non-blocking downloads.
- **Robustness**: Inherits Riprendi's smart resume, segmenting, and verification capabilities.
- **Type Hints**: Fully typed API for better developer experience.

## Usage

```python
import riprendi
import asyncio

async def main():
    # 1. Initialize the session
    session = riprendi.Session(
        user_agent="MyDownloader/1.0",
        global_max_connections=5,
        show_progress=True
    )

    # 2. Download a file
    summary = await session.download(
        "https://example.com/huge-file.zip",
        output_path="data.zip"
    )

    print(f"Downloaded to {summary.file_path}")
    print(f"Status: {summary.status}")

if __name__ == "__main__":
    asyncio.run(main())
```

## Building from Source

This project uses `maturin` to build the Python extension from Rust code.

### Prerequisites

- Rust toolchain (stable)
- Python 3.7+
- `uv` (recommended) or `pip`

### Build Steps

1.  **Setup Virtual Environment**
    ```bash
    uv venv
    source .venv/bin/activate
    ```

2.  **Install Build Tools**
    ```bash
    uv pip install maturin
    ```

3.  **Build and Install**
    
    To build the bindings and install them into your current virtual environment:
    ```bash
    maturin develop
    ```
    
    To build a release wheel:
    ```bash
    maturin build --release
    ```
