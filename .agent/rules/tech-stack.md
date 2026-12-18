---
trigger: always_on
---

# Tech Stack

## Core Rust (`riprendi/`)
* **Edition**: Rust 2021
* **Async Runtime**: `tokio` (features: full)
* **HTTP Client**: `reqwest` (features: stream, gzip, brotli)
* **CLI Parser**: `clap` (features: derive)
* **Error Handling**:
    * Library Internal: `thiserror`
    * Application/CLI: `anyhow`
* **Logging/Tracing**: `tracing` & `tracing-subscriber`
* **Progress UI**: `indicatif`
* **Serialization**: `serde`, `serde_json`
* **Compression**: `async-compression` (features: tokio, bzip2, gzip)
* **Testing**: `wiremock`

## Python Bindings (`riprendi-py/`)
* **Build Backend**: `maturin` (configured in root `pyproject.toml`)
* **FFI Layer**: `pyo3`
* **Async Bridge**: `pyo3-asyncio`
* **Target Interpreter**: Python 3.10+