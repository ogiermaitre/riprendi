---
trigger: always_on
---

# Project Context: Riprendi (riprendi)

## Overview
**Riprendi** is a high-performance, robust download utility and library written in Rust. It prioritizes correctness, integrity, and resumability over raw speed.

## System Architecture
The project is structured as a **Cargo Workspace** to maintain strict separation between the core logic and language bindings.

### 1. Core Component (`riprendi/`)
The pure Rust implementation containing both the library and the CLI binary.

#### A. Library (`src/lib.rs`)
* **Session Management**: `Session` struct manages global concurrency (Semaphores) and configuration.
* **Download Engine**: Supports segmented downloading, "Smart Resume" (sidecar files), and "Safety Rewind" (rewinding ~1MB on resume).
* **Verification**:
    * **Length**: `LengthVerifier` (Checks Content-Length).
    * **Integrity**: `GzVerifier` and `Bz2Verifier` (Streaming decompression checks).

#### B. CLI (`src/main.rs`)
* **Interface**: `clap` (Derive API).
* **UI**: `indicatif` for progress bars. **(Exclusive to CLI)**.

### 2. Python Bindings (`riprendi-py/`)
The FFI layer exposing `riprendi` to the Python ecosystem.
* **Wrapper Pattern**: Wraps core Rust structs (e.g., `PySession` wraps `riprendi::Session`).
* **Async Bridge**: Maps Python `await` to Rust `tokio` Futures via `pyo3-asyncio`.
* **Zero-Copy**: Bridges data streams to Python buffers where possible.

## Core Goals
1.  **Reliability**: Ensure downloads complete successfully even after network failures.
2.  **Integrity**: Guarantee data validity before marking a file as "Success."
3.  **Performance**: Efficiently manage resources using async Rust (`tokio`).