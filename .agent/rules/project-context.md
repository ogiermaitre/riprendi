---
trigger: always_on
---

# Project Context: Reprise (reprise-rs)

## Overview
**Reprise** is a high-performance, robust download utility and library written in Rust. It is designed to handle large file downloads with extreme reliability, supporting complex resumption, strict data integrity checks, and concurrent segmented downloading. It aims to replace fragile legacy crawler logic with a modern, type-safe, and efficient async architecture.

## Core Goals
1.  **Reliability**: Ensure downloads complete successfully even after network failures or interruptions. It prioritizes "correctness" over raw speed.
2.  **Integrity**: Guarantee data validity using mandatory length checks and optional archive structure verification (GZip/Bzip2) before marking a file as "Success."
3.  **Performance**: Efficiently manage resources using async Rust (`tokio`), supporting both segmented downloading (parallel chunks) and batch processing.
4.  **Usability**: Provide both a developer-friendly library API and a robust CLI tool.

## Architecture

### Library (`src/lib.rs`)
The core logic is encapsulated in the `reprise` library.

* **Session Management**:
    * `Session` struct acts as the central manager.
    * **Global Semaphore**: Enforces a strict limit on the *total* number of active TCP connections across all downloads to prevent server bans (e.g., limiting to 4 connections global).
    * **Configuration**: Manages User-Agent strings and timeout policies.

* **Download Strategy**:
    * **Segmented Downloading**: Supports splitting a single huge file into parallel segments (chunks) to maximize throughput on high-latency connections.
    * **Smart Resume**: Tracks progress via a `DownloadState` sidecar file (serialized map of completed chunks).
    * **Safety Rewind**: When resuming an interrupted stream, the downloader *must* rewind a safe buffer (e.g., 1MB) from the last known byte to prevent data corruption at the "seam."
    * **Redirect Handling**: Explicitly handles and follows HTTP 301/302 redirects (essential for Wikimedia mirrors).

* **Verification System**:
    * `Verifier` trait: A public, pluggable interface for file checks.
    * `LengthVerifier` (Mandatory): Strictly checks if bytes on disk match the server's `Content-Length` header.
    * `ArchiveVerifier` (Optional): Verifies integrity by streaming the file through a decompressor (Gzip/Bzip2/Xz) into a sink, ensuring the archive is not truncated or corrupted internally.

### CLI (`src/main.rs`)
The command-line interface exposes the library's features to the end-user.

* **Input Modes**:
    * **Single/Batch Args**: Accepts a list of URLs directly.
    * **Input File**: Accepts a file path (`--input-file`) containing a list of targets for batch jobs.

* **Configuration Flags**:
    * `--output` (`-o`): Rename output file (valid *only* when a single URL is provided to prevent ambiguity).
    * `--max-connections`: Sets the global connection budget (the semaphore limit).
    * `--chunk-size`: Defines the size of the download segments (e.g., 10MB chunks).
    * `--user-agent`: Override the default ID to comply with specific server policies.

* **Visuals**: Uses `indicatif` to render multi-bar progress views (global progress vs. individual file progress).