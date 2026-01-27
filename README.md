# Reprise Workspace

**Reprise** is a robust, segmented download utility built in Rust. This repository contains the source code for the core Rust library/CLI and its Python bindings.

## Project Structure

This project is organized as a Cargo Workspace:

- **`reprise/`**: The Core Rust library and CLI application.
  - Contains the specialized download engine, session management, and verification logic.
  - [See Documentation](reprise/README.md)

- **`reprise-py/`**: Python bindings for Reprise.
  - Exposes the Reprise engine to Python via `pyo3`.
  - [See Documentation](reprise-py/README.md)

## Building the Project

### Prerequisites
- **Rust Toolchain**: Ensure you have a recent stable version of Rust installed (via `rustup`).
- **Python**: (Optional) Required only if building the Python bindings.

### Building the Rust CLI (`reprise`)

To build the standalone command-line tool:

```bash
# Build release binary
cargo build --release -p reprise

# Run directly
cargo run -p reprise -- --help
```

The binary will be located at `target/release/reprise`.

### Building the Python Bindings (`reprise-py`)

The Python bindings use `maturin` as the build backend.

1.  **Install Maturin**:
    ```bash
    pip install maturin
    # OR using uv
    uv tool install maturin
    ```

2.  **Build and Install**:
    ```bash
    # Install into current virtualenv
    maturin develop
    
    # Or build a wheel
    maturin build --release
    ```

For more detailed Python instructions, refer to [reprise-py/README.md](reprise-py/README.md).

## Development

- **Run Tests**: `cargo test`
- **Lint**: `cargo clippy`
- **Format**: `cargo fmt`

## License

[MIT](LICENSE)
