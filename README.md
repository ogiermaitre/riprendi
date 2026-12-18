# Riprendi Workspace

**Riprendi** is a robust, segmented download utility built in Rust. This repository contains the source code for the core Rust library/CLI and its Python bindings.

## Project Structure

This project is organized as a Cargo Workspace:

- **`riprendi/`**: The Core Rust library and CLI application.
  - Contains the specialized download engine, session management, and verification logic.
  - [See Documentation](riprendi/README.md)

- **`riprendi-py/`**: Python bindings for Riprendi.
  - Exposes the Riprendi engine to Python via `pyo3`.
  - [See Documentation](riprendi-py/README.md)

## Building the Project

### Prerequisites
- **Rust Toolchain**: Ensure you have a recent stable version of Rust installed (via `rustup`).
- **Python**: (Optional) Required only if building the Python bindings.

### Building the Rust CLI (`rpd`)

To build the standalone command-line tool:

```bash
# Build release binary
cargo build --release -p riprendi

# Run directly
cargo run -p riprendi -- --help
```

The binary will be located at `target/release/rpd`.

### Building the Python Bindings (`riprendi-py`)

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

For more detailed Python instructions, refer to [riprendi-py/README.md](riprendi-py/README.md).

## Development

- **Run Tests**: `cargo test`
- **Lint**: `cargo clippy`
- **Format**: `cargo fmt`

## License

[MIT](LICENSE)
