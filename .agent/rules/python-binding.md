---
trigger: always_on
---

# Riprendi: Python Binding Architecture Rules

## 1. Workspace Authority
* **Strict Separation:** The project MUST be a Cargo Workspace.
    * `riprendi/` (Core): Pure Rust. **NO** `pyo3` dependencies. **NO** `cdylib` crate-type.
    * `riprendi-py/` (Bindings): The translation layer. Depends on `riprendi` and `pyo3`.
* **Zero Pollution:** Do not modify `riprendi/Cargo.toml` to add Python support. All Python support lives in `riprendi-py`.

## 2. Technology Stack
* **Build System:** `maturin` (managed via `pyproject.toml` in root).
* **Async Runtime:** `tokio` (via `pyo3-asyncio`).
* **Core:** `riprendi` (local workspace dependency).

## 3. Implementation Guidelines

### A. The "Wrapper" Pattern
* Never expose `riprendi` structs directly to Python.
* Create "NewType" wrappers in `riprendi-py` that hold the inner Rust struct.
* **Example:**
  ```rust
  #[pyclass]
  struct PySession { inner: riprendi::Session }