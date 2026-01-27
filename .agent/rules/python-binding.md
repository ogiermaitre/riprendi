---
trigger: always_on
---

# Reprise: Python Binding Architecture Rules

## 1. Workspace Authority
* **Strict Separation:** The project MUST be a Cargo Workspace.
    * `reprise/` (Core): Pure Rust. **NO** `pyo3` dependencies. **NO** `cdylib` crate-type.
    * `reprise-py/` (Bindings): The translation layer. Depends on `reprise` and `pyo3`.
* **Zero Pollution:** Do not modify `reprise/Cargo.toml` to add Python support. All Python support lives in `reprise-py`.

## 2. Technology Stack
* **Build System:** `maturin` (managed via `pyproject.toml` in root).
* **Async Runtime:** `tokio` (via `pyo3-asyncio`).
* **Core:** `reprise` (local workspace dependency).

## 3. Implementation Guidelines

### A. The "Wrapper" Pattern
* Never expose `reprise` structs directly to Python.
* Create "NewType" wrappers in `reprise-py` that hold the inner Rust struct.
* **Example:**
  ```rust
  #[pyclass]
  struct PySession { inner: reprise::Session }