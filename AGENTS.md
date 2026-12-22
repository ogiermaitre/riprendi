# riprendi: notes for coding agents

What the downloader does (segments, resume, skip, checks, file names, failures) is described in [`riprendi/README.md`](riprendi/README.md#how-it-works), section "How it works". The tests encode these behaviours on purpose: when a test fails, fix the code, not the test, unless the change of behaviour was asked for. Keep that README section true when behaviour changes.

- `riprendi/` (library and `rpd` command) has no PyO3 dependency; all Python support lives in `riprendi-py/`.
- When the Python API changes, update `riprendi-py/python/riprendi/_riprendi.pyi` and `riprendi-py/README.md` by hand. `stubtest` compares the first with the module; nothing checks the second.
- The Rust examples of `riprendi/README.md` are compiled as doctests: mark them `rust no_run`.

## Commands

```bash
cargo test -p riprendi                 # includes the README doctests
cargo clippy -p riprendi --all-targets
cargo fmt --all
```

- `cargo build --workspace` fails to link `riprendi-py` on macOS (Python symbols are resolved at import time): use `-p riprendi` for Rust, and maturin for Python.
- Python extension, from `riprendi-py/`: `maturin develop` or `maturin build`. The extension uses the stable ABI (abi3): one build serves Python 3.10 and later.
- Python tests, from `riprendi-py/` (rebuild with `maturin develop` after each change in Rust):

```bash
uv sync --no-install-project
uv run --no-sync maturin develop
uv run --no-sync pytest
uv run --no-sync python -m mypy.stubtest riprendi
```
