# riprendi

Resumable, segmented HTTP downloads with integrity checks: a Rust library, the `rpd` command-line tool, and Python bindings.

A download that stops resumes where it stopped, a file that is already complete is not downloaded again, and a file that is truncated or corrupt (wrong length, invalid gzip or bzip2 data) is reported as failed instead of being taken for a good one.

```bash
cargo install --path riprendi
rpd --verify https://example.com/dumps/2026-11.bz2
```

## Repository layout

This is a Cargo workspace:

- [`riprendi/`](riprendi/README.md): the library and the `rpd` command. Its README explains how downloads are segmented, resumed, skipped and checked.
- [`riprendi-py/`](riprendi-py/README.md): Python bindings (`import riprendi`), built with PyO3 and maturin.

## Development

```bash
cargo test -p riprendi      # tests, doctests included
cargo clippy -p riprendi
cargo fmt
cargo run -p riprendi -- --help
```

The Python extension is built with maturin, from `riprendi-py/` (see its [README](riprendi-py/README.md#building-from-source)).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
