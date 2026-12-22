# Fuzz targets

Two libFuzzer targets cover the parsers:

- `text_parser` feeds arbitrary bytes to the incremental text parser;
- `binary_parser` feeds arbitrary bytes to the binary frame parser.

The workspace excludes this directory, so `cargo test` does not need nightly.

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run text_parser
cargo +nightly fuzz run binary_parser
```

Crashes are minimized by libFuzzer and written to `fuzz/artifacts/`; corpus
entries live in `fuzz/corpus/` (both git-ignored).
