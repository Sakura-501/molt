# Testing strategy

Compatibility is the product, so it has to be verified rather than assumed.
Molt combines classical tests with differential testing against memcached.

## Test pyramid

| Layer | What it proves | Tool |
| --- | --- | --- |
| Unit | Each function does what it says | `cargo test` |
| Property | Invariants hold for arbitrary input | `proptest` |
| Model | Store behaves like a simple reference model | custom harness |
| Integration | Server + parser + store speak the protocol | `tokio::io::duplex` |
| Differential | Molt matches memcached | custom harness |
| Client | Real clients work unmodified | language-specific CI |
| Fuzz | No panic/hang on hostile input | `cargo-fuzz` |
| Load / soak | Performance and memory stay stable | `memtier_benchmark` |

## Property tests

- **Parser**: for arbitrary byte sequences, `next_request()` never panics and
  either returns a request, `None`, or a `ProtocolError`; feeding the same
  bytes in random chunk sizes yields the same sequence of results.
- **Store**: after a random sequence of operations,
  `used_bytes == sum(item sizes)`, `used_bytes <= max_bytes` and
  `curr_items == entries.len()`.
- **Arithmetic**: `incr` then `decr` by the same delta never exceeds the
  original value; `decr` never underflows.

## Model test

A `HashMap<Vec<u8>, (Vec<u8>, u32, Option<Instant>)>` reference model is driven
by the same random operation sequence as the real store, and their observable
results are compared after every step. This catches bookkeeping bugs in
eviction, expiry and append/prepend.

## Differential testing against memcached

Design:

1. Start memcached on port A and Molt on port B with equivalent
   limits (`-m`, `-I`, `-c`).
2. Generate command streams from:
   - a hand-written corpus of edge cases (empty values, max key length,
     multi-key get, `noreply`, bad chunks, expired items, arithmetic overflow,
     append/prepend, `flush_all`);
   - a random-but-seeded generator over the command grammar.
3. Send the same bytes to both servers over raw TCP.
4. Compare byte-for-byte after normalizing volatile fields (`VERSION`,
   `STAT pid`, `STAT uptime`, `STAT time`, port-dependent lines).
5. For `noreply` commands, insert a `version` barrier to resynchronize.
6. Report the first divergence with the input, expected and actual output.

The harness lives in `molt-bench` (or a scripts/ Python tool) and runs nightly
against a pinned memcached version.

## Official conformance suite

libmemcached ships `memcapable`, a protocol conformance tester. It is run
against a live Molt instance in CI once the P0 command set is complete.

## Client compatibility

| Language | Client |
| --- | --- |
| Python | `pymemcache` |
| Go | `gomemcache` |
| Java | `spymemcached` |
| Rust | `memcache` |
| PHP | `memcached` extension (if available in CI) |

Each client runs a small CRUD + `gets`/CAS + `incr/decr` + expiry scenario
against a live server.

## Fuzzing

Targets:

- `text_parser`: arbitrary bytes into `TextParser`;
- `command_stream`: structured commands with random values and lengths,
  driving the full server;
- `binary_parser` (after the binary protocol lands).

Run with `cargo +nightly fuzz run <target>`. A crash means a bug: the corpus
and the minimized artifact are committed under `fuzz/`.

## Load and soak

- `memtier_benchmark` for throughput and latency percentiles;
- `mc-crusher` for memcached's own workload;
- 24-hour soak with a mixed workload, recording RSS, p99 and error rate every
  minute; acceptance is flat RSS and no latency drift.

## CI

On every push and pull request:

```
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace --release
```

Matrix: Linux and macOS. Nightly jobs (later): differential harness, fuzz
smoke, benchmark, soak.

## Coverage

`cargo llvm-cov --workspace` with a target of 80% lines for
`molt-protocol` and `molt-core`. Coverage is a floor, not a goal: differential
and fuzz tests matter more than line coverage.

## Current status

Current: 75 tests pass (20 core including property tests, 21 protocol
including binary and property tests, 9 configuration, 22 server integration,
3 load-generator tests), clippy clean. Fuzz targets are scaffolded under
`fuzz/`; the differential harness and soak tests are still scheduled.
