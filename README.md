# Molt

**A memory-safe, memcached-compatible in-memory cache server, written in Rust.**

Molt is an independent, memory-safe in-memory cache server written in Rust,
compatible with the memcached protocol. It keeps the protocol and the data
model that thousands of applications already depend on, and brings its own
safe, observable and benchmarked engine.

> **Status: early scaffold.** The text-protocol parser, a reference store and a
> working TCP server are in place. The full plan lives in
> [`docs/PLAN.md`](docs/PLAN.md).

## Why "Molt"?

Crabs molt to shed an old shell and grow a new one. Molt is a fresh, original
Rust implementation that honors the familiar memcached wire protocol while
growing its own design.

## Goals

- **Compatible** — speak the memcached text protocol and match its observable
  behaviour (expiration, CAS, `noreply`, error strings, stats).
- **Memory safe** — `#![forbid(unsafe_code)]` across the workspace.
- **Fast** — benchmarked against memcached with
  `memtier_benchmark`; no throughput or tail-latency regression is accepted
  silently.
- **Observable** — memcached-compatible `stats`, structured tracing and a
  health endpoint.
- **Tested** — unit, integration, differential and fuzz testing against the
  original implementation.

## Workspace

```
molt/
├── crates/
│   ├── molt-protocol/   incremental memcached wire-protocol parsing
│   ├── molt-core/       item store: TTL, CAS, arithmetic, eviction
│   └── molt-server/     TCP front end and the `molt` binary
├── docs/                plan, architecture, compatibility, testing, benchmarks
└── .github/workflows/   CI
```

## Quick start

```sh
cargo build --release
cargo run --release -p molt-server
```

The server listens on `127.0.0.1:11211` by default:

```sh
printf 'set greeting 0 0 5\r\nhello\r\nget greeting\r\n' | nc 127.0.0.1 11211
```

Configuration is via environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `MOLT_ADDR` | `127.0.0.1:11211` | Listen address |
| `MOLT_MAX_BYTES` | `67108864` (64 MiB) | Store capacity |
| `RUST_LOG` | unset | `tracing` filter, e.g. `molt=debug` |

## Compatibility

The target is the memcached 1.6.x text protocol first, then the binary
protocol. See [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) for the command
matrix.

## Documentation

- [`docs/PLAN.md`](docs/PLAN.md) — full project plan (Chinese, competition submission)
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — design and decision records
- [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) — protocol coverage
- [`docs/TESTING.md`](docs/TESTING.md) — test strategy
- [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) — benchmark methodology

## License

BSD-3-Clause. Molt is an independent implementation and is not affiliated with
the memcached project.
