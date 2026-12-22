# Benchmarking

The goal is not to win a micro-benchmark, but to show that a memory-safe Rust
implementation does not cost throughput or tail latency, and to explain every
difference.

## Principles

1. Same machine, same client, same workload for memcached and Molt.
2. Pin versions: memcached, rustc, memtier, OS.
3. Warm up before measuring; run at least 3 rounds and report the median.
4. Report the full distribution (`p50`, `p99`, `p999`), not just averages.
5. Keep raw output and scripts under `bench/` so results are reproducible.
6. An optimization is only accepted with before/after numbers.

## Environment (2026-12-22 run)

| Item | Value |
| --- | --- |
| CPU | Apple M3 Max |
| Cores / threads | 16 |
| RAM | 64 GiB |
| OS / kernel | macOS (darwin 27.2.0, arm64) |
| rustc | 1.100.1 |
| memcached | not installed on the benchmark machine |
| client | `molt-bench` (this repository) |

## Tools

- [`memtier_benchmark`](https://github.com/RedisLabs/memtier_benchmark) for
  throughput and latency percentiles;
- `mc-crusher` (memcached's own load tester);
- `molt-bench` (this repository) for a quick, dependency-light local run;
- `hyperfine` for startup/end-to-end smoke comparisons;
- `criterion` for library micro-benchmarks (parser, hashing, LRU).

## Workloads

| ID | Scenario | Value size | Mix | Notes |
| --- | --- | --- | --- | --- |
| W1 | Read-heavy | 100 B | 95% get / 5% set | the common caching case |
| W2 | Mixed | 1 KiB | 90% get / 10% set | |
| W3 | Large values | 100 KiB | 80% get / 20% set | memory bandwidth |
| W4 | Multi-get | 1 KiB | 10 keys per get | lock and batching strategy |
| W5 | Expiry-heavy | 1 KiB | 50% set with short TTL | reclamation cost |
| W6 | Skewed | 1 KiB | Zipf key distribution | LRU hit ratio |
| W7 | Pipelined | 100 B | depth 16 | parser and batching |

Suggested memtier invocation:

```sh
memtier_benchmark -s 127.0.0.1 -p 11211 -t 4 -c 50 -P memcache_text \
  --test-time=60 --ratio=1:9 --data-size=1024 --key-maximum=1000000
```

## Metrics

- Throughput (ops/s)
- Latency: p50, p99, p999
- CPU utilization (user/sys)
- Resident memory (RSS) at steady state
- Error/timeout rate

## Acceptance targets

| Metric | Target |
| --- | --- |
| Throughput, read-heavy | ≥ 100% of memcached (stretch: 110%) |
| p99 latency | ≤ memcached + 10% |
| RSS for the same item set | ≤ memcached + 15% |
| 24h soak | flat RSS, no latency drift |

If a target is missed, the report must include the bottleneck analysis
(profiler output, flame graph, lock contention, syscall counts).

## Results

### Molt only (v0.2)

Server: `molt -p 11311 -m 64 -t 8 --shards 8`.
Client: `molt-bench` on the same machine, 32 connections, 10,000 keys.
Fill: pre-filled keyspace; latency sampled every 16th operation.

| Workload | Pipeline | Operations | Throughput | p50 | p99 | p999 |
| --- | --- | --- | --- | --- | --- | --- |
| 90% get / 10% set, 100 B | 8 | 4,244,440 | 530,507 ops/s | 58 µs | 87 µs | 146 µs |
| 50% get / 50% set, 100 B | 8 | 4,398,160 | 549,729 ops/s | 55 µs | 92 µs | 142 µs |
| 100% get, 100 B | 16 | 7,468,704 | 933,478 ops/s | 33 µs | 56 µs | 149 µs |
| 90% get / 10% set, 1 KiB | 8 | 4,312,312 | 539,001 ops/s | 57 µs | 86 µs | 104 µs |

**These are Molt-only numbers.** No memcached baseline was available on this
machine, so no comparison is claimed. The client and server share the same
machine, which also caps the results.

### Baseline vs Molt

Pending: install and pin memcached 1.6.x, then run the same workloads with
`memtier_benchmark`. The acceptance targets above apply to that comparison.

## Report template

```
Date / commit:
Hardware:
Versions:
Workload:
Results (table + charts):
Observation:
Bottleneck analysis:
Change made:
Before / after:
Conclusion:
```
