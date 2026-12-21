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

## Environment (fill per run)

| Item | Value |
| --- | --- |
| CPU | TBD |
| Cores / threads | TBD |
| RAM | TBD |
| OS / kernel | TBD |
| rustc | 1.100.1 (scaffold baseline) |
| memcached | TBD (pin the 1.6.x release) |
| memtier_benchmark | TBD |

## Tools

- [`memtier_benchmark`](https://github.com/RedisLabs/memtier_benchmark) for
  throughput and latency percentiles;
- `mc-crusher` (memcached's own load tester);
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

### Baseline vs Molt (scaffold)

| Workload | memcached ops/s | Molt ops/s | p99 memcached | p99 Molt | RSS memcached | RSS Molt |
| --- | --- | --- | --- | --- | --- | --- |
| W1 | TBD | TBD | TBD | TBD | TBD | TBD |
| W2 | TBD | TBD | TBD | TBD | TBD | TBD |
| W3 | TBD | TBD | TBD | TBD | TBD | TBD |

The scaffold is a single-mutex store, so it is expected to lose on multi-core
throughput. The number is recorded anyway: it is the starting point for the
concurrency milestone.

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
