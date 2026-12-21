# Compatibility

The compatibility target is **memcached 1.6.x**. The memcached protocol
document (`doc/protocol.txt`) and the official test suite are the source of
truth; this file tracks what Molt covers.

Legend: ✅ implemented · 🟡 partial · ⬜ planned · ❌ not planned

## Text protocol

| Command | Priority | Status | Notes |
| --- | --- | --- | --- |
| `get <key>*` | P0 | ✅ | multi-key supported |
| `gets <key>*` | P0 | ✅ | returns CAS |
| `set <key> <flags> <exptime> <bytes> [noreply]` | P0 | ✅ | |
| `add` | P0 | ✅ | |
| `replace` | P0 | ✅ | |
| `append` | P0 | ✅ | ignores flags/exptime |
| `prepend` | P0 | ✅ | ignores flags/exptime |
| `delete <key> [noreply]` | P0 | ✅ | |
| `incr <key> <value> [noreply]` | P0 | ✅ | u64 wrap |
| `decr <key> <value> [noreply]` | P0 | ✅ | floors at 0 |
| `touch <key> <exptime> [noreply]` | P0 | ✅ | |
| `stats [arg]` | P0 | 🟡 | general stats only; `stats items/slabs/settings` planned |
| `version` | P0 | ✅ | |
| `quit` | P0 | ✅ | |
| `flush_all [delay] [noreply]` | P0 | 🟡 | immediate only; delayed returns an error |
| `cas <key> <flags> <exptime> <bytes> <cas> [noreply]` | P1 | ⬜ | |
| `verbosity <level> [noreply]` | P1 | ⬜ | |
| `cache_memlimit <megabytes> [noreply]` | P2 | ⬜ | |
| meta commands (`mg`, `ms`, `md`, `ma`, `me`, `mn`) | P2 | ⬜ | |
| `watch`, `lru_crawler`, `shutdown` | P2 | ⬜ | admin commands |

## Binary protocol

| Opcode | Name | Priority | Status |
| --- | --- | --- | --- |
| 0x00 | Get | P1 | ⬜ |
| 0x01 | Set | P1 | ⬜ |
| 0x02 | Add | P1 | ⬜ |
| 0x03 | Replace | P1 | ⬜ |
| 0x04 | Delete | P1 | ⬜ |
| 0x05 | Increment | P1 | ⬜ |
| 0x06 | Decrement | P1 | ⬜ |
| 0x07 | Quit | P1 | ⬜ |
| 0x08 | Flush | P1 | ⬜ |
| 0x0a | Noop | P1 | ⬜ |
| 0x0b | Version | P1 | ⬜ |
| 0x0c | GetK | P1 | ⬜ |
| 0x0e | Append | P1 | ⬜ |
| 0x0f | Prepend | P1 | ⬜ |
| 0x10 | Stat | P1 | ⬜ |
| 0x1c | Touch | P1 | ⬜ |
| 0x1d | GAT | P1 | ⬜ |

## Semantics

| Topic | memcached behaviour | Molt |
| --- | --- | --- |
| Key length | max 250 bytes | ✅ enforced |
| Key bytes | opaque; no spaces/control bytes | ✅ enforced |
| Value size | `-I`, default 1 MiB | ✅ parser limit, configurable |
| `exptime` | 0 = never; ≤30 days relative; >30 days absolute UNIX time | ✅ in `molt-server` |
| `flags` | u32, stored verbatim | ✅ |
| CAS | increments on every successful store | ✅ internal; `cas` command ⬜ |
| `noreply` | suppresses the response | ✅ |
| `append/prepend` | keep flags and TTL | ✅ |
| `incr/decr` | keep flags and TTL; u64 semantics | ✅ |
| UDP | supported with `-U` | ❌ (P2) |
| SASL | optional | ❌ (P2) |
| TLS | optional | ❌ (P2) |

## Error strings

| Situation | memcached | Molt |
| --- | --- | --- |
| Unknown command | `ERROR` | ✅ `ERROR` |
| Malformed line | `CLIENT_ERROR bad command line format` | ✅ same |
| Bad data block | `CLIENT_ERROR bad data chunk` | ✅ same |
| Value too large | `SERVER_ERROR object too large for cache` | ✅ same |
| Out of memory | `SERVER_ERROR out of memory storing object` | 🟡 currently `NOT_STORED` when the store rejects an item |
| Non-numeric incr/decr | `CLIENT_ERROR cannot increment or decrement non-numeric value` | ✅ same |
| Key too long | `CLIENT_ERROR bad command line format` | 🟡 currently `CLIENT_ERROR key too long` (fix in M6) |

Known deviations are fixed in the compatibility milestone, not hand-waved away.

## `stats` fields

Implemented: `pid`, `version`, `curr_items`, `total_items`, `bytes`, `get_hits`,
`get_misses`, `evictions`, `expired`, `cmd_get`, `cmd_set`, `cmd_touch`,
`curr_connections`, `threads`.

Planned: `uptime`, `time`, `limit_maxbytes`, `total_connections`,
`rejected_connections`, `listen_disabled_num`, `bytes_read`, `bytes_written`,
`evicted_unfetched`, `expired_unfetched`, `slab` statistics, `items`
statistics, `settings`.

## Configuration flags

| Flag | Meaning | Molt |
| --- | --- | --- |
| `-p <port>` | TCP port | ⬜ (env `MOLT_ADDR` today) |
| `-l <addr>` | listen address | ✅ via `MOLT_ADDR` |
| `-m <MiB>` | memory limit | ✅ via `MOLT_MAX_BYTES` |
| `-c <conns>` | max connections | ⬜ |
| `-t <threads>` | worker threads | ⬜ (tokio default) |
| `-I <size>` | max item size | 🟡 parser API; not wired to CLI |
| `-U <port>` | UDP port | ❌ (P2) |
| `-M` | disable eviction | ⬜ |
| `-v` | verbose | 🟡 via `RUST_LOG` |

## Client compatibility matrix

| Client | Language | Status |
| --- | --- | --- |
| `pymemcache` | Python | ⬜ to verify |
| `python-memcached` | Python | ⬜ to verify |
| `gomemcache` | Go | ⬜ to verify |
| `spymemcached` | Java | ⬜ to verify |
| `memcache` | Rust | ⬜ to verify |
| `memcached` (PHP extension) | PHP | ⬜ to verify |

## How compatibility is verified

1. Official memcached text-protocol tests, adapted into `tests/`.
2. `memcapable` (libmemcached) against a running Molt.
3. Differential harness: the same command stream is sent to memcached
   and Molt; responses are compared after normalizing
   `version`, `pid`, `uptime` and other volatile fields.
4. Real client libraries in CI.
