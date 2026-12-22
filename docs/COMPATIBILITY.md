# Compatibility

The compatibility target is **memcached 1.6.x**. The memcached protocol
document (`doc/protocol.txt`) and the official test suite are the source of
truth; this file tracks what Molt covers.

Legend: ✅ implemented · 🟡 partial · ⬜ planned · ❌ not planned

## Text protocol

| Command | Priority | Status | Notes |
| --- | --- | --- | --- |
| `get <key>*` | P0 | ✅ | multi-key, one shard lock at a time |
| `gets <key>*` | P0 | ✅ | returns CAS |
| `set <key> <flags> <exptime> <bytes> [noreply]` | P0 | ✅ | |
| `add` | P0 | ✅ | |
| `replace` | P0 | ✅ | |
| `append` | P0 | ✅ | ignores flags/exptime |
| `prepend` | P0 | ✅ | ignores flags/exptime |
| `cas <key> <flags> <exptime> <bytes> <cas> [noreply]` | P1 | ✅ | `STORED` / `EXISTS` / `NOT_FOUND` |
| `delete <key> [noreply]` | P0 | ✅ | |
| `incr <key> <value> [noreply]` | P0 | ✅ | u64 wrap |
| `decr <key> <value> [noreply]` | P0 | ✅ | floors at 0 |
| `touch <key> <exptime> [noreply]` | P0 | ✅ | |
| `stats [arg]` | P0 | 🟡 | general and `settings`; `items`/`slabs` planned |
| `verbosity <level> [noreply]` | P1 | ✅ | accepted; tracing level is set via `RUST_LOG` |
| `version` | P0 | ✅ | |
| `quit` | P0 | ✅ | |
| `flush_all [delay] [noreply]` | P0 | ✅ | delayed flush is scheduled in the background |
| `cache_memlimit <megabytes> [noreply]` | P2 | ⬜ | |
| meta commands (`mg`, `ms`, `md`, `ma`, `me`, `mn`) | P2 | ⬜ | |
| `watch`, `lru_crawler`, `shutdown` | P2 | ⬜ | admin commands |

## Binary protocol

| Opcode | Name | Status |
| --- | --- | --- |
| 0x00 | Get | ✅ |
| 0x01 | Set | ✅ |
| 0x02 | Add | ✅ |
| 0x03 | Replace | ✅ |
| 0x04 | Delete | ✅ |
| 0x05 | Increment | ✅ |
| 0x06 | Decrement | ✅ |
| 0x07 | Quit | ✅ |
| 0x08 | Flush | ✅ |
| 0x09 | GetQ | ✅ |
| 0x0a | Noop | ✅ |
| 0x0b | Version | ✅ |
| 0x0c | GetK | ✅ |
| 0x0d | GetKQ | ✅ |
| 0x0e | Append | ✅ |
| 0x0f | Prepend | ✅ |
| 0x10 | Stat | ✅ |
| 0x11–0x1a | SetQ … PrependQ (quiet variants) | ✅ |
| 0x1c | Touch | ✅ |
| 0x1d | GAT | ✅ |
| 0x1e | GATQ | ✅ |

## Semantics

| Topic | memcached behaviour | Molt |
| --- | --- | --- |
| Key length | max 250 bytes | ✅ enforced in both protocols |
| Key bytes | opaque; no spaces/control bytes | ✅ text protocol |
| Value size | `-I`, default 1 MiB | ✅ configurable |
| `exptime` | 0 = never; ≤30 days relative; >30 days absolute UNIX time | ✅ |
| `flags` | u32, stored verbatim | ✅ |
| CAS | increments on every successful store | ✅ text `cas` and binary CAS |
| `noreply` / quiet opcodes | suppress the response | ✅ |
| `append/prepend` | keep flags and TTL | ✅ |
| `incr/decr` | keep flags and TTL; u64 semantics | ✅ |
| Binary arithmetic | creates the initial value when missing and expiration != 0xffffffff | ✅ |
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
| Out of memory | `SERVER_ERROR out of memory storing object` | 🟡 text replies `NOT_STORED`; binary replies `OUT_OF_MEMORY` |
| Non-numeric incr/decr | `CLIENT_ERROR cannot increment or decrement non-numeric value` | ✅ same |
| Key too long | `CLIENT_ERROR bad command line format` | 🟡 currently `CLIENT_ERROR key too long` |

Known deviations are tracked here rather than hidden.

## `stats` fields

Implemented: `pid`, `uptime`, `time`, `version`, `curr_items`, `total_items`,
`bytes`, `curr_connections`, `total_connections`, `rejected_connections`,
`cmd_get`, `cmd_set`, `cmd_touch`, `cmd_flush`, `get_hits`, `get_misses`,
`evictions`, `expired`, `bytes_read`, `bytes_written`, `limit_maxbytes`,
`threads`, `accepting_conns`, `listen_disabled_num`, plus a `stats settings`
section (`maxbytes`, `maxconns`, `tcpport`, `inter`, `evictions`, `num_threads`,
`shards`, `idle_timeout`, `item_size_max`).

Planned: `stats items`, `stats slabs`, `evicted_unfetched`,
`expired_unfetched`.

## Configuration flags

| Flag | Meaning | Molt |
| --- | --- | --- |
| `-p <port>` | TCP port | ✅ |
| `-l <addr>` | listen address | ✅ |
| `-m <MiB>` | memory limit | ✅ |
| `-c <conns>` | max connections | ✅ (excess connections are rejected) |
| `-t <threads>` | worker threads | ✅ |
| `-I <size>` | max item size | ✅ (`1m`, `512k`, …) |
| `-M` | disable eviction | ✅ |
| `-U <port>` | UDP port | ❌ only `-U 0` is accepted |
| `-u <user>` | drop privileges | 🟡 accepted, not implemented (warning logged) |
| `-v` | verbose | 🟡 counted; use `RUST_LOG` for tracing |
| `--shards <n>` | store shards | ✅ (Molt extension) |
| `--idle-timeout <secs>` | close idle connections | ✅ (Molt extension) |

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
