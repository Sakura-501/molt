# Architecture

Molt is a memcached-compatible cache server. The wire protocol and observable
behaviour are the compatibility contract; everything below that line is free to
change as long as the contract holds and the benchmarks improve.

## Constraints

1. **No `unsafe`.** Every crate carries `#![forbid(unsafe_code)]`.
2. **No panics on the request path.** Malformed input becomes a protocol error,
   not a crash.
3. **Bounded memory.** The store enforces a byte budget and the parser bounds
   line and value sizes.
4. **No blocking in async context.** Store operations are short, synchronous
   critical sections; I/O is awaited outside them.

## Crate graph

```
molt-server ──▶ molt-core ──▶ bytes
     │
     └────────▶ molt-protocol ──▶ bytes, thiserror
```

- `molt-protocol` knows nothing about storage.
- `molt-core` knows nothing about sockets or the memcached text syntax.
- `molt-server` is the only crate that knows both, plus tokio and tracing.

## Request lifecycle

```
socket ──▶ read ──▶ TextParser::feed
                          │
                    next_request()
                          │
              ┌───────────▼────────────┐
              │ Command (typed enum)   │
              └───────────┬────────────┘
                          │
                  Server::execute
                     │        │
              Store::get     Store::set ...
                     │        │
                     └───┬────┘
                         ▼
                 Response bytes
                         │
                  write_all / write_vectored
                         │
                      socket
```

The parser owns a `BytesMut` read buffer. A storage request is only yielded
once the complete data block has arrived; until then `next_request()` returns
`Ok(None)` and the connection task reads more bytes. This gives pipelining for
free and makes half-packet handling a property of the parser rather than the
socket loop.

## Data model

Today (`molt-core`):

```rust
struct Entry {
    value: Bytes,
    flags: u32,
    expires_at: Option<Instant>,
    cas: u64,
    last_access: u64,   // logical clock
}
```

- Keys are `Bytes` and are treated as opaque byte strings (memcached keys are
  not required to be UTF-8).
- Values are `Bytes` sliced out of the read buffer, so a `get` response can be
  written without copying the payload.
- `expires_at` is an `Instant`; the server converts memcached's `exptime`
  (relative seconds, absolute UNIX timestamp, or `0` for never) into a TTL.

## Concurrency

`ShardedStore` owns N `Mutex<Store>` shards, where N is the configured shard
count rounded up to a power of two (default: CPU count). Keys are routed by
hash:

- Shard the store by key hash; `shards = next_power_of_two(available_parallelism)`.
- Each shard is `Mutex<Shard>`; critical sections are pure memory operations and
  never span an `.await`.
- Multi-key `get` groups keys by shard, locks one shard at a time and reassembles
  the response in request order. No thread ever holds two shard locks.
- `flush_all` bumps a global epoch instead of clearing every shard under lock;
  items carry the epoch they were stored in and are reclaimed lazily.
- Counters that are cheap to aggregate live in atomics; the rest are summed from
  shards for `stats`.

Why not actor-per-core? An actor owns its shard exclusively, which removes lock
contention but complicates multi-shard requests and shutdown. The shared-shard
design is simpler to test and can be benchmarked against an actor variant later.

## Memory accounting

Every item has a accounted size:

```
size = key.len() + value.len() + ITEM_HEADER + INDEX_ENTRY + ALLOC_OVERHEAD
```

`used_bytes` is maintained on insert, replace, append/prepend, arithmetic and
remove. Invariants (checked by property tests):

- `used_bytes == sum(item sizes)` at all times;
- `used_bytes <= max_bytes` after every public operation;
- `curr_items == entries.len()`.

When `used_bytes > max_bytes`, the eviction policy runs until the budget is
respected. If a single item cannot fit even in an empty cache, the store rejects
it and the server answers `SERVER_ERROR object too large for cache`.

## Eviction

`Store` implements a segmented LRU per shard: new items enter **probation**,
a hit promotes them to **protected** (at most ~80% of live items), and eviction
takes the probation tail. The queues are lazy (stale entries are skipped), so
updates stay O(1) amortized without `unsafe`.

- New items enter the **probation** segment.
- A hit promotes to **protected**; when protected is full, its tail is demoted.
- Eviction takes the probation tail, so a scan of cold keys cannot evict the hot
  set.
- Both segments are `VecDeque<(key, access stamp)>`; stale entries are skipped
  and periodically compacted, staying `unsafe`-free with O(1) amortized
  updates.

Hit ratio is compared against memcached on the same access trace.

## Expiration

- Lazy: every access checks `expires_at`.
- Active: a timer wheel (or min-heap with generation stamps) per shard reclaims
  expired items in the background.
- Delayed `flush_all` uses the epoch mechanism described above.
- `stats` may briefly report expired-but-not-yet-reclaimed items as current;
  this is documented rather than hidden.

## Error handling

- Parser errors are recoverable: the offending bytes are consumed before the
  error is returned, so the next command still parses.
- `CLIENT_ERROR` for malformed requests, `SERVER_ERROR` for resource limits,
  `ERROR` for unknown commands.
- Connection-level I/O errors end the task; they are logged at debug level.
- No `unwrap()`/`expect()` on the request path (tests excluded).

## Architectural decisions

| ADR | Decision | Rationale |
| --- | --- | --- |
| 001 | tokio for I/O | Mature, multi-threaded, ubiquitous; no need for a custom reactor |
| 002 | Sharded `Mutex` store | Simple invariants, short critical sections; benchmark against actor model later |
| 003 | `forbid(unsafe_code)` | The point of a memory-safe implementation; rules out custom allocators that need raw pointers |
| 004 | `Bytes` for keys and values | Zero-copy slicing from the read buffer; cheap clones for responses |
| 005 | Index-based structures (`Slab`, linked list) | Stable handles and O(1) removal without unsafe |
| 006 | SLRU instead of a classic LRU | Better scan resistance; must be validated on real traces |
| 007 | Differential testing against memcached | The only reliable way to pin down compatibility quirks |

## Current scaffold vs target

| Area | Today | Target |
| --- | --- | --- |
| Protocol | Text P0 + `cas` + binary core, incremental | Meta protocol, full error parity |
| Store | `ShardedStore` with N `Mutex<Store>` shards | Size classes, SLRU |
| Eviction | O(1) amortized SLRU (probation + protected) | Tune segment ratio from real traces |
| Expiry | Lazy + deadline heap | Timer wheel |
| Stats | memcached-compatible core + `settings` | `items`/`slabs` sections |
| Tests | Unit, integration, property | + model, differential, fuzz, soak |
