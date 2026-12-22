//! In-memory item store for Molt.
//!
//! [`Store`] is one engine instance: a hash index, an O(1) amortized lazy LRU,
//! a deadline heap for active expiration, CAS and memcached-style arithmetic.
//! [`ShardedStore`] wraps N independent engines behind mutexes and routes each
//! key by hash. Both are `unsafe`-free. See `docs/ARCHITECTURE.md`.

#![forbid(unsafe_code)]

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;

/// Approximate per-item bookkeeping overhead used for memory accounting.
const ITEM_OVERHEAD: usize = 64;

/// Extra stale LRU entries tolerated before the queue is compacted.
const LRU_SLACK: usize = 1024;

/// A retrieved cache item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub value: Bytes,
    pub flags: u32,
    pub cas: u64,
}

/// Counters exposed through `stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub curr_items: u64,
    pub total_items: u64,
    pub bytes: u64,
    pub get_hits: u64,
    pub get_misses: u64,
    pub evictions: u64,
    pub expired: u64,
}

impl Stats {
    fn merge(&mut self, other: Self) {
        self.curr_items += other.curr_items;
        self.total_items += other.total_items;
        self.bytes += other.bytes;
        self.get_hits += other.get_hits;
        self.get_misses += other.get_misses;
        self.evictions += other.evictions;
        self.expired += other.expired;
    }
}

/// Arithmetic on a non-numeric item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithmeticError {
    NonNumeric,
}

impl std::fmt::Display for ArithmeticError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NonNumeric => {
                formatter.write_str("cannot increment or decrement non-numeric value")
            }
        }
    }
}

impl std::error::Error for ArithmeticError {}

/// Outcome of a compare-and-swap store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasResult {
    Stored(u64),
    Exists,
    NotFound,
    NotStored,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Segment {
    Probation,
    Protected,
}

#[derive(Debug)]
struct Entry {
    value: Bytes,
    flags: u32,
    expires_at: Option<Instant>,
    cas: u64,
    access: u64,
    segment: Segment,
}

/// One cache shard.
#[derive(Debug)]
pub struct Store {
    entries: HashMap<Bytes, Entry>,
    max_bytes: usize,
    used_bytes: usize,
    next_cas: u64,
    access_clock: u64,
    /// Lazy probation LRU: (key, access stamp). Stale entries are skipped.
    lru: VecDeque<(Bytes, u64)>,
    /// Lazy protected LRU for items that earned a second hit.
    protected: VecDeque<(Bytes, u64)>,
    protected_live: usize,
    /// Deadlines for active expiration: (deadline, cas, key). Stale entries are
    /// detected by comparing the CAS.
    expiry: BinaryHeap<Reverse<(Instant, u64, Bytes)>>,
    evictions_enabled: bool,
    stats: Stats,
}

impl Store {
    pub fn new(max_bytes: usize) -> Self {
        Self::with_evictions(max_bytes, true)
    }

    pub fn with_evictions(max_bytes: usize, evictions_enabled: bool) -> Self {
        Self {
            entries: HashMap::new(),
            max_bytes,
            used_bytes: 0,
            next_cas: 0,
            access_clock: 0,
            lru: VecDeque::new(),
            protected: VecDeque::new(),
            protected_live: 0,
            expiry: BinaryHeap::new(),
            evictions_enabled,
            stats: Stats::default(),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn evictions_enabled(&self) -> bool {
        self.evictions_enabled
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Purge expired items first so the counters describe live data.
    pub fn stats(&mut self) -> Stats {
        self.purge_expired(Instant::now());
        Stats {
            curr_items: self.entries.len() as u64,
            bytes: self.used_bytes as u64,
            ..self.stats
        }
    }

    pub fn set_max_bytes(&mut self, max_bytes: usize) {
        self.max_bytes = max_bytes;
        self.evict_to_fit(Instant::now(), None);
    }

    pub fn get(&mut self, key: &[u8]) -> Option<Item> {
        self.get_at(key, Instant::now())
    }

    /// Whether a live (non-expired) item exists, without recording a hit or
    /// touching the LRU order.
    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.purge_expired(Instant::now());
        self.entries.contains_key(key)
    }

    fn get_at(&mut self, key: &[u8], now: Instant) -> Option<Item> {
        self.purge_expired(now);
        self.access_clock += 1;
        let stamp = self.access_clock;

        let mut item = None;
        if let Some(entry) = self.entries.get_mut(key) {
            if !is_expired(entry, now) {
                entry.access = stamp;
                item = Some(Item {
                    value: entry.value.clone(),
                    flags: entry.flags,
                    cas: entry.cas,
                });
            }
        }

        if let Some(item) = item {
            self.stats.get_hits += 1;
            self.promote(key, stamp);
            return Some(item);
        }

        if self.entries.contains_key(key) {
            self.remove(key);
            self.stats.expired += 1;
        }
        self.stats.get_misses += 1;
        None
    }

    pub fn set(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
    ) -> Option<u64> {
        self.set_at(key, value, flags, ttl, Instant::now())
    }

    fn set_at(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        now: Instant,
    ) -> Option<u64> {
        self.upsert(key, value, flags, ttl, now)
    }

    pub fn add(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
    ) -> Option<u64> {
        let now = Instant::now();
        self.purge_expired(now);
        if self.entries.contains_key(key) {
            return None;
        }
        self.upsert(key, value, flags, ttl, now)
    }

    pub fn replace(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
    ) -> Option<u64> {
        let now = Instant::now();
        self.purge_expired(now);
        if !self.entries.contains_key(key) {
            return None;
        }
        self.upsert(key, value, flags, ttl, now)
    }

    pub fn cas(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        expected: u64,
    ) -> CasResult {
        let now = Instant::now();
        self.purge_expired(now);
        match self.entries.get(key) {
            None => CasResult::NotFound,
            Some(entry) if entry.cas != expected => CasResult::Exists,
            Some(_) => match self.upsert(key, value, flags, ttl, now) {
                Some(cas) => CasResult::Stored(cas),
                None => CasResult::NotStored,
            },
        }
    }

    fn upsert(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        now: Instant,
    ) -> Option<u64> {
        self.purge_expired(now);

        let size = item_size(key.len(), value.len());
        if size > self.max_bytes {
            return None;
        }
        let old_size = self
            .entries
            .get(key)
            .map_or(0, |entry| item_size(key.len(), entry.value.len()));
        if !self.evictions_enabled && self.used_bytes - old_size + size > self.max_bytes {
            return None;
        }

        self.next_cas += 1;
        let cas = self.next_cas;
        self.access_clock += 1;
        let stamp = self.access_clock;

        let entry = Entry {
            value,
            flags,
            expires_at: ttl.map(|ttl| now + ttl),
            cas,
            access: stamp,
            segment: Segment::Probation,
        };
        if let Some(deadline) = entry.expires_at {
            self.expiry
                .push(Reverse((deadline, cas, Bytes::copy_from_slice(key))));
        }

        if let Some(old) = self.entries.insert(Bytes::copy_from_slice(key), entry) {
            self.used_bytes -= item_size(key.len(), old.value.len());
            if old.segment == Segment::Protected {
                self.protected_live = self.protected_live.saturating_sub(1);
            }
        }
        self.used_bytes += size;
        self.stats.total_items += 1;
        self.push_probation(key, stamp);
        self.evict_to_fit(now, Some(key));
        Some(cas)
    }

    pub fn append(&mut self, key: &[u8], data: &[u8]) -> Option<u64> {
        self.concat(key, data, false)
    }

    pub fn prepend(&mut self, key: &[u8], data: &[u8]) -> Option<u64> {
        self.concat(key, data, true)
    }

    fn concat(&mut self, key: &[u8], data: &[u8], prepend: bool) -> Option<u64> {
        let now = Instant::now();
        self.purge_expired(now);

        let entry = self.entries.get(key)?;
        let old_len = entry.value.len();
        let new_len = old_len + data.len();
        let new_size = item_size(key.len(), new_len);
        if new_size > self.max_bytes {
            return None;
        }
        if !self.evictions_enabled
            && self.used_bytes - item_size(key.len(), old_len) + new_size > self.max_bytes
        {
            return None;
        }

        self.next_cas += 1;
        let cas = self.next_cas;
        self.access_clock += 1;
        let stamp = self.access_clock;

        if let Some(entry) = self.entries.get_mut(key) {
            let mut value = Vec::with_capacity(new_len);
            if prepend {
                value.extend_from_slice(data);
                value.extend_from_slice(&entry.value);
            } else {
                value.extend_from_slice(&entry.value);
                value.extend_from_slice(data);
            }
            entry.value = Bytes::from(value);
            entry.cas = cas;
            entry.access = stamp;
            if let Some(deadline) = entry.expires_at {
                self.expiry
                    .push(Reverse((deadline, cas, Bytes::copy_from_slice(key))));
            }
        }
        self.used_bytes = self.used_bytes - item_size(key.len(), old_len) + new_size;
        self.promote(key, stamp);
        self.evict_to_fit(now, Some(key));
        Some(cas)
    }

    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.purge_expired(Instant::now());
        self.remove(key).is_some()
    }

    pub fn touch(&mut self, key: &[u8], ttl: Option<Duration>) -> bool {
        let now = Instant::now();
        self.purge_expired(now);
        self.access_clock += 1;
        let stamp = self.access_clock;

        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        entry.expires_at = ttl.map(|ttl| now + ttl);
        entry.access = stamp;
        if let Some(deadline) = entry.expires_at {
            self.expiry
                .push(Reverse((deadline, entry.cas, Bytes::copy_from_slice(key))));
        }
        self.promote(key, stamp);
        true
    }

    pub fn incr(&mut self, key: &[u8], delta: u64) -> Result<Option<u64>, ArithmeticError> {
        self.arithmetic(key, delta, true)
    }

    pub fn decr(&mut self, key: &[u8], delta: u64) -> Result<Option<u64>, ArithmeticError> {
        self.arithmetic(key, delta, false)
    }

    fn arithmetic(
        &mut self,
        key: &[u8],
        delta: u64,
        increment: bool,
    ) -> Result<Option<u64>, ArithmeticError> {
        let now = Instant::now();
        self.purge_expired(now);

        let Some(entry) = self.entries.get(key) else {
            return Ok(None);
        };
        let current = std::str::from_utf8(&entry.value)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .ok_or(ArithmeticError::NonNumeric)?;

        let next = if increment {
            current.wrapping_add(delta)
        } else {
            current.saturating_sub(delta)
        };
        let value = Bytes::from(next.to_string());
        let new_len = value.len();

        self.next_cas += 1;
        let cas = self.next_cas;
        self.access_clock += 1;
        let stamp = self.access_clock;

        if let Some(entry) = self.entries.get_mut(key) {
            let old_len = entry.value.len();
            entry.value = value;
            entry.cas = cas;
            entry.access = stamp;
            self.used_bytes =
                self.used_bytes - item_size(key.len(), old_len) + item_size(key.len(), new_len);
            if let Some(deadline) = entry.expires_at {
                self.expiry
                    .push(Reverse((deadline, cas, Bytes::copy_from_slice(key))));
            }
        }
        self.promote(key, stamp);
        self.evict_to_fit(now, Some(key));
        Ok(Some(next))
    }

    pub fn flush_all(&mut self) {
        self.entries.clear();
        self.lru.clear();
        self.protected.clear();
        self.protected_live = 0;
        self.expiry.clear();
        self.used_bytes = 0;
    }

    fn push_probation(&mut self, key: &[u8], stamp: u64) {
        self.lru.push_back((Bytes::copy_from_slice(key), stamp));
        self.maybe_compact();
    }

    /// Record a hit: probation items are promoted to the protected segment,
    /// protected items merely refresh their position.
    fn promote(&mut self, key: &[u8], stamp: u64) {
        match self.entries.get(key).map(|entry| entry.segment) {
            Some(Segment::Probation) => {
                if let Some(entry) = self.entries.get_mut(key) {
                    entry.segment = Segment::Protected;
                }
                self.protected_live += 1;
                self.protected
                    .push_back((Bytes::copy_from_slice(key), stamp));
                self.trim_protected();
            }
            Some(Segment::Protected) => {
                self.protected
                    .push_back((Bytes::copy_from_slice(key), stamp));
            }
            None => {}
        }
        self.maybe_compact();
    }

    fn trim_protected(&mut self) {
        let limit = self.protected_limit();
        while self.protected_live > limit {
            if !self.demote_one() {
                break;
            }
        }
    }

    /// The protected segment holds at most ~80% of the live items.
    fn protected_limit(&self) -> usize {
        (self.entries.len() * 4 / 5).max(1)
    }

    fn demote_one(&mut self) -> bool {
        while let Some((key, stamp)) = self.protected.pop_front() {
            let Some(entry) = self.entries.get_mut(&key) else {
                continue;
            };
            if entry.access != stamp || entry.segment != Segment::Protected {
                continue;
            }
            entry.segment = Segment::Probation;
            self.protected_live = self.protected_live.saturating_sub(1);
            self.lru.push_back((key, stamp));
            return true;
        }
        false
    }

    fn maybe_compact(&mut self) {
        let limit = self
            .entries
            .len()
            .saturating_mul(3)
            .saturating_add(LRU_SLACK);
        if self.lru.len() + self.protected.len() > limit {
            self.compact_lru();
        }
    }

    fn compact_lru(&mut self) {
        let probation = std::mem::take(&mut self.lru);
        self.lru = probation
            .into_iter()
            .filter(|(key, stamp)| {
                self.entries.get(key).is_some_and(|entry| {
                    entry.access == *stamp && entry.segment == Segment::Probation
                })
            })
            .collect();

        let protected = std::mem::take(&mut self.protected);
        self.protected = protected
            .into_iter()
            .filter(|(key, stamp)| {
                self.entries.get(key).is_some_and(|entry| {
                    entry.access == *stamp && entry.segment == Segment::Protected
                })
            })
            .collect();
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        if entry.segment == Segment::Protected {
            self.protected_live = self.protected_live.saturating_sub(1);
        }
        self.used_bytes -= item_size(key.len(), entry.value.len());
        Some(entry)
    }

    fn purge_expired(&mut self, now: Instant) {
        let mut next = self
            .expiry
            .peek()
            .map(|Reverse((deadline, _, _))| *deadline);
        while next.is_some_and(|deadline| deadline <= now) {
            let Some(Reverse((_, cas, key))) = self.expiry.pop() else {
                break;
            };
            let stale = self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.cas == cas && is_expired(entry, now));
            if stale {
                self.remove(&key);
                self.stats.expired += 1;
            }
            next = self
                .expiry
                .peek()
                .map(|Reverse((deadline, _, _))| *deadline);
        }
    }

    fn evict_to_fit(&mut self, now: Instant, protect: Option<&[u8]>) {
        if !self.evictions_enabled {
            return;
        }
        self.purge_expired(now);
        while self.used_bytes > self.max_bytes {
            if !self.evict_one(protect) {
                break;
            }
        }
    }

    /// Evict one item, preferring the probation segment. `protect` names the
    /// item that was just inserted and must not be evicted.
    fn evict_one(&mut self, protect: Option<&[u8]>) -> bool {
        let mut deferred = None;
        while let Some((key, stamp)) = self.lru.pop_front() {
            let live = self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.access == stamp && entry.segment == Segment::Probation);
            if !live {
                continue;
            }
            if protect == Some(&key[..]) {
                deferred = Some((key, stamp));
                continue;
            }
            self.remove(&key);
            self.stats.evictions += 1;
            if let Some(deferred) = deferred {
                self.lru.push_front(deferred);
            }
            return true;
        }
        if let Some(deferred) = deferred {
            self.lru.push_front(deferred);
        }

        if self.demote_one() {
            return self.evict_one(protect);
        }

        // The lazy queues lost track (should not happen); evict anything.
        if let Some(key) = self.entries.keys().next().cloned() {
            self.remove(&key);
            self.stats.evictions += 1;
            return true;
        }
        false
    }
}

/// A set of independent [`Store`] shards selected by key hash.
///
/// Operations touch exactly one shard at a time; multi-key reads lock each
/// shard in turn, so no thread ever holds two shard locks.
#[derive(Debug)]
pub struct ShardedStore {
    shards: Vec<Mutex<Store>>,
    mask: usize,
}

impl ShardedStore {
    pub fn new(shards: usize, max_bytes: usize, evictions: bool) -> Self {
        let count = shards.next_power_of_two().max(1);
        let per_shard = max_bytes / count;
        Self {
            shards: (0..count)
                .map(|_| Mutex::new(Store::with_evictions(per_shard, evictions)))
                .collect(),
            mask: count - 1,
        }
    }

    pub fn shards(&self) -> usize {
        self.shards.len()
    }

    pub fn max_bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| lock(shard).max_bytes())
            .sum()
    }

    fn index(&self, key: &[u8]) -> usize {
        (fnv1a(key) as usize) & self.mask
    }

    pub fn get(&self, key: &[u8]) -> Option<Item> {
        lock(&self.shards[self.index(key)]).get(key)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        lock(&self.shards[self.index(key)]).contains(key)
    }

    /// Multi-key get. Keys are grouped by shard and each shard is locked once.
    pub fn get_many(&self, keys: &[Bytes]) -> Vec<Option<Item>> {
        let mut out: Vec<Option<Item>> = (0..keys.len()).map(|_| None).collect();
        let mut groups: Vec<Vec<usize>> = vec![Vec::new(); self.shards.len()];
        for (position, key) in keys.iter().enumerate() {
            groups[self.index(key)].push(position);
        }
        for (shard_index, positions) in groups.iter().enumerate() {
            if positions.is_empty() {
                continue;
            }
            let mut shard = lock(&self.shards[shard_index]);
            for &position in positions {
                out[position] = shard.get(&keys[position]);
            }
        }
        out
    }

    pub fn set(&self, key: &[u8], value: Bytes, flags: u32, ttl: Option<Duration>) -> Option<u64> {
        lock(&self.shards[self.index(key)]).set(key, value, flags, ttl)
    }

    pub fn add(&self, key: &[u8], value: Bytes, flags: u32, ttl: Option<Duration>) -> Option<u64> {
        lock(&self.shards[self.index(key)]).add(key, value, flags, ttl)
    }

    pub fn replace(
        &self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
    ) -> Option<u64> {
        lock(&self.shards[self.index(key)]).replace(key, value, flags, ttl)
    }

    pub fn cas(
        &self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        expected: u64,
    ) -> CasResult {
        lock(&self.shards[self.index(key)]).cas(key, value, flags, ttl, expected)
    }

    pub fn append(&self, key: &[u8], data: &[u8]) -> Option<u64> {
        lock(&self.shards[self.index(key)]).append(key, data)
    }

    pub fn prepend(&self, key: &[u8], data: &[u8]) -> Option<u64> {
        lock(&self.shards[self.index(key)]).prepend(key, data)
    }

    pub fn delete(&self, key: &[u8]) -> bool {
        lock(&self.shards[self.index(key)]).delete(key)
    }

    pub fn touch(&self, key: &[u8], ttl: Option<Duration>) -> bool {
        lock(&self.shards[self.index(key)]).touch(key, ttl)
    }

    pub fn incr(&self, key: &[u8], delta: u64) -> Result<Option<u64>, ArithmeticError> {
        lock(&self.shards[self.index(key)]).incr(key, delta)
    }

    pub fn decr(&self, key: &[u8], delta: u64) -> Result<Option<u64>, ArithmeticError> {
        lock(&self.shards[self.index(key)]).decr(key, delta)
    }

    pub fn flush_all(&self) {
        for shard in &self.shards {
            lock(shard).flush_all();
        }
    }

    pub fn stats(&self) -> Stats {
        let mut total = Stats::default();
        for shard in &self.shards {
            total.merge(lock(shard).stats());
        }
        total
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// FNV-1a is fast and adequate for shard selection. A keyed hash is planned
/// before exposing the server to untrusted networks.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn is_expired(entry: &Entry, now: Instant) -> bool {
    entry.expires_at.is_some_and(|deadline| deadline <= now)
}

fn item_size(key_len: usize, value_len: usize) -> usize {
    key_len + value_len + ITEM_OVERHEAD
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    #[test]
    fn stores_and_reads_items() {
        let mut store = Store::new(1024);
        assert!(store.set(b"foo", bytes("bar"), 7, None).is_some());
        let item = store.get(b"foo").unwrap();
        assert_eq!(item.value, bytes("bar"));
        assert_eq!(item.flags, 7);
        assert!(item.cas > 0);
    }

    #[test]
    fn missing_keys_are_misses() {
        let mut store = Store::new(1024);
        assert!(store.get(b"nope").is_none());
        assert_eq!(store.stats().get_misses, 1);
    }

    #[test]
    fn expired_items_are_removed_on_access() {
        let mut store = Store::new(1024);
        assert!(
            store
                .set(b"k", bytes("v"), 0, Some(Duration::from_secs(5)))
                .is_some()
        );
        let later = Instant::now() + Duration::from_secs(10);
        assert!(store.get_at(b"k", later).is_none());
        assert_eq!(store.stats().expired, 1);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn expiry_heap_reclaims_without_access() {
        let mut store = Store::new(1024);
        assert!(
            store
                .set(b"a", bytes("1"), 0, Some(Duration::from_secs(5)))
                .is_some()
        );
        assert!(store.set(b"b", bytes("2"), 0, None).is_some());
        store.purge_expired(Instant::now() + Duration::from_secs(10));
        assert_eq!(store.len(), 1);
        assert_eq!(store.stats.expired, 1);
    }

    #[test]
    fn add_only_stores_when_absent() {
        let mut store = Store::new(1024);
        assert!(store.add(b"k", bytes("first"), 0, None).is_some());
        assert!(store.add(b"k", bytes("second"), 0, None).is_none());
        assert_eq!(store.get(b"k").unwrap().value, bytes("first"));
    }

    #[test]
    fn replace_requires_an_existing_item() {
        let mut store = Store::new(1024);
        assert!(store.replace(b"k", bytes("v"), 0, None).is_none());
        assert!(store.set(b"k", bytes("old"), 0, None).is_some());
        assert!(store.replace(b"k", bytes("new"), 0, None).is_some());
        assert_eq!(store.get(b"k").unwrap().value, bytes("new"));
    }

    #[test]
    fn cas_requires_a_matching_version() {
        let mut store = Store::new(1024);
        let cas = store.set(b"k", bytes("v1"), 0, None).unwrap();
        assert_eq!(
            store.cas(b"k", bytes("v2"), 0, None, cas + 1),
            CasResult::Exists
        );
        assert_eq!(
            store.cas(b"missing", bytes("v"), 0, None, 1),
            CasResult::NotFound
        );
        assert_eq!(
            store.cas(b"k", bytes("v2"), 0, None, cas),
            CasResult::Stored(cas + 1)
        );
        assert_eq!(store.get(b"k").unwrap().value, bytes("v2"));
    }

    #[test]
    fn append_and_prepend() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("mid"), 0, None).is_some());
        assert!(store.append(b"k", b"-end").is_some());
        assert!(store.prepend(b"k", b"start-").is_some());
        assert_eq!(store.get(b"k").unwrap().value, bytes("start-mid-end"));
        assert!(store.append(b"missing", b"x").is_none());
    }

    #[test]
    fn arithmetic_updates_values_in_place() {
        let mut store = Store::new(1024);
        assert!(store.set(b"n", bytes("10"), 3, None).is_some());
        assert_eq!(store.incr(b"n", 5).unwrap(), Some(15));
        assert_eq!(store.decr(b"n", 20).unwrap(), Some(0));
        let item = store.get(b"n").unwrap();
        assert_eq!(item.value, bytes("0"));
        assert_eq!(item.flags, 3);
        assert_eq!(store.incr(b"missing", 1).unwrap(), None);
    }

    #[test]
    fn arithmetic_rejects_non_numeric_values() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("abc"), 0, None).is_some());
        assert_eq!(store.incr(b"k", 1), Err(ArithmeticError::NonNumeric));
    }

    #[test]
    fn delete_removes_items() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("v"), 0, None).is_some());
        assert!(store.delete(b"k"));
        assert!(!store.delete(b"k"));
        assert!(store.is_empty());
    }

    #[test]
    fn evicts_least_recently_used_when_full() {
        let capacity = item_size(1, 3);
        let mut store = Store::new(capacity);
        assert!(store.set(b"a", bytes("aaa"), 0, None).is_some());
        assert!(store.get(b"a").is_some());
        assert!(store.set(b"b", bytes("bbb"), 0, None).is_some());
        assert_eq!(store.len(), 1);
        assert!(store.get(b"a").is_none());
        assert!(store.get(b"b").is_some());
        assert_eq!(store.stats().evictions, 1);
    }

    #[test]
    fn no_eviction_mode_rejects_new_items() {
        let capacity = item_size(1, 3);
        let mut store = Store::with_evictions(capacity, false);
        assert!(store.set(b"a", bytes("aaa"), 0, None).is_some());
        assert!(store.set(b"b", bytes("bbb"), 0, None).is_none());
        assert_eq!(store.len(), 1);
        assert!(store.get(b"a").is_some());
    }

    #[test]
    fn rejects_items_larger_than_capacity() {
        let mut store = Store::new(16);
        assert!(
            store
                .set(b"k", Bytes::from_static(&[0; 64]), 0, None)
                .is_none()
        );
        assert!(store.is_empty());
    }

    #[test]
    fn flush_all_drops_everything() {
        let mut store = Store::new(1024);
        assert!(store.set(b"a", bytes("1"), 0, None).is_some());
        assert!(store.set(b"b", bytes("2"), 0, None).is_some());
        store.flush_all();
        assert!(store.is_empty());
        assert_eq!(store.stats().bytes, 0);
    }

    #[test]
    fn touch_extends_lifetime() {
        let mut store = Store::new(1024);
        assert!(
            store
                .set(b"k", bytes("v"), 0, Some(Duration::from_secs(1)))
                .is_some()
        );
        assert!(store.touch(b"k", Some(Duration::from_secs(60))));
        assert!(store.get(b"k").is_some());
        assert!(!store.touch(b"missing", None));
    }

    #[test]
    fn sharded_store_reads_across_shards() {
        let store = ShardedStore::new(4, 64 * 1024, true);
        let keys: Vec<Bytes> = (0..64)
            .map(|index| Bytes::from(format!("key-{index}")))
            .collect();
        for (index, key) in keys.iter().enumerate() {
            assert!(
                store
                    .set(key, Bytes::from(index.to_string()), 0, None)
                    .is_some()
            );
        }
        let items = store.get_many(&keys);
        for (index, item) in items.iter().enumerate() {
            assert_eq!(item.as_ref().unwrap().value, Bytes::from(index.to_string()));
        }
        assert_eq!(store.stats().curr_items, 64);
    }

    #[test]
    fn sharded_store_aggregates_stats() {
        let store = ShardedStore::new(8, 64 * 1024, true);
        store.set(b"a", bytes("1"), 0, None);
        store.set(b"b", bytes("2"), 0, None);
        store.get(b"a");
        store.get(b"missing");
        let stats = store.stats();
        assert_eq!(stats.curr_items, 2);
        assert_eq!(stats.get_hits, 1);
        assert_eq!(stats.get_misses, 1);
    }

    #[test]
    fn protected_items_survive_a_cold_scan() {
        let capacity = item_size(2, 3) * 10;
        let mut store = Store::new(capacity);
        for index in 0..10 {
            let key = format!("h{index}");
            assert!(store.set(key.as_bytes(), bytes("aaa"), 0, None).is_some());
        }
        // Second access promotes most of the hot set into the protected segment.
        for index in 0..10 {
            let key = format!("h{index}");
            assert!(store.get(key.as_bytes()).is_some());
        }
        // A one-pass scan of cold keys must not push out the protected hot set.
        for index in 0..10 {
            let key = format!("c{index}");
            assert!(store.set(key.as_bytes(), bytes("bbb"), 0, None).is_some());
        }
        let hot = (0..10)
            .filter(|index| store.get(format!("h{index}").as_bytes()).is_some())
            .count();
        assert!(hot >= 8, "expected at least 8 hot items, kept {hot}");
        assert!(store.protected_live <= store.protected_limit());
    }
}

#[cfg(test)]
mod property_tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Debug, Clone)]
    enum Op {
        Set(u8, Vec<u8>, Option<u64>),
        Add(u8, Vec<u8>),
        Replace(u8, Vec<u8>),
        Get(u8),
        Delete(u8),
        Append(u8, Vec<u8>),
        Incr(u8, u64),
        Touch(u8, Option<u64>),
        Flush,
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        let key = 0_u8..8;
        let value = proptest::collection::vec(any::<u8>(), 0..16);
        prop_oneof![
            (key.clone(), value.clone(), proptest::option::of(0_u64..60))
                .prop_map(|(key, value, ttl)| Op::Set(key, value, ttl)),
            (key.clone(), value.clone()).prop_map(|(key, value)| Op::Add(key, value)),
            (key.clone(), value.clone()).prop_map(|(key, value)| Op::Replace(key, value)),
            key.clone().prop_map(Op::Get),
            key.clone().prop_map(Op::Delete),
            (key.clone(), value.clone()).prop_map(|(key, value)| Op::Append(key, value)),
            (key.clone(), 0_u64..100).prop_map(|(key, delta)| Op::Incr(key, delta)),
            (key.clone(), proptest::option::of(0_u64..60))
                .prop_map(|(key, ttl)| Op::Touch(key, ttl)),
            Just(Op::Flush),
        ]
    }

    proptest! {
        #[test]
        fn store_invariants_hold(ops in proptest::collection::vec(op_strategy(), 0..200)) {
            let mut store = Store::new(4096);
            for op in ops {
                match op {
                    Op::Set(key, value, ttl) => {
                        store.set(&[key], Bytes::from(value), 0, ttl.map(Duration::from_secs));
                    }
                    Op::Add(key, value) => {
                        store.add(&[key], Bytes::from(value), 0, None);
                    }
                    Op::Replace(key, value) => {
                        store.replace(&[key], Bytes::from(value), 0, None);
                    }
                    Op::Get(key) => {
                        store.get(&[key]);
                    }
                    Op::Delete(key) => {
                        store.delete(&[key]);
                    }
                    Op::Append(key, value) => {
                        store.append(&[key], &value);
                    }
                    Op::Incr(key, delta) => {
                        let _ = store.incr(&[key], delta);
                    }
                    Op::Touch(key, ttl) => {
                        store.touch(&[key], ttl.map(Duration::from_secs));
                    }
                    Op::Flush => store.flush_all(),
                }

                prop_assert!(store.used_bytes <= store.max_bytes);
                let accounted: usize = store
                    .entries
                    .iter()
                    .map(|(key, entry)| item_size(key.len(), entry.value.len()))
                    .sum();
                prop_assert_eq!(store.used_bytes, accounted);
                prop_assert_eq!(store.entries.len(), store.len());
            }
        }
    }
}
