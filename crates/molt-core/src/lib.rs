//! In-memory item store for Molt.
//!
//! This is the first, deliberately simple implementation of the storage
//! engine: a hash map with lazy expiration, a recency counter and a linear
//! scan eviction policy. It establishes the API and the behavioural contract
//! (CAS, TTL, `add`/`replace`, arithmetic) that the optimized sharded,
//! segmented-LRU engine will implement later. See `docs/ARCHITECTURE.md`.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;

/// Approximate per-item bookkeeping overhead used for memory accounting.
/// Replaced by the real item layout in the storage-engine milestone.
const ITEM_OVERHEAD: usize = 64;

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

#[derive(Debug)]
struct Entry {
    value: Bytes,
    flags: u32,
    expires_at: Option<Instant>,
    cas: u64,
    last_access: u64,
}

/// The cache store. One instance will eventually back one shard; today it is
/// a single `HashMap` guarded by the server.
#[derive(Debug)]
pub struct Store {
    entries: HashMap<Bytes, Entry>,
    max_bytes: usize,
    used_bytes: usize,
    next_cas: u64,
    clock: u64,
    stats: Stats,
}

impl Store {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            max_bytes,
            used_bytes: 0,
            next_cas: 0,
            clock: 0,
            stats: Stats::default(),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn stats(&self) -> Stats {
        Stats {
            curr_items: self.entries.len() as u64,
            bytes: self.used_bytes as u64,
            ..self.stats
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Option<Item> {
        self.get_at(key, Instant::now())
    }

    fn get_at(&mut self, key: &[u8], now: Instant) -> Option<Item> {
        self.clock += 1;
        let clock = self.clock;

        if let Some(entry) = self.entries.get_mut(key) {
            if !is_expired(entry, now) {
                entry.last_access = clock;
                self.stats.get_hits += 1;
                return Some(Item {
                    value: entry.value.clone(),
                    flags: entry.flags,
                    cas: entry.cas,
                });
            }
        }

        if self.entries.contains_key(key) {
            self.remove(key);
            self.stats.expired += 1;
        }
        self.stats.get_misses += 1;
        None
    }

    pub fn set(&mut self, key: &[u8], value: Bytes, flags: u32, ttl: Option<Duration>) -> bool {
        self.set_at(key, value, flags, ttl, Instant::now())
    }

    fn set_at(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        now: Instant,
    ) -> bool {
        self.upsert(key, value, flags, ttl, now)
    }

    pub fn add(&mut self, key: &[u8], value: Bytes, flags: u32, ttl: Option<Duration>) -> bool {
        let now = Instant::now();
        self.purge_if_expired(key, now);
        if self.entries.contains_key(key) {
            return false;
        }
        self.upsert(key, value, flags, ttl, now)
    }

    pub fn replace(&mut self, key: &[u8], value: Bytes, flags: u32, ttl: Option<Duration>) -> bool {
        let now = Instant::now();
        self.purge_if_expired(key, now);
        if !self.entries.contains_key(key) {
            return false;
        }
        self.upsert(key, value, flags, ttl, now)
    }

    fn upsert(
        &mut self,
        key: &[u8],
        value: Bytes,
        flags: u32,
        ttl: Option<Duration>,
        now: Instant,
    ) -> bool {
        let size = item_size(key.len(), value.len());
        if size > self.max_bytes {
            return false;
        }

        self.next_cas += 1;
        self.clock += 1;

        let entry = Entry {
            value,
            flags,
            expires_at: ttl.map(|ttl| now + ttl),
            cas: self.next_cas,
            last_access: self.clock,
        };

        if let Some(old) = self.entries.insert(Bytes::copy_from_slice(key), entry) {
            self.used_bytes -= item_size(key.len(), old.value.len());
        }
        self.used_bytes += size;
        self.stats.total_items += 1;
        self.evict(now);
        true
    }

    pub fn append(&mut self, key: &[u8], data: &[u8]) -> bool {
        self.concat(key, data, false)
    }

    pub fn prepend(&mut self, key: &[u8], data: &[u8]) -> bool {
        self.concat(key, data, true)
    }

    fn concat(&mut self, key: &[u8], data: &[u8], prepend: bool) -> bool {
        let now = Instant::now();

        let Some(entry) = self.entries.get(key) else {
            return false;
        };
        if is_expired(entry, now) {
            self.remove(key);
            self.stats.expired += 1;
            return false;
        }
        let old_len = entry.value.len();
        let new_len = old_len + data.len();
        let new_size = item_size(key.len(), new_len);
        if new_size > self.max_bytes {
            return false;
        }

        self.next_cas += 1;
        self.clock += 1;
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
            entry.cas = self.next_cas;
            entry.last_access = self.clock;
        }
        self.used_bytes = self.used_bytes - item_size(key.len(), old_len) + new_size;
        self.evict(now);
        true
    }

    pub fn delete(&mut self, key: &[u8]) -> bool {
        let now = Instant::now();
        let expired = self.entries.get(key).map(|entry| is_expired(entry, now));
        match expired {
            None => false,
            Some(true) => {
                self.remove(key);
                self.stats.expired += 1;
                false
            }
            Some(false) => {
                self.remove(key);
                true
            }
        }
    }

    pub fn touch(&mut self, key: &[u8], ttl: Option<Duration>) -> bool {
        let now = Instant::now();
        let expired = self.entries.get(key).map(|entry| is_expired(entry, now));
        match expired {
            None => false,
            Some(true) => {
                self.remove(key);
                self.stats.expired += 1;
                false
            }
            Some(false) => {
                self.clock += 1;
                let clock = self.clock;
                if let Some(entry) = self.entries.get_mut(key) {
                    entry.expires_at = ttl.map(|ttl| now + ttl);
                    entry.last_access = clock;
                }
                true
            }
        }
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
        let expired = self.entries.get(key).map(|entry| is_expired(entry, now));
        match expired {
            None => return Ok(None),
            Some(true) => {
                self.remove(key);
                self.stats.expired += 1;
                return Ok(None);
            }
            Some(false) => {}
        }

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
        self.clock += 1;
        if let Some(entry) = self.entries.get_mut(key) {
            let old_len = entry.value.len();
            entry.value = value;
            entry.cas = self.next_cas;
            entry.last_access = self.clock;
            self.used_bytes =
                self.used_bytes - item_size(key.len(), old_len) + item_size(key.len(), new_len);
        }
        self.evict(now);
        Ok(Some(next))
    }

    pub fn flush_all(&mut self) {
        self.entries.clear();
        self.used_bytes = 0;
    }

    fn purge_if_expired(&mut self, key: &[u8], now: Instant) {
        let expired = self
            .entries
            .get(key)
            .is_some_and(|entry| is_expired(entry, now));
        if expired {
            self.remove(key);
            self.stats.expired += 1;
        }
    }

    fn remove(&mut self, key: &[u8]) -> bool {
        if let Some(entry) = self.entries.remove(key) {
            self.used_bytes -= item_size(key.len(), entry.value.len());
            true
        } else {
            false
        }
    }

    /// Placeholder eviction: remove the least recently used item (or any
    /// expired item first). A linear scan is acceptable for the scaffold; the
    /// planned engine uses segmented LRU with O(1) updates.
    fn evict(&mut self, now: Instant) {
        while self.used_bytes > self.max_bytes {
            let victim = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| (u8::from(!is_expired(entry, now)), entry.last_access))
                .map(|(key, _)| key.clone());
            let Some(key) = victim else {
                break;
            };
            let expired = self
                .entries
                .get(&key)
                .is_some_and(|entry| is_expired(entry, now));
            self.remove(&key);
            if expired {
                self.stats.expired += 1;
            } else {
                self.stats.evictions += 1;
            }
        }
    }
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
        assert!(store.set(b"foo", bytes("bar"), 7, None));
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
        assert!(store.set(b"k", bytes("v"), 0, Some(Duration::from_secs(5))));
        let later = Instant::now() + Duration::from_secs(10);
        assert!(store.get_at(b"k", later).is_none());
        assert_eq!(store.stats().expired, 1);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn add_only_stores_when_absent() {
        let mut store = Store::new(1024);
        assert!(store.add(b"k", bytes("first"), 0, None));
        assert!(!store.add(b"k", bytes("second"), 0, None));
        assert_eq!(store.get(b"k").unwrap().value, bytes("first"));
    }

    #[test]
    fn replace_requires_an_existing_item() {
        let mut store = Store::new(1024);
        assert!(!store.replace(b"k", bytes("v"), 0, None));
        assert!(store.set(b"k", bytes("old"), 0, None));
        assert!(store.replace(b"k", bytes("new"), 0, None));
        assert_eq!(store.get(b"k").unwrap().value, bytes("new"));
    }

    #[test]
    fn append_and_prepend() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("mid"), 0, None));
        assert!(store.append(b"k", b"-end"));
        assert!(store.prepend(b"k", b"start-"));
        assert_eq!(store.get(b"k").unwrap().value, bytes("start-mid-end"));
        assert!(!store.append(b"missing", b"x"));
    }

    #[test]
    fn arithmetic_updates_values_in_place() {
        let mut store = Store::new(1024);
        assert!(store.set(b"n", bytes("10"), 3, None));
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
        assert!(store.set(b"k", bytes("abc"), 0, None));
        assert_eq!(store.incr(b"k", 1), Err(ArithmeticError::NonNumeric));
    }

    #[test]
    fn delete_removes_items() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("v"), 0, None));
        assert!(store.delete(b"k"));
        assert!(!store.delete(b"k"));
        assert!(store.is_empty());
    }

    #[test]
    fn evicts_least_recently_used_when_full() {
        let capacity = item_size(1, 3);
        let mut store = Store::new(capacity);
        assert!(store.set(b"a", bytes("aaa"), 0, None));
        std::thread::sleep(Duration::from_millis(1));
        assert!(store.set(b"b", bytes("bbb"), 0, None));
        assert_eq!(store.len(), 1);
        assert!(store.get(b"a").is_none());
        assert!(store.get(b"b").is_some());
        assert_eq!(store.stats().evictions, 1);
    }

    #[test]
    fn rejects_items_larger_than_capacity() {
        let mut store = Store::new(16);
        assert!(!store.set(b"k", Bytes::from_static(&[0; 64]), 0, None));
        assert!(store.is_empty());
    }

    #[test]
    fn flush_all_drops_everything() {
        let mut store = Store::new(1024);
        assert!(store.set(b"a", bytes("1"), 0, None));
        assert!(store.set(b"b", bytes("2"), 0, None));
        store.flush_all();
        assert!(store.is_empty());
        assert_eq!(store.stats().bytes, 0);
    }

    #[test]
    fn touch_extends_lifetime() {
        let mut store = Store::new(1024);
        assert!(store.set(b"k", bytes("v"), 0, Some(Duration::from_secs(1))));
        assert!(store.touch(b"k", Some(Duration::from_secs(60))));
        assert!(store.get(b"k").is_some());
        assert!(!store.touch(b"missing", None));
    }
}
