//! `org.jgroups.blocks.LazyRemovalCache` (`blocks/LazyRemovalCache.java`): a map whose removals only mark an entry.
//! A marked entry still answers [`LazyRemovalCache::get`]; it is dropped once it has been marked for `max_age`, on a
//! [`LazyRemovalCache::remove_marked_elements`] or when a change finds more than `max_elements` entries. Upstream's
//! `TP.logical_addr_cache` and `NameCache` are of this type.

use std::hash::Hash;
use std::time::Duration;

use tokio::time::Instant;

use crate::util::fast_map::HashMap;

struct Entry<V> {
    value: V,
    /// When the entry was marked removable; `None` while it is live.
    removed_at: Option<Instant>,
}

/// `LazyRemovalCache<K, V>`.
pub struct LazyRemovalCache<K, V> {
    map: HashMap<K, Entry<V>>,
    max_elements: usize,
    max_age: Duration,
}

impl<K: Eq + Hash, V> LazyRemovalCache<K, V> {
    /// An empty cache. Over `max_elements` it drops the entries marked removable at least `max_age` ago.
    pub fn new(max_elements: usize, max_age: Duration) -> LazyRemovalCache<K, V> {
        LazyRemovalCache { map: HashMap::default(), max_elements, max_age }
    }

    /// `add(K, V)`: stores a live entry, replacing the key's; true when the key was not there.
    pub fn add(&mut self, key: K, value: V) -> bool {
        let added = self.map.insert(key, Entry { value, removed_at: None }).is_none();
        if added {
            self.check_max_size_exceeded();
        }
        added
    }

    /// `get(K)`: the value, marked removable or not.
    pub fn get(&self, key: &K) -> Option<&V> {
        self.map.get(key).map(|e| &e.value)
    }

    /// `remove(K)`: marks the key's entry removable.
    pub fn remove(&mut self, key: &K) {
        self.mark(key);
        self.check_max_size_exceeded();
    }

    /// `removeAll(Collection)`.
    pub fn remove_all(&mut self, keys: &[K]) {
        if keys.is_empty() {
            return;
        }
        keys.iter().for_each(|k| self.mark(k));
        self.check_max_size_exceeded();
    }

    /// `retainAll(Collection)`: marks every other entry removable and makes the named ones live again. Nothing
    /// happens without a key.
    pub fn retain_all(&mut self, keys: &[K]) {
        if keys.is_empty() {
            return;
        }
        let now = Instant::now();
        for (key, entry) in &mut self.map {
            if keys.contains(key) {
                entry.removed_at = None;
            } else {
                entry.removed_at.get_or_insert(now);
            }
        }
        self.check_max_size_exceeded();
    }

    /// `clear(true)`: drops every entry, live or marked.
    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// `removeMarkedElements()`: drops the entries marked removable at least `max_age` ago.
    pub fn remove_marked_elements(&mut self) {
        let (now, max_age) = (Instant::now(), self.max_age);
        self.map.retain(|_, e| e.removed_at.is_none_or(|at| now.duration_since(at) < max_age));
    }

    /// `valuesIterator()`: every value, marked or not.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.map.values().map(|e| &e.value)
    }

    /// `size()`: the entries held, marked ones included.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether no entry is held.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    fn mark(&mut self, key: &K) {
        if let Some(e) = self.map.get_mut(key) {
            e.removed_at.get_or_insert_with(Instant::now);
        }
    }

    fn check_max_size_exceeded(&mut self) {
        if self.map.len() > self.max_elements {
            self.remove_marked_elements();
        }
    }
}

/// `new LazyRemovalCache<>()`: 200 elements, 5 s.
impl<K: Eq + Hash, V> Default for LazyRemovalCache<K, V> {
    fn default() -> LazyRemovalCache<K, V> {
        LazyRemovalCache::new(200, Duration::from_secs(5))
    }
}
