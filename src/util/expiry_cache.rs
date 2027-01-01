//! `org.jgroups.util.ExpiryCache` (`util/ExpiryCache.java`): keys with the time they were added, without a timer.
//! Upstream rate-limits with it: `UNICAST3.last_sync_sent` and `TP.who_has_cache`.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::hash::Hash;
use std::time::Duration;

use tokio::time::Instant;

/// Whether a key added at `added` has expired. A zero timeout has always run out: Java's clock has moved by the time
/// it looks, where this one may not have.
fn expired(added: Instant, now: Instant, timeout: Duration) -> bool {
    timeout.is_zero() || now.duration_since(added) > timeout
}

/// `ExpiryCache<K>`.
pub struct ExpiryCache<K> {
    added: HashMap<K, Instant>,
    timeout: Duration,
}

impl<K: Eq + Hash> ExpiryCache<K> {
    /// An empty cache whose keys expire `timeout` after they were added.
    pub fn new(timeout: Duration) -> ExpiryCache<K> {
        ExpiryCache { added: HashMap::new(), timeout }
    }

    /// `setTimeout(long)`: also applies to the keys already held.
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }

    /// `addIfAbsentOrExpired(K)`: true when the key was added, or added anew because it had expired.
    pub fn add_if_absent_or_expired(&mut self, key: K) -> bool {
        let now = Instant::now();
        match self.added.entry(key) {
            Entry::Vacant(e) => {
                e.insert(now);
                true
            }
            Entry::Occupied(mut e) => {
                let expired = expired(*e.get(), now, self.timeout);
                if expired {
                    e.insert(now);
                }
                expired
            }
        }
    }

    /// `hasExpired(K)`: false for a key that is not there.
    pub fn has_expired(&self, key: &K) -> bool {
        self.added.get(key).is_some_and(|at| expired(*at, Instant::now(), self.timeout))
    }

    /// `contains(K)`: expired or not.
    pub fn contains(&self, key: &K) -> bool {
        self.added.contains_key(key)
    }

    /// `remove(K)`.
    pub fn remove(&mut self, key: &K) {
        self.added.remove(key);
    }

    /// `removeExpiredElements()`: how many went.
    pub fn remove_expired_elements(&mut self) -> usize {
        let (before, now, timeout) = (self.added.len(), Instant::now(), self.timeout);
        self.added.retain(|_, at| !expired(*at, now, timeout));
        before - self.added.len()
    }

    /// `clear()`.
    pub fn clear(&mut self) {
        self.added.clear();
    }

    /// `size()`: the keys held, expired ones included.
    pub fn len(&self) -> usize {
        self.added.len()
    }

    /// Whether no key is held.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty()
    }
}
