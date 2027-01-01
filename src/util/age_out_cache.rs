//! `org.jgroups.util.AgeOutCache` (`util/AgeOutCache.java`): keys that leave by themselves a fixed time after they
//! were added, each one reported to a handler. Upstream's `UNICAST3.cache` closes the connections to non-members with
//! it. Every key has its own timer task; dropping the cache cancels them.

use std::collections::HashMap;
use std::hash::Hash;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::task::AbortHandle;

type Timers<K> = Arc<Mutex<HashMap<K, AbortHandle>>>;
type Handler<K> = Arc<dyn Fn(&K) + Send + Sync>;

/// `AgeOutCache<K>`.
pub struct AgeOutCache<K> {
    timers: Timers<K>,
    timeout: Duration,
    handler: Option<Handler<K>>,
}

fn lock<K>(timers: &Timers<K>) -> MutexGuard<'_, HashMap<K, AbortHandle>> {
    timers.lock().unwrap_or_else(|e| e.into_inner())
}

impl<K: Clone + Eq + Hash + Send + 'static> AgeOutCache<K> {
    /// An empty cache whose keys leave `timeout` after they were added.
    pub fn new(timeout: Duration) -> AgeOutCache<K> {
        AgeOutCache { timers: Timers::default(), timeout, handler: None }
    }

    /// [`AgeOutCache::new`], telling `expired` each key that times out. A handler that panics loses nothing else.
    pub fn with_handler(timeout: Duration, expired: impl Fn(&K) + Send + Sync + 'static) -> AgeOutCache<K> {
        AgeOutCache { timers: Timers::default(), timeout, handler: Some(Arc::new(expired)) }
    }

    /// `add(K)`: starts the key's time; a key already there keeps its own. Must run inside a tokio runtime.
    pub fn add(&self, key: K) {
        let mut timers = lock(&self.timers);
        if timers.contains_key(&key) {
            return;
        }
        let (shared, handler, timeout, expiring) = (self.timers.clone(), self.handler.clone(), self.timeout, key.clone());
        let task = tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            if let Some(handler) = handler {
                // the panic hook has reported it; the key leaves all the same
                let _ = catch_unwind(AssertUnwindSafe(|| handler(&expiring)));
            }
            lock(&shared).remove(&expiring);
        });
        timers.insert(key, task.abort_handle());
    }

    /// `contains(K)`.
    pub fn contains(&self, key: &K) -> bool {
        lock(&self.timers).contains_key(key)
    }

    /// `remove(K)`: the key leaves without the handler hearing of it.
    pub fn remove(&self, key: &K) {
        if let Some(timer) = lock(&self.timers).remove(key) {
            timer.abort();
        }
    }

    /// `removeAll(Collection)`.
    pub fn remove_all(&self, keys: &[K]) {
        keys.iter().for_each(|k| self.remove(k));
    }

    /// `clear()`.
    pub fn clear(&self) {
        lock(&self.timers).drain().for_each(|(_, timer)| timer.abort());
    }

    /// `size()`.
    pub fn len(&self) -> usize {
        lock(&self.timers).len()
    }

    /// Whether no key is held.
    pub fn is_empty(&self) -> bool {
        lock(&self.timers).is_empty()
    }
}

impl<K> Drop for AgeOutCache<K> {
    fn drop(&mut self) {
        lock(&self.timers).drain().for_each(|(_, timer)| timer.abort());
    }
}
