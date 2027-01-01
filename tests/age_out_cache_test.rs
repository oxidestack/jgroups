//! `junit-functional/org/jgroups/tests/AgeOutCacheTest.java`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jgroups::util::age_out_cache::AgeOutCache;

const SECOND: Duration = Duration::from_secs(1);

/// Polls until the cache holds `size` keys, `times` polls `step` apart, as the upstream loops do.
async fn wait_for_size(cache: &AgeOutCache<i32>, size: usize, times: u32, step: Duration) {
    for _ in 0..times {
        if cache.len() == size {
            break;
        }
        tokio::time::sleep(step).await;
    }
    assert_eq!(cache.len(), size);
}

#[tokio::test(start_paused = true)]
async fn expiration() {
    let expired = Arc::new(AtomicUsize::new(0));
    let count = expired.clone();
    let cache = AgeOutCache::with_handler(2 * SECOND, move |_: &i32| {
        count.fetch_add(1, Ordering::SeqCst);
    });
    for i in 1..=5 {
        cache.add(i);
    }
    assert_eq!(cache.len(), 5);
    wait_for_size(&cache, 0, 30, SECOND).await;
    assert_eq!(expired.load(Ordering::SeqCst), 5);
}

#[tokio::test(start_paused = true)]
async fn remove_and_expiration() {
    let cache = AgeOutCache::new(2 * SECOND);
    for i in 1..=5 {
        cache.add(i);
    }
    cache.remove(&3);
    cache.remove(&5);
    cache.remove(&6); // not there
    wait_for_size(&cache, 3, 20, SECOND / 2).await;
    wait_for_size(&cache, 0, 10, SECOND).await;
}

#[tokio::test(start_paused = true)]
async fn contains() {
    let cache = AgeOutCache::new(5 * SECOND);
    for i in 1..=5 {
        cache.add(i);
    }
    assert!(cache.contains(&3));
    cache.remove(&3);
    assert!(!cache.contains(&3));
    cache.clear();
    assert_eq!(cache.len(), 0);
    assert!(!cache.contains(&4));
}

#[tokio::test(start_paused = true)]
async fn gradual_expiration() {
    let cache = AgeOutCache::with_handler(5 * SECOND, |_: &i32| {});
    for i in 1..=10 {
        cache.add(i);
        tokio::time::sleep(SECOND).await;
    }
    let size = cache.len();
    assert!(size < 10 && size > 0, "size was {size}");
}
