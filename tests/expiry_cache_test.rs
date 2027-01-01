//! `junit-functional/org/jgroups/tests/ExpiryCacheTest.java`.

use std::time::Duration;

use jgroups::util::expiry_cache::ExpiryCache;

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test(start_paused = true)]
async fn add() {
    let mut cache = ExpiryCache::new(ms(10000));
    assert!(cache.add_if_absent_or_expired("Bela"));
    assert!(cache.add_if_absent_or_expired("Michelle"));
    assert!(cache.add_if_absent_or_expired("Nicole"));
    assert_eq!(cache.len(), 3);
    assert!(!cache.add_if_absent_or_expired("Bela"));
    assert_eq!(cache.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn replace_expired_element() {
    let mut cache = ExpiryCache::new(ms(200));
    cache.add_if_absent_or_expired("Bela");
    tokio::time::sleep(ms(500)).await;
    assert!(cache.has_expired(&"Bela"));
    assert!(cache.add_if_absent_or_expired("Bela"));
}

#[tokio::test(start_paused = true)]
async fn removed_expired_elements() {
    let mut cache = ExpiryCache::new(ms(200));
    for name in ["Bela", "Michelle", "Nicole"] {
        cache.add_if_absent_or_expired(name);
    }
    assert_eq!(cache.len(), 3);
    tokio::time::sleep(ms(500)).await;
    assert!(cache.remove_expired_elements() > 0);
    assert_eq!(cache.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn has_expired() {
    let mut cache = ExpiryCache::new(ms(20000));
    assert!(!cache.has_expired(&"Bela"));
    cache.add_if_absent_or_expired("Bela");
    assert!(!cache.has_expired(&"Bela"));
    cache.set_timeout(ms(200));
    tokio::time::sleep(ms(1000)).await;
    assert!(cache.has_expired(&"Bela"));
}
