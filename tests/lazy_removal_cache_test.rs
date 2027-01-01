//! `junit-functional/org/jgroups/blocks/LazyRemovalCacheTest.java`.

use std::time::Duration;

use jgroups::util::lazy_removal_cache::LazyRemovalCache;
use jgroups::wire::address::Address;

fn a(n: i64) -> Address {
    Address::uuid(n, n)
}

#[test]
fn add() {
    let mut cache = LazyRemovalCache::default();
    cache.add(a(1), "node-1");
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(&a(1)), Some(&"node-1"));
    cache.remove(&a(1));
}

#[test]
fn remove_and_add() {
    let mut cache = LazyRemovalCache::default();
    cache.add(a(1), "val");
    cache.remove(&a(1));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(&a(1)), Some(&"val"));
    cache.add(a(1), "val2");
    assert_eq!(cache.get(&a(1)), Some(&"val2"));
}

/// Three members and two others, in a cache of 10 with no linger time.
fn five() -> LazyRemovalCache<Address, &'static str> {
    let mut cache = LazyRemovalCache::new(10, Duration::ZERO);
    for (n, name) in [(1, "node-1"), (2, "node-2"), (3, "node-3"), (4, "foo"), (5, "bar")] {
        cache.add(a(n), name);
    }
    assert_eq!(cache.len(), 5);
    cache
}

fn check_marked_then_removed(mut cache: LazyRemovalCache<Address, &'static str>) {
    assert_eq!(cache.len(), 5);
    assert_eq!(cache.get(&a(4)), Some(&"foo"));
    assert_eq!(cache.get(&a(5)), Some(&"bar"));
    cache.remove_marked_elements();
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.get(&a(4)), Some(&"foo"));
    assert_eq!(cache.get(&a(5)), Some(&"bar"));
}

#[test]
fn remove_all() {
    let mut cache = five();
    cache.remove_all(&[a(1), a(2), a(3)]);
    check_marked_then_removed(cache);
}

#[test]
fn retain_all() {
    let mut cache = five();
    cache.retain_all(&[a(4), a(5)]);
    check_marked_then_removed(cache);
}

#[test]
fn removal_on_exceeding_max_size() {
    let mut cache = LazyRemovalCache::new(2, Duration::ZERO);
    cache.add(a(1), "u1");
    cache.add(a(2), "u2");
    assert_eq!(cache.len(), 2);
    cache.add(a(3), "u3");
    cache.add(a(4), "u4");
    assert_eq!(cache.len(), 4);
    cache.remove(&a(3));
    assert_eq!(cache.len(), 3);
    cache.remove(&a(1));
    assert_eq!(cache.len(), 2);
    cache.remove(&a(4));
    assert_eq!(cache.len(), 2);
    cache.remove_marked_elements();
    assert_eq!(cache.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn removal_on_exceeding_max_size_and_max_time() {
    let mut cache = LazyRemovalCache::new(2, Duration::from_millis(1000));
    cache.add(a(1), "A");
    cache.add(a(2), "B");
    assert_eq!(cache.len(), 2);
    cache.add(a(3), "C");
    cache.add(a(4), "D");
    assert_eq!(cache.len(), 4);
    for n in [3, 1, 4] {
        cache.remove(&a(n));
        assert_eq!(cache.len(), 4);
    }
    cache.remove_marked_elements();
    assert_eq!(cache.len(), 4);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    cache.remove(&a(4));
    assert_eq!(cache.len(), 1);
}

#[test]
fn values_iterator() {
    let mut cache = LazyRemovalCache::new(10, Duration::from_millis(10000));
    for (n, name) in [(1, "u1"), (2, "u2"), (3, "u3"), (4, "u4")] {
        cache.add(a(n), name);
    }
    assert_eq!(cache.len(), 4);
    assert_eq!(cache.values().count(), 4);
}
