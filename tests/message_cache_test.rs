//! `junit-functional/org/jgroups/tests/MessageCacheTest.java`.

use jgroups::util::message_cache::MessageCache;
use jgroups::wire::address::Address;
use jgroups::wire::message::Message;

fn a(n: i64) -> Address {
    Address::uuid(n, n)
}

fn message(dest: Address, payload: u8) -> Message {
    Message::bytes(Some(dest), vec![payload])
}

/// Five messages of each of `A` and `B`.
fn ten() -> MessageCache {
    let mut cache = MessageCache::new();
    for i in 1..=5 {
        cache.add(a(1), message(a(1), i));
        cache.add(a(2), message(a(2), i + 10));
    }
    cache
}

#[test]
fn creation() {
    assert!(MessageCache::new().is_empty());
}

#[test]
fn add() {
    let cache = ten();
    assert!(!cache.is_empty());
    assert_eq!(cache.len(), 10);
}

#[test]
fn drain() {
    let mut cache = ten();
    assert!(cache.drain(&a(3)).is_none());
    assert_eq!(cache.drain(&a(2)).unwrap().len(), 5);
    assert_eq!(cache.len(), 5);
    assert!(!cache.is_empty());
    assert_eq!(cache.drain(&a(1)).unwrap().len(), 5);
    assert!(cache.is_empty());
}
