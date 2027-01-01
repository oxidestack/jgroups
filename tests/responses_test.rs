//! `ResponsesTest` (`upstream/tests/junit-functional/org/jgroups/tests/ResponsesTest.java`): which `PingData`
//! answers a discovery round keeps and when it is complete. `Responses` blocks nobody: where upstream asks
//! `isDone()` or `waitFor()`, `add_response` returns whether that answer completed the round.

use jgroups::protocols::discovery::{PingData, Responses};
use jgroups::wire::address::Address;

fn addr(i: u16) -> Address {
    Address::uuid(i64::from(i), i64::from(i))
}

fn data(i: u16) -> PingData {
    let name = char::from(b'A' + i as u8).to_string();
    PingData::full(Some(addr(i)), true, Some(&name), Some(Address::ip4(127, 0, 0, 1, 5000 + i)))
}

fn contains(rsps: &Responses, i: u16) -> bool {
    rsps.iter().any(|d| d.sender == Some(addr(i)))
}

#[test]
fn add_responses() {
    let mut rsps = Responses::new(10, true);
    for i in 0..5 {
        assert!(!rsps.add_response(data(i), false));
    }
    for i in 0..5 {
        assert!(contains(&rsps, i));
    }
    assert!(!contains(&rsps, 5));

    for overwrite in [false, true] {
        for i in 0..5 {
            assert!(!rsps.add_response(data(i), overwrite));
        }
        assert_eq!(rsps.len(), 5);
    }

    let done: Vec<bool> = (5..10).map(|i| rsps.add_response(data(i), false)).collect();
    assert_eq!(done, [false, false, false, false, true]);
    assert_eq!(rsps.len(), 10);
}

#[test]
fn contains_response() {
    let mut rsps = Responses::new(10, true);
    for i in 0..5 {
        assert!(!rsps.add_response(data(i), false));
    }
    assert!(contains(&rsps, 3));
    let rsp = rsps.iter().find(|d| d.sender == Some(addr(3)));
    assert_eq!(rsp, Some(&data(3)));
}

#[test]
fn resize() {
    let mut rsps = Responses::new(5, true);
    for i in 0..5 {
        rsps.add_response(data(i), false);
    }
    assert_eq!(rsps.len(), 5);
}

#[test]
fn size_of_one() {
    assert!(Responses::new(1, true).add_response(data(0), false));
}

#[test]
fn break_on_coord_rsp() {
    let mut rsps = Responses::new(0, true);
    assert!(!rsps.add_response(data(0), false));
    assert!(rsps.add_response(data(1).coord(true), false));
}

#[test]
fn wait_for() {
    let mut rsps = Responses::new(5, true);
    let done: Vec<bool> = (5..10).map(|i| rsps.add_response(data(i), false)).collect();
    assert_eq!(done, [false, false, false, false, true]);
    assert_eq!(rsps.len(), 5);
}

#[test]
fn wait_for_2() {
    let mut rsps = Responses::new(5, true);
    for i in 0..2 {
        assert!(!rsps.add_response(data(i), false));
    }
    assert!(rsps.add_response(data(3).coord(true), false));
    assert_eq!(rsps.len(), 3);
}

#[test]
fn wait_for_3() {
    let mut rsps = Responses::new(0, true);
    for i in 0..5 {
        assert!(!rsps.add_response(data(i), false));
    }
    assert!(rsps.add_response(data(5).coord(true), false));
}

#[test]
fn iterator_2() {
    assert_eq!(Responses::new(10, true).iter().count(), 0);
}

#[test]
fn add() {
    let mut rsps = Responses::new(0, true);
    assert!(!rsps.is_done());
    for i in 0..5 {
        rsps.add_response(data(i), false);
    }
    assert!(!rsps.is_done());

    let mut other = Responses::new(0, true);
    other.add_response(data(2).coord(true), false);
    assert!(other.is_done());
    rsps.add(&other, &addr(2));
    assert!(rsps.is_done());
}

#[test]
fn clear() {
    let mut rsps = Responses::new(10, true);
    for i in 0..5 {
        rsps.add_response(data(i), false);
    }
    assert_eq!((rsps.len(), rsps.is_done()), (5, false));
    rsps.clear();
    assert!(rsps.is_empty() && rsps.is_done());
}

#[test]
fn wait_for_on_done() {
    assert!(Responses::new(5, true).done().is_done());
}

#[test]
fn iterator() {
    let mut rsps = Responses::new(10, true);
    for i in 0..5 {
        rsps.add_response(data(i), false);
    }
    // an iterator borrows the answers, so one added on the way goes in after it: upstream's iterates a snapshot
    let count = rsps.iter().count();
    rsps.add_response(data(5), false);
    assert_eq!((count, rsps.len()), (5, 6));
}
