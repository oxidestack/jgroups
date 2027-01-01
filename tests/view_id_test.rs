//! Ports `ViewIdTest` (`upstream/tests/junit-functional/org/jgroups/tests/ViewIdTest.java`).

use std::cmp::Ordering;
use std::collections::HashMap;

use jgroups::util::name_cache;
use jgroups::wire::address::Address;
use jgroups::wire::header::ViewId;

fn random(name: &str) -> Address {
    let address = Address::random_uuid();
    name_cache::add(&address, name);
    address
}

fn set_up() -> (ViewId, ViewId, ViewId, ViewId) {
    let v1 = ViewId { creator: Some(random("A")), id: 22 };
    let v2 = ViewId { creator: Some(random("B")), id: 21 };
    let v3 = v1.clone();
    let v4 = ViewId { creator: Some(random("C")), id: 22 };
    (v1, v2, v3, v4)
}

#[test]
fn test_0() {
    let (v1, v2, ..) = set_up();
    assert!(v1 != v2);
}

#[test]
fn test_1() {
    let (v1, _, v3, _) = set_up();
    assert!(v1 == v3, "v1 and v3 should be the same view");
}

#[test]
fn test_copy() {
    let (v1, ..) = set_up();
    let tmp = v1.clone();
    assert_eq!(v1, tmp);
}

#[test]
fn test_compare_to() {
    let (v1, _, v3, _) = set_up();
    assert_eq!(v1.compare_to(&v3), Ordering::Equal);
}

#[test]
fn test_compare_to_2() {
    let (v1, v2, ..) = set_up();
    assert_eq!(v1.compare_to(&v2), Ordering::Greater);
}

#[test]
fn test_compare_to_3() {
    let (v1, v2, ..) = set_up();
    assert_eq!(v2.compare_to(&v1), Ordering::Less);
}

#[test]
fn test_compare_to_with_same_id() {
    let (v1, _, _, v4) = set_up();
    let expected = v4.creator.as_ref().unwrap().compare_to(v1.creator.as_ref().unwrap());
    assert_eq!(v4.compare_to(&v1), expected); // the ids are the same, then the creators
    assert_eq!(v4.compare_to_ids(&v1), Ordering::Equal); // the ids alone
}

#[test]
fn test_hash_code() {
    let (v1, v2, v3, v4) = set_up();
    let mut map = HashMap::new();
    map.insert(v1.clone(), 1);
    assert_eq!(map.len(), 1);

    map.insert(v2.clone(), 2);
    assert_eq!(map.len(), 2);

    map.insert(v3.clone(), 3);
    assert_eq!(map.len(), 2); // replaces v1

    map.insert(v4.clone(), 4);
    assert_eq!(map.len(), 3); // v1 and v3 are the same

    assert_eq!(map.get(&v1), Some(&3));
    assert_eq!(map.get(&v2), Some(&2));
    assert_eq!(map.get(&v3), Some(&3));
    assert_eq!(map.get(&v4), Some(&4));
}
