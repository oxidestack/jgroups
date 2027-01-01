//! `VersionTest` (`upstream/tests/junit-functional/org/jgroups/tests/VersionTest.java`): the methods the unit tests
//! beside `wire::version` do not have. Upstream's two system properties are arguments here.

use jgroups::wire::version::{VERSION, encode, is_binary_compatible, is_same, print};

#[test]
fn binary_compatibility_with_micro_check_but_version_check_false() {
    for (a, b) in [
        ((0, 0, 0), (0, 0, 0)),
        ((5, 3, 1), (5, 3, 1)),
        ((1, 2, 0), (1, 2, 1)),
        ((1, 2, 0), (1, 2, 60)),
        ((2, 5, 0), (2, 4, 1)),
        ((2, 5, 0), (2, 6, 0)),
    ] {
        assert!(is_binary_compatible(encode(a.0, a.1, a.2), encode(b.0, b.1, b.2), false, true), "{a:?} {b:?}");
    }
}

#[test]
fn version_was_extracted() {
    // `printDescription()` is "JGroups " and the version; upstream's pattern is `JGroups [1-9].\d.\d.*`
    let description = format!("JGroups {}", print(VERSION));
    assert!(regex::Regex::new(r"^JGroups [1-9].\d.\d.*$").unwrap().is_match(&description), "{description}");
}

#[test]
fn version_print() {
    assert_eq!(print(VERSION), "5.3.16");
}

#[test]
fn different_length_version_1() {
    assert!(!is_same(encode(2, 0, 7)));
}
