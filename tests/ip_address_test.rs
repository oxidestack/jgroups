//! Ports `IpAddressTest` (`upstream/tests/junit-functional/org/jgroups/tests/IpAddressTest.java`), on an IPv4 stack's
//! addresses. `new IpAddress(String)` is `address_from_string` of the `ip://` form; `f` and `g`, upstream's
//! `www.ibm.com`, are a documentation address, so no test looks a public name up.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, Ipv4Addr};

use jgroups::protocols::discovery::ping_text::address_from_string;
use jgroups::wire::address::{read_ip_address, Address};
use jgroups::wire::stream::WireReader;

fn ip(text: &str) -> Address {
    address_from_string(&format!("ip://{text}")).unwrap_or_else(|| panic!("no address in {text:?}"))
}

struct Fixture {
    a: Address,
    b: Address,
    c: Address,
    d: Address,
    e: Address,
    f: Address,
    g: Address,
    h: Address,
}

fn set_up() -> Fixture {
    let b = ip("localhost:5555");
    Fixture {
        a: ip("localhost:5555"),
        c: b.clone(),
        b,
        d: ip("localhost:5556"),
        e: ip("127.0.0.1:5555"),
        f: ip("203.0.113.7:80"),
        g: ip("203.0.113.7:8080"),
        h: ip("239.0.0.1:5555"),
    }
}

fn parts(a: &Address) -> (IpAddr, u16) {
    match a {
        Address::IpAddress { ip, port, .. } => (*ip, *port),
        other => panic!("not an IpAddress: {other:?}"),
    }
}

fn hash(a: &Address, state: &RandomState) -> u64 {
    state.hash_one(a)
}

/// Writes every address to one stream and reads them all back.
fn stream(addresses: &[&Address]) -> Vec<Address> {
    let mut out = Vec::new();
    for a in addresses {
        a.write_to(&mut out);
    }
    let mut input = WireReader::new(&out);
    let read = addresses.iter().map(|_| read_ip_address(&mut input)).collect();
    assert!(input.is_empty());
    read
}

#[test]
fn test_constructor() {
    assert_eq!(parts(&ip("192.168.1.5:7800")), ("192.168.1.5".parse().unwrap(), 7800));
    assert_eq!(parts(&ip("10.1.2.3")), ("10.1.2.3".parse().unwrap(), 0));
    assert_eq!(parts(&ip("fe80::21b:21ff:fe07:a3b0:6000")), ("fe80::21b:21ff:fe07:a3b0".parse().unwrap(), 6000));
}

#[test]
fn test_unknown_address() {
    assert_eq!(address_from_string("ip://idontknow.invalid:55"), None);
}

#[test]
fn test_copy() {
    let f = set_up();
    let tmp = f.a.clone();
    assert_eq!(tmp, f.a);
}

#[test]
fn test_equality() {
    let f = set_up();
    assert_eq!(f.a, f.b);
    assert_eq!(f.c, f.b);
    assert_eq!(f.a, f.e);
    assert_eq!(f.c, f.e);
}

/// An `IpAddress` here holds no host name, so three hosts of one raw address are three values made from it.
#[test]
fn test_equality_with_dns_round_robin() {
    let raw = Ipv4Addr::LOCALHOST.octets();
    let at = || Address::IpAddress { ip: IpAddr::from(raw), scope_id: 0, port: 5555 };
    let (x1, x2, x3) = (at(), at(), at());
    assert_eq!(x1, x2);
    assert_eq!(x3, x1);

    let s: HashSet<&Address> = [&x1, &x2, &x3].into_iter().collect();
    assert_eq!(s.len(), 1);

    let mut m = HashMap::new();
    m.insert(x1.clone(), "Bela");
    m.insert(x2, "Michelle");
    m.insert(x3, "Nicole");
    assert_eq!(m.len(), 1);
    assert_eq!(m.get(&x1), Some(&"Nicole"));
}

#[test]
fn test_inequality() {
    let x = set_up();
    assert_ne!(x.a, x.d);
    assert_ne!(x.c, x.d);
    assert_ne!(x.a, x.f);
    assert_ne!(x.e, x.f);
    assert_ne!(x.f, x.g);
    assert_ne!(Some(&x.a), None);
}

#[test]
fn test_same_host() {
    let x = set_up();
    for (one, two) in [(&x.a, &x.b), (&x.a, &x.c), (&x.a, &x.d), (&x.a, &x.e), (&x.f, &x.g)] {
        assert!(Address::same_host(Some(one), Some(two)), "{one:?} {two:?}");
    }
}

#[test]
fn test_not_same_host() {
    let x = set_up();
    assert!(!Address::same_host(Some(&x.a), Some(&x.f)));
    assert!(!Address::same_host(Some(&x.e), Some(&x.f)));
    assert!(!Address::same_host(Some(&x.e), None));
    assert!(!Address::same_host(None, None));
}

#[test]
fn test_compare_to() {
    let x = set_up();
    assert_eq!(x.a.compare_to(&x.b), Ordering::Equal);
    assert_eq!(x.a.compare_to(&x.d), Ordering::Less);
    assert_eq!(x.d.compare_to(&x.a), Ordering::Greater);
}

/// Upstream only prints how long the calls took.
#[test]
fn test_compare_time() {
    let x = set_up();
    for two in [&x.a, &x.b, &x.c, &x.d] {
        for _ in 0..1_000_000 {
            std::hint::black_box(x.a.compare_to(std::hint::black_box(two)));
        }
    }
}

#[test]
fn test_hashcode() {
    let x = set_up();
    let state = RandomState::new();
    assert_eq!(hash(&x.a, &state), hash(&x.b, &state));

    let mut map = HashMap::new();
    map.insert(x.a.clone(), 1);
    map.insert(x.d.clone(), 2);
    assert_eq!(map.len(), 2);

    map.insert(x.a.clone(), 22);
    assert_eq!(map.len(), 2);
    assert_eq!(map.get(&x.a), Some(&22));
    assert_eq!(map.get(&x.a), Some(&22));

    map.insert(x.a.clone(), 50);
    assert_eq!(map.len(), 2);
    assert_eq!(map.get(&x.a), Some(&50));
}

/// Upstream only prints how long the calls took.
#[test]
fn test_hashcode_time() {
    let x = set_up();
    let state = RandomState::new();
    for _ in 0..10_000_000 {
        std::hint::black_box(hash(std::hint::black_box(&x.a), &state));
    }
}

#[test]
fn test_ipv6_with_streamable() {
    let address = ip("fe80:0:0:0:21b:21ff:fe07:a3b0:5555");
    assert_eq!(stream(&[&address]), [address]);
}

#[test]
fn test_streamable() {
    let f = set_up();
    let (x, y) = (ip("127.0.0.1:5555"), ip("127.0.0.1:1111"));
    let read = stream(&[&f.a, &f.b, &x, &y]);
    assert_eq!(read[0], f.a);
    assert_eq!(read[1], f.b);
    assert_eq!(parts(&read[3]).1, 1111);
}

#[test]
fn test_streamable_with_high_port() {
    let x = ip("127.0.0.1:65535");
    let read = stream(&[&x]);
    assert!(parts(&read[0]).1 > 0);
    assert_eq!(parts(&read[0]).1, parts(&x).1);
}

#[test]
fn test_streamable_additional_data() {
    let x = set_up();
    let written = [&x.a, &x.b, &x.c, &x.d, &x.e, &x.f, &x.g, &x.h];
    let read = stream(&written);
    assert_eq!(read[1], read[2]);
    for (written, read) in written.into_iter().zip(&read) {
        assert_eq!(written, read);
    }
}

fn v6(scope_id: i32) -> Address {
    Address::IpAddress { ip: "fe80::1".parse().unwrap(), scope_id, port: 5 }
}

/// `Inet6Address.equals` and `hashCode` look at the 16 bytes alone, so the scope does not tell two `IpAddress`es
/// apart; `Util.sameHost`, which compares the printed host address, does see it (JGroups 5.3.16 on JDK 26).
#[test]
fn the_ipv6_scope_is_not_part_of_the_identity() {
    let (one, two) = (v6(1), v6(2));
    assert_eq!(one, two);
    assert_eq!(one.compare_to(&two), Ordering::Equal);
    let state = RandomState::new();
    assert_eq!(hash(&one, &state), hash(&two, &state));
    assert!(!Address::same_host(Some(&one), Some(&two)));
}

/// `IpAddress.toString` is `InetAddress.getHostAddress()` and the port: all eight groups of an IPv6 address.
#[test]
fn an_ipv6_address_prints_as_java_prints_it() {
    assert_eq!(v6(1).print_name(), "fe80:0:0:0:0:0:0:1%1:5");
    assert_eq!(ip("::1:7800").print_name(), "0:0:0:0:0:0:0:1:7800");
}
