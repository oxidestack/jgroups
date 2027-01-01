//! `UtilTest` (`upstream/tests/junit-functional/org/jgroups/tests/UtilTest.java`): variable substitution, byte sizes,
//! what is written and read back, membership picking, merge participants and address lookup.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use jgroups::conf::Properties;
use jgroups::conf::bind_addr::{
    AddressScope, StackType, get_address_by_scope, get_by_name, get_loopback, get_non_loopback_address,
};
use jgroups::conf::convert::{parse_comma_delimited, read_bytes_f64, read_bytes_i32, read_bytes_i64};
use jgroups::conf::vars::{substitute_variable, substitute_with};
use jgroups::protocols::gms::merger::{determine_merge_coords, determine_merge_participants};
use jgroups::util::membership::{pick_next, pick_previous};
use jgroups::wire::address::{Address, read_address, write_address};
use jgroups::wire::bits::{read_string, write_string};
use jgroups::wire::header::ViewId;
use jgroups::wire::message::{FLAG_NO_RELIABILITY, FLAG_OOB, Message, Payload, TRANSIENT_FLAG_DONT_LOOPBACK};
use jgroups::wire::stream::WireReader;
use jgroups::wire::view::View;

fn properties(pairs: &[(&str, &str)]) -> Properties {
    pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

#[test]
fn begin_with_dollar() {
    let p = properties(&[("hello.world", "Hello World")]);
    assert_eq!(substitute_with("${hello.world:foo}", &p).as_deref(), Some("Hello World"));
}

#[test]
fn replace_properties() {
    let input = "hello ${my.name:Bela}";
    assert_eq!(substitute_variable(input).as_deref(), Some("hello Bela"));
    let props = properties(&[("my.name", "Michelle")]);
    assert_eq!(substitute_with(input, &props).as_deref(), Some("hello Michelle"));
    let input = "<UDP bind_addr=\"${my.bind_addr:127.0.0.1}\" ... />";
    assert_eq!(substitute_variable(input).as_deref(), Some("<UDP bind_addr=\"127.0.0.1\" ... />"));
}

#[test]
fn variable_substitution() {
    let unchanged = |val: &str| assert_eq!(substitute_variable(val).as_deref(), Some(val));
    unchanged("hello world");

    let val = "my name is ${user.name}";
    assert_ne!(substitute_variable(val).as_deref(), Some(val));
    let val = "my name is ${user.name} and ${user.name}";
    assert_ne!(substitute_variable(val).as_deref(), Some(val));

    let replacement = substitute_variable("my name is ${unknown.var:Bela Ban}").unwrap();
    assert!(replacement.contains("Bela Ban"));
    assert!(!replacement.contains("${"));
    assert_eq!(substitute_variable("my name is ${unknown.var}").as_deref(), Some("my name is "));

    unchanged("here is an invalid ${argument because it doesn't contains a closing bracket");

    // `System.setProperty("name", "Bela")`
    let system = properties(&[("name", "Bela")]);
    assert_eq!(substitute_with("bela${ban ${name} bong}done", &system).as_deref(), Some("bela${ban Bela bong}done"));
    assert_eq!(
        substitute_with("be}la${ban ${name} bong}done ${name}. done ", &system).as_deref(),
        Some("be}la${ban Bela bong}done Bela. done ")
    );

    for val in ["bla$", "bla${", "bla${b", "bla}", "hello $Bela{", "hello ${name and end"] {
        unchanged(val);
    }
    assert_eq!(substitute_variable("${hello.world}"), None);
}

#[test]
fn read_bytes() {
    for input in ["10", "10 ", " 10"] {
        assert_eq!(read_bytes_i32(input).unwrap(), 10, "{input:?}");
    }
    for input in ["1000", "1kb", "1 kb", "1k", "1KB", "1 K", "1K"] {
        assert_eq!(read_bytes_i32(input).unwrap(), 1000, "{input:?}");
    }
    assert_eq!(read_bytes_i32("1.234K").unwrap(), 1234);

    let m = 1000 * 1000;
    for input in ["1M", "1  M", "1MB", "1 mb", "1m", "1 m"] {
        assert_eq!(read_bytes_i64(input).unwrap(), m, "{input:?}");
    }
    let m = (25.5 * 1000.0 * 1000.0) as i64;
    for input in ["25.5M", "25.5m", "25.5 MB", "25.5 mB", "25.5   m", "25500K"] {
        assert_eq!(read_bytes_i64(input).unwrap(), m, "{input:?}");
    }
    let m = (1.5 * 1000.0 * 1000.0 * 1000.0) as i64;
    for input in ["1.5GB", "1.5gb", "1.5g", "1.5G", "1500m", "1500000K", "1.5 gb"] {
        assert_eq!(read_bytes_i64(input).unwrap(), m, "{input:?}");
    }

    let d: f64 = 3.123456789;
    for (expected, input) in [
        (d, "3.123456789"),
        (d * 10.0, "31.23456789"),
        (d * 100.0, "312.3456789"),
        (d * 1000.0, "3123.456789"),
        (d * 1000.0, "3.123456789K"),
        (d * 1_000_000.0, "3.123456789M"),
        (d * 1_000_000.0, "3123456.789"),
    ] {
        assert_eq!(read_bytes_f64(input).unwrap(), expected, "{input:?}");
    }
}

#[test]
fn write_and_read_string() {
    let (s1, s2) = ("B\u{e9}la B\u{6}0n", "Bela Ban");
    let mut out = Vec::new();
    write_string(Some(s1), &mut out);
    write_string(Some(s2), &mut out);
    let mut inp = WireReader::new(&out);
    assert_eq!(read_string(&mut inp).as_deref(), Some(s1));
    assert_eq!(read_string(&mut inp).as_deref(), Some(s2));
}

/// `new BytesMessage(dest, string)`'s bytes, for the string as the crate's messages carry it.
fn text(dest: Option<Address>, text: &str) -> Message {
    Message::bytes(dest, text.as_bytes().to_vec())
}

fn round_trip(msg: &Message) -> Message {
    let mut out = Vec::new();
    msg.write_to(&mut out);
    Message::try_read_from(&mut WireReader::new(&out), msg.get_type()).unwrap()
}

#[test]
fn message_to_byte_buffer() {
    let from = |msg: Message| Message { src: Some(Address::random_uuid()), ..msg };
    for msg in [
        Message::empty(None),
        text(None, "hello world"),
        from(Message::empty(None)),
        from(Message::empty(None)),
        from(text(None, "bela")),
    ] {
        let read = round_trip(&msg);
        assert_eq!(read.src, msg.src);
        assert_eq!(read.dest, msg.dest);
        assert_eq!(read.length(), msg.length());
    }
}

#[test]
fn write_streamable() {
    let m = text(None, "Hello");
    let vid = ViewId { creator: Some(Address::random_uuid()), id: 35623 };
    let mut buf = Vec::new();
    m.write_to(&mut buf);
    vid.write_to(&mut buf);

    let mut inp = WireReader::new(&buf);
    let m2 = Message::try_read_from(&mut inp, m.get_type()).unwrap();
    let v3 = ViewId::try_read_from(&mut inp).unwrap();
    assert!(matches!(m2.payload, Payload::Bytes { array: Some(_), .. }));
    assert_eq!(m2.length(), m.length());
    assert_eq!(v3, vid);
    assert!(inp.is_empty());
}

#[test]
fn write_view() {
    let members = vec![Address::random_uuid(), Address::random_uuid(), Address::random_uuid()];
    let v = View::create(members[0].clone(), 12345, members);
    let mut buf = Vec::new();
    v.write_to(&mut buf);
    v.write_to(&mut buf);
    let mut inp = WireReader::new(&buf);
    assert_eq!(View::try_read_from(&mut inp).unwrap(), v);
    assert_eq!(View::try_read_from(&mut inp).unwrap(), v);
}

#[test]
fn write_string_to_a_stream() {
    let (s1, s2) = ("Bela Ban", "Michelle Ban");
    let mut buf = Vec::new();
    write_string(Some(s1), &mut buf);
    write_string(Some(s2), &mut buf);
    let mut inp = WireReader::new(&buf);
    assert_eq!(read_string(&mut inp).as_deref(), Some(s1));
    assert_eq!(read_string(&mut inp).as_deref(), Some(s2));
}

#[test]
fn write_addresses() {
    let addresses =
        [Address::random_uuid(), Address::random_uuid(), Address::random_uuid(), Address::ip4(127, 0, 0, 1, 5555)];
    let mut buf = Vec::new();
    for a in &addresses {
        write_address(Some(a), &mut buf);
    }
    let mut inp = WireReader::new(&buf);
    for a in &addresses {
        assert_eq!(read_address(&mut inp).as_ref(), Some(a));
    }
}

#[test]
fn write_null_address() {
    let mut buf = Vec::new();
    write_address(None, &mut buf);
    assert_eq!(read_address(&mut WireReader::new(&buf)), None);
}

#[test]
fn write_and_read_streamable_array() {
    let mut first = text(None, "hello world");
    first.set_flag(FLAG_OOB);
    first.set_flag(FLAG_NO_RELIABILITY);
    let mut third = text(Some(Address::random_uuid()), "hello world again");
    third.src = Some(Address::random_uuid());
    third.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;
    let msgs = [first, text(Some(Address::random_uuid()), "bela ban"), third];

    let mut out = Vec::new();
    for msg in &msgs {
        msg.write_to(&mut out);
    }
    let mut inp = WireReader::new(&out);
    for msg in &msgs {
        let read = Message::try_read_from(&mut inp, msg.get_type()).unwrap();
        assert_eq!(read.dest, msg.dest);
        assert_eq!(read.length(), msg.length());
        assert_eq!(read.payload, msg.payload);
    }
    assert!(inp.is_empty());
}

#[test]
fn new_members() {
    let [a, b, c, d, e] = std::array::from_fn(|_| Address::random_uuid());
    let old = View::create(a.clone(), 1, vec![a.clone(), b.clone(), c.clone()]);
    let new = View::create(b.clone(), 2, vec![b, a, c, d.clone(), e.clone()]);
    let new_nodes = View::new_members(Some(&old), Some(&new)).unwrap();
    assert_eq!(new_nodes.len(), 2, "list should have d and e");
    assert!(new_nodes.contains(&d));
    assert!(new_nodes.contains(&e));
}

#[test]
fn pick_next_element() {
    let list: Vec<i32> = (0..10).collect();
    assert_eq!(pick_next(&list, &5), Some(&6));
    assert_eq!(pick_next(&list, &9), Some(&0));
    assert_eq!(pick_next(&list, &11), None);
}

/// `testPickPrevious` and `testPickPreviousWithList`: a Java array and a list are both a slice here, and a `null`
/// element or a `null` array is a `None` element or an empty slice.
#[test]
fn pick_previous_element() {
    let some = |v: &[i32]| v.iter().copied().map(Some).collect::<Vec<_>>();
    let mut arr = some(&[1, 2, 3, 4, 5]);
    for (el, expected) in [(3, 2), (1, 5), (5, 4)] {
        assert_eq!(pick_previous(&arr, &Some(el)), Some(&Some(expected)), "input={el}");
    }
    arr[2] = None;
    assert_eq!(pick_previous(&arr, &Some(5)), Some(&Some(4)));
    assert_eq!(pick_previous(&arr, &Some(4)), Some(&None));

    let arr: Vec<Option<i32>> = Vec::new();
    assert_eq!(pick_previous(&arr, &Some(4)), None);
    assert_eq!(pick_previous(&arr, &None), None);
    assert_eq!(pick_previous(&some(&[1]), &Some(4)), None);
    assert_eq!(pick_previous(&some(&[2, 3, 4, 5]), &Some(1)), None);
    let arr = some(&[1, 2]);
    assert_eq!(pick_previous(&arr, &Some(1)), Some(&Some(2)));
    assert_eq!(pick_previous(&arr, &Some(2)), Some(&Some(1)));
}

#[test]
fn pick_next_with_single_element_list() {
    let mut list = Vec::new();
    assert_eq!(pick_next(&list, &1), None);
    list.push(1);
    assert_eq!(pick_next(&list, &1), Some(&1));
    list.push(2);
    assert_eq!(pick_next(&list, &1), Some(&2));
}

#[test]
fn parse_comma_delimited_string() {
    let list = parse_comma_delimited("1,2,3,4,5,6,7,8,9,10 , 11, 12 ,13");
    assert_eq!(list.len(), 13);
    assert_eq!(list[0], "1");
    assert_eq!(list[12], "13");
}

fn merge_of(views: &[(&Address, &View)]) -> (HashSet<Address>, HashSet<Address>) {
    let map: HashMap<Address, View> = views.iter().map(|(a, v)| ((*a).clone(), (*v).clone())).collect();
    (determine_merge_participants(&map), determine_merge_coords(&map))
}

fn set(members: &[&Address]) -> HashSet<Address> {
    members.iter().map(|a| (*a).clone()).collect()
}

fn view(coord: &Address, id: i64, members: &[&Address]) -> View {
    View::create(coord.clone(), id, members.iter().map(|a| (*a).clone()).collect())
}

#[test]
fn determine_merge_participants_and_merge_coords() {
    let [a, b, c] = std::array::from_fn(|_| Address::random_uuid());
    let v1 = view(&b, 1, &[&b, &a, &c]);
    let v2 = view(&b, 2, &[&b, &c]);
    let (participants, coords) = merge_of(&[(&a, &v1), (&b, &v2), (&c, &v2)]);
    assert_eq!(participants, set(&[&a, &b]));
    assert_eq!(coords, set(&[&b]));
}

#[test]
fn determine_merge_participants_and_merge_coords_2() {
    let [a, b, c, d] = std::array::from_fn(|_| Address::random_uuid());
    let v1 = view(&a, 1, &[&a, &b]);
    let v3 = view(&c, 2, &[&c, &d]);
    let (participants, coords) = merge_of(&[(&a, &v1), (&b, &v1), (&c, &v3), (&d, &v3)]);
    assert_eq!(participants, set(&[&a, &c]));
    assert_eq!(coords, set(&[&a, &c]));
}

#[test]
fn determine_merge_participants_and_merge_coords_3() {
    let [a, b, c, d] = std::array::from_fn(|_| Address::random_uuid());
    let all = [&a, &b, &c, &d];
    let (participants, coords) = merge_of(&[
        (&a, &view(&a, 1, &all)),
        (&b, &view(&a, 1, &all)),
        (&c, &view(&a, 2, &all)),
        (&d, &view(&a, 3, &all)),
    ]);
    assert_eq!(participants, set(&[&a]));
    assert_eq!(coords, set(&[&a]));
}

#[test]
fn determine_merge_participants_and_merge_coords_4() {
    let [a, b, c, d] = std::array::from_fn(|_| Address::random_uuid());
    let v1 = view(&a, 1, &[&a, &b]);
    let v2 = view(&c, 1, &[&c, &d]);
    let (participants, coords) = merge_of(&[(&a, &v1), (&b, &v1), (&d, &v2)]);
    assert_eq!(participants, set(&[&a, &c, &d]));
    assert_eq!(coords, set(&[&a, &c]));
}

#[test]
fn loopback_of_each_family() {
    assert_eq!(get_loopback(StackType::IPv4), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(get_loopback(StackType::IPv6), IpAddr::V6(Ipv6Addr::LOCALHOST));
}

#[test]
fn non_loopback_address_of_each_family() {
    assert!(get_non_loopback_address(StackType::IPv4).is_none_or(|a| a.is_ipv4() && !a.is_loopback()));
    assert!(get_non_loopback_address(StackType::IPv6).is_none_or(|a| a.is_ipv6() && !a.is_loopback()));
}

#[test]
fn by_name() {
    assert!(get_by_name("127.0.0.1", StackType::IPv4).is_some_and(|a| a.is_ipv4()));
    assert_eq!(get_by_name("127.0.0.1", StackType::IPv6), None);
    assert!(get_by_name("localhost", StackType::IPv4).is_some_and(|a| a.is_ipv4()));
    assert!(get_by_name("localhost", StackType::IPv6).is_none_or(|a| a.is_ipv6()));
}

#[test]
fn address_by_scope() {
    for scope in [
        AddressScope::Global,
        AddressScope::SiteLocal,
        AddressScope::LinkLocal,
        AddressScope::Loopback,
        AddressScope::NonLoopback,
    ] {
        for stack in [StackType::IPv4, StackType::IPv6, StackType::Dual] {
            let addr = get_address_by_scope(scope, stack);
            // `Dual` answers with an IPv4 address
            assert!(addr.is_none_or(|a| a.is_ipv6() == (stack == StackType::IPv6)), "{stack:?} {scope:?} {addr:?}");
        }
    }
}
