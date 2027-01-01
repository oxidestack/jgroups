use super::*;
use crate::wire::vectors;

fn a(n: i64) -> Address {
    Address::uuid(n, n)
}

#[test]
fn the_ring_goes_round_the_view() {
    let members = [a(1), a(2), a(3)];
    assert_eq!(next(&members, &a(1)), Some(&a(2)));
    assert_eq!(next(&members, &a(3)), Some(&a(1)));
    assert_eq!(previous(&members, &a(1)), Some(&a(3)));
    for alone in [&[a(1)][..], &[], &[a(2), a(3)]] {
        assert_eq!((next(alone, &a(1)), previous(alone, &a(1))), (None, None), "{alone:?}");
    }
}

#[test]
fn the_ports_are_computed_as_compute_bind_ports_does() {
    let config = FdSock2Config { offset: 50000, ..FdSock2Config::default() };
    assert_eq!(config.ports(7800), [57800, 57801, 57802, 57803]);
    // past max_port they wrap, and what lands under min_port is raised by it
    assert_eq!(config.ports(15534), [65534, 65535, 1024, 1025]);
    let narrow =
        FdSock2Config { offset: 100, port_range: 1, min_port: 2000, max_port: 10000, ..FdSock2Config::default() };
    assert_eq!(narrow.ports(9950), [2050, 2051]);
}

#[test]
fn the_attributes_are_read_and_a_bad_one_is_refused() {
    let read = |xml: &str| FdSock2Config::from_protocol_config(&crate::conf::parse(xml).unwrap()[0]);
    let config = read(
        r#"<config><FD_SOCK2 offset="50000" port_range="7" connect_timeout="250" bind_addr="loopback"/></config>"#,
    );
    let config = config.unwrap();
    assert_eq!((config.offset, config.port_range, config.connect_timeout), (50000, 7, Duration::from_millis(250)));
    assert!(config.bind_addr.unwrap().is_loopback());
    assert!(read(r#"<config><FD_SOCK2 offset="many"/></config>"#).is_err());
    assert!(read(r#"<config><FD_SOCK2 max_port="0"/></config>"#).is_err());
}

#[test]
fn a_frame_of_the_jars_is_read() {
    let map = vectors::load();
    let header = decode(&vectors::get(&map, "fd_sock2.msg.connect").bytes).unwrap();
    assert_eq!(
        (header.kind, header.server),
        (FD_SOCK2_CONNECT, Some(Address::uuid(0x2122232425262728, 0x3132333435363738)))
    );
    let header = decode(&vectors::get(&map, "fd_sock2.msg.connect_rsp").bytes).unwrap();
    assert_eq!((header.kind, header.cluster.as_deref()), (FD_SOCK2_CONNECT_RSP, Some("cl")));
}

#[test]
fn a_frame_that_is_cut_or_carries_another_protocols_header_is_an_error() {
    let map = vectors::load();
    let good = &vectors::get(&map, "fd_sock2.msg.connect").bytes;
    for length in 0..good.len() {
        assert!(decode(&good[..length]).is_err(), "cut at {length}");
    }
    // leading byte, flags, source, header count, protocol id, then the magic id
    let magic = 1 + 2 + 17 + 2 + 2;
    assert_eq!(good[magic..magic + 2], MAGIC_HDR_FD_SOCK2.to_be_bytes());
    for other in [crate::wire::ids::MAGIC_HDR_GMS, crate::wire::ids::MAGIC_HDR_MERGE, 9999] {
        let mut frame = good.clone();
        frame[magic..magic + 2].copy_from_slice(&other.to_be_bytes());
        assert!(decode(&frame).is_err(), "magic {other}");
    }
    // no header at all, and a count of headers that is not there
    for count in [0i16, -1, i16::MAX] {
        let mut frame = good[..magic - 4].to_vec();
        frame.extend_from_slice(&count.to_be_bytes());
        assert!(decode(&frame).is_err(), "{count} headers");
    }
}
