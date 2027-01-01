//! `DNS_PING` with SRV records and a `dns_address`, against a name server of the test's.

mod dns_support;

use dns_support::Zone;
use jgroups::protocols::discovery::{DnsRecordType, DnsResolver, ServerDnsResolver, MAX_ANSWERS};

// AddressedDNSResolverTest#test_parsing_srv_entries
#[test]
fn srv_entries_resolve_to_their_targets_and_ports() {
    let zone = Zone::new()
        .srv("test", 8888, "one.jgroups-dns-ping.example")
        .srv("test", 8888, "two.jgroups-dns-ping.example")
        .a("one.jgroups-dns-ping.example", [192, 168, 1, 16].into())
        .a("two.jgroups-dns-ping.example", [192, 168, 1, 17].into());
    let (server, _zone) = dns_support::serve(zone);
    let resolver = ServerDnsResolver::new(Some(&server.to_string()));
    let found = resolver.resolve_with_ports("test", DnsRecordType::Srv);
    assert_eq!(found, ["192.168.1.16:8888".parse().unwrap(), "192.168.1.17:8888".parse().unwrap()]);
    assert_eq!(resolver.resolve_with_ports("one.jgroups-dns-ping.example", DnsRecordType::A), ["192.168.1.16:0".parse().unwrap()]);
    assert!(resolver.resolve_with_ports("no.such.name", DnsRecordType::Srv).is_empty());
}

/// An answer too long for a datagram is asked for again over TCP, and only so many of its records are read.
#[test]
fn a_long_answer_comes_over_tcp_and_is_bounded() {
    let zone = (0..2 * MAX_ANSWERS as u32).fold(Zone::new(), |zone, i| zone.a("many.example", (0x0a00_0000 + i).into()));
    let (server, _zone) = dns_support::serve(zone);
    let found = ServerDnsResolver::new(Some(&server.to_string())).resolve("many.example.", DnsRecordType::A);
    assert_eq!(found.len(), MAX_ANSWERS);
}
