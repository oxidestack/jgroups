//! `DNS_PING` with SRV records and a `dns_address`, against a name server of the test's. The same server and questions
//! are put to JGroups' `AddressedDNSResolver` by the ignored test, which takes a JDK and the JGroups jar:
//!
//! ```sh
//! JGROUPS_JAR=<jgroups-5.3.16.Final.jar> cargo test --test dns_ping_srv_test -- --ignored
//! ```

mod dns_support;

use dns_support::Zone;
use jgroups::protocols::discovery::{DnsRecordType, DnsResolver, ServerDnsResolver, MAX_ANSWERS};

// AddressedDNSResolverTest#test_parsing_srv_entries. Its SRV targets are address literals, which the resolver asks the
// server for as it does any name: upstream's test has no A record under them and gets nothing from the 5.3.16 jar, which
// gives these two once the literals have records. Names stand in for them here.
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

/// Every shape of answer the two are compared on.
fn answers() -> Zone {
    let v4 = |d| std::net::Ipv4Addr::new(10, 0, 0, d);
    Zone::new()
        // targets out of priority order, one of them twice, one on port 0, one unknown, one with two addresses
        .srv_at(20, "srv", 7800, "b.example")
        .srv_at(10, "srv", 7801, "a.example")
        .srv_at(10, "srv", 7802, "a.example")
        .srv_at(30, "srv", 0, "c.example")
        .srv_at(30, "srv", 7803, "no.example")
        .srv_at(30, "srv", 7804, "two.example")
        .a("a.example", v4(1))
        .a("b.example", v4(2))
        .a("c.example", v4(3))
        .a("two.example", v4(5))
        .a("two.example", v4(4))
        // the same address twice
        .a("double.example", v4(6))
        .a("double.example", v4(6))
        .a("double.example", v4(7))
        .cname("alias.example", "two.example")
        .srv("srv-alias", 7800, "alias.example")
        .aaaa("six.example", std::net::Ipv6Addr::LOCALHOST)
        .srv("srv-six", 7800, "six.example")
        // upstream's test, whose targets are literals: with no record under them and with one
        .srv("srv-literal", 8888, "192.168.1.16")
        .srv("srv-literal-known", 8888, "192.168.1.17")
        .a("192.168.1.17", std::net::Ipv4Addr::new(192, 168, 1, 17))
        // one record twice, and another that differs from it in its priority alone
        .srv("srv-twice", 7800, "a.example")
        .srv("srv-twice", 7800, "a.example")
        .srv_at(20, "srv-twice", 7800, "a.example")
}

/// What the 5.3.16 jar's `AddressedDNSResolver` gives for each question, as it prints it.
const FROM_JGROUPS: &[&str] = &[
    "SRV srv [10.0.0.2:7800, 10.0.0.1:7801, 10.0.0.1:7802, 10.0.0.3:0, 10.0.0.5:7804, 10.0.0.4:7804]",
    "A double.example [10.0.0.6:0, 10.0.0.7:0]",
    "A two.example [10.0.0.5:0, 10.0.0.4:0]",
    "A alias.example [10.0.0.5:0, 10.0.0.4:0]",
    "A six.example []",
    "A no.example []",
    "A srv []",
    "SRV two.example []",
    "SRV no.example []",
    "SRV srv-alias [10.0.0.5:7800, 10.0.0.4:7800]",
    "SRV srv-six []",
    "SRV srv-literal []",
    "SRV srv-literal-known [192.168.1.17:8888]",
    "SRV srv-twice [10.0.0.1:7800, 10.0.0.1:7800]",
];

fn questions() -> impl Iterator<Item = (&'static str, &'static str)> {
    FROM_JGROUPS.iter().map(|line| {
        let mut words = line.split(' ');
        (words.next().unwrap(), words.next().unwrap())
    })
}

#[test]
fn the_answers_are_read_as_jgroups_reads_them() {
    let (server, _zone) = dns_support::serve(answers());
    let resolver = ServerDnsResolver::new(Some(&server.to_string()));
    let found: Vec<String> = questions()
        .map(|(record_type, name)| {
            let parsed = if record_type == "A" { DnsRecordType::A } else { DnsRecordType::Srv };
            let found: Vec<String> = resolver.resolve_with_ports(name, parsed).iter().map(ToString::to_string).collect();
            format!("{record_type} {name} [{}]", found.join(", "))
        })
        .collect();
    assert_eq!(found, FROM_JGROUPS);
}

#[test]
#[ignore = "takes a JDK and the JGroups jar"]
fn jgroups_reads_them_so() {
    let jar = std::env::var("JGROUPS_JAR").expect("JGROUPS_JAR names the jgroups jar");
    let (server, _zone) = dns_support::serve(answers());
    let mut java = std::process::Command::new("java");
    java.args(["-cp", &jar, concat!(env!("CARGO_MANIFEST_DIR"), "/tests/srv_probe/Probe.java"), &server.to_string()]);
    java.args(questions().flat_map(|(record_type, name)| [record_type, name]));
    let output = java.output().expect("java runs");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout).lines().collect::<Vec<_>>(), FROM_JGROUPS);
}

/// An answer too long for a datagram is asked for again over TCP, and only so many of its records are read.
#[test]
fn a_long_answer_comes_over_tcp_and_is_bounded() {
    let zone = (0..2 * MAX_ANSWERS as u32).fold(Zone::new(), |zone, i| zone.a("many.example", (0x0a00_0000 + i).into()));
    let (server, _zone) = dns_support::serve(zone);
    let found = ServerDnsResolver::new(Some(&server.to_string())).resolve("many.example.", DnsRecordType::A);
    assert_eq!(found.len(), MAX_ANSWERS);
}
