//! `InetAddressChecksTest` (`upstream/tests/junit-functional/org/jgroups/tests/InetAddressChecksTest.java`): the
//! family of each address a configuration gives. The refusal of a mix is the upstream test's own code, not JGroups's:
//! a channel of JGroups 5.3.16 starts with such a configuration.

use std::net::IpAddr;

use jgroups::conf;
use jgroups::conf::bind_addr::resolve_bind_addr;

/// The three address attributes of the upstream test's protocol, here on the protocols that have one.
fn addresses(first: &str, second: &str, third: &str) -> Vec<IpAddr> {
    let xml = format!(
        r#"<config><TCP bind_addr="{first}"/><FD_SOCK2 bind_addr="{second}" external_addr="{third}"/></config>"#
    );
    conf::parse(&xml)
        .unwrap()
        .iter()
        .flat_map(|p| &p.attrs)
        .map(|(_, value)| resolve_bind_addr(value).unwrap())
        .collect()
}

/// `determineIpVersionFromAddresses`.
fn one_family(addresses: &[IpAddr]) -> bool {
    addresses.iter().all(|a| a.is_ipv4() == addresses[0].is_ipv4())
}

#[test]
fn ip_version_checking_no_consistent_version() {
    let addresses = addresses("127.0.0.1", "::1", "192.168.0.100");
    assert_eq!(addresses.len(), 3);
    assert!(!one_family(&addresses), "all addresses have to be either IPv4 or IPv6: {addresses:?}");
}

#[test]
fn ip_version_checking_consistent_version() {
    let addresses = addresses("127.0.0.1", "127.0.0.1", "192.168.0.100");
    assert_eq!(addresses.len(), 3);
    assert!(one_family(&addresses), "all addresses have to be either IPv4 or IPv6: {addresses:?}");
}
