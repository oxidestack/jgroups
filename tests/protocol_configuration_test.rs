//! `ProtocolConfigurationTest` (`upstream/tests/junit-functional/org/jgroups/tests/ProtocolConfigurationTest.java`):
//! what an address attribute, and the want of one, become. Its protocols of its own are Java classes read by
//! reflection; here the attributes go to the transport and discovery that have them.

use std::net::IpAddr;

use jgroups::conf;
use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::transport::tcp::TcpConfig;

fn tcp(xml: &str) -> TcpConfig {
    TcpConfig::from_protocol_config(&conf::parse(xml).unwrap()[0]).unwrap()
}

#[test]
fn default_assignment() {
    let config = tcp(r#"<config><TCP bind_port="333"/></config>"#);
    // a value the configuration gives is not replaced by a default
    assert_eq!(config.bind_port, 333);
    // an address left out is given one
    assert!(!config.bind_addr.is_unspecified());
}

#[test]
fn assignment_inet_addresses() {
    let config = tcp(r#"<config><TCP bind_addr="127.0.0.1" port_range="1"/></config>"#);
    assert_eq!(config.bind_addr, "127.0.0.1".parse::<IpAddr>().unwrap());
    assert_eq!(config.port_range, 1);

    let parsed = conf::parse(r#"<config><TCPPING initial_hosts="127.0.0.1[8080],127.0.0.1[8081]" port_range="1"/></config>"#);
    let ping = TcpPingConfig::from_protocol_config(&parsed.unwrap()[0]).unwrap();
    let (hosts, unresolved) = ping.resolve_initial_hosts();
    assert!(unresolved.is_empty(), "{unresolved:?}");
    for host in ["127.0.0.1:8080", "127.0.0.1:8081"] {
        assert!(hosts.contains(&host.parse().unwrap()), "{host} in {hosts:?}");
    }
}
