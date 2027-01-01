//! `Discovery.handleDiscoveryResponse` and the request case of `Discovery.handle` cache the physical address a
//! `PingData` carries, under that `PingData`'s own address (`Discovery.java`, `addDiscoveryResponseToCaches`). The one
//! answering need not be the one described: a JGroups coordinator also answers about other members.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::protocols::discovery::{DnsPing, DnsPingConfig, DnsRecordType, FixtureDnsResolver, PingData, TcpPing, marshal};
use jgroups::stack::Protocol;
use jgroups::transport::tcp::{Tcp, TcpConfig};
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, PING_GET_MBRS_RSP, PingHeader};
use jgroups::wire::ids::{PROT_ID_DNS_PING, PROT_ID_TCPPING};
use jgroups::wire::message::Message;

async fn bound() -> Arc<Tcp> {
    let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
    Arc::new(Tcp::bind(&cfg).await.unwrap().0)
}

fn address(last: u8) -> Address {
    Address::ip4(192, 0, 2, last, 7800)
}

/// A `GET_MBRS_RSP` that `responder` sent, describing `member`.
fn response(prot_id: i16, responder: &Address, member: &Address, physical: Option<Address>) -> Message {
    let mut payload = Vec::new();
    marshal(&[PingData::full(Some(member.clone()), true, None, physical)], &mut payload);
    let mut msg = Message::bytes(None, payload);
    msg.src = Some(responder.clone());
    msg.put_header(prot_id, HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some("c"))));
    msg
}

/// A coordinator at `a_physical` answers about `b`, then about itself without an address, then about `c` without one.
async fn check(tcp: &Tcp, protocol: &dyn Protocol, prot_id: i16) {
    let (a, b, c) = (Address::random_uuid(), Address::random_uuid(), Address::random_uuid());
    let (a_physical, b_physical) = (address(1), address(2));
    tcp.remember_physical(a.clone(), a_physical.clone()).await;

    let frame = response(prot_id, &a, &b, Some(b_physical.clone()));
    assert!(protocol.up_message(a_physical.clone(), frame).await.is_none());
    assert_eq!(tcp.physical_for(&b).await, Some(b_physical), "b is where the response says");
    assert_eq!(tcp.physical_for(&a).await, Some(a_physical.clone()), "a is where it was");

    let frame = response(prot_id, &a, &c, None);
    assert!(protocol.up_message(a_physical.clone(), frame).await.is_none());
    assert_eq!(tcp.physical_for(&c).await, None, "c is not where a is");

    let d = Address::random_uuid();
    let frame = response(prot_id, &d, &d, None);
    assert!(protocol.up_message(address(4), frame).await.is_none());
    assert_eq!(tcp.physical_for(&d).await, Some(address(4)), "a member describing itself is where its frame came from");
}

#[tokio::test]
async fn tcpping_records_a_member_where_the_response_says() {
    let tcp = bound().await;
    let config = TcpPingConfig { port_range: 0, max_dynamic_hosts: 0, ..Default::default() };
    let ping = TcpPing::new(tcp.clone(), config, Address::random_uuid(), Arc::new(AtomicBool::new(false)));
    check(&tcp, &ping, PROT_ID_TCPPING).await;
    tcp.stop().await;
}

#[tokio::test]
async fn dns_ping_records_a_member_where_the_response_says() {
    let tcp = bound().await;
    let config = DnsPingConfig { dns_query: "headless".to_string(), ..Default::default() };
    let resolver = FixtureDnsResolver::new().add("headless", DnsRecordType::A, "127.0.0.1".parse().unwrap());
    let (port, range, logical) = (tcp.bind_port(), tcp.port_range(), Address::random_uuid());
    let ping = DnsPing::with_resolver(tcp.clone(), port, range, config, logical, Arc::new(AtomicBool::new(false)), Box::new(resolver));
    check(&tcp, &ping, PROT_ID_DNS_PING).await;
    tcp.stop().await;
}
