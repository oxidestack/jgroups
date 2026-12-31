//! `Discovery.handle` adds the sender of a `GET_MBRS_REQ` to the discovery that is running on the receiving node
//! (`addResponse(data, false)`, `Discovery.java`, after the cluster-name check and before the member filter). Without
//! it two nodes that start together can both find nobody and each form a cluster.
//!
//! The requests are a `jgroups-5.2.28.Final` node's, as captured in `tests/vectors/mixed_cluster_frames.vectors`.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::protocols::discovery::{
    DnsPing, DnsPingConfig, DnsRecordType, FixtureDnsResolver, PingData, Responses, TcpPing,
};
use jgroups::stack::AsyncProtocol;
use jgroups::transport::tcp::{Tcp, TcpConfig};
use jgroups::wire::address::Address;
use jgroups::wire::header::HeaderValue;
use jgroups::wire::ids::{PROT_ID_DNS_PING, PROT_ID_TCPPING};
use jgroups::wire::message::{Message, Payload, read_message};
use jgroups::wire::stream::WireReader;

/// Long enough for the request to be handed over, which happens at once; a discovery without a coordinator's answer
/// lasts the whole of it.
const DISCOVERY: Duration = Duration::from_millis(300);

/// The cluster of the captured run.
const CLUSTER: &str = "ms-cluster-name-158";

/// The first `GET_MBRS_REQ` a captured Java node sent.
fn java_request() -> Message {
    let vectors = include_str!("vectors/mixed_cluster_frames.vectors");
    vectors
        .lines()
        .filter_map(|l| l.strip_prefix("rs-first.java.frame."))
        .filter_map(|l| l.split_once('='))
        .filter_map(|(_, hex)| {
            let frame: Vec<u8> = (0..hex.len() / 2).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect();
            // byte 2 is the transport's flags; 1 is a bundle
            (frame[2] & 1 == 0).then(|| read_message(&mut WireReader::new(&frame)).2)
        })
        .find(|m| matches!(m.get_header(PROT_ID_TCPPING), Some(HeaderValue::Ping(h)) if h.kind == 1))
        .expect("a captured discovery request")
}

async fn bound() -> Arc<Tcp> {
    let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
    Arc::new(Tcp::bind(&cfg).await.unwrap().0)
}

/// Hands `request` to `protocol` while `discovery` is running and returns what the discovery collected. `join!` polls
/// the discovery first, so it is collecting when the request arrives.
async fn discover_while_asked(
    discovery: impl Future<Output = Responses>,
    protocol: &dyn AsyncProtocol,
    requester: &Tcp,
    request: Message,
) -> Vec<PingData> {
    let (responses, passed_up) = tokio::join!(discovery, protocol.up_message(requester.local_address().clone(), request));
    assert!(passed_up.is_none(), "discovery consumes its request");
    responses.into_vec()
}

fn assert_is_the_requester(found: &[PingData], request: &Message) {
    let [only] = found else { panic!("expected the requester alone, got {found:?}") };
    assert_eq!(only.sender, request.src);
    assert!(only.logical_name.is_some());
    assert!(only.physical_addr.is_some());
    assert!(!only.is_coord());
}

async fn tcpping_asked(cluster: &str, request: Message) -> Vec<PingData> {
    let (tcp, requester) = (bound().await, bound().await);
    let config = TcpPingConfig { initial_hosts_str: String::new(), port_range: 0, max_dynamic_hosts: 0 };
    let ping = TcpPing::new(tcp.clone(), config, Address::random_uuid(), Arc::new(AtomicBool::new(false)));
    let found = discover_while_asked(ping.find_members(cluster, true, DISCOVERY), &ping, &requester, request).await;
    tcp.stop().await;
    requester.stop().await;
    found
}

#[tokio::test]
async fn tcpping_counts_a_requester_as_a_response() {
    let request = java_request();
    assert_is_the_requester(&tcpping_asked(CLUSTER, request.clone()).await, &request);
}

#[tokio::test]
async fn dns_ping_counts_a_requester_as_a_response() {
    // the captured request, keyed to DNS_PING as a DNS_PING node keys it
    let mut request = java_request();
    let header = request.get_header(PROT_ID_TCPPING).cloned().unwrap();
    request.put_header(PROT_ID_DNS_PING, header);

    let (tcp, requester) = (bound().await, bound().await);
    let config = DnsPingConfig { dns_query: "headless".to_string(), ..Default::default() };
    let resolver = FixtureDnsResolver::new().add("headless", DnsRecordType::A, "127.0.0.1".parse().unwrap());
    let ping = DnsPing::with_resolver(tcp.clone(), config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver));
    let found = discover_while_asked(ping.find_members(CLUSTER, true, DISCOVERY), &ping, &requester, request.clone()).await;
    assert_is_the_requester(&found, &request);
    tcp.stop().await;
    requester.stop().await;
}

/// `Discovery.handle` adds the requester before it decides whether to answer: a request naming other members is not
/// answered but counts.
#[tokio::test]
async fn a_request_that_is_not_answered_still_counts() {
    let mut request = java_request();
    let sender = request.src.clone();
    let asked = PingData::full(sender.clone(), false, Some("asker"), Some(Address::ip4(127, 0, 0, 1, 1)))
        .mbrs(vec![Address::random_uuid()]);
    let mut payload = Vec::new();
    asked.write_streamable(&mut payload);
    let length = payload.len();
    request.payload = Payload::Bytes { array: Some(payload), offset: 0, length };

    let found = tcpping_asked(CLUSTER, request).await;
    assert_eq!(found.iter().map(|d| d.sender.clone()).collect::<Vec<_>>(), [sender]);
}

#[tokio::test]
async fn a_requester_of_another_cluster_does_not_count() {
    assert_eq!(tcpping_asked("another-cluster", java_request()).await, []);
}
