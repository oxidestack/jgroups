//! How `TCPPING` answers discovery and collects answers: `Discovery.sendDiscoveryResponse` (`is_server`),
//! `Discovery.handleDiscoveryResponse` (a member's own answer overwrites), `Discovery.addResponse` (every running
//! discovery is told) and `TCPPING`'s dynamic hosts.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use jgroups::protocols::discovery::tcpping::TcpPingConfig;
use jgroups::protocols::discovery::{PingData, TcpPing};
use jgroups::stack::AsyncProtocol;
use jgroups::transport::tcp::server::Received;
use jgroups::transport::tcp::{Tcp, TcpConfig};
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, PING_GET_MBRS_REQ, PING_GET_MBRS_RSP, PingHeader};
use jgroups::wire::ids::PROT_ID_TCPPING;
use jgroups::wire::message::{Message, Payload};
use jgroups::wire::stream::WireReader;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

const CLUSTER: &str = "answers";
const DISCOVERY: Duration = Duration::from_millis(300);

async fn bound() -> (Arc<Tcp>, UnboundedReceiver<Received>) {
    let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
    let (tcp, rx) = Tcp::bind(&cfg).await.unwrap();
    (Arc::new(tcp), rx)
}

fn tcpping(tcp: Arc<Tcp>) -> TcpPing {
    let config = TcpPingConfig { initial_hosts_str: String::new(), port_range: 0, max_dynamic_hosts: 10 };
    TcpPing::new(tcp, config, Address::random_uuid(), Arc::new(AtomicBool::new(false)))
}

fn ping(kind: u8, from: &Address, name: &str, physical: &Address) -> Message {
    let mut payload = Vec::new();
    PingData::full(Some(from.clone()), true, Some(name), Some(physical.clone())).write_streamable(&mut payload);
    let mut msg = Message::bytes(None, payload);
    msg.src = Some(from.clone());
    msg.put_header(PROT_ID_TCPPING, HeaderValue::Ping(PingHeader::new(kind).cluster_name(Some(CLUSTER))));
    msg
}

/// The next ping `rx` gets: its kind and its `PingData`.
async fn next_ping(tcp: &Tcp, rx: &mut UnboundedReceiver<Received>) -> (u8, PingData) {
    let (sender, bytes) = timeout(Duration::from_secs(1), rx.recv()).await.expect("nothing arrived").unwrap();
    let msg = tcp.decode_received(sender, &bytes).unwrap().1;
    let Some(HeaderValue::Ping(header)) = msg.get_header(PROT_ID_TCPPING) else { panic!("not a ping: {msg:?}") };
    let Payload::Bytes { array: Some(bytes), .. } = &msg.payload else { panic!("no payload") };
    (header.kind, PingData::try_read_streamable(&mut WireReader::new(bytes)).unwrap().unwrap())
}

#[tokio::test]
async fn a_member_without_a_view_does_not_answer_as_a_server() {
    let ((tcp, _rx), (other, mut other_rx)) = (bound().await, bound().await);
    let ping_protocol = tcpping(tcp);
    ping_protocol.set_cluster_name(CLUSTER).await;

    let request = ping(PING_GET_MBRS_REQ, &Address::random_uuid(), "asker", other.local_address());
    ping_protocol.up_message(other.local_address().clone(), request).await;

    let (kind, data) = next_ping(&other, &mut other_rx).await;
    assert_eq!(kind, PING_GET_MBRS_RSP);
    assert!(!data.is_server());
}

#[tokio::test]
async fn a_members_own_later_answer_replaces_its_earlier_one() {
    let ((tcp, _rx), (other, _other_rx)) = (bound().await, bound().await);
    let ping_protocol = tcpping(tcp);
    let (from, at) = (Address::random_uuid(), other.local_address().clone());

    let (found, ()) = tokio::join!(ping_protocol.find_members(CLUSTER, false, DISCOVERY), async {
        for name in ["first", "second"] {
            ping_protocol.up_message(at.clone(), ping(PING_GET_MBRS_RSP, &from, name, &at)).await;
        }
    });

    let names: Vec<_> = found.iter().map(|d| d.logical_name.clone()).collect();
    assert_eq!(names, [Some("second".to_string())]);
}

#[tokio::test]
async fn every_running_discovery_gets_an_answer() {
    let ((tcp, _rx), (other, _other_rx)) = (bound().await, bound().await);
    let ping_protocol = tcpping(tcp);
    let (from, at) = (Address::random_uuid(), other.local_address().clone());

    let (first, second, _) = tokio::join!(
        ping_protocol.find_members(CLUSTER, false, DISCOVERY),
        ping_protocol.find_members(CLUSTER, false, DISCOVERY),
        ping_protocol.up_message(at.clone(), ping(PING_GET_MBRS_RSP, &from, "only", &at)),
    );

    assert_eq!((first.len(), second.len()), (1, 1));
}

#[tokio::test]
async fn a_host_learned_of_is_asked_by_the_next_discovery() {
    let ((tcp, _rx), (other, mut other_rx)) = (bound().await, bound().await);
    let ping_protocol = tcpping(tcp);
    let (from, at) = (Address::random_uuid(), other.local_address().clone());
    ping_protocol.up_message(at.clone(), ping(PING_GET_MBRS_RSP, &from, "learned", &at)).await;

    ping_protocol.find_members(CLUSTER, false, DISCOVERY).await;

    assert_eq!(next_ping(&other, &mut other_rx).await.0, PING_GET_MBRS_REQ);
}
