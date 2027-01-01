//! How a member answers discovery: `Discovery.return_entire_cache` (`DiscoveryTest2`) and
//! `Discovery.max_rank_to_reply`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::protocols::discovery::{PingData, unmarshal};
use jgroups::stack::{BoxFuture, Protocol, ProtocolClass, ProtocolStack, StackProtocol};
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, PING_GET_MBRS_REQ, PING_GET_MBRS_RSP};
use jgroups::wire::message::{Message, Payload};
use jgroups::wire::stream::WireReader;

/// `DiscoveryResponseHandler`: below the discovery protocol, keeps what every response to the first discovery lists.
#[derive(Default)]
struct Responses(Mutex<Vec<Vec<PingData>>>, AtomicBool);

impl Protocol for Responses {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        let response = msg.headers.iter().any(|(_, h)| matches!(h, HeaderValue::Ping(p) if p.kind == PING_GET_MBRS_RSP));
        if response && !self.1.load(Ordering::SeqCst) && let Payload::Bytes { array: Some(bytes), offset, length } = &msg.payload {
            self.0.lock().unwrap().push(unmarshal(&mut WireReader::new(&bytes[*offset..*offset + *length])).unwrap());
        }
        Box::pin(std::future::ready(Some((sender, msg))))
    }

    // a request that is not of a first discovery asks for an unknown address: its answers are not the join's
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        if msg.headers.iter().any(|(_, h)| matches!(h, HeaderValue::Ping(p) if p.kind == PING_GET_MBRS_REQ && !p.initial_discovery)) {
            self.1.store(true, Ordering::SeqCst);
        }
        Box::pin(std::future::ready(Some(msg)))
    }
}

/// Members A to D with `attribute`, then E: what E is sent, and the address of A, the coordinator.
async fn responses_to_a_joiner(cluster: &str, attribute: (&str, &str)) -> (Vec<Vec<PingData>>, Address) {
    let reserved: Vec<std::net::TcpListener> = (0..5).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);
    let hosts = ports.iter().map(|p| format!("127.0.0.1[{p}]")).collect::<Vec<_>>().join(",");
    let stack = |port: u16| {
        let tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", &port.to_string()).with("port_range", "0");
        let mut stack = ProtocolStack::from(vec![tcp]);
        stack.push(StackProtocol::from(
            ProtocolConfig::new("TCPPING").with("initial_hosts", &hosts).with("port_range", "0").with(attribute.0, attribute.1),
        ));
        for name in ["pbcast.NAKACK2", "UNICAST3", "pbcast.GMS"] {
            stack.push(StackProtocol::from(name));
        }
        stack
    };

    let mut members = Vec::new();
    for port in &ports[..4] {
        let channel = JChannel::builder(stack(*port)).build().await.unwrap();
        channel.connect(cluster).await.unwrap();
        members.push(channel);
    }
    wait_for_size(&members, 4).await;

    let seen = Arc::new(Responses::default());
    let mut e = stack(ports[4]);
    e.insert(ProtocolClass::instance("Responses", seen.clone()), jgroups::stack::Position::Below, "TCPPING").unwrap();
    let e = JChannel::builder(e).build().await.unwrap();
    e.connect(cluster).await.unwrap();
    let coordinator = members[0].address().unwrap();
    members.push(e);
    wait_for_size(&members, 5).await;
    let seen = seen.0.lock().unwrap().clone();
    for member in members.iter().rev() {
        member.close().await;
    }
    (seen, coordinator)
}

async fn wait_for_size(channels: &[JChannel], size: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut all = true;
        for c in channels {
            all &= c.view().await.is_some_and(|v| v.size() == size);
        }
        if all {
            return;
        }
        assert!(Instant::now() < deadline, "no common view of {size}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// DiscoveryTest2#testReturnEntireCache
#[tokio::test(flavor = "multi_thread")]
async fn every_member_answers_once_with_every_member_of_the_view() {
    let (responses, coordinator) = responses_to_a_joiner("entire-cache", ("return_entire_cache", "true")).await;

    assert_eq!(responses.len(), 4, "{responses:?}");
    for list in &responses {
        assert_eq!(list.len(), 4, "{list:?}");
        assert!(list.iter().all(|d| d.is_server() && d.physical_addr.is_some()), "{list:?}");
        let coords: Vec<_> = list.iter().filter(|d| d.is_coord()).map(|d| d.sender.clone()).collect();
        assert_eq!(coords, [Some(coordinator.clone())], "{list:?}");
    }
}

// `Discovery.handle`: at a first discovery only the members of a rank up to `max_rank_to_reply` answer
#[tokio::test(flavor = "multi_thread")]
async fn only_the_members_of_a_low_enough_rank_answer() {
    let (responses, coordinator) = responses_to_a_joiner("max-rank", ("max_rank_to_reply", "1")).await;

    let senders: Vec<_> = responses.iter().map(|list| list.iter().map(|d| d.sender.clone()).collect::<Vec<_>>()).collect();
    assert_eq!(senders, [vec![Some(coordinator)]]);
}
