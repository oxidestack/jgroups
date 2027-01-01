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

/// What a join of E to the members A to D brings.
struct Join {
    /// The responses E is sent.
    to_joiner: Vec<Vec<PingData>>,
    /// The responses B is sent, its own join's among them.
    to_b: Vec<Vec<PingData>>,
    /// A to E; A is the coordinator.
    members: Vec<Address>,
    /// Whether E asked for the address of a member it did not know yet. What it was sent since is not in `to_joiner`.
    asked: bool,
}

/// Members A to D with `attribute`, then E.
async fn join(cluster: &str, attributes: &[(&str, &str)]) -> Join {
    let reserved: Vec<std::net::TcpListener> = (0..5).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);
    let hosts = ports.iter().map(|p| format!("127.0.0.1[{p}]")).collect::<Vec<_>>().join(",");
    let stack = |port: u16| {
        let tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", &port.to_string()).with("port_range", "0");
        let mut stack = ProtocolStack::from(vec![tcp]);
        let mut ping = ProtocolConfig::new("TCPPING").with("initial_hosts", &hosts).with("port_range", "0");
        for (name, value) in attributes {
            ping = ping.with(name, value);
        }
        stack.push(StackProtocol::from(ping));
        for name in ["pbcast.NAKACK2", "UNICAST3", "pbcast.GMS"] {
            stack.push(StackProtocol::from(name));
        }
        stack
    };

    let mut members = Vec::new();
    let observed = |port: u16| {
        let seen = Arc::new(Responses::default());
        let mut observed = stack(port);
        observed.insert(ProtocolClass::instance("Responses", seen.clone()), jgroups::stack::Position::Below, "TCPPING").unwrap();
        (observed, seen)
    };
    let (b, b_seen) = observed(ports[1]);
    let mut b = Some(b);
    for (at, port) in ports[..4].iter().enumerate() {
        let stack = if at == 1 { b.take().unwrap() } else { stack(*port) };
        let channel = JChannel::builder(stack).build().await.unwrap();
        channel.connect(cluster).await.unwrap();
        members.push(channel);
    }
    wait_for_size(&members, 4).await;

    let (e, seen) = observed(ports[4]);
    let e = JChannel::builder(e).build().await.unwrap();
    e.connect(cluster).await.unwrap();
    members.push(e);
    wait_for_size(&members, 5).await;
    // the coordinator passes on what it knows in a task of its own
    tokio::time::sleep(Duration::from_millis(500)).await;
    let joined = Join {
        to_joiner: seen.0.lock().unwrap().clone(),
        to_b: b_seen.0.lock().unwrap().clone(),
        members: members.iter().map(|m| m.address().unwrap()).collect(),
        asked: seen.1.load(Ordering::SeqCst),
    };
    for member in members.iter().rev() {
        member.close().await;
    }
    joined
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
    let joined = join("entire-cache", &[("return_entire_cache", "true"), ("send_cache_on_join", "false")]).await;
    let (responses, coordinator) = (joined.to_joiner, joined.members[0].clone());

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
    let joined = join("max-rank", &[("max_rank_to_reply", "1"), ("send_cache_on_join", "false")]).await;
    let (responses, coordinator) = (joined.to_joiner, joined.members[0].clone());

    let senders: Vec<_> = responses.iter().map(|list| list.iter().map(|d| d.sender.clone()).collect::<Vec<_>>()).collect();
    assert_eq!(senders, [vec![Some(coordinator)]]);
}

// `Discovery.disseminateDiscoveryInformation`: on a join the coordinator tells the joiner where every member but itself
// is, one response a member, and those members where the joiner is
#[tokio::test(flavor = "multi_thread")]
async fn a_coordinator_passes_on_its_addresses_when_a_member_joins() {
    let named = |responses: &[Vec<PingData>]| {
        responses.iter().filter(|list| list.len() == 1).filter_map(|list| list[0].sender.clone()).collect::<Vec<_>>()
    };

    // E may need an address before A has passed it on, and asks: such a join says nothing about what A passes on
    let mut joined = join("cache-on-join", &[]).await;
    for _ in 0..9 {
        if !joined.asked || named(&joined.to_joiner).len() == 8 {
            break;
        }
        joined = join("cache-on-join", &[]).await;
    }
    let e = &joined.members[4];

    // each of A to D answers E's discovery for itself; the rest is from A, about B to E
    let told = named(&joined.to_joiner);
    assert_eq!(told.len(), 8, "{told:?}");
    for (at, member) in joined.members.iter().enumerate() {
        let times = told.iter().filter(|m| *m == member).count();
        assert_eq!(times, [1, 2, 2, 2, 1][at], "member {at} in {told:?}");
    }
    assert!(joined.to_joiner.iter().flatten().all(|d| d.physical_addr.is_some()));
    assert!(named(&joined.to_b).contains(e), "B was not told about E: {:?}", joined.to_b);
}
