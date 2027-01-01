//! `FD_SOCK2` over `TCP` on loopback: upstream's `MergeTest` on a stack with `FD_SOCK2`, a killed
//! member, and what someone who only reaches the failure detection port can and cannot do.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::protocols::fd_sock2::FdSock2;
use jgroups::wire::address::Address;
use jgroups::wire::header::{
    FD_SOCK2_CONNECT, FD_SOCK2_CONNECT_RSP, FD_SOCK2_SUSPECT, FdSock2Header, HeaderValue, try_read_header,
};
use jgroups::wire::message::Message;
use jgroups::wire::stream::WireReader;
use jgroups::wire::version;
use jgroups::wire::view::{Digest, View};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const FD_SOCK2_ID: i16 = 71;

/// `TCP`, `TCPPING` to `hosts`, the protocols in `between`, then the reliability and membership ones.
fn stack(hosts: &str, between: &str) -> String {
    format!(
        r#"<config><TCP bind_addr="127.0.0.1" port_range="0"/>
           <TCPPING initial_hosts="{hosts}" port_range="0"/>{between}
           <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="500" print_local_addr="false"/></config>"#
    )
}

const FD: &str =
    r#"<FD_SOCK2 offset="1000" port_range="20" suspect_msg_interval="500"/><VERIFY_SUSPECT2 timeout="300"/>"#;

/// Each member is told where all those before it are, as a `JDBC_PING` table would: this crate's transport does not
/// ask the cluster for an address it lacks.
async fn cluster(name: &str, size: usize, between: &str) -> Vec<JChannel> {
    let mut channels: Vec<JChannel> = Vec::new();
    let mut hosts = vec!["127.0.0.1[1]".to_string()];
    for _ in 0..size {
        let channel = JChannel::new(&stack(&hosts.join(","), between)).await.unwrap();
        channel.connect(name).await.unwrap();
        hosts.push(format!("127.0.0.1[{}]", port_of(&channel.physical_address())));
        channels.push(channel);
    }
    for c in &channels {
        wait_for("the view of all", Duration::from_secs(30), async || c.view().await.is_some_and(|v| v.size() == size))
            .await;
    }
    channels
}

async fn wait_for(what: &str, within: Duration, mut done: impl AsyncFnMut() -> bool) {
    let until = Instant::now() + within;
    while !done().await {
        assert!(Instant::now() < until, "no {what} within {within:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn port_of(address: &Address) -> u16 {
    let Address::IpAddress { port, .. } = *address else { panic!("TCP's address is an IpAddress") };
    port
}

fn fd(channel: &JChannel) -> Arc<FdSock2> {
    channel.stack().find().expect("FD_SOCK2")
}

/// Every member watches the one after it in the view.
async fn ring(channels: &[JChannel]) {
    for (i, channel) in channels.iter().enumerate() {
        let next = channels[(i + 1) % channels.len()].local_address().clone();
        let what = format!("ping destination of member {i}, which has {:?}", fd(channel).ping_dest());
        wait_for(&what, Duration::from_secs(5), async || fd(channel).ping_dest() == Some(next.clone())).await;
    }
}

async fn killed_member_is_removed(victim: usize) {
    let mut channels = cluster(&format!("fd-sock2-kill-{victim}"), 3, FD).await;
    ring(&channels).await;
    let dead = channels.remove(victim);
    let address = dead.local_address().clone();
    dead.kill().await;
    for c in &channels {
        wait_for("view without the dead member", Duration::from_secs(5), async || {
            c.view().await.is_some_and(|v| v.size() == 2 && !v.contains_member(&address))
        })
        .await;
    }
    ring(&channels).await;
    for c in &channels {
        c.disconnect().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_coordinator_is_suspected_and_removed() {
    killed_member_is_removed(0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_member_is_suspected_and_removed() {
    killed_member_is_removed(1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_last_member_is_suspected_and_removed() {
    killed_member_is_removed(2).await;
}

// the control for the three above: nothing else in this stack notices a death
#[tokio::test(flavor = "multi_thread")]
async fn without_fd_sock2_a_killed_member_stays_in_the_view() {
    let mut channels = cluster("fd-sock2-control", 3, r#"<VERIFY_SUSPECT2 timeout="300"/>"#).await;
    channels.remove(2).kill().await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    unchanged(&channels, 3).await;
}

/// All still have `size` members; asked of all before the first one leaves.
async fn unchanged(channels: &[JChannel], size: usize) {
    for c in channels {
        assert_eq!(c.view().await.unwrap().size(), size);
    }
    for c in channels {
        c.disconnect().await;
    }
}

// where JGroups would have asked for the address before counting the member unreachable
#[tokio::test(flavor = "multi_thread")]
async fn a_member_of_unknown_address_is_not_suspected() {
    // the later two only ever hear of the first, not of each other
    let mut channels: Vec<JChannel> = Vec::new();
    let mut first = 1;
    for _ in 0..3 {
        let xml = stack(
            &format!("127.0.0.1[{first}]"),
            r#"<FD_SOCK2 offset="1000" port_range="20" connect_timeout="3000"/>"#,
        );
        let channel = JChannel::new(&xml).await.unwrap();
        channel.connect("fd-sock2-unknown").await.unwrap();
        if channels.is_empty() {
            first = port_of(&channel.physical_address());
        }
        channels.push(channel);
    }
    // long enough for several tries
    tokio::time::sleep(Duration::from_secs(5)).await;
    for c in &channels {
        assert_eq!(c.view().await.unwrap().size(), 3);
    }
    // not `disconnect`: a leave between members that cannot reach each other is not what is tested here
    for c in &channels {
        c.kill().await;
    }
}

/// The address of an interface that is not loopback, or loopback on a host without one.
fn outward() -> std::net::IpAddr {
    let cfg = jgroups::conf::parse(r#"<config><TCP/></config>"#).unwrap();
    jgroups::transport::tcp::TcpConfig::from_protocol_config(&cfg[0]).unwrap().bind_addr
}

/// Whether the `FD_SOCK2` of a node whose `TCP` is on loopback takes a connection on another of the host's addresses.
async fn reached_from_outside(name: &str, fd_sock2: &str) -> bool {
    let channels = cluster(name, 1, fd_sock2).await;
    let port = fd(&channels[0]).actual_bind_port();
    let reached = TcpStream::connect((outward(), port)).await.is_ok();
    assert!(TcpStream::connect(("127.0.0.1", port)).await.is_ok() || reached);
    channels[0].disconnect().await;
    reached
}

// JGroups opens `FD_SOCK2`'s server on every address when it has no `bind_addr`, whatever `TCP`'s is
#[tokio::test(flavor = "multi_thread")]
async fn without_a_bind_addr_of_its_own_it_listens_on_every_address() {
    assert!(reached_from_outside("fd-sock2-wildcard", r#"<FD_SOCK2 offset="1000" port_range="20"/>"#).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn with_a_bind_addr_it_listens_there_alone() {
    let reached = reached_from_outside("fd-sock2-own", r#"<FD_SOCK2 bind_addr="127.0.0.1" offset="1000" port_range="20"/>"#).await;
    assert_eq!(reached, outward().is_loopback());
}

async fn merge(size: usize) {
    let stack = r#"<FD_SOCK2 offset="1000" port_range="20"/><VERIFY_SUSPECT2/>"#;
    let channels = cluster(&format!("fd-sock2-merge-{size}"), size, stack).await;
    // `createPartitions`: each member installs a view of itself
    let id = channels[0].view().await.unwrap().view_id.id + 1;
    for c in &channels {
        let own = c.local_address().clone();
        let view = View::create(own.clone(), id, vec![own]);
        c.gms().install_view(view.clone(), Some(Digest::zero(&view.members))).await;
        assert_eq!(c.view().await.unwrap().size(), 1);
    }
    // `injectMergeEvent` into the lowest address
    let mut views = HashMap::new();
    for c in &channels {
        views.insert(c.local_address().clone(), c.view().await.unwrap());
    }
    let leader = channels.iter().min_by(|a, b| a.local_address().compare_to(&b.local_address())).unwrap();
    leader.gms().merge(views).await;
    for c in &channels {
        wait_for("merged view", Duration::from_secs(40), async || c.view().await.is_some_and(|v| v.size() == size))
            .await;
    }
    for c in &channels {
        c.disconnect().await;
    }
}

// MergeTest#testMerging2Members
#[tokio::test(flavor = "multi_thread")]
async fn merging_2_members() {
    merge(2).await;
}

// MergeTest#testMerging4Members
#[tokio::test(flavor = "multi_thread")]
async fn merging_4_members() {
    merge(4).await;
}

/// A connection to a member's failure detection port from someone who is no member, saying its server is at `claims`.
async fn intrude(member: &JChannel, claims: &Address) -> TcpStream {
    let at = SocketAddr::from(([127, 0, 0, 1], fd(member).actual_bind_port()));
    let mut stream = TcpStream::connect(at).await.unwrap();
    let mut opening = b"bela".to_vec();
    opening.extend_from_slice(&version::VERSION.to_be_bytes());
    opening.extend_from_slice(&(claims.serialized_size() as u16).to_be_bytes());
    claims.write_to(&mut opening);
    stream.write_all(&opening).await.unwrap();
    stream
}

async fn write(stream: &mut TcpStream, header: FdSock2Header) {
    let mut message = Message::empty(None);
    message.src = Some(Address::random_uuid());
    message.put_header(FD_SOCK2_ID, HeaderValue::FdSock2(Box::new(header)));
    let mut body = Vec::new();
    message.write_to(&mut body);
    stream.write_all(&(body.len() as i32).to_be_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
}

// as in JGroups: the port answers anyone, with the cluster's name and the member's address
#[tokio::test(flavor = "multi_thread")]
async fn anyone_who_reaches_the_port_is_told_the_cluster_and_the_member() {
    let channels = cluster("fd-sock2-told", 2, FD).await;
    ring(&channels).await;
    let mut stream = intrude(&channels[0], &Address::ip4(127, 0, 0, 1, 9)).await;
    write(&mut stream, FdSock2Header { kind: FD_SOCK2_CONNECT, mbrs: Vec::new(), cluster: None, server: None }).await;
    let mut answer = vec![0; stream.read_i32().await.unwrap() as usize];
    stream.read_exact(&mut answer).await.unwrap();
    // leading byte, flags, source address (a flag byte and a UUID), header count, protocol id, magic, header
    let mut reader = WireReader::new(&answer[1 + 2 + 17 + 2 + 2 + 2..]);
    let HeaderValue::FdSock2(header) = try_read_header(93, &mut reader).unwrap() else { panic!("FD_SOCK2's header") };
    assert_eq!(header.kind, FD_SOCK2_CONNECT_RSP);
    assert_eq!(header.cluster.as_deref(), Some("fd-sock2-told"));
    assert_eq!(header.server.as_ref(), Some(channels[0].local_address()).as_ref());
    for c in &channels {
        c.disconnect().await;
    }
}

// `FD_SOCK2.receive` ignores them: "I should not receive these!"
#[tokio::test(flavor = "multi_thread")]
async fn a_suspect_sent_to_the_port_removes_nobody() {
    // without VERIFY_SUSPECT2, so that a suspicion taken would remove at once
    let channels = cluster("fd-sock2-forged", 3, r#"<FD_SOCK2 offset="1000" port_range="20"/>"#).await;
    ring(&channels).await;
    let mbrs = vec![channels[1].local_address().clone()];
    let mut streams = Vec::new();
    for member in &channels {
        let mut stream = intrude(member, &Address::ip4(127, 0, 0, 1, 9)).await;
        write(&mut stream, FdSock2Header { kind: FD_SOCK2_SUSPECT, mbrs: mbrs.clone(), cluster: None, server: None })
            .await;
        streams.push(stream);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    unchanged(&channels, 3).await;
}

/// Every member's port gets a connection claiming to be the member it watches, which then closes. Where the claim
/// takes the place of the real connection (the watcher's address is the lower one), closing it looks like that
/// member's death.
async fn impersonate_and_hang_up(channels: &[JChannel]) {
    for (i, member) in channels.iter().enumerate() {
        let watched = &channels[(i + 1) % channels.len()];
        let claims = Address::ip4(127, 0, 0, 1, fd(watched).actual_bind_port());
        let stream = intrude(member, &claims).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(stream);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_verify_suspect2_an_impersonator_gets_a_live_member_removed() {
    let channels = cluster("fd-sock2-impersonated", 3, r#"<FD_SOCK2 offset="1000" port_range="20"/>"#).await;
    ring(&channels).await;
    impersonate_and_hang_up(&channels).await;
    wait_for("a smaller view", Duration::from_secs(5), async || {
        let mut smaller = false;
        for c in &channels {
            smaller |= c.view().await.is_some_and(|v| v.size() < 3);
        }
        smaller
    })
    .await;
    for c in &channels {
        c.disconnect().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_suspect2_keeps_the_member_an_impersonator_reports_dead() {
    // a loaded machine must not lose the member's answer
    let stack = r#"<FD_SOCK2 offset="1000" port_range="20"/><VERIFY_SUSPECT2 timeout="1500"/>"#;
    let channels = cluster("fd-sock2-verified", 3, stack).await;
    ring(&channels).await;
    impersonate_and_hang_up(&channels).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    for c in &channels {
        assert_eq!(c.view().await.unwrap().size(), 3);
    }
    // not `disconnect`: a leave between members that cannot reach each other is not what is tested here
    for c in &channels {
        c.kill().await;
    }
}
