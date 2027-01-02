//! A multicast goes to every member (`TP.sendToAll`), with or without an open connection to it.

use std::time::{Duration, Instant};

use jgroups::transport::tcp::server::Received;
use jgroups::transport::tcp::{Tcp, TcpConfig};
use jgroups::transport::Transport;
use jgroups::wire::address::Address;
use jgroups::wire::message::{Message, Payload};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

async fn node() -> (Tcp, UnboundedReceiver<Received>) {
    let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
    Tcp::bind(&cfg).await.unwrap()
}

fn sender() -> Address {
    Address::uuid(0, 1)
}
fn member_b() -> Address {
    Address::uuid(0, 2)
}
fn member_c() -> Address {
    Address::uuid(0, 3)
}
fn dead() -> Address {
    Address::uuid(0, 4)
}

fn multicast(text: &[u8]) -> Message {
    let mut msg = Message::bytes(None, text.to_vec());
    msg.src = Some(sender());
    msg
}

async fn received(node: &Tcp, rx: &mut UnboundedReceiver<Received>) -> Vec<u8> {
    let (sender, bytes) = timeout(Duration::from_secs(1), rx.recv()).await.expect("nothing arrived").unwrap();
    match node.decode_received(sender, &bytes).unwrap().1.payload {
        Payload::Bytes { array: Some(bytes), .. } => bytes,
        other => panic!("expected bytes, got {other:?}"),
    }
}

/// Before the first view, `TP.sendToAll` walks the logical address cache.
#[tokio::test]
async fn a_multicast_dials_the_peers_it_has_no_connection_to() {
    let (a, _a_rx) = node().await;
    let (b, mut b_rx) = node().await;
    let (c, mut c_rx) = node().await;
    a.remember_physical(member_b(), b.local_address().clone()).await;
    a.remember_physical(member_c(), c.local_address().clone()).await;

    a.send_wire(None, &multicast(b"one")).await.unwrap();

    assert_eq!(received(&b, &mut b_rx).await, b"one");
    assert_eq!(received(&c, &mut c_rx).await, b"one");
    a.stop().await;
    b.stop().await;
    c.stop().await;
}

#[tokio::test]
async fn a_multicast_goes_to_the_members_of_the_view_and_other_connections_close() {
    let (a, _a_rx) = node().await;
    let (b, mut b_rx) = node().await;
    let (c, mut c_rx) = node().await;
    a.remember_physical(member_b(), b.local_address().clone()).await;
    a.remember_physical(member_c(), c.local_address().clone()).await;
    let transport: &dyn Transport = &a;

    transport.set_view_members(&[sender(), member_b(), member_c()]).await;
    a.send_wire(None, &multicast(b"both")).await.unwrap();
    assert_eq!(received(&b, &mut b_rx).await, b"both");
    assert_eq!(received(&c, &mut c_rx).await, b"both");
    assert_eq!(a.num_connections().await, 2);

    transport.set_view_members(&[sender(), member_b()]).await;
    assert_eq!(a.num_connections().await, 1);
    a.send_wire(None, &multicast(b"b only")).await.unwrap();
    assert_eq!(received(&b, &mut b_rx).await, b"b only");
    assert!(timeout(Duration::from_millis(200), c_rx.recv()).await.is_err());
    a.stop().await;
    b.stop().await;
    c.stop().await;
}

/// The dead member is first in the view, and its dial takes the whole `sock_conn_timeout`.
#[tokio::test]
async fn a_member_being_dialled_holds_back_neither_the_sender_nor_the_others() {
    let (a, _a_rx) = node().await;
    let (b, mut b_rx) = node().await;
    // `TEST-NET-1` (RFC 5737): a default route swallows the SYN
    a.remember_physical(dead(), Address::ip4(192, 0, 2, 1, 7800)).await;
    a.remember_physical(member_b(), b.local_address().clone()).await;
    Transport::set_view_members(&a, &[sender(), dead(), member_b()]).await;

    let start = Instant::now();
    for n in 0..100u8 {
        a.send_wire(None, &multicast(&[n])).await.unwrap();
    }
    assert!(start.elapsed() < Duration::from_millis(500), "the sender waited {:?}", start.elapsed());
    // those that waited together share a frame
    let mut messages = Vec::new();
    while messages.len() < 100 {
        let (sender, bytes) = timeout(Duration::from_secs(1), b_rx.recv()).await.expect("nothing arrived").unwrap();
        messages.extend(b.decode_received_all(sender, &bytes).into_iter().map(|(_, msg)| msg));
    }
    let sent: Vec<Message> = (0..100).map(|n| multicast(&[n])).collect();
    assert!(messages.iter().map(|m| &m.payload).eq(sent.iter().map(|m| &m.payload)));
    assert_eq!(b.num_connections().await, 1);
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn two_members_that_multicast_at_once_keep_one_connection() {
    let (a, mut a_rx) = node().await;
    let (b, mut b_rx) = node().await;
    a.remember_physical(member_b(), b.local_address().clone()).await;
    b.remember_physical(sender(), a.local_address().clone()).await;
    Transport::set_view_members(&a, &[sender(), member_b()]).await;
    Transport::set_view_members(&b, &[sender(), member_b()]).await;

    let mut back = Message::bytes(None, b"from b".to_vec());
    back.src = Some(member_b());
    let ahead = multicast(b"from a");
    let (x, y) = tokio::join!(a.send_wire(None, &ahead), b.send_wire(None, &back));
    x.unwrap();
    y.unwrap();
    assert_eq!(received(&b, &mut b_rx).await, b"from a");
    assert_eq!(received(&a, &mut a_rx).await, b"from b");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(a.num_connections().await, 1);
    assert_eq!(b.num_connections().await, 1);
    a.stop().await;
    b.stop().await;
}
