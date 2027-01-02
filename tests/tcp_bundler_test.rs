//! `TCP`'s queues of messages waiting to be written, `TransferQueueBundler`'s part: what waits together leaves in one
//! batch frame, in order, and a peer that does not read holds back only what is for it.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use jgroups::stack::BoxFuture;
use jgroups::transport::Transport;
use jgroups::transport::tcp::server::Received;
use jgroups::transport::tcp::socket::{Connection, Listener, PlainSockets, SocketFactory, SocketOptions};
use jgroups::transport::tcp::{SocketSettings, Tcp, TcpConfig};
use jgroups::wire::address::Address;
use jgroups::wire::message::{Message, Payload, TRANSIENT_FLAG_DONT_BLOCK};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(20);

fn config() -> TcpConfig {
    TcpConfig { bind_addr: Ipv4Addr::LOCALHOST.into(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: false }
}

async fn node() -> (Arc<Tcp>, UnboundedReceiver<Received>) {
    let (tcp, frames) = Tcp::bind(&config()).await.unwrap();
    tcp.set_cluster_name("bundler");
    (Arc::new(tcp), frames)
}

fn member(n: u64) -> Address {
    Address::uuid(0, n as i64)
}

fn port(address: &Address) -> u16 {
    let Address::IpAddress { port, .. } = address else { panic!("{address:?} has no port") };
    *port
}

/// A message of `size` bytes that says which one it is.
fn message(dest: Option<Address>, from: u64, n: u32, size: usize) -> Message {
    let mut body = vec![0; size.max(4)];
    body[..4].copy_from_slice(&n.to_be_bytes());
    let mut msg = Message::bytes(dest, body);
    msg.src = Some(member(from));
    msg
}

fn number(msg: &Message) -> u32 {
    match &msg.payload {
        Payload::Bytes { array: Some(body), offset, .. } => u32::from_be_bytes(body[*offset..*offset + 4].try_into().unwrap()),
        other => panic!("expected bytes, got {other:?}"),
    }
}

/// Everything up to `count` messages: the sizes of the frames, and the messages.
async fn receive(node: &Tcp, frames: &mut UnboundedReceiver<Received>, count: usize) -> (Vec<usize>, Vec<Message>) {
    let (mut sizes, mut messages) = (Vec::new(), Vec::new());
    while messages.len() < count {
        let got = messages.len();
        let frame = timeout(LIMIT, frames.recv()).await.unwrap_or_else(|_| panic!("{got} of {count} messages arrived"));
        let (sender, bytes) = frame.expect("the transport is open");
        sizes.push(bytes.len());
        messages.extend(node.decode_received_all(sender, &bytes).into_iter().map(|(_, msg)| msg));
    }
    (sizes, messages)
}

/// A peer that says nothing and reads only when asked to.
struct Silent(TcpListener);

impl Silent {
    fn new() -> Silent {
        Silent(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
    }

    fn address(&self) -> Address {
        let SocketAddr::V4(addr) = self.0.local_addr().unwrap() else { unreachable!() };
        let [a, b, c, d] = addr.ip().octets();
        Address::ip4(a, b, c, d, addr.port())
    }
}

/// What a connection begins with: who made it.
fn handshake_of(socket: &mut TcpStream) -> Vec<u8> {
    let mut handshake = vec![0; 8];
    socket.read_exact(&mut handshake).unwrap();
    let address = u16::from_be_bytes([handshake[6], handshake[7]]) as usize;
    handshake.resize(8 + address, 0);
    socket.read_exact(&mut handshake[8..]).unwrap();
    handshake
}

/// The frames on a connection, its handshake read first, until it ends or nothing comes for a second.
fn frames_of(mut socket: TcpStream) -> Vec<Vec<u8>> {
    socket.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    handshake_of(&mut socket);
    let mut frames = Vec::new();
    let mut length = [0; 4];
    while socket.read_exact(&mut length).is_ok() {
        let mut frame = vec![0; u32::from_be_bytes(length) as usize];
        socket.read_exact(&mut frame).expect("a whole frame");
        frames.push(frame);
    }
    frames
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_that_wait_together_leave_in_batch_frames_and_in_order() {
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    a.remember_physical(member(2), b.local_address().clone()).await;
    const COUNT: u32 = 5000;
    for dest in [Some(member(2)), None] {
        let physical = dest.as_ref().map(|_| b.local_address());
        for n in 0..COUNT {
            a.send_wire(physical, &message(dest.clone(), 1, n, 100)).await.unwrap();
        }
        let (sizes, messages) = receive(&b, &mut b_frames, COUNT as usize).await;
        assert!(messages.iter().map(number).eq(0..COUNT));
        assert!(messages.iter().all(|m| m.dest == dest && m.src == Some(member(1))));
        assert!(sizes.len() < COUNT as usize / 2, "{COUNT} messages left in {} frames", sizes.len());
        // `bundler.max_size`, and the frame's own header
        assert!(sizes.iter().all(|size| *size <= 64_000 + 200), "{sizes:?}");
    }
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_senders_messages_stay_in_order_whoever_sends_beside_it() {
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    a.remember_physical(member(9), b.local_address().clone()).await;
    // a multicast does not wait for a connection being made
    a.send_wire(None, &message(None, 7, 0, 10)).await.unwrap();
    receive(&b, &mut b_frames, 1).await;
    const COUNT: u32 = 2000;
    let senders: Vec<_> = (1..=6u64)
        .map(|from| {
            let (a, peer) = (a.clone(), b.local_address().clone());
            tokio::spawn(async move {
                let dest = (from % 2 == 0).then(|| member(9));
                for n in 0..COUNT {
                    // now and then one too large to share a frame
                    let size = if n % 97 == from as u32 { 70_000 } else { 50 * from as usize };
                    a.send_wire(dest.as_ref().map(|_| &peer), &message(dest.clone(), from, n, size)).await.unwrap();
                }
            })
        })
        .collect();
    let (_, messages) = receive(&b, &mut b_frames, 6 * COUNT as usize).await;
    for from in 1..=6u64 {
        let of_one = messages.iter().filter(|m| m.src == Some(member(from))).map(number);
        assert!(of_one.eq(0..COUNT), "sender {from}");
    }
    for sender in senders {
        sender.await.unwrap();
    }
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_sent_leaves_before_the_transport_stops() {
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    for n in 0..3000 {
        a.send_wire(Some(b.local_address()), &message(Some(member(2)), 1, n, 1000)).await.unwrap();
    }
    a.stop().await;
    let (_, messages) = receive(&b, &mut b_frames, 3000).await;
    assert!(messages.iter().map(number).eq(0..3000));
    // `TransferQueueBundler.send` of a stopped bundler returns
    a.send_wire(Some(b.local_address()), &message(Some(member(2)), 1, 0, 10)).await.unwrap();
    b.stop().await;
}

// A member that leaves is answered just before the view without it, which closes its connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_sent_to_a_member_reaches_it_before_the_view_without_it_closes_the_connection() {
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    let (c, mut c_frames) = node().await;
    a.remember_physical(member(2), b.local_address().clone()).await;
    a.remember_physical(member(3), c.local_address().clone()).await;
    Transport::set_view_members(&*a, &[member(1), member(2), member(3)]).await;
    for n in 0..1000 {
        a.send_wire(None, &message(None, 1, n, 1000)).await.unwrap();
    }
    Transport::set_view_members(&*a, &[member(1), member(3)]).await;
    for (node, frames) in [(&b, &mut b_frames), (&c, &mut c_frames)] {
        let (_, messages) = receive(node, frames, 1000).await;
        assert!(messages.iter().map(number).eq(0..1000));
    }
    let closed = async {
        while a.num_connections().await > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, closed).await.expect("the connection to the member that left closes");
    a.stop().await;
    b.stop().await;
    c.stop().await;
}

/// Sockets whose dials wait until they are let through.
struct HeldDials(Arc<Semaphore>);

impl SocketFactory for HeldDials {
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, std::io::Result<Box<dyn Listener>>> {
        PlainSockets.bind(addr, options)
    }

    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, std::io::Result<Connection>> {
        Box::pin(async move {
            let _ = self.0.acquire().await.map_err(|_| std::io::ErrorKind::ConnectionRefused)?;
            PlainSockets.connect(addr, options).await
        })
    }
}

/// A member that is dialling `peer` with a message of `size` bytes for it as the view without that peer comes.
async fn dialling_as_it_leaves(peer: &Address, a: &Tcp, size: usize) {
    a.remember_physical(member(2), peer.clone()).await;
    Transport::set_view_members(a, &[member(1), member(2)]).await;
    a.send_wire(Some(peer), &message(Some(member(2)), 1, 0, size)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    Transport::set_view_members(a, &[member(1)]).await;
    assert_eq!(a.num_connections().await, 0);
}

// It is refused, or takes longer than the transport waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_back_at_its_address_keeps_the_connection_it_made() {
    for refused in [true, false] {
        // while both dial, the connection of the larger address is the one that stays
        let (a, mut a_frames, dials, b) = loop {
            let dials = Arc::new(Semaphore::new(0));
            let (a, a_frames) = Tcp::bind_with(&config(), Arc::new(HeldDials(dials.clone()))).await.unwrap();
            let (b, _) = node().await;
            if port(a.local_address()) < port(b.local_address()) {
                break (a, a_frames, dials, b);
            }
        };
        dialling_as_it_leaves(b.local_address(), &a, 100).await;
        b.send_wire(Some(a.local_address()), &message(Some(member(1)), 2, 0, 100)).await.unwrap();
        receive(&a, &mut a_frames, 1).await;
        if refused {
            dials.close();
        }
        for _ in 0..100 {
            assert_eq!(a.num_connections().await, 1, "refused: {refused}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        b.send_wire(Some(a.local_address()), &message(Some(member(1)), 2, 1, 100)).await.unwrap();
        let (_, messages) = receive(&a, &mut a_frames, 1).await;
        assert_eq!(number(&messages[0]), 1);
        a.stop().await;
        b.stop().await;
    }
}

// What is left of the frame would be read as the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_with_half_a_frame_on_it_closes_whoever_made_it() {
    let mut small = SocketSettings::default();
    small.send_buf_size = 8192;
    let (a, _a_frames, dials, b) = loop {
        let dials = Arc::new(Semaphore::new(0));
        let (a, a_frames) = Tcp::bind_configured(&config(), &small, Arc::new(HeldDials(dials.clone()))).await.unwrap();
        let (b, _) = node().await;
        if port(a.local_address()) < port(b.local_address()) {
            break (a, a_frames, dials, b);
        }
    };
    let silent = Silent::new();
    b.send_wire(Some(&silent.address()), &message(Some(member(3)), 2, 0, 10)).await.unwrap();
    let handshake = handshake_of(&mut silent.0.accept().unwrap().0);

    // more than the two sockets hold
    dialling_as_it_leaves(b.local_address(), &a, 8_000_000).await;
    // who is back does not read
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let back = socket.connect((Ipv4Addr::LOCALHOST, port(a.local_address())).into()).await.unwrap();
    let mut back = back.into_std().unwrap();
    back.set_nonblocking(false).unwrap();
    back.write_all(&handshake).unwrap();
    while a.num_connections().await == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // the dial finds the connection there, and the frame goes over it
    dials.add_permits(1);
    let closed = async {
        while a.num_connections().await > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(Duration::from_secs(5), closed).await.expect("the connection closes");
    back.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut read = Vec::new();
    let _ = back.read_to_end(&mut read);
    assert!((1000..8_000_000).contains(&read.len()), "{} bytes of the frame", read.len());
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_still_being_made_as_its_member_leaves_closes_after_the_last_message() {
    let dials = Arc::new(Semaphore::new(0));
    let (a, _a_frames) = Tcp::bind_with(&config(), Arc::new(HeldDials(dials.clone()))).await.unwrap();
    let silent = Silent::new();
    dialling_as_it_leaves(&silent.address(), &a, 100).await;
    dials.add_permits(1);
    let (socket, _) = silent.0.accept().unwrap();
    // until it ends: `frames_of` gives a connection that stays open a second
    let start = Instant::now();
    let frames = tokio::task::spawn_blocking(move || frames_of(socket)).await.unwrap();
    assert_eq!(frames.len(), 1);
    assert!(start.elapsed() < Duration::from_secs(1), "the connection is still open");
    assert_eq!(a.num_connections().await, 0);
    a.stop().await;
}

// The sender computes after `send`, and its thread runs nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_message_on_a_quiet_connection_leaves_before_send_returns() {
    let silent = Silent::new();
    let (a, _a_frames) = node().await;
    let peer = silent.address();
    // the first one makes the connection
    a.send_wire(Some(&peer), &message(Some(member(2)), 1, 0, 100)).await.unwrap();
    while a.num_connections().await == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (mut socket, _) = silent.0.accept().unwrap();
    socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
    while socket.read(&mut [0; 4096]).is_ok() {}

    tokio::spawn(async move {
        a.send_wire(Some(&peer), &message(Some(member(2)), 1, 1, 100)).await.unwrap();
        // no await: a task would not get to run
        socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert!(socket.read(&mut [0; 4096]).expect("the message left") > 100);
        a.stop().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_does_not_read_bounds_its_queue_and_holds_back_no_other() {
    let silent = Silent::new();
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    let peer = silent.address();

    // a megabyte or so, and what the two sockets hold, then the sender waits
    let mut sent = 0;
    while timeout(Duration::from_secs(1), a.send_wire(Some(&peer), &message(Some(member(2)), 1, sent, 10_000))).await.is_ok() {
        sent += 1;
        assert!(sent < 5_000, "50 MB are queued");
    }
    assert!(sent > 50);
    let (fill, capacity) = a.send_queue().unwrap();
    // a sender that waits goes on once half of it has left
    assert!(fill >= capacity / 2, "RED sees {fill} of {capacity}");

    // those marked `DONT_BLOCK` have a little room of their own, and are dropped once that is taken
    const ACK: u32 = 1_000_000;
    let acks = async {
        for n in 0..1000 {
            let mut ack = message(Some(member(2)), 1, ACK + n, 1000);
            ack.transient_flags = TRANSIENT_FLAG_DONT_BLOCK;
            a.send_wire(Some(&peer), &ack).await.unwrap();
        }
    };
    timeout(Duration::from_millis(500), acks).await.expect("none of them waits");

    let start = Instant::now();
    for n in 0..1000 {
        a.send_wire(Some(b.local_address()), &message(Some(member(3)), 1, n, 100)).await.unwrap();
    }
    let (_, messages) = receive(&b, &mut b_frames, 1000).await;
    assert!(messages.iter().map(number).eq(0..1000));
    assert!(start.elapsed() < Duration::from_secs(1), "the other peer waited {:?}", start.elapsed());

    // once it reads it gets whole frames, and every message whose send was not given up
    let (socket, _) = silent.0.accept().unwrap();
    let frames = tokio::task::spawn_blocking(move || frames_of(socket)).await.unwrap();
    let from = Address::ip4(127, 0, 0, 1, 1);
    let messages: Vec<u32> = frames.iter().flat_map(|f| a.decode_received_all(from.clone(), f)).map(|(_, m)| number(&m)).collect();
    let (acks, messages): (Vec<u32>, Vec<u32>) = messages.iter().partition(|n| **n >= ACK);
    assert!(messages.iter().copied().eq(0..sent), "{} of {sent}", messages.len());
    // the socket may have taken another frame meanwhile
    assert!((50..700).contains(&acks.len()), "{} acks", acks.len());
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_peer_fails_no_send_and_the_stop_waits_for_none_that_hangs() {
    let gone = Silent::new();
    let refused = gone.address();
    drop(gone);
    let silent = Silent::new();
    let (a, _a_frames) = node().await;
    let (b, mut b_frames) = node().await;
    for n in 0..200 {
        // `BaseBundler.sendSingleMessage` logs what goes wrong
        a.send_wire(Some(&refused), &message(Some(member(4)), 1, n, 100)).await.unwrap();
        a.send_wire(Some(b.local_address()), &message(Some(member(2)), 1, n, 100)).await.unwrap();
    }
    let (_, messages) = receive(&b, &mut b_frames, 200).await;
    assert!(messages.iter().map(number).eq(0..200));

    let fill = async {
        for n in 0..u32::MAX {
            a.send_wire(Some(&silent.address()), &message(Some(member(3)), 1, n, 10_000)).await.unwrap();
        }
    };
    assert!(timeout(Duration::from_secs(1), fill).await.is_err());
    let start = Instant::now();
    a.stop().await;
    assert!(start.elapsed() < Duration::from_secs(2), "stop took {:?}", start.elapsed());
    b.stop().await;
}

/// What reaches a peer that reads only at the end, sent over a `TCP` with these attributes.
async fn sent_with(attributes: &str, count: u32, size: usize) -> Vec<Vec<u8>> {
    let xml = format!(r#"<config><TCP bind_addr="127.0.0.1" {attributes}/></config>"#);
    let settings = SocketSettings::from_protocol_config(&jgroups::conf::parse(&xml).unwrap()[0]).unwrap();
    let (a, _a_frames) = Tcp::bind_configured(&config(), &settings, Arc::new(PlainSockets)).await.unwrap();
    let silent = Silent::new();
    let peer = silent.address();
    let all = async {
        for n in 0..count {
            a.send_wire(Some(&peer), &message(Some(member(2)), 1, n, size)).await.unwrap();
        }
    };
    timeout(LIMIT, all).await.expect("no send waits");
    let (socket, _) = silent.0.accept().unwrap();
    let frames = tokio::task::spawn_blocking(move || frames_of(socket)).await.unwrap();
    a.stop().await;
    frames
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_drops_when_the_configuration_asks_for_it() {
    let frames = sent_with(r#"bundler.max_size="5000" bundler.drop_when_full="true""#, 50_000, 1000).await;
    assert!(frames.iter().any(|f| f.len() > 2000), "messages leave together");
    assert!(frames.iter().all(|f| f.len() <= 5000 + 200), "`bundler.max_size`");
    let bytes: usize = frames.iter().map(Vec::len).sum();
    assert!(bytes < 40_000_000, "{bytes} bytes arrived: nothing was dropped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_bundler_sends_each_message_in_a_frame_of_its_own() {
    for bundler in ["no-bundler", "anb"] {
        assert_eq!(sent_with(&format!(r#"bundler_type="{bundler}""#), 500, 100).await.len(), 500);
    }
    assert!(sent_with(r#"bundler_type="ring-buffer""#, 500, 100).await.len() < 250);
}

// While the connection is being made everything waits, so what is over the bound is seen to be dropped.
#[tokio::test]
async fn the_capacity_and_the_send_queue_bound_what_waits() {
    let silent = Silent::new();
    for (attributes, kept) in [
        (r#"bundler.capacity="100" bundler.drop_when_full="true" bundler_type="nb""#, 100),
        (r#"non_blocking_sends="true" max_send_queue="20" bundler_type="nb""#, 20),
        (r#"non_blocking_sends="true" bundler_type="nb""#, 128),
    ] {
        let xml = format!(r#"<config><TCP bind_addr="127.0.0.1" {attributes}/></config>"#);
        let settings = SocketSettings::from_protocol_config(&jgroups::conf::parse(&xml).unwrap()[0]).unwrap();
        let (a, _a_frames) = Tcp::bind_configured(&config(), &settings, Arc::new(PlainSockets)).await.unwrap();
        for n in 0..1000 {
            // one thread, and no send that waits: the writer does not run before the last
            a.send_wire(Some(&silent.address()), &message(Some(member(2)), 1, n, 100)).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (socket, _) = silent.0.accept().unwrap();
        let frames = tokio::task::spawn_blocking(move || frames_of(socket)).await.unwrap();
        let from = Address::ip4(127, 0, 0, 1, 1);
        let sent: Vec<u32> = frames.iter().flat_map(|f| a.decode_received_all(from.clone(), f)).map(|(_, m)| number(&m)).collect();
        assert!(sent.iter().copied().eq(0..kept), "{attributes}: {sent:?}");
        a.stop().await;
    }
    let zero = jgroups::conf::parse(r#"<config><TCP bundler.capacity="0"/></config>"#).unwrap();
    assert!(SocketSettings::from_protocol_config(&zero[0]).is_err());
}
