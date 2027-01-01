//! Ports of the `TcpServer` tests of JGroups 5.3.16: `ServerTests` and `ServerTest` (their `NioServer` rows are not
//! run: `TCP_NIO2` is in no cache-stack value), and `TcpServerTest#testCloseOnBlockedSend`.
//!
//! The port's servers always tell each other their address (`use_peer_connections`, which `TCP` sets).
//!
//! `testCloseOnBlockedSend` guards JGRP-2350: closing a connection whose peer never reads must not hang forever.
//!
//! **Adaptation, and why:** upstream's regression is specific to blocking I/O (`TcpConnection`
//! wraps a plain `Socket`; a writer *thread* blocks inside `OutputStream.write()` once the kernel
//! send buffer fills, and the bug was that `close()` could then deadlock waiting for that thread).
//! This port's connections are tokio tasks, not blocked OS threads, and `TcpServer::stop()` never
//! takes the per-connection write mutex a stuck send might be holding — so the specific deadlock
//! upstream guards against cannot occur here by construction (there is no lock ordering between
//! `stop()` and a send in flight for it to invert). What *is* still worth asserting, and is the
//! practically-equivalent property a caller cares about, is that `stop()` completes promptly even
//! while a connection to an unresponsive peer has a send stuck against a full socket buffer —
//! i.e. one slow peer cannot wedge shutdown of the whole server.

use std::io::{self, Read};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;

use jgroups::stack::BoxFuture;
use jgroups::transport::tcp::server::{Received, TcpServer};
use jgroups::transport::tcp::socket::{Connection, Listener, PlainSockets, SocketFactory, SocketOptions};
use jgroups::wire::address::Address;
use tokio::sync::{mpsc, Barrier};

const WAIT: Duration = Duration::from_secs(10);

/// A server on loopback and what it received.
struct Node {
    server: Arc<TcpServer>,
    received: mpsc::UnboundedReceiver<Received>,
}

impl Node {
    fn address(&self) -> &Address {
        self.server.local_address()
    }

    async fn send(&self, message: &str, to: &Node) {
        self.server.send(Some(to.address()), message.as_bytes()).await.unwrap();
    }

    async fn next(&mut self) -> String {
        let (_, bytes) = tokio::time::timeout(WAIT, self.received.recv()).await.expect("nothing received").unwrap();
        String::from_utf8(bytes).unwrap()
    }
}

async fn node(sockets: Arc<dyn SocketFactory>) -> Node {
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let (server, received) = TcpServer::bind_with(sockets, ip, 0, 0, false, true).await.unwrap();
    Node { server, received }
}

fn port(address: &Address) -> u16 {
    match address {
        Address::IpAddress { port, .. } => *port,
        other => panic!("not an IpAddress: {other:?}"),
    }
}

/// A and B with A the smaller address, as `setup` asserts.
async fn pair(sockets: Arc<dyn SocketFactory>) -> (Node, Node) {
    let (a, b) = (node(sockets.clone()).await, node(sockets).await);
    if port(a.address()) < port(b.address()) { (a, b) } else { (b, a) }
}

async fn wait_for_open_conns(expected: usize, servers: [&Node; 2]) {
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        for node in servers {
            while node.server.num_open_connections().await != expected {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    })
    .await;
    for node in servers {
        assert_eq!(node.server.num_open_connections().await, expected);
    }
}

async fn stop(nodes: [&Node; 2]) {
    for node in nodes {
        node.server.stop().await;
    }
}

// ServerTests#testStart
#[tokio::test]
async fn start() {
    let (a, b) = pair(Arc::new(PlainSockets)).await;
    assert!(!a.server.connection_established_to(b.address()).await && !b.server.connection_established_to(a.address()).await);
    assert_eq!((a.server.num_connections().await, b.server.num_connections().await), (0, 0));
    stop([&a, &b]).await;
}

// ServerTests#testSimpleSend
#[tokio::test]
async fn simple_send() {
    let (a, mut b) = pair(Arc::new(PlainSockets)).await;
    a.send("a.req", &b).await;
    assert_eq!(b.next().await, "a.req");
    stop([&a, &b]).await;
}

// ServerTests#testSimpleConnection
#[tokio::test]
async fn simple_connection() {
    let (mut a, mut b) = pair(Arc::new(PlainSockets)).await;
    a.send("hello", &b).await;
    wait_for_open_conns(1, [&a, &b]).await;
    assert_eq!(b.next().await, "hello");

    b.send("hello", &a).await;
    wait_for_open_conns(1, [&a, &b]).await;
    assert_eq!(a.next().await, "hello");
    stop([&a, &b]).await;
}

// ServerTests#testConcurrentConnect
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_connect() {
    const NUM_SENDERS: usize = 50;
    let (a, mut b) = pair(Arc::new(PlainSockets)).await;
    let latch = Arc::new(Barrier::new(NUM_SENDERS));
    let senders: Vec<_> = (0..NUM_SENDERS)
        .map(|i| {
            let (server, dest, latch) = (a.server.clone(), b.address().clone(), latch.clone());
            tokio::spawn(async move {
                latch.wait().await;
                server.send(Some(&dest), i.to_string().as_bytes()).await.unwrap();
            })
        })
        .collect();
    for sender in senders {
        tokio::time::timeout(WAIT, sender).await.unwrap().unwrap();
    }
    let mut list = Vec::new();
    for _ in 0..NUM_SENDERS {
        list.push(b.next().await);
    }
    list.sort();
    let mut ids: Vec<String> = (0..NUM_SENDERS).map(|i| i.to_string()).collect();
    ids.sort();
    assert_eq!(list, ids);
    stop([&a, &b]).await;
}

/// `ServerTest.testConcurrentConnect`'s first rendezvous (`conf/scripts/ServerTest`): neither server connects before
/// both are about to.
struct Rendezvous(Barrier);

impl SocketFactory for Rendezvous {
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Connection>> {
        Box::pin(async move {
            self.0.wait().await;
            PlainSockets.connect(addr, options).await
        })
    }
}

// ServerTest#testConcurrentConnect
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_connect_of_both_peers() {
    let (mut a, mut b) = pair(Arc::new(Rendezvous(Barrier::new(2)))).await;
    let sender = |from: &Node, to: &Node, message: &'static str| {
        let (server, dest) = (from.server.clone(), to.address().clone());
        // upstream's `send` prints what fails
        tokio::spawn(async move { drop(server.send(Some(&dest), message.as_bytes()).await) })
    };
    let (first, second) = (sender(&a, &b, "a.req"), sender(&b, &a, "b.req"));
    tokio::time::timeout(WAIT, first).await.expect("A's send hangs").unwrap();
    tokio::time::timeout(WAIT, second).await.expect("B's send hangs").unwrap();
    wait_for_open_conns(1, [&a, &b]).await;

    assert_eq!(a.next().await, "b.req");
    // one more from A arrives behind whatever of its first send survived
    a.send("last", &b).await;
    let mut list_b = vec![b.next().await];
    while list_b.last().is_some_and(|m| m != "last") {
        list_b.push(b.next().await);
    }
    assert!(list_b == ["last"] || list_b == ["a.req", "last"], "list B={list_b:?}");
    assert!(a.received.try_recv().is_err());
    wait_for_open_conns(1, [&a, &b]).await;
    stop([&a, &b]).await;
}

#[tokio::test]
async fn test_close_on_blocked_send() {
    // A raw listener that accepts once and then never reads — the "peer that never drains its
    // socket buffer" from the upstream test's `acceptor` (`srv_sock.accept()` then an infinite
    // sleep loop without reading).
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let listen_port = listener.local_addr().unwrap().port();
    let accepted = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        // Never read; just hold the socket open until the test drops it.
        let mut discard = [0u8; 1];
        // A short, bounded read attempt so the thread eventually exits when the test ends and
        // the peer closes, rather than blocking the test process at exit.
        stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
        let _ = stream.read(&mut discard);
    });

    let (server, _rx) = TcpServer::bind(Ipv4Addr::LOCALHOST.into(), 0, 0, false, true).await.unwrap();
    let dest = Address::ip4(127, 0, 0, 1, listen_port);

    // Fire off writes until the kernel buffer fills and one of them is stuck pending — the upstream
    // `writer` thread's `for(;;) client.send(array,...)` loop, bounded here so a healthy run (buffer
    // never fills, all writes complete) still finishes the test rather than looping forever.
    let big_chunk = vec![0u8; 8192 * 4];
    let writer_server = server.clone();
    let writer_dest = dest.clone();
    let writer = tokio::spawn(async move {
        for _ in 0..4096 {
            if writer_server.send(Some(&writer_dest), &big_chunk).await.is_err() {
                break;
            }
        }
    });

    // Give the writer time to run into a full buffer (upstream waits for 2s of continuous
    // blocked-write evidence before triggering the close).
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // The property under test: stop() itself returns promptly, regardless of whether the writer
    // task above is currently stuck on a full send buffer to the non-reading peer.
    let stop_result = tokio::time::timeout(Duration::from_secs(5), server.stop()).await;
    assert!(stop_result.is_ok(), "TcpServer::stop() must not hang because one peer never reads");

    writer.abort();
    drop(accepted); // the accept()'d thread's read() will time out and exit on its own
}
