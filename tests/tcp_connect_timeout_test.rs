//! A peer that never answers a dial is given up on after `sock_conn_timeout` (`BasicTCP`, 2 s), so the peers behind it
//! get their messages.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jgroups::transport::tcp::connection;
use jgroups::transport::tcp::server::TcpServer;
use jgroups::transport::tcp::{sock_conn_timeout, Tcp, TcpConfig};
use jgroups::wire::message::Message;
use jgroups::wire::address::Address;
use tokio::net::TcpListener;
use tokio::time::timeout;

/// A peer that never answers a dial, as a host that is gone. Holds for as long as the returned value lives.
///
/// On Linux a listener whose accept queue is full drops the next SYN. macOS resets it instead, so there the address is
/// one of `TEST-NET-1` (RFC 5737), which a default route swallows.
#[cfg(target_os = "linux")]
async fn silent_peer() -> ((tokio::net::TcpListener, Vec<std::net::TcpStream>), Address) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut held = Vec::new();
    for _ in 0..64 {
        match std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500)) {
            Ok(s) => held.push(s),
            Err(e) => {
                assert_eq!(e.kind(), ErrorKind::TimedOut, "a full queue should leave a connect unanswered");
                return ((listener, held), address(addr));
            }
        }
    }
    panic!("the listener's queue never filled");
}

#[cfg(not(target_os = "linux"))]
async fn silent_peer() -> ((), Address) {
    ((), Address::ip4(192, 0, 2, 1, 7800))
}

fn address(addr: SocketAddr) -> Address {
    let SocketAddr::V4(a) = addr else { panic!("expected IPv4") };
    let [b0, b1, b2, b3] = a.ip().octets();
    Address::ip4(b0, b1, b2, b3, a.port())
}

async fn node(use_acks: bool) -> (Arc<TcpServer>, tokio::sync::mpsc::UnboundedReceiver<(Address, Vec<u8>)>) {
    TcpServer::bind("127.0.0.1".parse().unwrap(), 0, 0, use_acks, true).await.unwrap()
}

async fn gives_up_on_the_silent_peer_and_reaches_the_other(silent: &Address) {
    let (a, _a_rx) = node(false).await;
    let (b, mut b_rx) = node(false).await;
    let start = Instant::now();
    let failed = timeout(Duration::from_secs(20), a.send(Some(silent), b"lost")).await.expect("the dial is not bounded");
    assert_eq!(failed.unwrap_err().kind(), ErrorKind::TimedOut);
    a.send(Some(b.local_address()), b"alive").await.unwrap();
    assert_eq!(timeout(Duration::from_secs(5), b_rx.recv()).await.unwrap().unwrap().1, b"alive");
    // one attempt of 2 s without acks
    assert!(start.elapsed() < Duration::from_secs(10), "held up for {:?}", start.elapsed());
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn a_peer_that_never_answers_the_dial_does_not_hold_up_the_next_send() {
    let (_held, silent) = silent_peer().await;
    gives_up_on_the_silent_peer_and_reaches_the_other(&silent).await;
}

/// `getConnection(dest, true)` of 5.2.28 rethrows `ConnectException` and `SSLException` only: a connect that timed out
/// is tried again, here up to 20 times.
#[tokio::test]
async fn a_connect_that_timed_out_is_retried_with_acks() {
    let (_held, silent) = silent_peer().await;
    let (a, _a_rx) = node(true).await;
    a.set_sock_conn_timeout(Duration::from_millis(100));
    let start = Instant::now();
    let failed = timeout(Duration::from_secs(20), a.send(Some(&silent), b"lost")).await.expect("the dial is not bounded");
    assert_eq!(failed.unwrap_err().kind(), ErrorKind::TimedOut);
    assert!(start.elapsed() >= Duration::from_secs(2), "took {:?}", start.elapsed());
    a.stop().await;
}

/// `ConnectException` is rethrown: nothing listens, and no second attempt is made.
#[tokio::test]
async fn a_refused_connect_is_not_retried() {
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dest = address(closed.local_addr().unwrap());
    drop(closed);
    let (a, _a_rx) = node(true).await;
    let start = Instant::now();
    assert_eq!(a.send(Some(&dest), b"lost").await.unwrap_err().kind(), ErrorKind::ConnectionRefused);
    assert!(start.elapsed() < Duration::from_millis(500), "took {:?}", start.elapsed());
    a.stop().await;
}

#[tokio::test]
async fn a_dial_in_flight_does_not_hold_up_a_concurrent_send() {
    let (_held, silent) = silent_peer().await;
    let (a, _a_rx) = node(false).await;
    let (b, mut b_rx) = node(false).await;
    let dialling = tokio::spawn({
        let a = a.clone();
        async move { a.send(Some(&silent), b"lost").await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.send(Some(b.local_address()), b"alive").await.unwrap();
    assert_eq!(timeout(Duration::from_secs(1), b_rx.recv()).await.unwrap().unwrap().1, b"alive");
    assert!(!dialling.is_finished());
    dialling.abort();
    a.stop().await;
    b.stop().await;
}

/// A peer that accepts the connection and then says nothing, as a frozen process: the ack never comes. JGroups waits
/// for it without limit.
#[tokio::test]
async fn a_peer_that_never_acks_is_given_up_on() {
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dest = address(silent.local_addr().unwrap());
    let held = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok(accepted) = silent.accept().await {
            held.push(accepted);
        }
    });
    let (a, _a_rx) = node(true).await;
    let sent = timeout(Duration::from_secs(20), a.send(Some(&dest), b"lost")).await.expect("the wait for the ack is not bounded");
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::TimedOut);
    held.abort();
    a.stop().await;
}

/// The attribute reaches the transport from the XML: here 300 ms.
#[tokio::test]
async fn sock_conn_timeout_of_the_configuration_bounds_the_dial() {
    let (_held, silent) = silent_peer().await;
    let cfg = jgroups::conf::parse(r#"<config><TCP bind_addr="loopback" sock_conn_timeout="300"/></config>"#).unwrap();
    let (tcp, _rx) = Tcp::bind(&TcpConfig::from_protocol_config(&cfg[0]).unwrap()).await.unwrap();
    tcp.set_sock_conn_timeout(sock_conn_timeout(&cfg[0]).unwrap());
    let start = Instant::now();
    let msg = Message::bytes(Some(silent), b"lost".to_vec());
    let failed = timeout(Duration::from_secs(20), tcp.down_message(msg)).await.expect("the dial is not bounded");
    assert_eq!(failed.unwrap_err().kind(), ErrorKind::TimedOut);
    assert!(start.elapsed() < Duration::from_millis(1500), "took {:?}", start.elapsed());
    tcp.stop().await;
}

/// `BaseServer.getConnection` holds its lock while it connects: whoever else wants the same peer meanwhile waits and
/// uses that connection. A second connection would replace the first on the other side, losing what was written to it.
#[tokio::test]
async fn sends_to_a_peer_being_dialled_share_one_connection() {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dest = address(peer.local_addr().unwrap());
    let (a, _a_rx) = node(false).await;
    let sends: Vec<_> = (0u8..8)
        .map(|i| {
            let (a, dest) = (a.clone(), dest.clone());
            tokio::spawn(async move { a.send(Some(&dest), &[i]).await })
        })
        .collect();
    for send in sends {
        send.await.unwrap().unwrap();
    }
    let (first, _) = peer.accept().await.unwrap();
    let (mut first, _write) = first.into_split();
    connection::read_handshake(&mut first).await.unwrap();
    let mut got = Vec::new();
    for _ in 0..8 {
        let frame = timeout(Duration::from_secs(5), connection::read_frame(&mut first)).await;
        got.extend(frame.expect("a message went to another connection").unwrap());
    }
    got.sort_unstable();
    assert_eq!(got, (0u8..8).collect::<Vec<_>>());
    assert!(timeout(Duration::from_millis(200), peer.accept()).await.is_err(), "a second connection was opened");
    a.stop().await;
}

/// Messages waiting for a dial go the way it goes, as those JGroups's bundler holds for one destination: they do not
/// each wait out a timeout of their own.
#[tokio::test]
async fn sends_waiting_for_a_dial_that_fails_fail_with_it() {
    let (_held, silent) = silent_peer().await;
    let (a, _a_rx) = node(false).await;
    let start = Instant::now();
    let sends: Vec<_> = (0..5)
        .map(|_| {
            let (a, silent) = (a.clone(), silent.clone());
            tokio::spawn(async move { a.send(Some(&silent), b"lost").await })
        })
        .collect();
    for send in sends {
        assert_eq!(send.await.unwrap().unwrap_err().kind(), ErrorKind::TimedOut);
    }
    assert!(start.elapsed() < Duration::from_millis(3500), "held up for {:?}", start.elapsed());
    a.stop().await;
}
