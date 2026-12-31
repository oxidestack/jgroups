//! A connection its peer closed leaves the connection table, so the next message to that peer goes over a new
//! connection instead of being written into the dead socket. Upstream: `TcpConnection.Receiver.run`'s `finally`
//! calls `notifyConnectionClosed`, and `BaseServer.connectionClosed` removes that connection, and only that one
//! (`removeConnectionIfPresent`).

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use jgroups::transport::tcp::connection::{self, ACK_OK};
use jgroups::transport::tcp::server::TcpServer;
use jgroups::wire::address::Address;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

async fn server(use_acks: bool) -> Arc<TcpServer> {
    let (server, _rx) = TcpServer::bind(Ipv4Addr::LOCALHOST.into(), 0, 0, use_acks, true).await.unwrap();
    server
}

/// A peer driven by hand: a listener and the address it introduces itself with.
async fn raw_peer() -> (TcpListener, Address) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, Address::ip4(127, 0, 0, 1, port))
}

async fn accept(listener: &TcpListener, use_acks: bool) -> (OwnedReadHalf, OwnedWriteHalf) {
    let (stream, _) = timeout(WAIT, listener.accept()).await.expect("no connection was dialled").unwrap();
    let (mut read, mut write) = stream.into_split();
    connection::read_handshake(&mut read).await.unwrap();
    if use_acks {
        connection::write_frame(&mut write, &ACK_OK).await.unwrap();
    }
    (read, write)
}

async fn frame(read: &mut OwnedReadHalf) -> Vec<u8> {
    timeout(WAIT, connection::read_frame(read)).await.expect("no frame arrived").unwrap()
}

/// Waits for the reader to have seen the peer's close; gives up silently so that the caller's own assertion, not this
/// wait, reports what went wrong.
async fn settle(server: &TcpServer, open: usize) {
    for _ in 0..200 {
        if server.num_connections().await == open {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn message_after_the_peer_closed_a_dialled_connection(use_acks: bool) {
    let server = server(use_acks).await;
    let (listener, peer) = raw_peer().await;

    let sender = tokio::spawn({
        let (server, peer) = (server.clone(), peer.clone());
        async move { server.send(Some(&peer), b"first").await }
    });
    let (mut read, write) = accept(&listener, use_acks).await;
    assert_eq!(frame(&mut read).await, b"first");
    sender.await.unwrap().unwrap();
    // The peer's close as this side sees it. The peer's reading half stays open, so that no reset can turn the lost
    // message into a failed write, which the send would retry.
    drop(write);
    settle(&server, 0).await;

    let sender = tokio::spawn({
        let (server, peer) = (server.clone(), peer.clone());
        async move { server.send(Some(&peer), b"second").await }
    });
    let (mut read, _write) = accept(&listener, use_acks).await;
    assert_eq!(frame(&mut read).await, b"second");
    sender.await.unwrap().unwrap();
    assert_eq!(server.num_connections().await, 1);
    server.stop().await;
}

#[tokio::test]
async fn message_after_the_peer_closed_a_dialled_connection_with_acks() {
    message_after_the_peer_closed_a_dialled_connection(true).await;
}

#[tokio::test]
async fn message_after_the_peer_closed_a_dialled_connection_without_acks() {
    message_after_the_peer_closed_a_dialled_connection(false).await;
}

/// Dials `server` and introduces itself as `peer`.
async fn dial(server: &TcpServer, peer: &Address) -> (OwnedReadHalf, OwnedWriteHalf) {
    let Address::IpAddress { ip, port, .. } = server.local_address() else { panic!("not an IpAddress") };
    let (mut read, mut write) = TcpStream::connect((*ip, *port)).await.unwrap().into_split();
    connection::write_handshake(&mut write, peer).await.unwrap();
    timeout(WAIT, connection::read_ack(&mut read)).await.expect("no ack").unwrap();
    (read, write)
}

#[tokio::test]
async fn message_after_the_peer_closed_an_accepted_connection() {
    let server = server(true).await;
    let (listener, peer) = raw_peer().await;

    let (_old_read, write) = dial(&server, &peer).await;
    settle(&server, 1).await;
    drop(write);
    settle(&server, 0).await;

    let sender = tokio::spawn({
        let (server, peer) = (server.clone(), peer.clone());
        async move { server.send(Some(&peer), b"after").await }
    });
    let (mut read, _write) = accept(&listener, true).await;
    assert_eq!(frame(&mut read).await, b"after");
    sender.await.unwrap().unwrap();
    server.stop().await;
}

/// The peer closes as soon as it has acked, which can be before the dialling side has filed the connection: the table
/// must end up empty all the same.
#[tokio::test]
async fn a_connection_closed_right_after_the_ack_does_not_stay_in_the_table() {
    let server = server(true).await;
    for _ in 0..50 {
        let (listener, peer) = raw_peer().await;
        let sender = tokio::spawn({
            let (server, peer) = (server.clone(), peer.clone());
            async move { server.send(Some(&peer), b"x").await }
        });
        drop(accept(&listener, true).await);
        drop(listener);
        let _ = sender.await.unwrap();
        settle(&server, 0).await;
        assert!(!server.connection_established_to(&peer).await);
    }
    server.stop().await;
}

#[tokio::test]
async fn closing_a_replaced_connection_leaves_its_successor() {
    let server = server(true).await;
    // A higher address than the server's, so that its second connection replaces the first ("bigger conn wins").
    let peer = Address::ip4(127, 0, 0, 2, 7800);

    let first = dial(&server, &peer).await;
    settle(&server, 1).await;
    let (mut read, _write) = dial(&server, &peer).await;
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;

    server.send(Some(&peer), b"still here").await.unwrap();
    assert_eq!(frame(&mut read).await, b"still here");
    assert_eq!(server.num_connections().await, 1);
    server.stop().await;
}
