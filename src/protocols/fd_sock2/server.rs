//! The connections `FD_SOCK2` watches its neighbour over: what it takes from
//! `upstream/src/org/jgroups/blocks/cs/{NioServer,NioConnection,BaseServer}.java`, used with peer connections.
//!
//! The dialler opens with `bela`, its version (`short`), the size of its server's address (`short`) and that
//! `IpAddress`; then each side sends `[int length][message]` frames. A connection is kept under the server address of
//! the other end, so two members share one; when both dial at once, the one the higher address dialled stays.
//!
//! These sockets are plain TCP whatever the transport's [`SocketFactory`](crate::transport::tcp::socket::SocketFactory)
//! is: `NioServer` asks the factory for channels, and neither JGroups' `DefaultSocketFactory` nor Keycloak's TLS one
//! overrides those, so a Java node listens here in the clear under mTLS too. Anyone who reaches the port can write to
//! it, so what is read from it is bounded: the opening must arrive in [`HANDSHAKE_TIMEOUT`], at most
//! [`MAX_HANDSHAKES`] connections may be opening and [`MAX_CONNECTIONS`] open, and a frame is at most [`MAX_FRAME`],
//! read as it arrives and not allocated from the length it claims. Java has none of these bounds.
//!
//! A connection that was opened and then used by neither end is closed after [`HANDSHAKE_TIMEOUT`]: a member dials to
//! send, so its first frame follows its opening. Once used, a connection is silent for as long as both members live,
//! and nothing tells one whose peer is well from one held open to fill [`MAX_CONNECTIONS`]: those stay. This member's
//! own dials are made however many there are, so its watch over its neighbour does not depend on the strangers'
//! connections.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};

use crate::wire::address::{self, Address};
use crate::wire::stream::WireReader;
use crate::wire::version;

/// `Connection.cookie`.
const COOKIE: [u8; 4] = *b"bela";
/// The largest frame taken. The largest a member sends is a `CONNECT_RSP` with a cluster name of 64 KiB.
const MAX_FRAME: usize = 128 * 1024;
/// How long a new connection has to say who it is, and then to carry its first frame.
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections that have not yet said who they are; one more is closed at once.
const MAX_HANDSHAKES: usize = 64;
/// Open connections, past which none is accepted; a member needs two.
const MAX_CONNECTIONS: usize = 1024;

/// What the connections tell the protocol.
#[derive(Debug)]
pub(super) enum Incoming {
    /// A frame of the peer whose server has this address.
    Frame(Address, Vec<u8>),
    /// The peer closed the connection, or reading it failed. Closing it from this end says nothing.
    Closed(Address),
}

struct Connection {
    id: u64,
    write: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
    reader: AbortHandle,
    /// A frame went over it, either way, or this end dialled it to send one.
    used: bool,
}

impl Connection {
    /// What a sender needs of it.
    fn take_writer(&mut self) -> (u64, Arc<tokio::sync::Mutex<OwnedWriteHalf>>) {
        self.used = true;
        (self.id, self.write.clone())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // a reader that removes its own connection is ending already
        if tokio::task::try_id() != Some(self.reader.id()) {
            self.reader.abort();
        }
    }
}

/// `NioConnection.setSocketOptions`' `SO_LINGER`, on a `TcpSocket` or a `TcpStream`.
macro_rules! set_linger {
    ($socket:expr, $linger:expr) => {
        if $linger.is_some() {
            // deprecated because closing may then block the thread, which is what the configuration asks for
            #[allow(deprecated)]
            $socket.set_linger($linger)?;
        }
    };
}

pub(super) struct Settings {
    pub(super) connect_timeout: Duration,
    pub(super) client_bind_port: u16,
    /// The address and port (`0`: the bound one) peers are told, `BaseServer.localAddress`.
    pub(super) external: Option<(IpAddr, u16)>,
    /// `SO_LINGER` of every connection, dialled or accepted; `None` leaves it off.
    pub(super) linger: Option<Duration>,
    /// How long an accepted connection may stay without a frame; [`HANDSHAKE_TIMEOUT`].
    pub(super) first_frame_timeout: Duration,
}

struct Shared {
    local: Address,
    settings: Settings,
    connections: Mutex<HashMap<Address, Connection>>,
    next_id: AtomicU64,
    /// Held over a dial and over taking an accepted connection, as `BaseServer` holds its lock over both: two ends
    /// dialling each other at once would otherwise each close the connection the other one keeps.
    adding: tokio::sync::Mutex<()>,
    incoming: mpsc::Sender<Incoming>,
}

/// The listening socket and the connections.
pub(super) struct Server {
    shared: Arc<Shared>,
    accept: Mutex<Option<JoinHandle<()>>>,
}

impl Server {
    /// Listens on the first free port of `ports`.
    pub(super) async fn bind(
        ip: IpAddr,
        ports: &[u16],
        settings: Settings,
        incoming: mpsc::Sender<Incoming>,
    ) -> io::Result<Server> {
        let mut last = io::Error::new(io::ErrorKind::AddrInUse, "no port to try");
        for &port in ports {
            match listen(SocketAddr::new(ip, port)) {
                Ok(listener) => {
                    let port = listener.local_addr()?.port();
                    let (ip, port) = match settings.external {
                        Some((ip, external)) => (ip, if external > 0 { external } else { port }),
                        None => (ip, port),
                    };
                    let shared = Arc::new(Shared {
                        local: Address::IpAddress { ip, scope_id: 0, port },
                        settings,
                        connections: Mutex::default(),
                        next_id: AtomicU64::new(0),
                        adding: tokio::sync::Mutex::default(),
                        incoming,
                    });
                    let accept = tokio::spawn(accept(listener, shared.clone()));
                    return Ok(Server { shared, accept: Mutex::new(Some(accept)) });
                }
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// The address the server tells its peers.
    pub(super) fn local_address(&self) -> &Address {
        &self.shared.local
    }

    /// Which connection to `peer` there is: another number is another connection.
    pub(super) fn connection(&self, peer: &Address) -> Option<u64> {
        self.shared.lock().get(peer).map(|c| c.id)
    }

    /// Sends a frame, over the connection to `peer` or a new one, and says which that was; a connection that fails to
    /// take it is dropped.
    pub(super) async fn send(&self, peer: &Address, message: &[u8]) -> io::Result<u64> {
        let shared = &self.shared;
        let existing = shared.lock().get_mut(peer).map(Connection::take_writer);
        let (id, write) = match existing {
            Some(found) => found,
            None => shared.dial(peer).await?,
        };
        let mut frame = Vec::with_capacity(4 + message.len());
        frame.extend_from_slice(&(message.len() as i32).to_be_bytes());
        frame.extend_from_slice(message);
        let written =
            tokio::time::timeout(shared.settings.connect_timeout, async { write.lock().await.write_all(&frame).await })
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
        if written.is_err() {
            shared.remove(peer, id);
        }
        written.map(|()| id)
    }

    /// `closeConnection(addr, false)`.
    pub(super) fn close(&self, peer: &Address) {
        let closed = self.shared.lock().remove(peer);
        drop(closed);
    }

    /// Closes the listening socket, which is free when this returns, and every connection.
    pub(super) async fn stop(&self) {
        let accept = self.accept.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(accept) = accept {
            accept.abort();
            let _ = accept.await;
        }
        let closed = std::mem::take(&mut *self.shared.lock());
        drop(closed);
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<Address, Connection>> {
        self.connections.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Notes that the connection carried a frame.
    fn mark_used(&self, peer: &Address, id: u64) {
        if let Some(c) = self.lock().get_mut(peer).filter(|c| c.id == id) {
            c.used = true;
        }
    }

    /// Forgets the connection if neither end has used it. Whoever sends over it afterwards makes another.
    fn remove_unused(&self, peer: &Address, id: u64) -> bool {
        let mut connections = self.lock();
        let unused = connections.get(peer).is_some_and(|c| c.id == id && !c.used);
        if unused {
            connections.remove(peer);
        }
        unused
    }

    fn remove(&self, peer: &Address, id: u64) {
        let mut connections = self.lock();
        if connections.get(peer).is_some_and(|c| c.id == id) {
            connections.remove(peer);
        }
    }

    async fn dial(self: &Arc<Shared>, peer: &Address) -> io::Result<(u64, Arc<tokio::sync::Mutex<OwnedWriteHalf>>)> {
        let Some(to) = socket_address(peer) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let _adding = self.adding.lock().await;
        // the peer may have dialled while this waited
        if let Some(found) = self.lock().get_mut(peer).map(Connection::take_writer) {
            return Ok(found);
        }
        let connect = async {
            let socket = if to.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
            socket.set_keepalive(true)?;
            if self.settings.client_bind_port != 0 {
                let any: IpAddr =
                    if to.is_ipv4() { Ipv4Addr::UNSPECIFIED.into() } else { Ipv6Addr::UNSPECIFIED.into() };
                socket.bind(SocketAddr::new(any, self.settings.client_bind_port))?;
            }
            set_linger!(socket, self.settings.linger);
            let mut stream = socket.connect(to).await?;
            if stream.local_addr()? == to {
                return Err(io::Error::other("the socket's bind and connect address are the same"));
            }
            stream.set_nodelay(true)?;
            stream.write_all(&opening(&self.local)).await?;
            Ok(stream)
        };
        let stream = tokio::time::timeout(self.settings.connect_timeout, connect)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))?;
        self.add(peer.clone(), stream, true).ok_or_else(|| io::ErrorKind::ConnectionRefused.into())
    }

    /// `BaseServer.addConnection`: keeps `stream` as the connection to `peer` unless there is one and this end's
    /// address is not the lower. Returns the connection that stays.
    fn add(
        self: &Arc<Shared>,
        peer: Address,
        stream: TcpStream,
        dialled: bool,
    ) -> Option<(u64, Arc<tokio::sync::Mutex<OwnedWriteHalf>>)> {
        let mut connections = self.lock();
        let full = connections.len() >= MAX_CONNECTIONS;
        match connections.get_mut(&peer) {
            Some(c) if self.local.compare_to(&peer).is_ge() => {
                return Some(if dialled { c.take_writer() } else { (c.id, c.write.clone()) });
            }
            Some(_) => {}
            None if full && !dialled => return None,
            None => {}
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (read, write) = stream.into_split();
        let write = Arc::new(tokio::sync::Mutex::new(write));
        // the reader takes the lock held here to remove itself, so it finds the entry made
        let reader = tokio::spawn(receive(read, peer.clone(), id, self.clone())).abort_handle();
        let replaced = connections.insert(peer, Connection { id, write: write.clone(), reader, used: dialled });
        drop(connections);
        drop(replaced);
        Some((id, write))
    }
}

/// A server channel of `NioServer`, backlog 50; what it accepts keeps its `SO_KEEPALIVE`.
fn listen(at: SocketAddr) -> io::Result<TcpListener> {
    let socket = if at.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.set_keepalive(true)?;
    socket.bind(at)?;
    socket.listen(50)
}

fn socket_address(address: &Address) -> Option<SocketAddr> {
    match *address {
        Address::IpAddress { ip: IpAddr::V6(ip), scope_id, port } => {
            Some(SocketAddrV6::new(ip, port, 0, scope_id as u32).into())
        }
        Address::IpAddress { ip, port, .. } => Some(SocketAddr::new(ip, port)),
        _ => None,
    }
}

/// `NioConnection.sendLocalAddress`.
fn opening(local: &Address) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + local.serialized_size());
    out.extend_from_slice(&COOKIE);
    out.extend_from_slice(&version::VERSION.to_be_bytes());
    out.extend_from_slice(&(local.serialized_size() as u16).to_be_bytes());
    local.write_to(&mut out);
    out
}

/// `NioConnection.readPeerAddress`.
async fn read_opening(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Address> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    let mut head = [0; 8];
    stream.read_exact(&mut head).await?;
    if head[..4] != COOKIE {
        return Err(bad("wrong cookie"));
    }
    if !version::is_binary_compatible(u16::from_be_bytes([head[4], head[5]]), version::VERSION, true, false) {
        return Err(bad("incompatible version"));
    }
    // an IPv4 or an IPv6 `IpAddress`
    let size = usize::from(u16::from_be_bytes([head[6], head[7]]));
    let mut body = [0; 23];
    if size != 7 && size != 23 {
        return Err(bad("not the size of an IpAddress"));
    }
    stream.read_exact(&mut body[..size]).await?;
    let mut reader = WireReader::new(&body[..size]);
    match address::read_ip_address_body(&mut reader) {
        Ok(peer) if reader.is_empty() => Ok(peer),
        _ => Err(bad("not an IpAddress")),
    }
}

/// `Buffers.readLengthAndData`.
async fn read_frame(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Vec<u8>> {
    let length = stream.read_i32().await?;
    let length = usize::try_from(length).ok().filter(|l| *l <= MAX_FRAME).ok_or(io::ErrorKind::InvalidData)?;
    let mut frame = Vec::new();
    stream.take(length as u64).read_to_end(&mut frame).await?;
    if frame.len() != length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(frame)
}

async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    let pending = Arc::new(Semaphore::new(MAX_HANDSHAKES));
    // dropped with this task, and the openings still being read with it
    let mut openings = JoinSet::new();
    loop {
        while openings.try_join_next().is_some() {}
        let mut stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(_) => {
                // out of descriptors, or a peer that gave up: do not spin
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(permit) = pending.clone().try_acquire_owned() else {
            continue;
        };
        let shared = shared.clone();
        openings.spawn(async move {
            let _permit = permit;
            if let Ok(Ok(peer)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_opening(&mut stream)).await {
                let _ = stream.set_nodelay(true);
                let linger = shared.settings.linger;
                // as `set_nodelay` above: a socket that does not take it is served all the same
                let _ = (|| {
                    set_linger!(stream, linger);
                    io::Result::Ok(())
                })();
                let _adding = shared.adding.lock().await;
                shared.add(peer, stream, false);
            }
        });
    }
}

async fn receive(mut read: OwnedReadHalf, peer: Address, id: u64, shared: Arc<Shared>) {
    let mut first = true;
    loop {
        let frame = {
            let mut frame = std::pin::pin!(read_frame(&mut read));
            let in_time =
                if first { tokio::time::timeout(shared.settings.first_frame_timeout, &mut frame).await.ok() } else { None };
            match in_time {
                Some(frame) => frame,
                // opened and left: nothing is watched over it, so nobody is told
                None if first && shared.remove_unused(&peer, id) => return,
                None => frame.await,
            }
        };
        let Ok(frame) = frame else { break };
        if std::mem::take(&mut first) {
            shared.mark_used(&peer, id);
        }
        if shared.incoming.send(Incoming::Frame(peer.clone(), frame)).await.is_err() {
            return;
        }
    }
    // told before the connection is forgotten: nothing here waits after that
    let _ = shared.incoming.send(Incoming::Closed(peer.clone())).await;
    shared.remove(&peer, id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::ProtocolConfig;
    use crate::protocols::fd_sock2::FdSock2Config;
    use crate::wire::vectors;

    /// `fd_sock2.wire.stream`: what a Java `NioServer` at 127.0.0.1:47801 wrote when it dialled and sent two messages.
    #[tokio::test]
    async fn the_opening_and_the_frames_are_the_jars() {
        let map = vectors::load();
        let stream = &vectors::get(&map, "fd_sock2.wire.stream").bytes;
        let connect = &vectors::get(&map, "fd_sock2.msg.connect").bytes;
        let answer = &vectors::get(&map, "fd_sock2.msg.connect_rsp").bytes;
        let server = Address::ip4(127, 0, 0, 1, 47801);

        let mut read = &stream[..];
        assert_eq!(read_opening(&mut read).await.unwrap(), server);
        assert_eq!(&read_frame(&mut read).await.unwrap(), connect);
        assert_eq!(&read_frame(&mut read).await.unwrap(), answer);
        assert!(read.is_empty());

        let mut ours = opening(&server);
        for message in [connect, answer] {
            ours.extend_from_slice(&(message.len() as i32).to_be_bytes());
            ours.extend_from_slice(message);
        }
        assert_eq!(&ours, stream);
    }

    #[tokio::test]
    async fn an_opening_that_is_not_jgroups_is_an_error() {
        let good = opening(&Address::ip4(127, 0, 0, 1, 1));
        let with = |at: usize, byte: u8| {
            let mut bad = good.clone();
            bad[at] = byte;
            bad
        };
        // cookie, version, sizes that are no IpAddress (0, 65535), an address length of 5, a cut one
        let cases = [with(0, b'x'), with(4, 0), with(7, 0), with(6, 0xff), with(8, 5), good[..10].to_vec(), Vec::new()];
        for case in cases {
            assert!(read_opening(&mut &case[..]).await.is_err(), "{case:?}");
        }
    }

    #[tokio::test]
    async fn a_frame_that_is_negative_oversized_or_cut_short_is_an_error() {
        let claims = |length: i32| length.to_be_bytes().to_vec();
        let oversized = [claims(MAX_FRAME as i32 + 1), vec![0; MAX_FRAME + 1]].concat();
        for case in [claims(-1), claims(i32::MAX), claims(i32::MIN), oversized, claims(8), vec![0, 0]] {
            assert!(read_frame(&mut &case[..]).await.is_err(), "{} bytes", case.len());
        }
    }

    /// With an `external_addr` a server is known by it: that is the address its opening carries, as
    /// `BaseServer.localAddress` gives it, and the one its peer keeps the connection under.
    #[tokio::test]
    async fn a_server_with_an_external_address_tells_its_peers_that_one() {
        for (external_port, told) in [(4711, Some(4711)), (0, None)] {
            let (a, mut from_a) = server().await;
            let (incoming, _rx) = mpsc::channel(8);
            let settings = Settings {
                connect_timeout: Duration::from_secs(5),
                client_bind_port: 0,
                linger: None,
                first_frame_timeout: HANDSHAKE_TIMEOUT,
                external: Some((Ipv4Addr::new(10, 1, 2, 3).into(), external_port)),
            };
            let b = Server::bind(Ipv4Addr::LOCALHOST.into(), &[0], settings, incoming).await.unwrap();
            let Address::IpAddress { ip, port, .. } = *b.local_address() else { panic!("an IP address") };
            assert_eq!(ip, IpAddr::from(Ipv4Addr::new(10, 1, 2, 3)));
            match told {
                Some(told) => assert_eq!(port, told),
                None => assert_ne!(port, 0, "the bound port"),
            }
            b.send(a.local_address(), b"hello").await.unwrap();
            match from_a.recv().await {
                Some(Incoming::Frame(peer, _)) => assert_eq!(&peer, b.local_address()),
                other => panic!("{other:?}"),
            }
            b.stop().await;
            a.stop().await;
        }
    }

    // `NioConnection.setSocketOptions`: `linger >= 0` turns `SO_LINGER` on, at both ends
    #[tokio::test]
    async fn linger_is_set_on_the_dialled_and_the_accepted_connection() {
        let mut cfg = ProtocolConfig::new("FD_SOCK2");
        cfg.attrs.push(("linger".to_string(), "3".to_string()));
        let linger = FdSock2Config::from_protocol_config(&cfg).unwrap().linger_option();
        let bind = || async {
            let (incoming, rx) = mpsc::channel(8);
            let settings = Settings { connect_timeout: Duration::from_secs(5), client_bind_port: 0, external: None, linger, first_frame_timeout: HANDSHAKE_TIMEOUT };
            (Server::bind(Ipv4Addr::LOCALHOST.into(), &[0], settings, incoming).await.unwrap(), rx)
        };
        let ((a, _from_b), (b, mut from_a)) = (bind().await, bind().await);
        a.send(b.local_address(), b"hello").await.unwrap();
        assert!(matches!(from_a.recv().await, Some(Incoming::Frame(..))));
        for (server, peer) in [(&a, b.local_address()), (&b, a.local_address())] {
            let write = server.shared.lock().get(peer).map(|c| c.write.clone()).unwrap();
            assert_eq!(write.lock().await.as_ref().linger().unwrap(), Some(Duration::from_secs(3)));
        }
        a.stop().await;
        b.stop().await;
    }

    async fn server() -> (Server, mpsc::Receiver<Incoming>) {
        server_waiting(HANDSHAKE_TIMEOUT).await
    }

    async fn server_waiting(first_frame_timeout: Duration) -> (Server, mpsc::Receiver<Incoming>) {
        let (incoming, rx) = mpsc::channel(8);
        let settings =
            Settings { connect_timeout: Duration::from_secs(5), client_bind_port: 0, external: None, linger: None, first_frame_timeout };
        (Server::bind(Ipv4Addr::LOCALHOST.into(), &[0], settings, incoming).await.unwrap(), rx)
    }

    /// A length no one can mean closes the connection; the server goes on.
    #[tokio::test]
    async fn a_hostile_peer_is_cut_off_and_the_others_are_served() {
        let (a, mut from) = server().await;
        let to = socket_address(a.local_address()).unwrap();
        let mut hostile = TcpStream::connect(to).await.unwrap();
        hostile.write_all(&opening(&Address::ip4(127, 0, 0, 1, 9))).await.unwrap();
        hostile.write_all(&i32::MAX.to_be_bytes()).await.unwrap();
        assert!(matches!(from.recv().await, Some(Incoming::Closed(_))));
        assert_eq!(hostile.read(&mut [0; 1]).await.unwrap_or(0), 0);

        let (b, _from_b) = server().await;
        b.send(a.local_address(), b"hello").await.unwrap();
        match from.recv().await {
            Some(Incoming::Frame(peer, frame)) => {
                assert_eq!((&peer, &frame[..]), (b.local_address(), &b"hello"[..]))
            }
            other => panic!("{other:?}"),
        }
        a.stop().await;
        b.stop().await;
    }

    /// A connection that was opened and carries nothing is closed and nobody is told; one that carried a frame stays.
    #[tokio::test]
    async fn a_connection_no_one_uses_is_closed_and_a_silent_one_that_was_used_stays() {
        let (a, mut from) = server_waiting(Duration::from_millis(300)).await;
        let to = socket_address(a.local_address()).unwrap();
        let connect = |port, frame: &'static [u8]| async move {
            let mut stream = TcpStream::connect(to).await.unwrap();
            stream.write_all(&[&opening(&Address::ip4(127, 0, 0, 1, port)), frame].concat()).await.unwrap();
            stream
        };
        let mut used = connect(9, &[0, 0, 0, 1, 7]).await;
        assert!(matches!(from.recv().await, Some(Incoming::Frame(..))));
        let mut unused = connect(10, &[]).await;
        assert_eq!(unused.read(&mut [0; 1]).await.unwrap_or(0), 0, "closed");
        // opened before the one that was closed for its silence, and silent since
        assert_eq!(a.shared.lock().keys().cloned().collect::<Vec<_>>(), [Address::ip4(127, 0, 0, 1, 9)]);
        assert!(from.try_recv().is_err(), "the unused one is not reported");

        used.write_all(&[0, 0, 0, 1, 8]).await.unwrap();
        assert!(matches!(from.recv().await, Some(Incoming::Frame(..))));
        a.stop().await;
    }

    /// With all the connections taken a stranger is refused, and this end still dials.
    #[tokio::test]
    async fn a_member_dials_however_many_connections_are_held_open() {
        let (a, mut from_a) = server().await;
        let (b, _from_b) = server().await;
        // one real connection stands for all: what counts is how many entries there are
        b.send(a.local_address(), b"1").await.unwrap();
        assert!(matches!(from_a.recv().await, Some(Incoming::Frame(..))));
        let write = a.shared.lock().get(b.local_address()).map(|c| c.write.clone()).unwrap();
        for n in 1..MAX_CONNECTIONS {
            let reader = tokio::spawn(std::future::pending::<()>()).abort_handle();
            let held = Connection { id: u64::MAX, write: write.clone(), reader, used: true };
            a.shared.lock().insert(Address::ip4(10, 0, (n >> 8) as u8, n as u8, 1), held);
        }
        let mut refused = TcpStream::connect(socket_address(a.local_address()).unwrap()).await.unwrap();
        refused.write_all(&opening(&Address::ip4(127, 0, 0, 1, 9))).await.unwrap();
        assert_eq!(refused.read(&mut [0; 1]).await.unwrap_or(0), 0, "refused");

        let (c, mut from_c) = server().await;
        a.send(c.local_address(), b"2").await.unwrap();
        assert!(matches!(from_c.recv().await, Some(Incoming::Frame(..))));
        for server in [&a, &b, &c] {
            server.stop().await;
        }
    }

    #[tokio::test]
    async fn two_ends_share_one_connection_and_only_the_peers_close_is_told() {
        let (a, mut from_a) = server().await;
        let (b, mut from_b) = server().await;
        a.send(b.local_address(), b"1").await.unwrap();
        assert!(matches!(from_b.recv().await, Some(Incoming::Frame(..))));
        b.send(a.local_address(), b"2").await.unwrap();
        assert!(matches!(from_a.recv().await, Some(Incoming::Frame(..))));
        assert_eq!((a.shared.lock().len(), b.shared.lock().len()), (1, 1));

        a.close(b.local_address());
        assert!(matches!(from_b.recv().await, Some(Incoming::Closed(peer)) if &peer == a.local_address()));
        assert!(from_a.try_recv().is_err(), "the end that closed is not told");
        a.stop().await;
        b.stop().await;
    }

    /// Whether the connections the two hold to each other are the two ends of one TCP connection.
    async fn same_connection(a: &Server, b: &Server) -> bool {
        let half = |from: &Server, to: &Server| from.shared.lock().get(to.local_address()).map(|c| c.write.clone());
        let (Some(x), Some(y)) = (half(a, b), half(b, a)) else {
            return false;
        };
        let (x, y) = (x.lock().await, y.lock().await);
        matches!((x.as_ref().local_addr(), y.as_ref().peer_addr()), (Ok(local), Ok(peer)) if local == peer)
    }

    // two members that watch each other dial at the same time: one connection has to survive at both ends
    #[tokio::test(flavor = "multi_thread")]
    async fn two_ends_that_dial_at_once_keep_the_same_connection() {
        for run in 0..300 {
            let (a, mut from_a) = server().await;
            let (b, mut from_b) = server().await;
            let (a, b) = (Arc::new(a), Arc::new(b));
            let (x, y) = (a.clone(), b.clone());
            let first = tokio::spawn(async move { x.send(y.local_address(), b"1").await });
            let (x, y) = (a.clone(), b.clone());
            let second = tokio::spawn(async move { y.send(x.local_address(), b"2").await });
            let _ = (first.await.unwrap(), second.await.unwrap());
            // a dial returns before the other end has taken the connection: until it has, the two ends may each hold
            // one that is about to be closed, and what is written to it is lost or fails, as in JGroups
            tokio::time::timeout(Duration::from_secs(5), async {
                while !same_connection(&a, &b).await {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("run {run}: the two ends do not settle on one connection"));
            // what was written to the connection that lost may be gone; the one that stays carries on
            assert_eq!((a.shared.lock().len(), b.shared.lock().len()), (1, 1), "run {run}");
            a.send(b.local_address(), b"3").await.unwrap();
            b.send(a.local_address(), b"4").await.unwrap();
            for (end, rx, last) in [("a", &mut from_a, b"4"), ("b", &mut from_b, b"3")] {
                loop {
                    match tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
                        Ok(Some(Incoming::Frame(_, frame))) if frame == last => break,
                        // the connection that lost may be seen to close before the other is accepted
                        Ok(Some(Incoming::Frame(..) | Incoming::Closed(_))) => {}
                        other => panic!("run {run}, {end}: {other:?}"),
                    }
                }
            }
            a.stop().await;
            b.stop().await;
        }
    }

    #[tokio::test]
    async fn the_port_is_free_when_stop_returns() {
        let (a, _rx) = server().await;
        let at = socket_address(a.local_address()).unwrap();
        a.stop().await;
        std::net::TcpListener::bind(at).unwrap();
    }
}
