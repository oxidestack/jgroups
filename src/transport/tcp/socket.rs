//! The sockets `TCP` runs on. Port of the seam `upstream/src/org/jgroups/util/SocketFactory.java` gives
//! (`TP.setSocketFactory`, through which `TcpServer` and every `TcpConnection` create their sockets): the transport
//! gets its listener and its connections from a [`SocketFactory`] the application supplies, [`PlainSockets`] (plain
//! TCP) by default. [`JChannelBuilder::socket_factory`](crate::channel::JChannelBuilder::socket_factory) installs
//! one on a channel.
//!
//! Only `TCP`'s stream sockets are here: the datagram and multicast sockets of upstream's interface have no user in
//! this crate.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};

use crate::transport::BoxFuture;

/// The receiving half of a connection.
pub type SocketReader = Box<dyn AsyncRead + Send + Unpin>;
/// The sending half of a connection. The transport flushes it after each frame.
pub type SocketWriter = Box<dyn AsyncWrite + Send + Unpin>;

/// An established connection, its two halves read and written independently. Dropping both closes it.
pub struct Connection {
    /// What the peer sends.
    pub read: SocketReader,
    /// What goes to the peer.
    pub write: SocketWriter,
}

/// What the `TCP` configuration asks of its sockets.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct SocketOptions {
    /// `TCP.tcp_nodelay`: disable Nagle's algorithm.
    pub tcp_nodelay: bool,
    /// `TCP.sock_conn_timeout`: how long a connect may take before it is given up on, without limit when `None`. A
    /// factory of your own applies it to its TCP connect.
    pub connect_timeout: Option<Duration>,
}

/// `BasicTCP.sock_conn_timeout`'s default (`BasicTCP.java:39`).
pub(crate) const SOCK_CONN_TIMEOUT: Duration = Duration::from_millis(2000);

impl SocketOptions {
    /// The options with this `tcp_nodelay`, and `TCP`'s default `sock_conn_timeout`.
    pub fn new(tcp_nodelay: bool) -> SocketOptions {
        SocketOptions { tcp_nodelay, connect_timeout: Some(SOCK_CONN_TIMEOUT) }
    }
}

/// An accepted connection that may still have its handshake to do. The transport awaits it on a task of its own, so
/// a peer that is slow to finish (or never does) holds up no other.
pub type Accepting = BoxFuture<'static, io::Result<Connection>>;

/// A listening socket.
pub trait Listener: Send + Sync {
    /// The address bound to, with the port the system picked when `0` was asked for.
    fn local_addr(&self) -> io::Result<SocketAddr>;
    /// Waits for the next peer. It must not wait for anything that peer sends: that belongs in the [`Accepting`].
    fn accept(&self) -> BoxFuture<'_, io::Result<Accepting>>;
}

/// `org.jgroups.util.SocketFactory`: creates the transport's server socket and its connections.
pub trait SocketFactory: Send + Sync {
    /// Binds a listener. An error for a taken port makes the transport try the next one of its `port_range`.
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Box<dyn Listener>>>;
    /// Connects to `addr`.
    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Connection>>;
}

/// Plain TCP, `DefaultSocketFactory` without an `SSLContext`: what `TCP` uses when the application supplies nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct PlainSockets;

impl SocketFactory for PlainSockets {
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        Box::pin(async move {
            let listener = TcpListener::bind(addr).await?;
            Ok(Box::new(PlainListener { listener, options }) as Box<dyn Listener>)
        })
    }

    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Connection>> {
        Box::pin(async move { Ok(plain(connect_tcp(addr, options).await?)) })
    }
}

struct PlainListener {
    listener: TcpListener,
    options: SocketOptions,
}

impl Listener for PlainListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn accept(&self) -> BoxFuture<'_, io::Result<Accepting>> {
        Box::pin(async move {
            let stream = accept_tcp(&self.listener, self.options).await?;
            Ok(Box::pin(std::future::ready(Ok(plain(stream)))) as Accepting)
        })
    }
}

pub(crate) async fn connect_tcp(addr: SocketAddr, options: SocketOptions) -> io::Result<TcpStream> {
    let connect = TcpStream::connect(addr);
    // `Util.connect(sock, dest, sock_conn_timeout)`, `Util.java`: Java's `Socket.connect` with a timeout
    let stream = match options.connect_timeout {
        Some(limit) => tokio::time::timeout(limit, connect).await.map_err(|_| timed_out("connect timed out"))??,
        None => connect.await?,
    };
    let _ = stream.set_nodelay(options.tcp_nodelay);
    Ok(stream)
}

pub(crate) fn timed_out(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, what)
}

pub(crate) async fn accept_tcp(listener: &TcpListener, options: SocketOptions) -> io::Result<TcpStream> {
    let (stream, _) = listener.accept().await?;
    let _ = stream.set_nodelay(options.tcp_nodelay);
    Ok(stream)
}

/// `TcpStream`'s own halves, which share the socket without a lock.
fn plain(stream: TcpStream) -> Connection {
    let (read, write) = stream.into_split();
    Connection { read: Box::new(read), write: Box::new(write) }
}
