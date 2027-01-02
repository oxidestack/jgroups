//! `TcpServer`: binds a listener, accepts and dials connections, and keeps the connection map with
//! upstream's simultaneous-connect winner rule. Port of `upstream/src/org/jgroups/blocks/cs/
//! {BaseServer,TcpBaseServer,TcpServer}.java` — the bits `TCP`/`BasicTCP` actually exercise
//! (`send`, `sendToAll`, `getConnection`, the accept loop's replace/reject decision,
//! `getNumConnections`/`getNumOpenConnections`/`connectionEstablishedTo`).
//!
//! The sockets come from a [`SocketFactory`] (`BaseServer`'s `socket_factory`), plain TCP unless another is given.
//!
//! Not ported: NIO/selector-based variants (`NioServer`/`NioConnection`, not used by the TCP
//! transport) and the `Reaper` (`conn_expire_time`/`reaperInterval`). The bounded send queue of
//! `TcpConnectionNonBlocking` is `outgoing`'s.

use std::collections::HashSet;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::connection;
use super::socket::{
    Accepting, Connection, Listener, PlainSockets, SocketFactory, SocketOptions, SocketReader, SocketWriter, SOCK_CONN_TIMEOUT, timed_out,
};
use crate::util::fast_map::HashMap;
use crate::wire::address::Address;

/// What a dial may take beyond `sock_conn_timeout`: a TLS handshake, then writing this node's address and reading the
/// ack. JGroups waits for a silent peer without limit here, which holds up every sender waiting behind the dial.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// `BasicTCP.peer_addr_read_timeout`'s default.
const PEER_ADDR_READ_TIMEOUT: Duration = Duration::from_millis(1000);

/// How long after a record of a refused connection the next ones from that address are only counted.
const REFUSAL_QUIET: Duration = Duration::from_secs(60);
/// The addresses told apart at a time. It bounds the records too: this many in [`REFUSAL_QUIET`] at most.
const REFUSAL_SOURCES: usize = 64;

/// Which refused connections are logged: one of an address in [`REFUSAL_QUIET`], as `SuppressLog` does for a member.
/// JGroups logs every one (`TcpServer.Acceptor`), and who connects need not be a member.
#[derive(Default)]
struct Refusals {
    /// The port is left out: every attempt has its own.
    sources: Vec<Source>,
    /// Refusals of the addresses the table has no room for, not yet told.
    unlisted: u64,
}

struct Source {
    ip: Option<IpAddr>,
    recorded: Instant,
    /// Refusals since `recorded`.
    repeats: u64,
}

/// What was not logged before the record now due.
#[derive(Debug, PartialEq, Eq)]
struct Unrecorded {
    repeats: u64,
    unlisted: u64,
}

impl Refusals {
    /// `None`: this one is only counted.
    fn admit(&mut self, ip: Option<IpAddr>, now: Instant) -> Option<Unrecorded> {
        let quiet = |s: &Source| now.saturating_duration_since(s.recorded) < REFUSAL_QUIET;
        let new = Source { ip, recorded: now, repeats: 0 };
        let mut repeats = 0;
        if let Some(source) = self.sources.iter_mut().find(|s| s.ip == ip) {
            if quiet(source) {
                source.repeats += 1;
                return None;
            }
            repeats = std::mem::replace(source, new).repeats;
        } else if self.sources.len() < REFUSAL_SOURCES {
            self.sources.push(new);
        } else if let Some(source) = self.sources.iter_mut().find(|s| !quiet(s)) {
            self.unlisted += std::mem::replace(source, new).repeats;
        } else {
            self.unlisted += 1;
            return None;
        }
        Some(Unrecorded { repeats, unlisted: std::mem::take(&mut self.unlisted) })
    }
}

/// Why an accepted connection was given up on, in words fit for a log: nothing a certificate or a key holds.
fn refusal(error: &std::io::Error) -> String {
    #[cfg(feature = "tls")]
    if let Some(reason) = super::tls::certificate_refusal(error) {
        return reason.to_string();
    }
    error.to_string()
}

struct Conn {
    /// Tells this connection from a later one to the same peer, as object identity does upstream.
    id: u64,
    /// Made by this side, and not by the peer.
    dialled: bool,
    write: Arc<Mutex<SocketWriter>>,
    read_task: JoinHandle<()>,
}

/// What a connection reads ahead. A small frame is a length and a body, two reads of the socket without this; a frame
/// larger than it goes past it into its own buffer.
const READ_BUFFER: usize = 64 * 1024;

/// A received frame, delivered in the order each connection's reader task decoded it (no
/// cross-connection ordering guarantee, matching upstream: each `TcpConnection.Receiver` is its
/// own thread).
pub type Received = (Address, Vec<u8>);

/// A frame on its way to the socket: the connection, locked until the frame is out, and how much of it is.
pub(super) struct Write {
    id: u64,
    socket: OwnedMutexGuard<SocketWriter>,
    written: usize,
}

/// How [`TcpServer::try_write`] ended.
pub(super) enum Attempt {
    Done,
    /// The socket took a part; the rest has to follow before anything else.
    Begun(Write),
    /// Nothing was written: there is no connection, or it is in use.
    NotNow,
}

impl Write {
    /// Writes what is left of `frame`. Given up on, it can be called again.
    async fn finish(&mut self, frame: &[u8]) -> std::io::Result<()> {
        while self.written < frame.len() {
            match self.socket.write(&frame[self.written..]).await? {
                0 => return Err(std::io::ErrorKind::WriteZero.into()),
                n => self.written += n,
            }
        }
        self.socket.flush().await
    }
}

/// What [`TcpServer::send_unicast`] writes.
#[derive(Clone, Copy)]
enum Data<'a> {
    /// A frame without its length.
    Plain(&'a [u8]),
    /// One with its length in front.
    Framed(&'a [u8]),
}

/// Why a frame was not sent.
pub(super) struct SendError {
    pub(super) error: std::io::Error,
    /// There was no connection to be had, as opposed to one that broke.
    pub(super) dialling: bool,
}

/// The turn to dial one peer, holding how the last dial ended if it failed.
type DialSlot = Arc<Mutex<Option<std::io::ErrorKind>>>;

/// `TcpServer` (`blocks/cs/TcpServer.java`): the listening socket and the map of connections to peers.
pub struct TcpServer {
    local_addr: Address,
    conns: Mutex<HashMap<Address, Conn>>,
    /// The peers being dialled, one slot each: `connect_to` holds the slot's lock while it dials, and the accept side
    /// counts a peer here as connected, matching upstream's `getConnection`, which installs its (not-yet-connected)
    /// `Connection` into `conns` *before* dialing (`BaseServer.java:326-328`, `replaceConnection` then
    /// `conn.connect(dest)`).
    dialing: std::sync::Mutex<HashMap<Address, DialSlot>>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
    up_tx: mpsc::UnboundedSender<Received>,
    use_acks: bool,
    sockets: Arc<dyn SocketFactory>,
    options: SocketOptions,
    stopped: AtomicBool,
    /// `sock_conn_timeout` in milliseconds, `0` for none.
    sock_conn_timeout: AtomicU64,
    /// `peer_addr_read_timeout` in milliseconds, `0` for none.
    peer_addr_read_timeout: AtomicU64,
    /// `max_length`; 0 for no limit.
    max_length: AtomicUsize,
    log_accept_error: AtomicBool,
    next_id: AtomicU64,
    refusals: std::sync::Mutex<Refusals>,
}

impl TcpServer {
    /// `TcpServer(bind_addr, port)` + `Util.createServerSocket`'s `srv_port..end_port` retry
    /// (`blocks/cs/TcpServer.java:63-73`; `end_port = srv_port + port_range`, `TCP.start()`).
    /// `use_peer_connections` is not a parameter: `TCP.start()` always sets it `true`
    /// (`protocols/TCP.java:127`), so this transport always exchanges the handshake.
    pub async fn bind(
        bind_addr: IpAddr,
        bind_port: u16,
        port_range: u16,
        use_acks: bool,
        tcp_nodelay: bool,
    ) -> std::io::Result<(Arc<TcpServer>, mpsc::UnboundedReceiver<Received>)> {
        TcpServer::bind_with(Arc::new(PlainSockets), bind_addr, bind_port, port_range, use_acks, tcp_nodelay).await
    }

    /// [`bind`](Self::bind) with the listener and every connection made by `sockets`.
    pub async fn bind_with(
        sockets: Arc<dyn SocketFactory>,
        bind_addr: IpAddr,
        bind_port: u16,
        port_range: u16,
        use_acks: bool,
        tcp_nodelay: bool,
    ) -> std::io::Result<(Arc<TcpServer>, mpsc::UnboundedReceiver<Received>)> {
        let options = SocketOptions::new(tcp_nodelay);
        TcpServer::bind_external(sockets, bind_addr, bind_port, port_range, use_acks, options, None).await
    }

    /// `external` is the address and port (`0`: the bound one) peers are told, `BaseServer.localAddress`.
    pub(crate) async fn bind_external(
        sockets: Arc<dyn SocketFactory>,
        bind_addr: IpAddr,
        bind_port: u16,
        port_range: u16,
        use_acks: bool,
        options: SocketOptions,
        external: Option<(IpAddr, u16)>,
    ) -> std::io::Result<(Arc<TcpServer>, mpsc::UnboundedReceiver<Received>)> {
        let listener = bind_with_port_range(sockets.as_ref(), bind_addr, bind_port, port_range, options).await?;
        let actual_port = listener.local_addr()?.port();
        let (ip, port) = match external {
            Some((ip, port)) => (ip, if port > 0 { port } else { actual_port }),
            None => (bind_addr, actual_port),
        };
        let local_addr = Address::IpAddress { ip, scope_id: 0, port };
        let (up_tx, up_rx) = mpsc::unbounded_channel();

        let server = Arc::new(TcpServer {
            local_addr,
            conns: Mutex::new(HashMap::default()),
            dialing: std::sync::Mutex::default(),
            accept_task: Mutex::new(None),
            up_tx,
            use_acks,
            sockets,
            options,
            stopped: AtomicBool::new(false),
            sock_conn_timeout: AtomicU64::new(SOCK_CONN_TIMEOUT.as_millis() as u64),
            peer_addr_read_timeout: AtomicU64::new(PEER_ADDR_READ_TIMEOUT.as_millis() as u64),
            max_length: AtomicUsize::new(0),
            log_accept_error: AtomicBool::new(true),
            next_id: AtomicU64::new(0),
            refusals: std::sync::Mutex::default(),
        });

        let accept_server = server.clone();
        let accept_task = tokio::spawn(async move { accept_server.accept_loop(listener).await });
        *server.accept_task.lock().await = Some(accept_task);

        Ok((server, up_rx))
    }

    /// `BaseServer.socketConnectionTimeout(int)`: how long a connect may take, 2 s unless set; zero for no limit.
    /// Connects made from now on use it.
    pub fn set_sock_conn_timeout(&self, timeout: Duration) {
        self.sock_conn_timeout.store(timeout.as_millis().min(u64::MAX.into()) as u64, Ordering::Relaxed);
    }

    /// `TcpServer.peerAddressReadTimeout(int)`: how long an accepted connection may take to say who it is, 1 s unless
    /// set; zero for no limit. Connections accepted from now on use it.
    pub fn set_peer_addr_read_timeout(&self, timeout: Duration) {
        self.peer_addr_read_timeout.store(timeout.as_millis().min(u64::MAX.into()) as u64, Ordering::Relaxed);
    }

    /// `BaseServer.setMaxLength(int)`: a connection that announces a longer frame is closed; zero, the default, takes any
    /// length. Connections made from now on use it.
    pub fn set_max_length(&self, bytes: usize) {
        self.max_length.store(bytes, Ordering::Relaxed);
    }

    /// `TcpServer.setLogAcceptError(boolean)`: whether a connection that could not be accepted is recorded, as it is
    /// unless set.
    pub fn set_log_accept_error(&self, record: bool) {
        self.log_accept_error.store(record, Ordering::Relaxed);
    }

    fn dialing(&self) -> std::sync::MutexGuard<'_, HashMap<Address, DialSlot>> {
        self.dialing.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The address the server listens on.
    pub fn local_address(&self) -> &Address {
        &self.local_addr
    }

    async fn accept_loop(self: Arc<Self>, listener: Box<dyn Listener>) {
        loop {
            match listener.accept_from().await {
                Ok((accepting, from)) => {
                    let this = self.clone();
                    tokio::spawn(async move { this.handle_accept(accepting, from).await });
                }
                Err(_) if self.stopped.load(Ordering::SeqCst) => break,
                Err(_) => continue, // TcpServer.Acceptor: log and keep accepting
            }
        }
    }

    /// `TcpServer.Acceptor.handleAccept`, `:115-144`: read the handshake, then accept/replace/
    /// reject per `BaseServer`'s "bigger conn wins" rule (`local_addr.compareTo(peer_addr) < 0`,
    /// evaluated with `use_peer_connections` always true for this transport).
    ///
    /// **Lock discipline, and why it matters (found while chasing `ConcurrentConnectTest`
    /// flakiness — see `connect_to`'s and `send_unicast`'s doc comments for the rest of the fix):**
    /// the `conn_exists`/`replace` decision and the ack are computed and sent **without** holding
    /// `self.conns`'s lock; only the final map insert briefly takes it. This mirrors upstream
    /// exactly: `hasConnection`/`compareTo` read a plain `ConcurrentHashMap` (`:121-123`), the ack
    /// send (`:126,134`) happens outside any lock, and only `replaceConnection` is
    /// `synchronized`(`BaseServer.java:346-353`). It has to be this way — not just "close enough" —
    /// because `connect_to` can be blocked *inside* the same lock waiting for exactly the ack this
    /// function is about to send (both peers connecting to each other at once): if this function
    /// held the lock across the ack send too, and the peer's `connect_to` held its own lock across
    /// its own ack-wait, the two nodes deadlock on each other symmetrically. Only the quick,
    /// non-blocking final insert needs mutual exclusion.
    ///
    /// **`conn_exists` also counts an in-flight outbound dial** (`self.dialing`), not just an
    /// already-installed connection. Without this, two peers racing to connect to each other from a
    /// clean slate can each see `conn_exists=false` on their own accept path (because their own
    /// outbound dial hasn't finished yet) and accept unconditionally — and the two nodes can then
    /// converge on *different* physical sockets (each keeping the one it happened to accept first),
    /// silently losing whatever either side writes to the socket the other side abandoned. Upstream
    /// avoids this because `getConnection` installs its (not-yet-connected) `Connection` into
    /// `conns` *before* dialing (`BaseServer.java:326-328`), so a concurrent accept's
    /// `hasConnection` already sees it; `dialing` reproduces that visibility without needing a
    /// placeholder connection object.
    async fn handle_accept(self: Arc<Self>, accepting: Accepting, from: Option<SocketAddr>) {
        // `TcpConnection.readPeerAddress` reads with `peer_addr_read_timeout` as `SO_TIMEOUT`, which bounds a TLS
        // handshake too; here it bounds each of the two as a whole
        let limit = match self.peer_addr_read_timeout.load(Ordering::Relaxed) {
            0 => Duration::MAX,
            millis => Duration::from_millis(millis),
        };
        // a failed TLS handshake ends here: the peer never reaches the connection map
        let Connection { read: mut read_half, write: mut write_half } = match tokio::time::timeout(limit, accepting).await {
            Ok(Ok(connection)) => connection,
            Ok(Err(e)) => return self.refused(from, &e),
            Err(_) => return self.refused(from, &timed_out("the handshake timed out")),
        };
        let peer_addr = match tokio::time::timeout(limit, connection::read_handshake(&mut read_half)).await {
            Ok(Ok(peer_addr)) => peer_addr,
            Ok(Err(e)) => return self.refused(from, &handshake_to_io_error(e)),
            Err(_) => return self.refused(from, &timed_out("the peer did not say who it is")),
        };

        let conn_exists = self.conns.lock().await.contains_key(&peer_addr) || self.dialing().contains_key(&peer_addr);
        let replace = conn_exists && compare_ip_addresses(&self.local_addr, &peer_addr) == std::cmp::Ordering::Less;

        if !conn_exists || replace {
            if self.use_acks && connection::write_frame(&mut write_half, &connection::ACK_OK).await.is_err() {
                return;
            }
            let mut conns = self.conns.lock().await;
            // read under the lock `stop` drains the table with: nothing goes in after it
            if self.stopped.load(Ordering::SeqCst) {
                return;
            }
            let conn = self.new_conn(peer_addr.clone(), false, read_half, Arc::new(Mutex::new(write_half)));
            if let Some(old_conn) = conns.insert(peer_addr, conn) {
                old_conn.read_task.abort();
            }
        }
        // else both halves drop here, which closes the rejected socket without an answer
    }

    /// `TcpServer.Acceptor`'s `AcceptError` warning. A peer that closes without a word, as a port probe does, is no
    /// warning, as JGroups's receiver has it.
    fn refused(&self, from: Option<SocketAddr>, error: &std::io::Error) {
        use std::io::ErrorKind::{ConnectionReset, UnexpectedEof};
        let level = if matches!(error.kind(), ConnectionReset | UnexpectedEof) { log::Level::Trace } else { log::Level::Warn };
        let silenced = level == log::Level::Warn && !self.log_accept_error.load(Ordering::Relaxed);
        if silenced || !log::log_enabled!(level) {
            return;
        }
        // probes are traced, every one, and do not use up a warning's turn
        let due = match level {
            log::Level::Warn => {
                self.refusals.lock().unwrap_or_else(|e| e.into_inner()).admit(from.map(|a| a.ip()), Instant::now())
            }
            _ => Some(Unrecorded { repeats: 0, unlisted: 0 }),
        };
        let Some(Unrecorded { repeats, unlisted }) = due else { return };
        let peer = from.map_or_else(|| "unknown".to_string(), |a| a.to_string());
        let Ok(local) = to_socket_addr(&self.local_addr) else { return };
        let mut record = format!("JGRP000006: {local}: failed accepting connection from peer {peer}: {}", refusal(error));
        if repeats > 0 {
            record += &format!(" ({repeats} more from this address since its last record)");
        }
        if unlisted > 0 {
            record += &format!(" ({unlisted} from other addresses were not logged)");
        }
        log::log!(level, "{record}");
    }

    /// A connection with its reader (`TcpConnection.Receiver.run`). However the reading ends, the reader removes its
    /// own connection from the table, as the `finally` there does through `BaseServer.connectionClosed`. Call it with
    /// `self.conns` locked and insert the result before unlocking: a peer that closes at once must find it there.
    fn new_conn(self: &Arc<Self>, peer: Address, dialled: bool, read_half: SocketReader, write: Arc<Mutex<SocketWriter>>) -> Conn {
        // wrapped only now: the handshake is read unbuffered, so no byte of it is held here
        let mut read_half = BufReader::with_capacity(READ_BUFFER, read_half);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let server = self.clone();
        let max_length = self.max_length.load(Ordering::Relaxed);
        let read_task = tokio::spawn(async move {
            loop {
                match connection::read_frame_within(&mut read_half, max_length).await {
                    Ok(bytes) => {
                        if server.up_tx.send((peer.clone(), bytes)).is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        if error.get_ref().is_some_and(|e| e.is::<connection::TooLong>()) {
                            let from = to_socket_addr(&peer).map_or_else(|_| "unknown".to_string(), |a| a.to_string());
                            log::warn!("the connection to {from} is closed: {error}");
                        }
                        break;
                    }
                }
            }
            // Dropping the entry closes the write half; its `read_task` handle is this task, so it is not aborted.
            drop(server.take_connection(&peer, id).await);
        });
        Conn { id, dialled, write, read_task }
    }

    /// `BaseServer.getConnection(Address)`, `:317-344`: reuse an existing connection or dial one.
    /// One dial to a peer at a time, as upstream's `getConnection` holds its lock across `conn.connect(dest)`: a second
    /// connection to a peer replaces the first there and loses what was written to it. Unlike upstream's, the lock is
    /// one peer's, so a dial delays no one else. Those waiting for a dial that fails fail with it, as the messages
    /// JGroups's bundler holds for one destination do. Neither the dial nor the ack wait holds `self.conns`'s lock:
    /// see `handle_accept`'s doc comment for why that is required.
    async fn connect_to(self: &Arc<Self>, dest: &Address) -> std::io::Result<(u64, Arc<Mutex<SocketWriter>>)> {
        if let Some(c) = self.conns.lock().await.get(dest) {
            return Ok((c.id, c.write.clone()));
        }
        let dialing = Dialing::join(self, dest);
        let mut failed = dialing.slot.lock().await;
        if let Some(c) = self.conns.lock().await.get(dest) {
            return Ok((c.id, c.write.clone()));
        }
        if let Some(kind) = *failed {
            return Err(std::io::Error::new(kind, "the dial this send waited for failed"));
        }
        let opened = self.open(dest).await;
        if let Err(e) = &opened {
            *failed = Some(e.kind());
            // who asks from now on dials anew
            dialing.remove();
        }
        opened
    }

    /// `TcpConnection.connect` and the start of its reader.
    async fn open(self: &Arc<Self>, dest: &Address) -> std::io::Result<(u64, Arc<Mutex<SocketWriter>>)> {
        let sock_addr = to_socket_addr(dest)?;
        let Connection { read: mut read_half, write: mut write_half } = self.dial(sock_addr).await?;

        let handshake = async {
            connection::write_handshake(&mut write_half, &self.local_addr).await?;
            if self.use_acks {
                connection::read_ack(&mut read_half).await?;
            }
            Ok(())
        };
        tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .map_err(|_| timed_out("the peer did not answer the connection handshake"))?
            .map_err(handshake_to_io_error)?;

        let mut conns = self.conns.lock().await;
        // as in `handle_accept`: a send under way when the server stopped leaves no connection
        if self.stopped.load(Ordering::SeqCst) {
            return Err(std::io::ErrorKind::NotConnected.into());
        }
        if let Some(existing) = conns.get(dest) {
            // The accept side installed a connection for this peer while this dial was in flight
            // (it saw `conn_exists=true` via `dialing` and decided *not* to replace, i.e. this
            // node's own dial is the rule's winner) — keep the existing one rather than adding a
            // second, redundant connection.
            return Ok((existing.id, existing.write.clone()));
        }
        let write = Arc::new(Mutex::new(write_half));
        let conn = self.new_conn(dest.clone(), true, read_half, write.clone());
        let id = conn.id;
        conns.insert(dest.clone(), conn);
        Ok((id, write))
    }

    /// The factory's connect, bounded here too: a factory of the application's may not apply `connect_timeout`.
    async fn dial(&self, addr: SocketAddr) -> std::io::Result<Connection> {
        let millis = self.sock_conn_timeout.load(Ordering::Relaxed);
        let connect_timeout = (millis > 0).then(|| Duration::from_millis(millis));
        let connect = self.sockets.connect(addr, SocketOptions { connect_timeout, ..self.options });
        match connect_timeout {
            Some(limit) => tokio::time::timeout(limit.saturating_add(HANDSHAKE_TIMEOUT), connect)
                .await
                .map_err(|_| timed_out("connect timed out"))?,
            None => connect.await,
        }
    }

    /// `BaseServer.send(Address, byte[], int, int)`, `:222-246`. The retry-on-failure loop mirrors
    /// `send`'s own `getConnection(dest, use_acks)` (`use_acks` doubles as the retry flag,
    /// `BaseServer.java:239`) plus `getConnection(dest, true)`'s do-while-until-connected loop
    /// (`:297-314`) — needed for exactly the scenario `ConcurrentConnectTest` guards against
    /// (JGRP-2684): when two peers connect to each other at the same moment, one side's *own*
    /// outbound attempt can find an already-"connected" entry (installed a moment earlier by its
    /// own accept-side, unconditionally, because nothing existed yet) that turns out to be the
    /// direction the *other* peer's comparison rule discards — that entry's write then fails once
    /// the other side closes its half, and retrying (which re-dials, since the dead entry was just
    /// removed) is what upstream relies on to converge on the winning connection rather than losing
    /// the message. Without `use_acks`, a single failed send is reported to the caller as-is,
    /// matching upstream's non-retrying fast path.
    ///
    /// A peer that is not there is not tried again: `getConnection(dest, true)` rethrows `ConnectException`,
    /// `SocketTimeoutException` and `SSLException` (`BaseServer.java:324-326`). A dial runs on the sender's task, so it
    /// delays what that task sends after it by up to `sock_conn_timeout`, as a dial on JGroups's bundler thread does;
    /// other tasks' sends go on.
    pub async fn send(self: &Arc<Self>, dest: Option<&Address>, data: &[u8]) -> std::io::Result<()> {
        match dest {
            None => {
                self.send_to_all(data).await;
                Ok(())
            }
            Some(d) if *d == self.local_addr => {
                let _ = self.up_tx.send((d.clone(), data.to_vec()));
                Ok(())
            }
            Some(d) => self.send_unicast(d, Data::Plain(data)).await.map_err(|e| e.error),
        }
    }

    async fn send_unicast(self: &Arc<Self>, dest: &Address, data: Data<'_>) -> Result<(), SendError> {
        let max_attempts = if self.use_acks { 20 } else { 1 };
        let mut last_err = None;
        for attempt in 0..max_attempts {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis((attempt as u64 * 5).min(100))).await;
            }
            let (id, write) = match self.connect_to(dest).await {
                Ok(c) => c,
                Err(error) if ends_the_send(error.kind()) => return Err(SendError { error, dialling: true }),
                Err(error) => {
                    last_err = Some(SendError { error, dialling: true });
                    continue;
                }
            };
            let socket = write.lock_owned().await;
            let mut write = Write { id, socket, written: 0 };
            let sent = match data {
                Data::Plain(data) => connection::write_frame(&mut *write.socket, data).await,
                Data::Framed(frame) => write.finish(frame).await,
            };
            match sent {
                Ok(()) => return Ok(()),
                Err(error) => {
                    drop(write);
                    self.remove_connection(dest, id).await;
                    last_err = Some(SendError { error, dialling: false });
                }
            }
        }
        Err(last_err.unwrap_or_else(|| SendError { error: std::io::Error::other("send failed with no recorded error"), dialling: false }))
    }

    /// Writes a frame, its length in front, as far as the open connection takes it at once. An error is left for
    /// [`send_frame`](Self::send_frame) to meet again and deal with.
    pub(super) fn try_write(&self, dest: &Address, frame: &[u8]) -> Attempt {
        let Ok(conns) = self.conns.try_lock() else { return Attempt::NotNow };
        let Some((id, socket)) = conns.get(dest).and_then(|c| Some((c.id, c.write.clone().try_lock_owned().ok()?))) else {
            return Attempt::NotNow;
        };
        drop(conns);
        let mut write = Write { id, socket, written: 0 };
        let mut context = Context::from_waker(Waker::noop());
        let done = matches!(pin!(write.finish(frame)).poll(&mut context), Poll::Ready(Ok(())));
        if done { Attempt::Done } else { Attempt::Begun(write) }
    }

    /// Sends a frame, its length in front, or the rest of it when `begun`; on a new connection all of it. Dials and
    /// tries again as [`send`](Self::send) does.
    pub(super) async fn send_frame(self: &Arc<Self>, dest: &Address, frame: &[u8], begun: Option<Write>) -> Result<(), SendError> {
        if let Some(mut write) = begun {
            let Err(error) = write.finish(frame).await else { return Ok(()) };
            let id = write.id;
            drop(write);
            self.remove_connection(dest, id).await;
            if !self.use_acks {
                return Err(SendError { error, dialling: false });
            }
        }
        self.send_unicast(dest, Data::Framed(frame)).await
    }

    /// The connection to `dest`, if there is one.
    pub(super) async fn connection_id(&self, dest: &Address) -> Option<u64> {
        self.conns.lock().await.get(dest).map(|c| c.id)
    }

    /// The connection to `dest`, if there is one and this side dialled it.
    pub(super) async fn dialled_connection(&self, dest: &Address) -> Option<u64> {
        self.conns.lock().await.get(dest).filter(|c| c.dialled).map(|c| c.id)
    }

    /// The connection to `dest`, if there is one and nothing is being written on it; nothing will be while the guard is
    /// held.
    pub(super) async fn quiet_connection(&self, dest: &Address) -> Option<(u64, OwnedMutexGuard<SocketWriter>)> {
        let conns = self.conns.lock().await;
        let conn = conns.get(dest)?;
        Some((conn.id, conn.write.clone().try_lock_owned().ok()?))
    }

    /// `BaseServer.retainAll`: closes the connections to peers not in `peers`.
    pub(crate) async fn retain(&self, peers: &HashSet<Address>) {
        self.conns.lock().await.retain(|peer, conn| {
            let stays = peers.contains(peer);
            if !stays {
                conn.read_task.abort();
            }
            stays
        });
    }

    /// `BaseServer.sendToAll(byte[], int, int)`, `:504-516` — `BasicTCP`'s multicast-as-N-unicasts
    /// (`BasicTCP.java:82`, cited by `TP.java:1037` `multicast=dest==null`).
    pub async fn send_to_all(self: &Arc<Self>, data: &[u8]) {
        let targets: Vec<(Address, u64, Arc<Mutex<SocketWriter>>)> = {
            let conns = self.conns.lock().await;
            conns.iter().map(|(k, v)| (k.clone(), v.id, v.write.clone())).collect()
        };
        for (dest, id, write) in targets {
            let mut w = write.lock().await;
            if connection::write_frame(&mut *w, data).await.is_err() {
                drop(w);
                self.remove_connection(&dest, id).await;
            }
        }
    }

    pub(super) async fn remove_connection(&self, addr: &Address, id: u64) {
        if let Some(conn) = self.take_connection(addr, id).await {
            conn.read_task.abort();
        }
    }

    /// `BaseServer.removeConnectionIfPresent`: takes the entry for `addr` only if it is still the connection `id`, so
    /// that a dead connection never takes its successor with it.
    async fn take_connection(&self, addr: &Address, id: u64) -> Option<Conn> {
        let mut conns = self.conns.lock().await;
        if conns.get(addr)?.id != id {
            return None;
        }
        conns.remove(addr)
    }

    /// `BaseServer.getNumConnections()`, `:130-132`.
    pub async fn num_connections(&self) -> usize {
        self.conns.lock().await.len()
    }

    /// `BaseServer.getNumOpenConnections()`, `:134-141`. A connection leaves this port's map as soon as its reader ends
    /// or a send on it fails, so "open" and "present" coincide here — unlike upstream, which can hold a
    /// closed-but-not-yet-reaped `Connection` object.
    pub async fn num_open_connections(&self) -> usize {
        self.num_connections().await
    }

    /// `ServerUnitTest.connectionEstablished`/`BaseServer.connectionEstablishedTo`.
    pub async fn connection_established_to(&self, addr: &Address) -> bool {
        self.conns.lock().await.contains_key(addr)
    }

    /// Stops accepting and closes every connection.
    pub async fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(task) = self.accept_task.lock().await.take() {
            task.abort();
        }
        let mut conns = self.conns.lock().await;
        for (_, conn) in conns.drain() {
            conn.read_task.abort();
        }
    }
}

/// One sender's place in the dial to `dest`.
struct Dialing<'a> {
    server: &'a TcpServer,
    dest: &'a Address,
    slot: DialSlot,
}

impl<'a> Dialing<'a> {
    fn join(server: &'a TcpServer, dest: &'a Address) -> Dialing<'a> {
        let slot = server.dialing().entry(dest.clone()).or_default().clone();
        Dialing { server, dest, slot }
    }

    fn remove(&self) {
        let mut dialing = self.server.dialing();
        if dialing.get(self.dest).is_some_and(|slot| Arc::ptr_eq(slot, &self.slot)) {
            dialing.remove(self.dest);
        }
    }
}

impl Drop for Dialing<'_> {
    fn drop(&mut self) {
        let mut dialing = self.server.dialing();
        // the last one out: the map's reference and this one are all that is left
        if Arc::strong_count(&self.slot) == 2 && dialing.get(self.dest).is_some_and(|slot| Arc::ptr_eq(slot, &self.slot)) {
            dialing.remove(self.dest);
        }
    }
}

async fn bind_with_port_range(
    sockets: &dyn SocketFactory,
    bind_addr: IpAddr,
    port: u16,
    port_range: u16,
    options: SocketOptions,
) -> std::io::Result<Box<dyn Listener>> {
    let end = port.saturating_add(port_range);
    let mut p = port;
    loop {
        let result = sockets.bind(SocketAddr::new(bind_addr, p), options).await;
        if result.is_ok() || p >= end || port == 0 {
            return result;
        }
        p += 1;
    }
}

fn to_socket_addr(addr: &Address) -> std::io::Result<SocketAddr> {
    match addr {
        Address::IpAddress { ip, port, .. } => Ok(SocketAddr::new(*ip, *port)),
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("cannot dial a non-IpAddress destination: {other:?}"),
        )),
    }
}

/// The failed dials `getConnection(dest, true)` does not repeat; `InvalidData` is how rustls reports what Java throws as
/// `SSLException`.
fn ends_the_send(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind::{ConnectionRefused, InvalidData, TimedOut};
    matches!(kind, TimedOut | ConnectionRefused | InvalidData)
}

fn handshake_to_io_error(e: connection::HandshakeError) -> std::io::Error {
    match e {
        connection::HandshakeError::Io(io) => io,
        other => std::io::Error::other(other.to_string()),
    }
}

/// `IpAddress.compareTo`, `stack/IpAddress.java:103-119`: compares `InetAddress.hashCode()` first,
/// then port. For an `Inet4Address`, `hashCode()` is exactly the address's 32-bit big-endian value
/// (JDK's `Inet4Address` holds the raw int and returns it verbatim), so comparing that is
/// equivalent to comparing the numeric IPv4 address — reproduced exactly. For IPv6, JDK computes a
/// folded hash over the 16 address bytes that this port does not reproduce bit-for-bit; comparing
/// the raw bytes directly is used instead, which agrees with the JDK hash's *ordering* in every
/// case this crate's IPv4-loopback-only test surface reaches, but is a documented divergence for a
/// real IPv6 deployment (worth revisiting if IPv6 conformance is ever needed).
fn compare_ip_addresses(a: &Address, b: &Address) -> std::cmp::Ordering {
    match (a, b) {
        (Address::IpAddress { ip: IpAddr::V4(a4), port: pa, .. }, Address::IpAddress { ip: IpAddr::V4(b4), port: pb, .. }) => {
            u32::from(*a4).cmp(&u32::from(*b4)).then(pa.cmp(pb))
        }
        (Address::IpAddress { ip: ia, port: pa, .. }, Address::IpAddress { ip: ib, port: pb, .. }) => {
            ip_bytes(ia).cmp(&ip_bytes(ib)).then(pa.cmp(pb))
        }
        _ => std::cmp::Ordering::Equal, // out of scope: a non-IpAddress never reaches this comparison
    }
}

fn ip_bytes(ip: &IpAddr) -> Vec<u8> {
    match ip {
        IpAddr::V4(a) => a.octets().to_vec(),
        IpAddr::V6(a) => a.octets().to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn due(repeats: u64, unlisted: u64) -> Option<Unrecorded> {
        Some(Unrecorded { repeats, unlisted })
    }

    fn peer(n: usize) -> Option<IpAddr> {
        Some(IpAddr::from([10, 0, (n >> 8) as u8, n as u8]))
    }

    #[test]
    fn an_address_is_recorded_once_in_the_quiet_time() {
        let (mut refusals, start) = (Refusals::default(), Instant::now());
        assert_eq!(refusals.admit(peer(1), start), due(0, 0));
        for _ in 0..1000 {
            assert_eq!(refusals.admit(peer(1), start + REFUSAL_QUIET / 2), None);
        }
        assert_eq!(refusals.admit(peer(2), start), due(0, 0), "another address has its own turn");
        assert_eq!(refusals.admit(peer(1), start + REFUSAL_QUIET), due(1000, 0));
        assert_eq!(refusals.admit(peer(1), start + 2 * REFUSAL_QUIET), due(0, 0));
    }

    #[test]
    fn more_addresses_than_the_table_holds_are_counted() {
        let (mut refusals, start) = (Refusals::default(), Instant::now());
        for n in 0..REFUSAL_SOURCES {
            assert_eq!(refusals.admit(peer(n), start), due(0, 0));
        }
        assert_eq!(refusals.admit(peer(0), start), None);
        for n in 0..1000 {
            assert_eq!(refusals.admit(peer(REFUSAL_SOURCES + n), start), None);
        }
        assert_eq!(refusals.sources.len(), REFUSAL_SOURCES);
        // the first entry to have had its quiet time makes room; what it had counted goes with the others
        assert_eq!(refusals.admit(peer(5000), start + REFUSAL_QUIET), due(0, 1001));
        assert_eq!(refusals.sources.len(), REFUSAL_SOURCES);
    }

    fn v4(a: u8, b: u8, c: u8, d: u8, port: u16) -> Address {
        Address::ip4(a, b, c, d, port)
    }

    #[test]
    fn compare_by_numeric_address_then_port() {
        assert_eq!(compare_ip_addresses(&v4(10, 0, 0, 1, 100), &v4(10, 0, 0, 2, 50)), std::cmp::Ordering::Less);
        assert_eq!(compare_ip_addresses(&v4(10, 0, 0, 5, 100), &v4(10, 0, 0, 5, 200)), std::cmp::Ordering::Less);
        assert_eq!(compare_ip_addresses(&v4(10, 0, 0, 5, 100), &v4(10, 0, 0, 5, 100)), std::cmp::Ordering::Equal);
    }

    #[tokio::test]
    async fn binds_an_ephemeral_port_and_reports_local_address() {
        let (server, _rx) = TcpServer::bind("127.0.0.1".parse().unwrap(), 0, 0, true, true).await.unwrap();
        match server.local_address() {
            Address::IpAddress { port, .. } => assert_ne!(*port, 0),
            other => panic!("expected an IpAddress, got {other:?}"),
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn port_range_retries_next_port_when_first_is_taken() {
        // Reserve three *specific* consecutive ports with plain std listeners, kept alive for the
        // whole test, and leave the fourth free — rather than relying on "the port after an
        // ephemeral bind is free", which races other `#[tokio::test]`s' own ephemeral (port 0)
        // binds under `cargo test`'s default parallelism (OS ephemeral allocation tends to be
        // sequential, so two unrelated tests can easily be handed adjacent ports at once). Explicit
        // reservation makes every port in play deterministic.
        // Retried (reservation *and* the final bind) because any of these ports can race another
        // concurrently-running test's own ephemeral bind for the exact same number; on a clash,
        // release everything and try a fresh base_port rather than failing the test outright — a
        // handful of attempts is enough to make that residual OS-level race a non-issue in
        // practice, without weakening what the test actually checks (retry logic still lands on
        // the specific unreserved port, `base_port + 3`, every time it runs to completion).
        let (_taken0, _taken1, _taken2, second, second_port, base_port) = 'attempts: {
            let mut last_err = None;
            for _ in 0..20 {
                let taken0 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let base_port = taken0.local_addr().unwrap().port();
                let (taken1, taken2) = match (
                    std::net::TcpListener::bind(("127.0.0.1", base_port + 1)),
                    std::net::TcpListener::bind(("127.0.0.1", base_port + 2)),
                ) {
                    (Ok(t1), Ok(t2)) => (t1, t2),
                    _ => continue,
                };
                // base_port + 3 intentionally left unreserved.
                match TcpServer::bind("127.0.0.1".parse().unwrap(), base_port, 3, true, true).await {
                    Ok((second, _rx2)) => {
                        let second_port = match second.local_address() {
                            Address::IpAddress { port, .. } => *port,
                            _ => unreachable!(),
                        };
                        break 'attempts (taken0, taken1, taken2, second, second_port, base_port);
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            panic!("could not complete the port-range test after 20 attempts: {last_err:?}");
        };
        assert_eq!(second_port, base_port + 3);
        drop((_taken0, _taken1, _taken2));
        second.stop().await;
    }
}
