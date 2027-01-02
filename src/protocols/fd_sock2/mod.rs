//! `FD_SOCK2`: failure detection over connections. Port of `upstream/src/org/jgroups/protocols/FD_SOCK2.java`.
//!
//! Every member listens on its transport's port plus `offset` (the first free of `port_range` further ones) and
//! connects to the member after it in the view. When that connection closes, which the system does as soon as a
//! process dies, the member is suspected: a `SUSPECT` goes to the cluster, again every `suspect_msg_interval` until a
//! view is without it, and the first member of the view that is not suspected hands the suspicion to
//! `VERIFY_SUSPECT2` (to `GMS` without it).
//!
//! **The connections are never encrypted and never authenticate the peer**, whatever the transport's
//! [`SocketFactory`](crate::transport::tcp::socket::SocketFactory) does, as in JGroups 5.3.16; see the `server` module for why
//! and for what bounds the reading of them. `SUSPECT` and `UNSUSPECT` are taken from the transport alone, so a peer
//! of this port cannot suspect anyone by sending one. It can still forge the connections the protocol goes by: it
//! learns the cluster's name and a member's address by asking, and by taking the place of a watched member's
//! connection and closing it makes a live member suspected, which `VERIFY_SUSPECT2` then checks over the transport.
//!
//! Needs `TCP`: `SHARED_LOOPBACK` has no IP address to listen on. Not ported: the suspect history and the JMX operations.

mod server;

use crate::conf::bind_addr::StackType;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use self::server::{Incoming, Server, Settings};
use crate::conf::ProtocolConfig;
use crate::protocols::fd_all3::SuspectTarget;
use crate::protocols::gms::ViewListener;
use crate::stack::timer::{TaskHandle, schedule_with_fixed_delay};
use crate::stack::{BoxFuture, BuildError, Event, Protocol};
use crate::transport::Transport;
use crate::wire::address::{self, Address};
use crate::wire::header::{
    FD_SOCK2_CONNECT, FD_SOCK2_CONNECT_RSP, FD_SOCK2_SUSPECT, FD_SOCK2_UNSUSPECT, FdSock2Header, HeaderValue,
};
use crate::wire::ids::{MAGIC_HDR_FD_SOCK2, PROT_ID_FD_SOCK2};
use crate::wire::message::{Message, TRANSIENT_FLAG_DONT_BLOCK};
use crate::wire::stream::{WireError, WireReader, WireResult};

/// The `@Property` attributes of `FD_SOCK2` this port reads, with upstream's defaults.
#[derive(Debug, Clone)]
pub struct FdSock2Config {
    /// `bind_addr`: the interface to listen on; `None` is every one, whatever the transport is bound to, and the server
    /// tells its peers the transport's.
    pub bind_addr: Option<IpAddr>,
    /// `external_addr`: the address the server tells its peers instead of the one it listens on, behind a NAT.
    pub external_addr: Option<IpAddr>,
    /// `external_port`: the port that goes with [`external_addr`](Self::external_addr); `0` is the bound one. It says
    /// nothing without that address, as in JGroups.
    pub external_port: u16,
    /// `linger`: `SO_LINGER` of the connections in seconds, from 0 up; -1, the default, leaves it off.
    pub linger: i32,
    /// `offset`: from the transport's port to the first port tried (default 100).
    pub offset: u32,
    /// `port_range`: how many further ports are tried (default 3).
    pub port_range: u16,
    /// `client_bind_port`: the port dialled from; `0` picks one.
    pub client_bind_port: u16,
    /// `suspect_msg_interval`: how often a `SUSPECT` is repeated (default 5 s).
    pub suspect_msg_interval: Duration,
    /// `connect_timeout`: how long a connection and its answer are waited for (default 1 s).
    pub connect_timeout: Duration,
    /// `min_port`: added to a port that wraps around `max_port` (default 1024).
    pub min_port: u32,
    /// `max_port`: ports wrap around at this one (default 65536).
    pub max_port: u32,
}

impl Default for FdSock2Config {
    fn default() -> FdSock2Config {
        FdSock2Config {
            bind_addr: None,
            external_addr: None,
            external_port: 0,
            linger: -1,
            offset: 100,
            port_range: 3,
            client_bind_port: 0,
            suspect_msg_interval: Duration::from_millis(5000),
            connect_timeout: Duration::from_millis(1000),
            min_port: 1024,
            max_port: 0x1_0000,
        }
    }
}

impl FdSock2Config {
    /// Reads the `FD_SOCK2` element's attributes; an attribute left out keeps its default.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Result<FdSock2Config, BuildError> {
        FdSock2Config::from_protocol_config_in(cfg, StackType::Dual)
    }

    /// [`from_protocol_config`](Self::from_protocol_config) with `bind_addr` looked up in the family of `stack`, the
    /// transport's; one of the other family is left out, as JGroups leaves it out.
    pub(crate) fn from_protocol_config_in(cfg: &ProtocolConfig, stack: StackType) -> Result<FdSock2Config, BuildError> {
        fn read<T: std::str::FromStr>(cfg: &ProtocolConfig, name: &str, into: &mut T) -> Result<(), BuildError> {
            if let Some(v) = cfg.get(name) {
                *into = v.parse().map_err(|_| BuildError(format!("FD_SOCK2: invalid {name}: {v:?}")))?;
            }
            Ok(())
        }
        let mut out = FdSock2Config::default();
        if let Some(v) = cfg.get("bind_addr") {
            let resolved = crate::conf::bind_addr::resolve_in(v, stack);
            out.bind_addr = resolved.map_err(|e| BuildError(format!("FD_SOCK2: {e}")))?;
        }
        if let Some(v) = cfg.get("external_addr") {
            let resolved = crate::conf::bind_addr::resolve_bind_addr(v);
            out.external_addr = Some(resolved.map_err(|e| BuildError(format!("FD_SOCK2: external_addr: {e}")))?);
        }
        read(cfg, "external_port", &mut out.external_port)?;
        read(cfg, "linger", &mut out.linger)?;
        read(cfg, "offset", &mut out.offset)?;
        read(cfg, "port_range", &mut out.port_range)?;
        read(cfg, "client_bind_port", &mut out.client_bind_port)?;
        read(cfg, "min_port", &mut out.min_port)?;
        read(cfg, "max_port", &mut out.max_port)?;
        for (name, into) in
            [("suspect_msg_interval", &mut out.suspect_msg_interval), ("connect_timeout", &mut out.connect_timeout)]
        {
            let mut millis = into.as_millis() as u64;
            read(cfg, name, &mut millis)?;
            *into = Duration::from_millis(millis);
        }
        if out.max_port == 0 {
            return Err(BuildError("FD_SOCK2: max_port is 0".into()));
        }
        Ok(out)
    }

    /// [`linger`](Self::linger) as a socket takes it.
    fn linger_option(&self) -> Option<Duration> {
        u64::try_from(self.linger).ok().map(Duration::from_secs)
    }

    /// `computeBindPorts`: the ports of the member whose transport is on `transport_port`.
    fn ports(&self, transport_port: u16) -> Vec<u16> {
        (0..=u64::from(self.port_range))
            .filter_map(|i| {
                let mut port = (u64::from(transport_port) + u64::from(self.offset) + i) % u64::from(self.max_port);
                if port < u64::from(self.min_port) {
                    port += u64::from(self.min_port);
                }
                u16::try_from(port).ok()
            })
            .collect()
    }
}

/// The member after `member` in `members`, unless that is `member` itself (`Membership.getNext`).
fn next<'a>(members: &'a [Address], member: &Address) -> Option<&'a Address> {
    let at = members.iter().position(|m| m == member)?;
    Some(&members[(at + 1) % members.len()]).filter(|m| *m != member)
}

/// `Membership.getPrevious`.
fn previous<'a>(members: &'a [Address], member: &Address) -> Option<&'a Address> {
    let at = members.iter().position(|m| m == member)?;
    Some(&members[(at + members.len() - 1) % members.len()]).filter(|m| *m != member)
}

/// `FD_SOCK2.PingDest`.
#[derive(Default)]
struct PingDest {
    member: Option<Address>,
    /// The address of its server, once it has answered or while it is asked.
    server: Option<Address>,
    connected: bool,
    /// Who waits for the `CONNECT_RSP`, and the server asked.
    waiting: Option<(Address, oneshot::Sender<()>)>,
}

#[derive(Default)]
struct State {
    cluster: Option<String>,
    shutting_down: bool,
    members: Vec<Address>,
    /// The members less those that could not be reached.
    pingable: Vec<Address>,
    suspected: Vec<Address>,
    /// Those whose `SUSPECT` is repeated, and the task that does it.
    broadcast: Vec<Address>,
    broadcaster: Option<TaskHandle>,
    dest: PingDest,
    /// A try for a member whose address was not known is waiting.
    retrying: bool,
}

impl State {
    fn stop_broadcaster_if_done(&mut self) {
        if self.broadcast.is_empty()
            && let Some(task) = self.broadcaster.take()
        {
            task.stop();
        }
    }
}

/// `FD_SOCK2.Request`.
enum Request {
    ConnectToNext { suspect: Option<Address> },
    Disconnect,
}

/// How trying to connect to a member ended.
enum Attempt {
    Connected,
    /// Its server did not answer on any port: suspect it.
    Failed,
    /// The transport has not learnt its address, which says nothing about whether it lives.
    AddressUnknown,
}

/// What [`Protocol::start`] makes.
struct Running {
    server: Arc<Server>,
    requests: mpsc::UnboundedSender<Request>,
    tasks: [AbortHandle; 2],
}

/// `FD_SOCK2`: watches the next member of the view over a connection and suspects it when that closes.
pub struct FdSock2 {
    local: Address,
    transport: Arc<dyn Transport>,
    config: FdSock2Config,
    state: Mutex<State>,
    running: Mutex<Option<Running>>,
    target: OnceLock<Arc<dyn SuspectTarget>>,
    me: Weak<FdSock2>,
}

impl FdSock2 {
    /// Builds the protocol over `transport`; [`Self::set_suspect_target`] says where suspicions go.
    pub fn new(local: Address, transport: Arc<dyn Transport>, config: FdSock2Config) -> Arc<FdSock2> {
        Arc::new_cyclic(|me| FdSock2 {
            local,
            transport,
            config,
            state: Mutex::default(),
            running: Mutex::default(),
            target: OnceLock::new(),
            me: me.clone(),
        })
    }

    /// Sets what suspicions are reported to; only the first call takes effect.
    pub fn set_suspect_target(&self, target: Arc<dyn SuspectTarget>) {
        let _ = self.target.set(target);
    }

    /// `getActualBindPort`: the port listened on, `0` when not started.
    pub fn actual_bind_port(&self) -> u16 {
        match self.server().map(|s| s.local_address().clone()) {
            Some(Address::IpAddress { port, .. }) => port,
            _ => 0,
        }
    }

    /// The member watched, once connected to.
    pub fn ping_dest(&self) -> Option<Address> {
        let state = self.state();
        state.dest.connected.then(|| state.dest.member.clone()).flatten()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn running(&self) -> MutexGuard<'_, Option<Running>> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn server(&self) -> Option<Arc<Server>> {
        self.running().as_ref().map(|r| r.server.clone())
    }

    fn request(&self, request: Request) {
        if let Some(running) = self.running().as_ref() {
            let _ = running.requests.send(request);
        }
    }

    async fn open(&self) -> Result<(), BuildError> {
        let Address::IpAddress { ip, port, .. } = *self.transport.local_address() else {
            return Err(BuildError("FD_SOCK2 needs a transport with an IP address (TCP)".into()));
        };
        let ports = self.config.ports(port);
        let bound = self.transport.bind_ip().unwrap_or(ip);
        let external = match (self.config.external_addr, self.config.bind_addr) {
            (Some(external), _) => Some((external, self.config.external_port)),
            // listening on every address, the server is still known by one
            (None, None) => Some((bound, 0)),
            (None, Some(_)) => None,
        };
        let listen = self.config.bind_addr.unwrap_or(match bound {
            IpAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
            IpAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
        });
        let settings = Settings {
            connect_timeout: self.config.connect_timeout,
            client_bind_port: self.config.client_bind_port,
            external,
            linger: self.config.linger_option(),
            first_frame_timeout: server::HANDSHAKE_TIMEOUT,
        };
        let (incoming, mut frames) = mpsc::channel(64);
        let server = Server::bind(listen, &ports, settings, incoming)
            .await
            .map_err(|e| BuildError(format!("FD_SOCK2: failed to find an available port in ports {ports:?}: {e}")))?;
        let server = Arc::new(server);
        let (requests, mut queue) = mpsc::unbounded_channel();

        let me = self.me.clone();
        let reading = server.clone();
        let reader = tokio::spawn(async move {
            while let Some(incoming) = frames.recv().await {
                let Some(me) = me.upgrade() else { return };
                match incoming {
                    Incoming::Frame(peer, frame) => me.receive(&reading, &peer, &frame).await,
                    Incoming::Closed(peer) => me.connection_closed(&peer),
                }
            }
        });
        // one request at a time, as `ProcessingQueue` runs them
        let me = self.me.clone();
        let worker = tokio::spawn(async move {
            while let Some(request) = queue.recv().await {
                let Some(me) = me.upgrade() else { return };
                match request {
                    Request::ConnectToNext { suspect } => me.connect_to_next(suspect).await,
                    Request::Disconnect => me.disconnect(),
                }
            }
        });
        let tasks = [reader.abort_handle(), worker.abort_handle()];
        *self.running() = Some(Running { server, requests, tasks });
        Ok(())
    }

    /// `FD_SOCK2.stop()`.
    async fn close(&self) {
        let running = self.running().take();
        if let Some(running) = running {
            running.tasks.iter().for_each(AbortHandle::abort);
            running.server.stop().await;
        }
        let mut state = self.state();
        state.shutting_down = true;
        state.pingable.clear();
        state.suspected.clear();
        state.broadcast.clear();
        state.stop_broadcaster_if_done();
        state.dest = PingDest::default();
    }

    /// `FD_SOCK2.receive(Address, DataInput, int)`: a frame off one of the connections.
    async fn receive(&self, server: &Server, peer: &Address, frame: &[u8]) {
        // what is not an `FD_SOCK2` message is dropped, as upstream logs and drops what it cannot read
        let Ok(header) = decode(frame) else { return };
        match header.kind {
            FD_SOCK2_CONNECT => {
                let answer = FdSock2Header {
                    kind: FD_SOCK2_CONNECT_RSP,
                    mbrs: Vec::new(),
                    cluster: self.state().cluster.clone(),
                    server: Some(self.local.clone()),
                };
                let _ = server.send(peer, &self.frame(answer)).await;
            }
            FD_SOCK2_CONNECT_RSP => {
                let mut state = self.state();
                let matches = state.cluster == header.cluster && header.server == state.dest.member;
                if let Some((asked, answered)) = state.dest.waiting.take()
                    && matches
                {
                    state.dest.server = Some(asked);
                    state.dest.connected = true;
                    let _ = answered.send(());
                }
            }
            // `SUSPECT` and `UNSUSPECT` come over the transport only
            _ => {}
        }
    }

    fn frame(&self, header: FdSock2Header) -> Vec<u8> {
        let mut message = Message::empty(None);
        message.src = Some(self.local.clone());
        message.put_header(PROT_ID_FD_SOCK2, HeaderValue::FdSock2(Box::new(header)));
        let mut out = Vec::with_capacity(message.size());
        message.write_to(&mut out);
        out
    }

    /// `FD_SOCK2.connectionClosed`.
    fn connection_closed(&self, peer: &Address) {
        let suspect = {
            let mut state = self.state();
            if state.shutting_down || state.dest.server.as_ref() != Some(peer) {
                return;
            }
            let Some(member) = state.dest.member.clone() else {
                return;
            };
            state.pingable.retain(|m| *m != member);
            member
        };
        self.request(Request::ConnectToNext { suspect: Some(suspect) });
    }

    /// `FD_SOCK2.connectToNextPingDest`.
    async fn connect_to_next(&self, suspect: Option<Address>) {
        let mut suspects: Vec<Address> = suspect.into_iter().collect();
        loop {
            let member = {
                let state = self.state();
                match next(&state.pingable, &self.local) {
                    Some(member) if state.dest.member.as_ref() != Some(member) => member.clone(),
                    _ => break,
                }
            };
            match self.connect_to(&member).await {
                Attempt::Connected => break,
                Attempt::Failed => {
                    self.state().pingable.retain(|m| *m != member);
                    suspects.push(member);
                }
                Attempt::AddressUnknown => {
                    self.retry_later();
                    break;
                }
            }
        }
        if !suspects.is_empty() {
            self.broadcast_suspects(suspects).await;
        }
    }

    /// Asks for the next member again after `connect_timeout`.
    fn retry_later(&self) {
        if std::mem::replace(&mut self.state().retrying, true) {
            return;
        }
        let me = self.me.clone();
        let after = self.config.connect_timeout;
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            if let Some(me) = me.upgrade() {
                me.state().retrying = false;
                me.request(Request::ConnectToNext { suspect: None });
            }
        });
    }

    /// `FD_SOCK2.connectTo(Address, Membership)`: tries every port the member's server may be on.
    ///
    /// Where JGroups counts a member without a known address as unreachable, its transport has asked the cluster for
    /// the address by then; this crate's does not ask, so such a member is tried again later instead of suspected.
    async fn connect_to(&self, member: &Address) -> Attempt {
        let Some(server) = self.server() else {
            return Attempt::Failed;
        };
        let (old_member, old_server) = {
            let mut state = self.state();
            let old =
                std::mem::replace(&mut state.dest, PingDest { member: Some(member.clone()), ..PingDest::default() });
            (old.member, old.server)
        };
        let Some(Address::IpAddress { ip, scope_id, port }) = self.transport.physical_for(member).await else {
            // nothing is watched now, so a close of the previous connection must not read as a death
            self.state().dest = PingDest::default();
            self.leave(&server, old_member.as_ref(), old_server.as_ref(), None);
            return Attempt::AddressUnknown;
        };
        for port in self.config.ports(port) {
            let at = Address::IpAddress { ip, scope_id, port };
            if !self.connect_at(&server, &at, member).await {
                continue;
            }
            self.leave(&server, old_member.as_ref(), old_server.as_ref(), Some(&at));
            return Attempt::Connected;
        }
        Attempt::Failed
    }

    /// Closes the connection to the member watched until now, unless that member watches this one over it or the
    /// new one is the same connection.
    fn leave(&self, server: &Server, member: Option<&Address>, old: Option<&Address>, new: Option<&Address>) {
        let left = previous(&self.state().members, &self.local).cloned();
        if let (Some(member), Some(old)) = (member, old)
            && Some(member) != left.as_ref()
            && Some(old) != new
        {
            server.close(old);
        }
    }

    /// `FD_SOCK2.connectTo(IpAddress, Address)`: asks the server at `at` whether it is `member`'s.
    async fn connect_at(&self, server: &Server, at: &Address, member: &Address) -> bool {
        let existing = server.connection(at).is_some();
        let connect =
            FdSock2Header { kind: FD_SOCK2_CONNECT, mbrs: Vec::new(), cluster: None, server: Some(member.clone()) };
        let frame = self.frame(connect);
        let mut sent_over = None;
        for again in [true, false] {
            let (answered, answer) = oneshot::channel();
            self.state().dest.waiting = Some((at.clone(), answered));
            let Ok(over) = server.send(at, &frame).await else {
                return false;
            };
            sent_over = Some(over);
            // an error is the answer that did not match
            match tokio::time::timeout(self.config.connect_timeout, answer).await {
                Ok(Ok(())) => return true,
                // the other end dialled at the same time and its connection took the place of the one asked over
                _ if again && server.connection(at) != sent_over => {}
                _ => break,
            }
        }
        // one that took its place was dialled by the other end, which may be using it
        if !existing && server.connection(at) == sent_over {
            server.close(at);
        }
        false
    }

    /// `FD_SOCK2.closeConnectionToPingDest`.
    fn disconnect(&self) {
        let closed = {
            let mut state = self.state();
            if !state.dest.connected {
                return;
            }
            std::mem::take(&mut state.dest).server
        };
        if let (Some(server), Some(at)) = (self.server(), closed) {
            server.close(&at);
        }
    }

    /// A multicast of `FD_SOCK2`'s to the other members, over the transport.
    async fn cast(&self, kind: u8, mbrs: &[Address]) {
        let members = self.state().members.clone();
        for member in members.iter().filter(|m| **m != self.local) {
            let Some(physical) = self.transport.physical_for(member).await else {
                continue;
            };
            let mut message = Message::empty(Some(member.clone()));
            message.src = Some(self.local.clone());
            let header = FdSock2Header { kind, mbrs: mbrs.to_vec(), cluster: None, server: None };
            message.put_header(PROT_ID_FD_SOCK2, HeaderValue::FdSock2(Box::new(header)));
            // `FD_SOCK2.broadcastUnuspectMessage` marks its message, `broadcastSuspectMessage` does not
            if kind == FD_SOCK2_UNSUSPECT {
                message.transient_flags |= TRANSIENT_FLAG_DONT_BLOCK;
            }
            let _ = self.transport.send_wire(Some(&physical), &message).await;
        }
    }

    /// `FD_SOCK2.broadcastSuspectMessage`.
    async fn broadcast_suspects(&self, suspects: Vec<Address>) {
        self.cast(FD_SOCK2_SUSPECT, &suspects).await;
        {
            let mut state = self.state();
            let state = &mut *state;
            for suspect in suspects.iter().filter(|s| state.members.contains(s)) {
                if !state.broadcast.contains(suspect) {
                    state.broadcast.push(suspect.clone());
                }
            }
            if !state.broadcast.is_empty() && state.broadcaster.is_none() {
                let me = self.me.clone();
                let every = self.config.suspect_msg_interval;
                state.broadcaster = Some(schedule_with_fixed_delay(every, every, move || {
                    let me = me.upgrade();
                    async move {
                        let Some(me) = me else { return };
                        let suspects = me.state().broadcast.clone();
                        if !suspects.is_empty() {
                            me.cast(FD_SOCK2_SUSPECT, &suspects).await;
                            me.suspect(suspects).await;
                        }
                    }
                }));
            }
        }
        // a multicast of upstream's comes back to its sender
        self.suspect(suspects).await;
    }

    /// `FD_SOCK2.suspect`: the first member of the view that is not suspected reports the suspects.
    async fn suspect(&self, suspects: Vec<Address>) {
        let report = {
            let mut state = self.state();
            let state = &mut *state;
            for suspect in suspects {
                if suspect != self.local && !state.suspected.contains(&suspect) {
                    state.suspected.push(suspect);
                }
            }
            let first = state.members.iter().find(|m| !state.suspected.contains(m));
            (first == Some(&self.local) && !state.suspected.is_empty()).then(|| state.suspected.clone())
        };
        if let (Some(suspects), Some(target)) = (report, self.target.get()) {
            target.suspect(suspects).await;
        }
    }

    /// `down(Event.UNSUSPECT)`, which `VERIFY_SUSPECT2` sends when a suspect answers: tells the cluster, this member
    /// included.
    pub(crate) async fn broadcast_unsuspect(&self, member: Address) {
        self.cast(FD_SOCK2_UNSUSPECT, std::slice::from_ref(&member)).await;
        self.forget_suspicion(&member);
        self.request(Request::ConnectToNext { suspect: None });
    }

    /// `FD_SOCK2.unsuspect`.
    fn forget_suspicion(&self, member: &Address) {
        let mut state = self.state();
        state.suspected.retain(|m| m != member);
        state.broadcast.retain(|m| m != member);
        state.stop_broadcaster_if_done();
        if !state.pingable.contains(member) {
            state.pingable.push(member.clone());
        }
    }
}

/// A frame of a connection: a message with an `FD_SOCK2` header and nothing of another protocol's, so that a peer of
/// this port reaches no other decoder.
fn decode(frame: &[u8]) -> WireResult<FdSock2Header> {
    let mut reader = WireReader::new(frame);
    let leading = reader.try_read_byte()?;
    reader.try_read_i16()?; // flags
    // `BaseMessage`: 1 is a destination, 2 a source
    if leading & 1 != 0 {
        address::try_read_address(&mut reader)?;
    }
    if leading & 2 != 0 {
        address::try_read_address(&mut reader)?;
    }
    let other = || WireError::Invalid("not an FD_SOCK2 message".into());
    for _ in 0..reader.try_read_i16()? {
        let protocol = reader.try_read_i16()?;
        if reader.try_read_i16()? != MAGIC_HDR_FD_SOCK2 {
            return Err(other());
        }
        let header = crate::wire::header::try_read_header(MAGIC_HDR_FD_SOCK2, &mut reader)?;
        if let (PROT_ID_FD_SOCK2, HeaderValue::FdSock2(header)) = (protocol, header) {
            return Ok(*header);
        }
    }
    Err(other())
}

impl ViewListener for FdSock2 {
    /// `FD_SOCK2.handleView`.
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            {
                let mut state = self.state();
                state.members = members.to_vec();
                state.pingable = members.to_vec();
                state.suspected.retain(|m| members.contains(m));
                state.broadcast.retain(|m| members.contains(m));
                state.stop_broadcaster_if_done();
            }
            self.request(if members.len() < 2 {
                Request::Disconnect
            } else {
                Request::ConnectToNext { suspect: None }
            });
        })
    }
}

impl Protocol for FdSock2 {
    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(PROT_ID_FD_SOCK2).is_none()
    }

    fn passes_down(&self, _msg: &Message) -> bool {
        true
    }

    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            let Some(HeaderValue::FdSock2(header)) = msg.get_header(PROT_ID_FD_SOCK2) else {
                return Some((sender, msg));
            };
            match header.kind {
                FD_SOCK2_SUSPECT => {
                    if let Some(me) = self.me.upgrade() {
                        let suspects = header.mbrs.clone();
                        // off the receive task: verifying sends to the suspect, which may take long to fail
                        tokio::spawn(async move { me.suspect(suspects).await });
                    }
                }
                FD_SOCK2_UNSUSPECT => {
                    header.mbrs.iter().for_each(|m| self.forget_suspicion(m));
                    self.request(Request::ConnectToNext { suspect: None });
                }
                _ => {}
            }
            None
        })
    }

    fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            match event {
                Event::Connect(cluster) => {
                    let mut state = self.state();
                    state.shutting_down = false;
                    state.cluster = Some(cluster.clone());
                }
                Event::Disconnect => {
                    let mut state = self.state();
                    state.shutting_down = true;
                    state.cluster = None;
                }
                Event::ViewChange { .. } => {}
            }
        })
    }

    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        Box::pin(self.open())
    }

    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(self.close())
    }
}

#[cfg(test)]
mod tests;
