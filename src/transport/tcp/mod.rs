//! `Tcp`: wires `transport::tp`'s send/loopback decision and `server::TcpServer`'s socket layer
//! together behind the shape of `upstream/src/org/jgroups/protocols/{TP,BasicTCP,TCP}.java`'s
//! `down(Message)`/`receive(...)`.
//!
//! **Async, not the synchronous `stack::Protocol` trait.** `Protocol::down_message`/`up_message`
//! are `&mut self` and synchronous (see `stack/mod.rs`'s doc comment on why); actually sending a
//! `Message` means writing to a `tokio::net::TcpStream`, which is asynchronous. Bridging the two
//! (e.g. `Tcp` running its socket I/O on a background task and talking to the synchronous trait
//! through channels) would buy nothing: the protocols above it run in the async
//! `stack::AsyncProtocolStack`, and `Tcp` is the transport boundary below that chain, not a member
//! of it. So `Tcp` exposes its natural async API directly (`down_message`/`recv`).

pub mod connection;
mod outgoing;
pub mod server;
pub mod socket;
#[cfg(feature = "tls")]
pub mod tls;

use crate::conf::bind_addr::StackType;
use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::conf::ProtocolConfig;
use crate::util::expiry_cache::ExpiryCache;
use crate::util::lazy_removal_cache::LazyRemovalCache;
use crate::util::lock::Mutex;
use crate::transport::bundler::TransportHeader;
use crate::transport::tp;
use crate::transport::{AddressFinder, BoxFuture, Transport};
use crate::wire::address::Address;
use crate::wire::header::{HeaderValue, TpHeader};
use crate::wire::ids::PROT_ID_TP;
use crate::wire::message::{self, Message};
use outgoing::Outgoing;
use server::TcpServer;
use socket::{PlainSockets, SocketFactory};

/// An invalid `TCP` attribute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpConfigError(pub String);
impl std::fmt::Display for TcpConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for TcpConfigError {}

/// The subset of `TCP`/`BasicTCP`/`TP`'s `@Property` fields this crate's config parsing and
/// transport need. Defaults match upstream.
#[derive(Debug, Clone)]
pub struct TcpConfig {
    /// `TP.bind_addr`: the interface to listen on; a name such as `SITE_LOCAL` or `match-interface:` is resolved (default a non-loopback
    /// address of the host, loopback when it has none).
    pub bind_addr: IpAddr,
    /// `TP.bind_port`: the port to listen on; `0` picks a free one.
    pub bind_port: u16,
    /// `TP.port_range`, default 10 (`TP.java` field default).
    pub port_range: u16,
    /// `TCP.tcp_nodelay`: disables Nagle's algorithm on the sockets (default false, as in JGroups 5.3).
    pub tcp_nodelay: bool,
    /// `TCP.use_acks`: whether an accepted connection is answered with an ack, or a reject when one to that peer exists (default false).
    pub use_acks: bool,
}

impl TcpConfig {
    /// Reads the `TCP` element's attributes; an attribute left out keeps its default.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Result<TcpConfig, TcpConfigError> {
        TcpConfig::from_protocol_config_in(cfg, crate::conf::bind_addr::stack_of(&Default::default()))
    }

    /// [`from_protocol_config`](Self::from_protocol_config) with `bind_addr` looked up in the family of `stack`.
    pub(crate) fn from_protocol_config_in(cfg: &ProtocolConfig, stack: StackType) -> Result<TcpConfig, TcpConfigError> {
        // upstream's `<TCP tls.enabled="true" .../>` component is not ported: starting in the clear instead would be
        // silent, so the configuration is refused
        if cfg.get("tls.enabled").is_some_and(crate::conf::convert::parse_bool) {
            return Err(TcpConfigError(
                "TCP tls.enabled is not supported: give the channel a TLS socket factory instead (JChannelBuilder::socket_factory)".into(),
            ));
        }
        let bind_addr = match cfg.get("bind_addr") {
            Some(v) => crate::conf::bind_addr::resolve_in(v, stack).map_err(|e| TcpConfigError(e.to_string()))?,
            None => None,
        };
        let bind_addr = bind_addr.unwrap_or_else(|| crate::conf::bind_addr::default_address(stack));
        let bind_port = match cfg.get("bind_port") {
            Some(v) => v.parse().map_err(|_| TcpConfigError(format!("invalid bind_port: {v:?}")))?,
            None => 0,
        };
        let port_range = match cfg.get("port_range") {
            Some(v) => v.parse().map_err(|_| TcpConfigError(format!("invalid port_range: {v:?}")))?,
            None => 10,
        };
        let tcp_nodelay = cfg.get("tcp_nodelay").map(crate::conf::convert::parse_bool).unwrap_or(false);
        let use_acks = cfg.get("use_acks").map(crate::conf::convert::parse_bool).unwrap_or(false);
        Ok(TcpConfig { bind_addr, bind_port, port_range, tcp_nodelay, use_acks })
    }
}

/// The `TCP` attributes that [`TcpConfig`] does not have.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SocketSettings {
    /// `TP.external_addr`: the address members are told to connect to, behind a NAT.
    pub external_addr: Option<IpAddr>,
    /// `TP.external_port`: the port that goes with [`external_addr`](Self::external_addr); `0` is the bound one.
    pub external_port: u16,
    /// `BasicTCP.send_buf_size` in bytes; `0` leaves the system's.
    pub send_buf_size: usize,
    /// `BasicTCP.recv_buf_size` in bytes; `0` leaves the system's.
    pub recv_buf_size: usize,
    /// `BasicTCP.max_length`: a connection that announces a longer frame is closed; `0` takes any length.
    pub max_length: usize,
    /// `TCP.log_accept_error`: whether a connection that could not be accepted is recorded; `None` is the default,
    /// that it is.
    pub log_accept_error: Option<bool>,
    /// `BasicTCP.linger`: `SO_LINGER`, set when more than zero seconds.
    pub linger: Option<Duration>,
    /// `BasicTCP.peer_addr_read_timeout`: how long an accepted connection may take to say who it is; `None` is the
    /// default of 1 s, zero is no limit.
    pub peer_addr_read_timeout: Option<Duration>,
    /// `TP.rtt.enabled`: answer a round-trip-time request, and deliver no message of such a measurement.
    pub rtt_enabled: bool,
    /// `TP.rtt.oob`: the answer is sent out of band.
    pub rtt_oob: bool,
    /// `TP.logical_addr_cache_max_size`: over it, the departed members' addresses go at once when their time is up;
    /// `None` is the default of 2000.
    pub logical_addr_cache_max_size: Option<usize>,
    /// `TP.logical_addr_cache_expiration`: how long the address of a member that left is kept; `None` is the default
    /// of six minutes.
    pub logical_addr_cache_expiration: Option<Duration>,
    /// `TP.logical_addr_cache_reaper_interval`: how often those addresses are looked for; `None` is the default of a
    /// minute, zero never.
    pub logical_addr_cache_reaper_interval: Option<Duration>,
    /// `bundler.max_size`: the largest frame several messages leave in; a larger message leaves alone. `None` is the
    /// default of 64000.
    pub bundler_max_size: Option<usize>,
    /// `bundler.drop_when_full`: a message for a peer whose queue is full is dropped, for retransmission to bring. Off
    /// unless set: sending waits. JGroups drops by default.
    pub bundler_drop_when_full: bool,
    /// `bundler.capacity`: how many messages may wait for one peer, within the megabyte that bounds them all the same;
    /// `None` is the default of 16384.
    pub bundler_capacity: Option<usize>,
    /// `bundler_type` is `no-bundler` or `async-no-bundler`: each message leaves in a frame of its own. Every other
    /// bundler of JGroups is this one.
    pub no_bundler: bool,
    /// `TCP.non_blocking_sends` with its `max_send_queue`: a message for a peer that has this many frames waiting is
    /// dropped.
    pub max_send_queue: Option<usize>,
}

impl SocketSettings {
    /// Reads the `TCP` element's attributes.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Result<SocketSettings, TcpConfigError> {
        let number = |name: &str| match cfg.get(name) {
            Some(v) => crate::conf::convert::read_bytes_i64(v).map_err(|e| TcpConfigError(format!("invalid {name}: {}", e.0))),
            None => Ok(0),
        };
        let external_addr = cfg
            .get("external_addr")
            .map(crate::conf::bind_addr::resolve_bind_addr)
            .transpose()
            .map_err(|e| TcpConfigError(format!("external_addr: {e}")))?;
        let external_port = number("external_port")?;
        let external_port = u16::try_from(external_port).map_err(|_| TcpConfigError(format!("invalid external_port: {external_port}")))?;
        let linger = u64::try_from(number("linger")?).ok().filter(|s| *s > 0).map(Duration::from_secs);
        let size = |name: &str| number(name).map(|v| usize::try_from(v).unwrap_or(0));
        let peer_addr_read_timeout = cfg
            .get("peer_addr_read_timeout")
            .map(|v| crate::conf::convert::read_duration(v).ok_or_else(|| TcpConfigError(format!("invalid peer_addr_read_timeout: {v:?}"))))
            .transpose()?;
        let time = |name: &str| {
            cfg.get(name)
                .map(|v| crate::conf::convert::read_duration(v).ok_or_else(|| TcpConfigError(format!("invalid {name}: {v:?}"))))
                .transpose()
        };
        let logical_addr_cache_max_size = cfg
            .get("logical_addr_cache_max_size")
            .map(|v| v.trim().parse().map_err(|_| TcpConfigError(format!("invalid logical_addr_cache_max_size: {v:?}"))))
            .transpose()?;
        let flag = |name: &str| cfg.get(name).is_some_and(crate::conf::convert::parse_bool);
        // `new ArrayBlockingQueue(capacity)` takes none below one
        let capacity = |name: &str| {
            cfg.get(name)
                .map(|v| v.trim().parse().ok().filter(|n| *n > 0).ok_or_else(|| TcpConfigError(format!("invalid {name}: {v:?}"))))
                .transpose()
        };
        let max_send_queue = capacity("max_send_queue")?.unwrap_or(128);
        Ok(SocketSettings {
            logical_addr_cache_max_size,
            logical_addr_cache_expiration: time("logical_addr_cache_expiration")?,
            logical_addr_cache_reaper_interval: time("logical_addr_cache_reaper_interval")?,
            external_addr,
            external_port,
            max_length: size("max_length")?,
            log_accept_error: cfg.get("log_accept_error").map(crate::conf::convert::parse_bool),
            send_buf_size: size("send_buf_size")?,
            recv_buf_size: size("recv_buf_size")?,
            linger,
            peer_addr_read_timeout,
            rtt_enabled: flag("rtt.enabled"),
            rtt_oob: flag("rtt.oob"),
            bundler_max_size: Some(number("bundler.max_size")?).and_then(|size| usize::try_from(size).ok()).filter(|size| *size > 0),
            bundler_drop_when_full: flag("bundler.drop_when_full"),
            bundler_capacity: capacity("bundler.capacity")?,
            no_bundler: matches!(cfg.get("bundler_type"), Some("no-bundler" | "nb" | "async-no-bundler" | "anb")),
            max_send_queue: flag("non_blocking_sends").then_some(max_send_queue),
        })
    }
}

/// `TCP`'s `sock_conn_timeout` attribute, for [`Tcp::set_sock_conn_timeout`]: 2 s when left out (`BasicTCP.java:39`),
/// zero for no limit; a time with an optional `ms`, `s`, `m`, `h` or `d` suffix.
pub fn sock_conn_timeout(cfg: &ProtocolConfig) -> Result<Duration, TcpConfigError> {
    match cfg.get("sock_conn_timeout") {
        Some(v) => crate::conf::convert::read_duration(v).ok_or_else(|| TcpConfigError(format!("invalid sock_conn_timeout: {v:?}"))),
        None => Ok(socket::SOCK_CONN_TIMEOUT),
    }
}

/// A `Message` delivered up the stack, with the physical sender address the transport received it
/// from (`TP.receive(Address sender, ...)`).
pub type UpMessage = (Address, Message);

/// `TCP` (`protocols/TCP.java`): the TCP transport, one connection per peer, sending and receiving JGroups frames.
pub struct Tcp {
    server: Arc<TcpServer>,
    /// `TP.bind_addr`.
    bind_ip: IpAddr,
    /// Set by `Event.CONNECT` (`Transport::connect`), read on every send (`TP.cluster_name`).
    cluster_name: std::sync::Mutex<Option<String>>,
    /// The `TpHeader` of that name, built once and written into every frame.
    header: std::sync::RwLock<Option<Arc<TransportHeader>>>,
    /// `TP.logical_addr_cache`: the logical-to-physical address mapping the transport itself owns
    /// upstream (`TP.java`'s `addPhysicalAddressToCache`/`getPhysicalAddressFromCache`, populated by
    /// `Event.SET_PHYSICAL_ADDRESS` from discovery and by every GMS exchange that carries both a
    /// logical `msg.src` and a known physical sender). This is the
    /// upstream-faithful home for it (TP's `logical_addr_cache`), and lets `protocols::discovery::TcpPing` and
    /// `protocols::gms::Gms` both resolve/record physical addresses without `channel.rs` doing it on
    /// their behalf (the channel holds no protocol-specific wiring). A member that leaves the view is marked, and
    /// its address dropped `logical_addr_cache_expiration` later.
    logical_addr_cache: AddressCache,
    /// `TP.logical_addr_cache_reaper`.
    reaper: Option<tokio::task::AbortHandle>,
    /// Who is asked for an address the cache lacks, and when each member was last asked for.
    lookup: std::sync::Mutex<Lookup>,
    /// `TP.members`: the view installed last.
    members: std::sync::RwLock<Option<Arc<[Address]>>>,
    /// `TP.bind_port`/`TP.port_range`: the *configured* `@Property` values, kept separately from
    /// the socket's actual bound address (`local_address()`) because upstream's `getBindPort()`
    /// always returns the configured value and is never updated after the real bind, even when
    /// `port_range`'s auto-retry picks a different port (checked: no `bind_port =` assignment
    /// anywhere in `TP`/`BasicTCP`/`TCP`/`blocks/cs/TcpServer.java` after construction). This
    /// matters for `dns.DNS_PING`: `DNS_PING.findMembers` scans
    /// `[getBindPort() .. getBindPort()+getPortRange()]` for every resolved DNS IP — a window
    /// computed from the *configured* port, not wherever this node itself actually landed.
    configured_bind_port: u16,
    configured_port_range: u16,
    /// `TP.bundler`.
    outgoing: Arc<Outgoing>,
    /// `rtt.oob` when `rtt.enabled`.
    rtt: Option<bool>,
}

type AddressCache = Arc<Mutex<LazyRemovalCache<Address, Address>>>;

/// `TP.logical_addr_cache_max_size`, `logical_addr_cache_expiration` and `logical_addr_cache_reaper_interval`.
const ADDRESS_CACHE_SIZE: usize = 2000;
const ADDRESS_CACHE_EXPIRATION: Duration = Duration::from_secs(360);
const ADDRESS_REAPER_INTERVAL: Duration = Duration::from_secs(60);

/// Drops the addresses marked long enough, every `interval`, until the cache is gone or the task is aborted.
fn spawn_reaper(cache: &AddressCache, interval: Duration) -> Option<tokio::task::AbortHandle> {
    if interval.is_zero() {
        return None;
    }
    let cache = Arc::downgrade(cache);
    let task = tokio::spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            let Some(cache) = cache.upgrade() else { return };
            cache.lock().remove_marked_elements();
        }
    });
    Some(task.abort_handle())
}

/// `TP.who_has_cache_timeout`: a member's address is asked for once in this time.
const WHO_HAS_TIMEOUT: Duration = Duration::from_secs(2);
/// The members asked for within [`WHO_HAS_TIMEOUT`], at most: the names come from the network.
const WHO_HAS_LIMIT: usize = 256;
/// `TP.MIN_WAIT_BETWEEN_DISCOVERIES`: multicasts ask for the addresses they lack once in this time, together.
const MIN_WAIT_BETWEEN_DISCOVERIES: Duration = Duration::from_secs(10);

struct Lookup {
    finder: Option<AddressFinder>,
    /// `TP.who_has_cache`.
    asked: ExpiryCache<Address>,
    /// `TP.last_discovery_request`.
    asked_all: Option<Instant>,
}

impl Default for Lookup {
    fn default() -> Lookup {
        Lookup { finder: None, asked: ExpiryCache::new(WHO_HAS_TIMEOUT), asked_all: None }
    }
}

impl Lookup {
    /// `who_has_cache.addIfAbsentOrExpired`, then the finder to ask.
    fn ask(&mut self, member: &Address) -> Option<AddressFinder> {
        // an `IpAddress` is its own physical address
        if matches!(member, Address::IpAddress { .. }) {
            return None;
        }
        let finder = self.finder.as_ref()?;
        if self.asked.len() >= WHO_HAS_LIMIT && !self.asked.contains(member) {
            self.asked.remove_expired_elements();
            if self.asked.len() >= WHO_HAS_LIMIT {
                return None;
            }
        }
        self.asked.add_if_absent_or_expired(member.clone()).then(|| finder.clone())
    }

    /// `TP.fetchPhysicalAddrs`: the finder to ask for the members a multicast has no address for.
    fn ask_all(&mut self) -> Option<AddressFinder> {
        let finder = self.finder.as_ref()?;
        let now = Instant::now();
        if self.asked_all.is_some_and(|at| now.duration_since(at) < MIN_WAIT_BETWEEN_DISCOVERIES) {
            return None;
        }
        self.asked_all = Some(now);
        Some(finder.clone())
    }
}

impl Tcp {
    /// `TCP.start()`: binds the server socket (`:121-135`) — this port has no separate
    /// connect/start split (no `handleConnect`/`handleDisconnect` lifecycle), so `bind` both opens the listener and is ready to send.
    pub async fn bind(config: &TcpConfig) -> std::io::Result<(Tcp, mpsc::UnboundedReceiver<server::Received>)> {
        Tcp::bind_with(config, Arc::new(PlainSockets)).await
    }

    /// [`bind`](Self::bind) with the transport's sockets made by `sockets` (`TP.setSocketFactory`).
    pub async fn bind_with(
        config: &TcpConfig,
        sockets: Arc<dyn SocketFactory>,
    ) -> std::io::Result<(Tcp, mpsc::UnboundedReceiver<server::Received>)> {
        Tcp::bind_configured(config, &SocketSettings::default(), sockets).await
    }

    /// [`bind_with`](Self::bind_with) with what `settings` asks of the sockets.
    pub async fn bind_configured(
        config: &TcpConfig,
        settings: &SocketSettings,
        sockets: Arc<dyn SocketFactory>,
    ) -> std::io::Result<(Tcp, mpsc::UnboundedReceiver<server::Received>)> {
        let mut options = socket::SocketOptions::new(config.tcp_nodelay);
        options.send_buf_size = Some(settings.send_buf_size).filter(|size| *size > 0);
        options.recv_buf_size = Some(settings.recv_buf_size).filter(|size| *size > 0);
        options.linger = settings.linger;
        let external = settings.external_addr.map(|ip| (ip, settings.external_port));
        let (server, up_rx) =
            TcpServer::bind_external(sockets, config.bind_addr, config.bind_port, config.port_range, config.use_acks, options, external)
                .await?;
        server.set_max_length(settings.max_length);
        server.set_log_accept_error(settings.log_accept_error.unwrap_or(true));
        if let Some(limit) = settings.peer_addr_read_timeout {
            server.set_peer_addr_read_timeout(limit);
        }
        let logical_addr_cache = Arc::new(Mutex::new(LazyRemovalCache::new(
            settings.logical_addr_cache_max_size.unwrap_or(ADDRESS_CACHE_SIZE),
            settings.logical_addr_cache_expiration.unwrap_or(ADDRESS_CACHE_EXPIRATION),
        )));
        let reaper = spawn_reaper(&logical_addr_cache, settings.logical_addr_cache_reaper_interval.unwrap_or(ADDRESS_REAPER_INTERVAL));
        Ok((
            Tcp {
                bind_ip: config.bind_addr,
                cluster_name: std::sync::Mutex::new(None),
                header: Default::default(),
                logical_addr_cache,
                reaper,
                lookup: Default::default(),
                members: Default::default(),
                configured_bind_port: config.bind_port,
                configured_port_range: config.port_range,
                outgoing: Outgoing::new(server.clone(), settings),
                server,
                rtt: settings.rtt_enabled.then_some(settings.rtt_oob),
            },
            up_rx,
        ))
    }

    /// `BasicTCP.setSockConnTimeout`: how long a connect to a peer may take, 2 s unless set; zero for no limit.
    pub fn set_sock_conn_timeout(&self, timeout: Duration) {
        self.server.set_sock_conn_timeout(timeout)
    }

    /// `TP.getBindPort()`: the *configured* `bind_port`, not necessarily the port actually bound
    /// to — see the field doc comment.
    pub fn bind_port(&self) -> u16 {
        self.configured_bind_port
    }

    /// `TP.getPortRange()`.
    pub fn port_range(&self) -> u16 {
        self.configured_port_range
    }

    /// `TP.addPhysicalAddressToCache(Address, PhysicalAddress)`.
    pub async fn remember_physical(&self, logical: Address, physical: Address) {
        self.logical_addr_cache.lock().add(logical, physical);
    }

    /// `TP.getPhysicalAddressFromCache(Address)`.
    pub async fn physical_for(&self, logical: &Address) -> Option<Address> {
        self.logical_addr_cache.lock().get(logical).cloned()
    }

    /// `TP.clearLogicalAddressCache()`: every address is forgotten, and asked for again when it is needed. JGroups
    /// names it for tests only.
    pub async fn clear_logical_address_cache(&self) {
        self.logical_addr_cache.lock().clear();
    }

    /// `TP.sendToAll`: to each member of the view in turn (before the first view, to every address known), dialling
    /// those without a connection, and one lookup for those without an address. A dial holds back neither the caller
    /// nor the other members: what is for a peer being dialled waits for it in a queue of its own.
    async fn send_to_members(&self, msg: &Message, header: Option<&TransportHeader>) {
        let targets = self.targets(msg);
        self.outgoing.send_to_all(&targets, msg, header).await;
    }

    /// The physical addresses a multicast goes to. Those it has none for are asked for.
    fn targets(&self, msg: &Message) -> Vec<Address> {
        let sender = msg.src.as_ref();
        let members = self.members.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut targets = Vec::with_capacity(members.as_ref().map_or(0, |m| m.len()));
        let mut missing = Vec::new();
        {
            let cache = self.logical_addr_cache.lock();
            match members {
                None => targets.extend(cache.values().cloned()),
                Some(members) => {
                    for member in members.iter() {
                        match cache.get(member) {
                            Some(physical) => targets.push(physical.clone()),
                            // the sender's own address needs no lookup
                            None if Some(member) != sender => missing.push(member.clone()),
                            None => {}
                        }
                    }
                }
            }
        }
        targets.retain(|t| t != self.local_address());
        if !missing.is_empty() {
            let finder = self.lookup.lock().unwrap_or_else(|e| e.into_inner()).ask_all();
            if let Some(finder) = finder {
                tokio::spawn(finder(missing));
            }
        }
        targets
    }

    /// `TP.down(VIEW_CHANGE)` and `BasicTCP.down(VIEW_CHANGE)`: takes the view's members, and closes the connections to
    /// those that are not among them.
    async fn set_view_members(&self, members: &[Address]) {
        *self.members.write().unwrap_or_else(|e| e.into_inner()) = (!members.is_empty()).then(|| members.into());
        let peers: HashSet<Address> = {
            let mut cache = self.logical_addr_cache.lock();
            cache.retain_all(members);
            members.iter().filter_map(|m| cache.get(m).cloned()).collect()
        };
        self.outgoing.retain(&peers).await;
    }

    /// Sets the cluster name the transport header carries and incoming messages are filtered on.
    pub fn set_cluster_name(&self, name: &str) {
        *self.cluster_name.lock().unwrap() = Some(name.to_string());
        let header = (PROT_ID_TP, HeaderValue::Tp(TpHeader::new(name)));
        *self.header.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(TransportHeader::new(header, name)));
    }

    fn cluster_name(&self) -> Option<String> {
        self.cluster_name.lock().unwrap().clone()
    }

    /// The physical address the transport listens on.
    pub fn local_address(&self) -> &Address {
        self.server.local_address()
    }

    /// `TP.down(Message)` + `BasicTCP.send`/`TCP.send` (`TP.java:1024-1058`): attaches the
    /// `TpHeader` and source address, decides send-vs-loopback-vs-both, and if sending, frames the
    /// message (`Util.writeMessage`) and hands it to the connection layer.
    pub async fn down_message(&self, mut msg: Message) -> std::io::Result<Option<Message>> {
        if let Some(name) = &self.cluster_name() {
            tp::set_source_and_header(&mut msg, self.local_address().clone(), name);
        } else {
            msg.src = Some(self.local_address().clone());
        }

        let decision = tp::decide_send(msg.dest.as_ref(), msg.src.as_ref(), msg.is_transient_flag_set(message::TRANSIENT_FLAG_DONT_LOOPBACK), Some(self.local_address()));

        if decision.send {
            let multicast = msg.dest.is_none();
            let mut buf = Vec::new();
            message::write_message(&msg, multicast, &mut buf);
            self.server.send(msg.dest.as_ref(), &buf).await?;
        }
        Ok(if decision.loop_back { Some(msg) } else { None })
    }

    /// Sends an already-fully-formed `Message` (its logical `src`/`dest` already set by the
    /// caller — see `crate::channel`'s doc comment) to a *physical* peer, resolved by the caller
    /// from its logical destination via the logical-address cache (`channel.rs` owns that
    /// resolution; `Tcp`/`TcpServer` only ever know physical `IpAddress`es, see the scope note on
    /// `local_address()`). `physical_dest: None` goes to every member of the view (upstream's `sendToAll` — used
    /// for a logical multicast, i.e. when `msg.dest` is `None`).
    ///
    /// This is deliberately separate from `down_message`: that method assumes the message's
    /// logical and physical addressing coincide (true for the transport-level tests, which run no
    /// GMS/logical identity above the transport) and so uses `msg.dest` directly as the
    /// connection-map key. With a logical UUID identity above the transport, the two addresses
    /// diverge and must be resolved separately; `down_message` keeps its physical-only behaviour,
    /// which those tests pin.
    ///
    /// The message is queued for its peer and leaves with what else waits for it: `Ok` says no more than
    /// that, as `TP.down` does, whose bundler logs what it cannot send. With a full queue this waits, unless the
    /// message is marked `DONT_BLOCK`, which drops it.
    pub async fn send_wire(&self, physical_dest: Option<&Address>, msg: &Message) -> std::io::Result<()> {
        // `TP.down` puts the `TpHeader` (cluster name) on *every* outgoing message, under `TP`'s
        // protocol id, 57 (`TP.java:695,1027`); a JGroups peer drops a frame without it
        // (`JGRP000027 ... hdr is null`). Protocols that send past `down_message` (discovery,
        // STABLE, UNICAST3 retransmissions, ...) get it here.
        // It is written into the frame: putting it on the message would copy the message and its payload.
        let header = self.header.read().unwrap_or_else(|e| e.into_inner()).clone();
        match physical_dest {
            None => self.send_to_members(msg, header.as_deref()).await,
            // handed back as received
            Some(peer) if peer == self.local_address() => {
                let mut buf = Vec::with_capacity(msg.size() + 64);
                message::write_message(msg, msg.dest.is_none(), &mut buf);
                return self.server.send(physical_dest, &buf).await;
            }
            Some(peer) => self.outgoing.send(peer, msg, header.as_deref()).await,
        }
        Ok(())
    }

    /// `TP.receive(Address sender, DataInput in)` (`:1251-1268`): version check, own-message drop,
    /// then decode. Called with one `(sender, bytes)` pair the caller pulled off the
    /// `mpsc::UnboundedReceiver` `bind`/handshake returned; batches (`is_message_list`) are not
    /// decoded (see `tp::decode_received`).
    pub fn decode_received(&self, sender: Address, bytes: &[u8]) -> Option<UpMessage> {
        tp::decode_received(sender, bytes, Some(self.local_address()))
    }

    /// The number of connections, open or not.
    pub async fn num_connections(&self) -> usize {
        self.server.num_connections().await
    }
    /// The number of open connections.
    pub async fn num_open_connections(&self) -> usize {
        self.server.num_open_connections().await
    }
    /// Whether a connection to `addr` is established.
    pub async fn connection_established_to(&self, addr: &Address) -> bool {
        self.server.connection_established_to(addr).await
    }
    /// Closes the server socket and every connection.
    pub async fn stop(&self) {
        if let Some(reaper) = &self.reaper {
            reaper.abort();
        }
        self.outgoing.stop().await;
        self.server.stop().await
    }
}

/// The `transport::Transport` face of `Tcp` (introduced so `Gms`/the
/// discovery protocol can be generic over either `Tcp` or `SharedLoopback` — see
/// `transport::Transport`'s module doc comment). Every method delegates unchanged to the inherent
/// one above; `connect` (`Event.CONNECT`) has nothing to do for `Tcp` (its physical address is
/// already valid the moment `bind` returns, unlike `SharedLoopback`'s cluster-scoped routing table
/// — see that type's doc comment), so it keeps the trait's no-op default.
impl Transport for Tcp {
    fn connect(&self, cluster_name: &str) {
        self.set_cluster_name(cluster_name);
        // a view of the cluster left before names no one to send to
        *self.members.write().unwrap_or_else(|e| e.into_inner()) = None;
    }
    fn clear_logical_address_cache<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(Tcp::clear_logical_address_cache(self))
    }
    fn set_view_members<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(Tcp::set_view_members(self, members))
    }
    fn send_queue(&self) -> Option<(usize, usize)> {
        Some(self.outgoing.fill())
    }
    fn decode_received_all(&self, sender: Address, bytes: &[u8]) -> Vec<(Address, Message)> {
        tp::decode_received_all(sender, bytes, Some(self.local_address()))
    }
    fn take_round_trips(&self, messages: &mut Vec<(Address, Message)>) -> Vec<(Address, Message)> {
        match self.rtt {
            Some(oob) => tp::take_round_trips(messages, self.cluster_name().as_deref(), oob),
            None => Vec::new(),
        }
    }
    fn local_address(&self) -> &Address {
        Tcp::local_address(self)
    }
    fn bind_ip(&self) -> Option<IpAddr> {
        Some(self.bind_ip)
    }
    fn remember_physical<'a>(&'a self, logical: Address, physical: Address) -> BoxFuture<'a, ()> {
        Box::pin(async move { Tcp::remember_physical(self, logical, physical).await })
    }
    fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        Box::pin(async move {
            let physical = Tcp::physical_for(self, logical).await;
            if physical.is_none()
                && let Some(finder) = self.lookup.lock().unwrap_or_else(|e| e.into_inner()).ask(logical)
            {
                tokio::spawn(finder(vec![logical.clone()]));
            }
            physical
        })
    }
    fn cached_physical<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        Box::pin(async move { Tcp::physical_for(self, logical).await })
    }
    fn set_address_finder(&self, finder: AddressFinder) {
        self.lookup.lock().unwrap_or_else(|e| e.into_inner()).finder = Some(finder);
    }
    fn send_wire<'a>(&'a self, physical_dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
        Box::pin(async move { Tcp::send_wire(self, physical_dest, msg).await })
    }
    fn send_now(&self, msg: &Message, waiting: &mut Vec<Address>) -> bool {
        let header = self.header.read().unwrap_or_else(|e| e.into_inner()).clone();
        let header = header.as_deref();
        let Some(dest) = &msg.dest else {
            return self.outgoing.send_to_all_now(&self.targets(msg), msg, header, waiting);
        };
        let Some(peer) = self.logical_addr_cache.lock().get(dest).cloned() else { return false };
        if peer == *self.local_address() {
            return false;
        }
        if !self.outgoing.send_now(&peer, msg, header) {
            waiting.push(peer);
        }
        true
    }
    fn decode_received(&self, sender: Address, bytes: &[u8]) -> Option<UpMessage> {
        Tcp::decode_received(self, sender, bytes)
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move { Tcp::stop(self).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // `TP.sendTo`: `who_has_cache.addIfAbsentOrExpired(dest)` before `FIND_MBRS`, and a bound on the members kept.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_member_is_asked_for_once_in_two_seconds() {
        let (tcp, _rx) = bound(0).await;
        let (asked, mut asks) = mpsc::unbounded_channel();
        tcp.set_address_finder(Arc::new(move |member| {
            let _ = asked.send(member);
            Box::pin(std::future::ready(()))
        }));
        async fn asked_now(asks: &mut mpsc::UnboundedReceiver<Vec<Address>>) -> usize {
            tokio::task::yield_now().await;
            std::iter::from_fn(|| asks.try_recv().ok()).count()
        }
        let transport: &dyn Transport = &tcp;
        let member = Address::uuid(1, 2);

        for _ in 0..50 {
            assert_eq!(transport.physical_for(&member).await, None);
        }
        assert_eq!(asked_now(&mut asks).await, 1);

        tokio::time::advance(Duration::from_millis(2001)).await;
        transport.physical_for(&member).await;
        assert_eq!(asked_now(&mut asks).await, 1, "asked again once the entry expired");

        // reading the cache asks nobody, and neither does an address that is its own physical address
        assert_eq!(transport.cached_physical(&Address::uuid(3, 4)).await, None);
        transport.physical_for(&Address::ip4(192, 0, 2, 1, 7800)).await;
        tcp.remember_physical(Address::uuid(5, 6), Address::ip4(192, 0, 2, 2, 7800)).await;
        assert!(transport.physical_for(&Address::uuid(5, 6)).await.is_some());
        assert_eq!(asked_now(&mut asks).await, 0);

        tokio::time::advance(Duration::from_millis(2001)).await;
        for n in 0..1000 {
            transport.physical_for(&Address::uuid(n, 0)).await;
        }
        assert_eq!(asked_now(&mut asks).await, WHO_HAS_LIMIT);
    }

    // `TP.fetchPhysicalAddrs`: one request for all the members without an address, once in ten seconds.
    #[tokio::test(start_paused = true)]
    async fn a_multicast_asks_for_the_addresses_it_lacks_together_once_in_ten_seconds() {
        let (tcp, _rx) = bound(0).await;
        let (asked, mut asks) = mpsc::unbounded_channel();
        tcp.set_address_finder(Arc::new(move |members| {
            let _ = asked.send(members);
            Box::pin(std::future::ready(()))
        }));
        let (own, known, other, third) = (Address::uuid(0, 1), Address::uuid(0, 2), Address::uuid(0, 3), Address::uuid(0, 4));
        tcp.remember_physical(known.clone(), Address::ip4(192, 0, 2, 2, 7800)).await;
        tcp.set_view_members(&[own.clone(), known, other.clone(), third.clone()]).await;
        let mut msg = Message::empty(None);
        msg.src = Some(own);

        for _ in 0..50 {
            tcp.send_wire(None, &msg).await.unwrap();
        }
        tokio::task::yield_now().await;
        assert_eq!(asks.try_recv().ok(), Some(vec![other.clone(), third.clone()]));
        assert!(asks.try_recv().is_err());

        tokio::time::advance(Duration::from_millis(10_001)).await;
        tcp.send_wire(None, &msg).await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(asks.try_recv().ok(), Some(vec![other, third]));
        tcp.stop().await;
    }

    // `TP.down(VIEW_CHANGE)`: `logical_addr_cache.retainAll(members)`; the reaper drops what has been marked for
    // `logical_addr_cache_expiration`, 360 s, looking every 60 s.
    #[tokio::test(start_paused = true)]
    async fn the_address_of_a_departed_member_is_dropped_after_the_expiration() {
        let (tcp, _rx) = bound(0).await;
        let (own, gone, back) = (Address::uuid(0, 1), Address::uuid(0, 2), Address::uuid(0, 3));
        let at = |n| Address::ip4(192, 0, 2, n, 7800);
        for (member, n) in [(&own, 1), (&gone, 2), (&back, 3)] {
            tcp.remember_physical(member.clone(), at(n)).await;
        }
        tcp.set_view_members(&[own.clone(), gone.clone(), back.clone()]).await;
        tcp.set_view_members(std::slice::from_ref(&own)).await;

        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(tcp.physical_for(&gone).await, Some(at(2)), "kept until the expiration");
        tcp.set_view_members(&[own.clone(), back.clone()]).await;

        tokio::time::sleep(Duration::from_secs(121)).await;
        assert_eq!(tcp.physical_for(&gone).await, None);
        assert_eq!(tcp.physical_for(&back).await, Some(at(3)), "one that came back stays");
        assert_eq!(tcp.physical_for(&own).await, Some(at(1)));

        // and one dropped is found again once something names it
        tcp.remember_physical(gone.clone(), at(2)).await;
        assert_eq!(tcp.physical_for(&gone).await, Some(at(2)));
        tcp.stop().await;
    }

    async fn bound(port_range: u16) -> (Tcp, mpsc::UnboundedReceiver<server::Received>) {
        let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range, tcp_nodelay: true, use_acks: true };
        Tcp::bind(&cfg).await.unwrap()
    }

    #[tokio::test]
    async fn bind_port_and_port_range_reflect_the_configured_values_not_the_actual_bind() {
        // bind_port=0 means "any free port" (auto-assigned); the *configured* bind_port() must
        // still report the literal 0 that was asked for, not whatever the OS actually picked —
        // this is the upstream quirk `dns_ping.rs`'s doc comment cites.
        let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 3, tcp_nodelay: true, use_acks: true };
        let (tcp, _rx) = Tcp::bind(&cfg).await.unwrap();
        assert_eq!(tcp.bind_port(), 0);
        assert_eq!(tcp.port_range(), 3);
        tcp.stop().await;
    }

    #[tokio::test]
    async fn config_from_xml_has_upstream_defaults() {
        let cfg = crate::conf::parse(r#"<config><TCP bind_addr="loopback"/></config>"#).unwrap();
        let tcp_cfg = TcpConfig::from_protocol_config(&cfg[0]).unwrap();
        assert_eq!(tcp_cfg.bind_addr, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        assert_eq!(tcp_cfg.port_range, 10);
        assert!(!tcp_cfg.tcp_nodelay);
        assert!(!tcp_cfg.use_acks);
    }

    #[test]
    fn sock_conn_timeout_is_a_time_with_the_upstream_default() {
        let timeout = |xml| super::sock_conn_timeout(&crate::conf::parse(xml).unwrap()[0]);
        assert_eq!(timeout(r#"<config><TCP/></config>"#), Ok(Duration::from_secs(2)));
        assert_eq!(timeout(r#"<config><TCP sock_conn_timeout="300ms"/></config>"#), Ok(Duration::from_millis(300)));
        assert_eq!(timeout(r#"<config><TCP sock_conn_timeout="1500"/></config>"#), Ok(Duration::from_millis(1500)));
        assert!(timeout(r#"<config><TCP sock_conn_timeout="soon"/></config>"#).is_err());
    }

    #[test]
    fn a_configuration_that_asks_for_tls_in_the_xml_is_refused() {
        let cfg = crate::conf::parse(r#"<config><TCP tls.enabled="true" tls.keystore_path="server.p12"/></config>"#).unwrap();
        assert!(TcpConfig::from_protocol_config(&cfg[0]).is_err());
        let cfg = crate::conf::parse(r#"<config><TCP tls.enabled="false"/></config>"#).unwrap();
        assert!(TcpConfig::from_protocol_config(&cfg[0]).is_ok());
    }

    #[tokio::test]
    async fn two_nodes_handshake_and_exchange_one_framed_message() {
        let (a, a_rx) = bound(0).await;
        let (b, mut b_rx) = bound(0).await;
        let b_addr = b.local_address().clone();

        let msg = Message::bytes(Some(b_addr.clone()), b"hello from A".to_vec());
        let looped_back = a.down_message(msg).await.unwrap();
        assert!(looped_back.is_none(), "unicast to a peer must not loop back locally");

        let (sender, bytes) = b_rx.recv().await.expect("B should receive A's frame");
        assert_eq!(sender, a.local_address().clone());
        let (peer_addr, decoded) = b.decode_received(sender, &bytes).expect("decodes to a Message");
        assert_eq!(peer_addr, a.local_address().clone());
        match decoded.payload {
            crate::wire::message::Payload::Bytes { array: Some(bytes), .. } => assert_eq!(bytes, b"hello from A"),
            other => panic!("expected a BytesMessage payload, got {other:?}"),
        }

        assert!(a.connection_established_to(&b_addr).await);
        assert_eq!(a.num_connections().await, 1);
        assert_eq!(b.num_connections().await, 1);

        a.stop().await;
        b.stop().await;
        drop(a_rx);
        drop(b_rx);
    }

    #[tokio::test]
    async fn send_to_self_loops_back_without_touching_the_network() {
        let (a, _rx) = bound(0).await;
        let self_addr = a.local_address().clone();
        let msg = Message::bytes(Some(self_addr), b"to myself".to_vec());
        let looped_back = a.down_message(msg).await.unwrap();
        assert!(looped_back.is_some());
        assert_eq!(a.num_connections().await, 0, "self-send must not open a connection");
        a.stop().await;
    }

    #[tokio::test]
    async fn multicast_sends_to_every_connection_and_loops_back() {
        let (a, a_self_rx) = bound(0).await;
        let (_b, mut b_rx) = bound(0).await;
        let b_addr = _b.local_address().clone();

        // Establish a connection A->B first (multicast fans out only to existing connections,
        // mirroring BasicTCP.sendToAll — it does not itself discover peers).
        a.down_message(Message::bytes(Some(b_addr.clone()), vec![0])).await.unwrap();
        let _ = b_rx.recv().await.unwrap();

        let msg = Message::bytes(None, b"to all".to_vec());
        let looped_back = a.down_message(msg).await.unwrap();
        assert!(looped_back.is_some(), "multicast always loops back locally too");

        let (sender, bytes) = b_rx.recv().await.expect("B should receive the multicast frame too");
        let (_peer, decoded) = _b.decode_received(sender, &bytes).unwrap();
        match decoded.payload {
            crate::wire::message::Payload::Bytes { array: Some(b), .. } => assert_eq!(b, b"to all"),
            other => panic!("unexpected payload {other:?}"),
        }

        drop(a_self_rx);
        a.stop().await;
        _b.stop().await;
    }

    #[tokio::test]
    async fn send_wire_uses_a_physical_dest_separate_from_the_messages_logical_dest() {
        let (a, _a_rx) = bound(0).await;
        let (b, mut b_rx) = bound(0).await;
        let b_physical = b.local_address().clone();

        // A logical identity that has nothing to do with either node's physical bind address —
        // exactly the split `channel.rs` needs once GMS gives nodes a UUID identity above the
        // transport (this method's whole reason to exist; see its doc comment).
        let logical_src = Address::uuid(1, 1);
        let logical_dest = Address::uuid(2, 2);
        let msg = Message::bytes(Some(logical_dest.clone()), b"hi".to_vec());
        let mut msg = msg;
        msg.src = Some(logical_src.clone());

        a.send_wire(Some(&b_physical), &msg).await.unwrap();

        let (physical_sender, bytes) = b_rx.recv().await.unwrap();
        assert_eq!(physical_sender, a.local_address().clone(), "TcpServer still keys received frames by physical sender");
        let (_ignored, decoded) = b.decode_received(physical_sender, &bytes).unwrap();
        assert_eq!(decoded.src, Some(logical_src));
        assert_eq!(decoded.dest, Some(logical_dest), "the message's own dest field stays logical, unlike down_message's");

        a.stop().await;
        b.stop().await;
    }

    /// The address a channel's `TCP` listens on, for a stack with these `TCP` attributes and application properties.
    async fn listening_on(tcp: &str, properties: &[(&str, &str)]) -> std::net::IpAddr {
        let xml = format!(
            r#"<config><TCP bind_port="0" port_range="0" {tcp}/><TCPPING initial_hosts="127.0.0.1[7800]"/>
               <pbcast.NAKACK2/><UNICAST3/><pbcast.GMS/></config>"#
        );
        let properties = properties.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let stack = crate::stack::ProtocolStack::from_xml_with_properties(&xml, properties).unwrap();
        let (built, _frames) = crate::stack::build::build_stack(&stack, Address::random_uuid(), Arc::new(PlainSockets), None).await.unwrap();
        let Address::IpAddress { ip, .. } = *built.transport.local_address() else { panic!("TCP has an IP address") };
        built.transport.stop().await;
        ip
    }

    /// `Util.getNonLoopbackAddress`, loopback when the host has no other.
    fn non_loopback_or_loopback() -> std::net::IpAddr {
        use crate::conf::bind_addr::{get_non_loopback_address, StackType};
        get_non_loopback_address(StackType::IPv4).unwrap_or(std::net::Ipv4Addr::LOCALHOST.into())
    }

    #[test]
    fn tcp_without_bind_addr_takes_a_non_loopback_address() {
        let cfg = crate::conf::parse("<config><TCP/></config>").unwrap();
        assert_eq!(TcpConfig::from_protocol_config(&cfg[0]).unwrap().bind_addr, non_loopback_or_loopback());
    }

    #[tokio::test]
    async fn an_ipv6_bind_addr_has_no_effect_under_prefer_ipv4_stack() {
        let v4 = [("java.net.preferIPv4Stack", "true")];
        assert_eq!(listening_on(r#"bind_addr="::1""#, &v4).await, non_loopback_or_loopback());
        // in a list the next address is taken
        assert_eq!(listening_on(r#"bind_addr="::1,127.0.0.1""#, &v4).await, std::net::Ipv4Addr::LOCALHOST);
        assert_eq!(listening_on(r#"bind_addr="::1""#, &[]).await, std::net::Ipv6Addr::LOCALHOST);
    }

    #[tokio::test]
    async fn an_ipv4_bind_addr_has_no_effect_under_prefer_ipv6_addresses() {
        let v6 = [("java.net.preferIPv6Addresses", "true")];
        assert!(listening_on(r#"bind_addr="127.0.0.1""#, &v6).await.is_ipv6());
        assert_eq!(listening_on(r#"bind_addr="localhost""#, &v6).await, std::net::Ipv6Addr::LOCALHOST);
    }

    #[tokio::test]
    async fn a_host_name_with_both_kinds_of_address_is_taken_as_ipv4() {
        assert_eq!(listening_on(r#"bind_addr="localhost""#, &[]).await, std::net::Ipv4Addr::LOCALHOST);
    }
}
