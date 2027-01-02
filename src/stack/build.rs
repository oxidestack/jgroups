//! [`build_stack`]: binds the transport of a [`ProtocolStack`], constructs its protocols and wires them to each other.
//!
//! `NAKACK2`, `UNICAST3`, `STABLE` and `GMS` are in every stack, defaulted when it does not name them
//! (`stack::plan`). `UFC`/`MFC`/`FRAG2` and `FD_ALL3`/`FD_SOCK2`/`VERIFY_SUSPECT2`/`MERGE3` are not: a stack that does not mention
//! these seven runs with no flow control, fragmentation or failure detection/merging applied at all.
//!
//! **Construction order**: not the stack's, but the one the protocols' references to each other ask for. The
//! application's protocols come first, because one of them may be the discovery protocol; `Ufc`/`Mfc`/`Frag2` need no
//! other protocol; `FdAll3` and `FdSock2` report to `VerifySuspect2`, and that one to `Gms` (`set_suspect_target`,
//! `set_target`; with `FD_SOCK2` it tells that one of an `UNSUSPECT` too);
//! `Merge3` needs discovery, and `Gms` (`set_gms`); `Gms` tells all of these and `Nakack2`/`Unicast3` of a new view
//! (`protocols::gms::ViewListener`); `Stable` needs `Gms` and `Nakack2`. A stack naming `FD_ALL3` without
//! `VERIFY_SUSPECT2` has it report to `Gms`.
//!
//! Every protocol sends through an `Arc<dyn Transport>` and so works over `TCP` and `SHARED_LOOPBACK` alike. Each gets
//! its own ([`RunningStack::transport_below`]), through which what it sends of its own accord passes the application's
//! protocols below it.

use crate::conf::bind_addr::{stack_of, StackType};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use tokio::sync::mpsc;

use super::plan::{plan_chain, Planned};
use super::running::{Entry, Incoming, ViewEvents};
use super::{BoxFuture, Protocol, ProtocolStack, RunningStack};
use crate::conf::ProtocolConfig;
use crate::protocols::discovery::dns_ping::DnsPingConfig;
use crate::protocols::discovery::tcpping::TcpPingConfig;
use crate::protocols::discovery::{Discovery, DnsPing, TcpPing};
use crate::protocols::fc::{FlowControlConfig, Mfc, Ufc};
use crate::protocols::fd_all3::{FdAll3, FdAll3Config, SuspectTarget};
use crate::protocols::fd_sock2::{FdSock2, FdSock2Config};
use crate::protocols::frag2::{Frag2, Frag2Config};
use crate::protocols::frag4::Frag4Config;
use crate::protocols::gms::{Gms, GmsConfig, ViewListener};
use crate::protocols::merge3::{Merge3, Merge3Config};
use crate::protocols::nakack2::{Nakack2, Nakack2Config};
use crate::protocols::stable::{Stable, StableConfig};
use crate::protocols::unicast3::{Unicast3, Unicast3Config};
use crate::protocols::verify_suspect2::{VerifySuspect2, VerifySuspect2Config};
use crate::transport::bundler::BundlerConfig;
use crate::transport::discard::Discard;
use crate::transport::tcp::server::Received;
use crate::transport::shared_loopback::{SharedLoopback, SharedLoopbackDiscovery};
use crate::transport::tcp::socket::SocketFactory;
use crate::transport::tcp::{SocketSettings, Tcp, TcpConfig, sock_conn_timeout};
use crate::transport::Transport;
use crate::wire::address::Address;

/// A stack configuration that cannot be built: an unknown protocol, a bad attribute or a socket that cannot bind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildError(pub String);
impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for BuildError {}
impl From<std::io::Error> for BuildError {
    fn from(e: std::io::Error) -> BuildError {
        BuildError(e.to_string())
    }
}

fn invalid(e: impl std::fmt::Display) -> BuildError {
    BuildError(e.to_string())
}

/// The protocols a channel calls itself, each by its type; the stack has them too.
pub(crate) struct BuiltStack {
    pub(crate) stack: Arc<RunningStack>,
    /// The transport: `TCP` or `SHARED_LOOPBACK`.
    pub(crate) transport: Arc<dyn Transport>,
    pub(crate) nakack2: Arc<Nakack2>,
    pub(crate) unicast3: Arc<Unicast3>,
    pub(crate) stable: Arc<Stable>,
    pub(crate) gms: Arc<Gms>,
    pub(crate) ufc: Option<Arc<Ufc>>,
    pub(crate) mfc: Option<Arc<Mfc>>,
    pub(crate) frag2: Option<Arc<Frag2>>,
    pub(crate) fd_all3: Option<Arc<FdAll3>>,
    pub(crate) verify_suspect2: Option<Arc<VerifySuspect2>>,
    pub(crate) merge3: Option<Arc<Merge3>>,
    /// `DISCARD`, between the protocols and the transport of every `SHARED_LOOPBACK` stack.
    pub(crate) discard: Option<Arc<Discard>>,
}

/// Builds the protocols of `stack` for the member `local` and binds the transport; returns them with what the receive
/// task takes messages from. The stack is checked before anything binds.
pub(crate) async fn build_stack(
    stack: &ProtocolStack,
    local: Address,
    sockets: Arc<dyn SocketFactory>,
    // the channel's stack, stopped, when this one renews it
    previous: Option<&Arc<RunningStack>>,
) -> Result<(BuiltStack, Incoming), BuildError> {
    let (transport_plan, order) = plan_chain(stack)?;
    // once for a channel: one that renews its stack has been told
    if previous.is_none() {
        for planned in std::iter::once(&transport_plan).chain(&order) {
            if let Some(config) = &planned.config {
                crate::conf::attributes::warn_without_effect(&planned.name, config);
            }
        }
    }
    let is_coord = previous.map_or_else(|| Arc::new(AtomicBool::new(false)), |p| p.coordinator_flag().clone());

    if transport_plan.is("SHARED_LOOPBACK") {
        let (sl, frames) = SharedLoopback::new(local.clone(), is_coord.clone());
        // DISCARD sits between the protocols and the transport, inactive until a test configures it
        let discard = Discard::new(Arc::new(sl), local.clone());
        let (running, incoming) = under(previous, "SHARED_LOOPBACK", discard.clone(), frames, &local, &is_coord, order.len());
        let ports = Ports { bind_port: 0, port_range: 0, bind_addr: None, bundler: BundlerConfig::default() };
        let renews = previous.is_some();
        return Ok((build_protocols(running, renews, &order, discard.clone(), Some(discard), ports, local, is_coord)?, incoming));
    }

    let default_config = ProtocolConfig::new("TCP");
    let transport_config = transport_plan.config.as_ref().unwrap_or(&default_config);
    let config = TcpConfig::from_protocol_config_in(transport_config, stack_of(stack.properties())).map_err(invalid)?;
    let connect_timeout = sock_conn_timeout(transport_config).map_err(invalid)?;
    let settings = SocketSettings::from_protocol_config(transport_config).map_err(invalid)?;
    let (tcp, frames) = Tcp::bind_configured(&config, &settings, sockets).await?;
    tcp.set_sock_conn_timeout(connect_timeout);
    let max_size = match transport_config.get("bundler.max_size") {
        Some(v) => v.parse().unwrap_or(0),
        None => BundlerConfig::default().max_size,
    };
    let bundler = BundlerConfig { max_size, ..BundlerConfig::default() };
    check_frag_size(&order, &bundler)?;
    let ports = Ports { bind_port: tcp.bind_port(), port_range: tcp.port_range(), bind_addr: Some(config.bind_addr), bundler };
    let tcp: Arc<dyn Transport> = Arc::new(tcp);
    let (running, incoming) = under(previous, "TCP", tcp.clone(), frames, &local, &is_coord, order.len());
    match build_protocols(running, previous.is_some(), &order, tcp.clone(), None, ports, local, is_coord) {
        Ok(built) => Ok((built, incoming)),
        Err(e) => {
            tcp.stop().await;
            Err(e)
        }
    }
}

/// The stack the protocols go into: a new one, or `previous` on the new transport.
fn under(
    previous: Option<&Arc<RunningStack>>, name: &'static str, transport: Arc<dyn Transport>, frames: mpsc::UnboundedReceiver<Received>,
    local: &Address, is_coord: &Arc<AtomicBool>, protocols: usize,
) -> (Arc<RunningStack>, Incoming) {
    match previous {
        Some(stack) => (stack.clone(), stack.relink(transport, frames, local.clone())),
        None => RunningStack::new(name, transport, frames, local.clone(), is_coord.clone(), protocols as u64),
    }
}

/// What the protocols take from the transport: its ports, which `dns.DNS_PING` asks its peers on, among them.
struct Ports {
    bind_port: u16,
    port_range: u16,
    /// Where the transport listens, which is not what it tells its peers when it has an `external_addr`.
    bind_addr: Option<std::net::IpAddr>,
    /// The transport's bundler, which a fragment has to fit.
    bundler: BundlerConfig,
}

/// `FRAG2.init()`: a fragment has to fit a bundle (`FRAG4` checks itself against the default one).
fn check_frag_size(order: &[Planned], bundler: &BundlerConfig) -> Result<(), BuildError> {
    for planned in order.iter().filter(|p| p.name == "FRAG4") {
        let size = planned.config.as_ref().and_then(|c| c.get("frag_size")).and_then(|v| v.parse::<usize>().ok());
        let size = size.unwrap_or(Frag4Config::default().frag_size);
        if size >= bundler.max_size {
            return Err(BuildError(format!("frag_size ({size}) has to be < TP.max_bundle_size ({})", bundler.max_size)));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_protocols(
    stack: Arc<RunningStack>, renews: bool, order: &[Planned], transport: Arc<dyn Transport>, discard: Option<Arc<Discard>>,
    ports: Ports, local: Address, is_coord: Arc<AtomicBool>,
) -> Result<BuiltStack, BuildError> {
    // a protocol's key is its index in `order`
    let mut protocols: Vec<Option<Arc<dyn Protocol>>> = order.iter().map(|_| None).collect();
    let find = |name: &str| order.iter().position(|p| p.is(name));
    let config = |at: usize| order[at].config.as_ref();
    let below = |at: usize| stack.transport_below(at as u64);

    // `Event.FIND_MBRS` stops at the first discovery protocol below `GMS`, the topmost one
    let mut discovery: Option<Arc<dyn Discovery>> = None;
    let mut view_listeners: Vec<Arc<dyn ViewListener>> = Vec::new();
    // the application's protocols of the stopped stack stay, and learn the new address
    let previous = if renews { stack.chain() } else { Arc::default() };
    previous.iter().for_each(|e| e.set_address(&local, transport.local_address()));
    let kept = |key: u64| previous.iter().find(|e| e.key() == key);
    // the application's among `protocols`, each with itself as discovery protocol if it is one
    let mut applications: Vec<Option<Option<Arc<dyn Discovery>>>> = order.iter().map(|_| None).collect();
    for (at, planned) in order.iter().enumerate() {
        if let (Some(class), Some(config)) = (&planned.class, &planned.config) {
            if renews {
                // one taken out, or replaced, stays so
                discovery = kept(at as u64).and_then(|e| e.discovery()).or(discovery);
                continue;
            }
            let created = class.create(config, &stack.context(at as u64, planned.id))?;
            protocols[at] = Some(created.protocol);
            discovery = created.discovery.clone().or(discovery);
            applications[at] = Some(created.discovery);
        } else if planned.is("TCPPING") {
            let mut config = config(at).map(TcpPingConfig::from_protocol_config).transpose().map_err(invalid)?.unwrap_or_default();
            if ports.bind_port != 0 {
                config.default_port = ports.bind_port;
            }
            let p = Arc::new(TcpPing::new(below(at), config, local.clone(), is_coord.clone()));
            view_listeners.push(p.clone());
            protocols[at] = Some(p.clone());
            discovery = Some(p);
        } else if planned.is("DNS_PING") {
            let default_config = ProtocolConfig::new("DNS_PING");
            let config = DnsPingConfig::from_protocol_config(config(at).unwrap_or(&default_config)).map_err(invalid)?;
            // `DNS_PING.init()` calls `validateProperties()` eagerly, before the channel can even
            // start — mirrored here rather than deferred to the first `find_members` call.
            config.validate().map_err(invalid)?;
            let p = Arc::new(DnsPing::new(below(at), ports.bind_port, ports.port_range, config, local.clone(), is_coord.clone()));
            view_listeners.push(p.clone());
            protocols[at] = Some(p.clone());
            discovery = Some(p);
        } else if planned.is("SHARED_LOOPBACK_PING") {
            let p = Arc::new(SharedLoopbackDiscovery::below(discard.clone()));
            protocols[at] = Some(p.clone());
            discovery = Some(p);
        }
    }
    // and a discovery protocol put in at run time is asked from now on
    let mut inserted = previous.iter().filter(|e| e.key() >= order.len() as u64).filter_map(|e| kept(e.key())?.discovery());
    let discovery = inserted.next_back().or(discovery);
    let discovery = discovery.ok_or_else(|| BuildError("stack config has no discovery protocol".into()))?;

    let flow_control = |at: usize| config(at).map(FlowControlConfig::from_protocol_config).transpose().map_err(invalid);

    let mut ufc = None;
    if let Some(at) = find("UFC") {
        let p = Ufc::new(local.clone(), below(at), flow_control(at)?.unwrap_or_default());
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        ufc = Some(p);
    }
    let mut mfc = None;
    if let Some(at) = find("MFC") {
        let p = Mfc::new(local.clone(), below(at), flow_control(at)?.unwrap_or_default());
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        mfc = Some(p);
    }
    let mut frag2 = None;
    if let Some(at) = find("FRAG2") {
        let config = config(at).map(Frag2Config::from_protocol_config).transpose().map_err(invalid)?.unwrap_or_default();
        let p = Frag2::new_checked(config, &ports.bundler).map_err(invalid)?;
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        frag2 = Some(p);
    }
    let mut fd_all3 = None;
    if let Some(at) = find("FD_ALL3") {
        let p = FdAll3::new(local.clone(), below(at), config(at).map(FdAll3Config::from_protocol_config).unwrap_or_default());
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        fd_all3 = Some(p);
    }
    let mut fd_sock2 = None;
    if let Some(at) = find("FD_SOCK2") {
        if discard.is_some() {
            return Err(BuildError(
                "FD_SOCK2 needs TCP: SHARED_LOOPBACK has no IP address to listen on".into(),
            ));
        }
        // its `bind_addr` is looked up in the family the transport is bound to
        let family = if ports.bind_addr.is_some_and(|ip| ip.is_ipv6()) { StackType::IPv6 } else { StackType::IPv4 };
        let config = config(at)
            .map(|c| FdSock2Config::from_protocol_config_in(c, family))
            .transpose()?
            .unwrap_or_default();
        let p = FdSock2::new(local.clone(), below(at), config);
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        fd_sock2 = Some(p);
    }
    let mut verify_suspect2 = None;
    if let Some(at) = find("VERIFY_SUSPECT2") {
        let p = VerifySuspect2::new(local.clone(), below(at), config(at).map(VerifySuspect2Config::from_protocol_config).unwrap_or_default());
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        if let Some(fd) = &fd_all3 {
            fd.set_suspect_target(p.clone() as Arc<dyn SuspectTarget>);
        }
        verify_suspect2 = Some(p);
    }
    let mut merge3 = None;
    if let Some(at) = find("MERGE3") {
        let p = Merge3::new(local.clone(), below(at), discovery.clone(), config(at).map(Merge3Config::from_protocol_config).unwrap_or_default());
        view_listeners.push(p.clone());
        protocols[at] = Some(p.clone());
        merge3 = Some(p);
    }

    let place = |name: &str| find(name).ok_or_else(|| BuildError(format!("the stack has no {name}")));

    let at = place("NAKACK2")?;
    let nakack2 = Arc::new(Nakack2::new(local.clone(), below(at), config(at).map(Nakack2Config::from_protocol_config).unwrap_or_default()));
    nakack2.spawn_retransmit_task();
    view_listeners.push(nakack2.clone());
    protocols[at] = Some(nakack2.clone());

    let at = place("UNICAST3")?;
    let unicast3 = Arc::new(Unicast3::new(local.clone(), below(at), config(at).map(Unicast3Config::from_protocol_config).unwrap_or_default()));
    unicast3.spawn_retransmit_task();
    view_listeners.push(unicast3.clone());
    protocols[at] = Some(unicast3.clone());

    let at = place("GMS")?;
    let gms_config = config(at).map(GmsConfig::from_protocol_config).unwrap_or_default();
    let gms = Arc::new(Gms::new(local.clone(), below(at), discovery, gms_config, is_coord, view_listeners, unicast3.clone()));
    gms.set_nakack2(nakack2.clone());
    Gms::init_self_ref(&gms);
    // `FD_ALL3`'s SUSPECT goes up the stack: to `VERIFY_SUSPECT2` if the stack has one, to `GMS` otherwise
    if let (Some(fd), None) = (&fd_all3, &verify_suspect2) {
        fd.set_suspect_target(gms.clone() as Arc<dyn SuspectTarget>);
    }
    if let Some(vs) = &verify_suspect2 {
        match &fd_sock2 {
            Some(fd) => vs.set_target(Arc::new(GmsAndFdSock2 {
                gms: gms.clone(),
                fd: fd.clone(),
            })),
            None => vs.set_target(gms.clone() as Arc<dyn SuspectTarget>),
        }
    }
    if let Some(fd) = &fd_sock2 {
        fd.set_suspect_target(match &verify_suspect2 {
            Some(vs) => vs.clone() as Arc<dyn SuspectTarget>,
            None => gms.clone(),
        });
    }
    if let Some(m3) = &merge3 {
        m3.set_gms(gms.clone());
    }
    gms.add_membership_listener(Arc::new(ViewEvents(Arc::downgrade(&stack))));
    protocols[at] = Some(gms.clone());

    let at = place("STABLE")?;
    let stable_config = config(at).map(StableConfig::from_protocol_config).unwrap_or_default();
    let stable = Arc::new(Stable::new(local, below(at), gms.clone(), nakack2.clone(), stable_config));
    stable.spawn_gossip_task();
    protocols[at] = Some(stable.clone());

    let entries = order.iter().zip(protocols).zip(applications).enumerate();
    let chain: Vec<_> = entries
        .filter_map(|(at, ((planned, p), application))| {
            let (at, p) = (at as u64, p?);
            Some(Arc::new(match application {
                Some(discovery) => Entry::made(at, &planned.name, p, discovery),
                None => Entry::new(at, &planned.name, false, p),
            }))
        })
        .collect();
    if renews {
        stack.renew_chain(&chain);
    } else {
        stack.set_chain(chain);
    }
    Ok(BuiltStack { stack, transport, nakack2, unicast3, stable, gms, ufc, mfc, frag2, fd_all3, verify_suspect2, merge3, discard })
}

/// Where `VERIFY_SUSPECT2` reports in a stack with `FD_SOCK2`: its `UNSUSPECT` goes down the stack to `FD_SOCK2` as
/// well as up to `GMS`.
struct GmsAndFdSock2 {
    gms: Arc<Gms>,
    fd: Arc<FdSock2>,
}

impl SuspectTarget for GmsAndFdSock2 {
    fn suspect<'a>(&'a self, mbrs: Vec<Address>) -> BoxFuture<'a, ()> {
        SuspectTarget::suspect(&*self.gms, mbrs)
    }

    fn unsuspect<'a>(&'a self, mbr: Address) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.fd.broadcast_unsuspect(mbr.clone()).await;
            SuspectTarget::unsuspect(&*self.gms, mbr).await;
        })
    }
}
