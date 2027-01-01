//! `TcpPing`: the `stack::AsyncProtocol` face of `TCPPING`. Wraps the
//! free functions in `super` (`send_discovery_requests`/`handle_ping_message`) and
//! `TcpPingConfig` (`tcpping.rs`) behind the chain-of-responsibility shape
//! `stack::build_stack` assembles, so `crate::channel` no longer matches `PingHeader`s or threads
//! discovery responses through itself.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, Mutex, Semaphore};

use crate::protocols::gms::ViewListener;
use crate::stack::{AsyncProtocol, BoxFuture};
use crate::transport::tcp::Tcp;
use crate::transport::{AddressFinder, Transport};
use crate::wire::address::Address;
use crate::wire::header::HeaderValue;
use crate::wire::ids::PROT_ID_TCPPING;
use crate::wire::message::{Message, Payload};

use super::{disseminate, handle_ping_as, remember_member, send_discovery_requests, tcpping::TcpPingConfig, wanted, Discovery, DiscoveryEvent, PingData, Responses};

/// `TCPPING` (`protocols/TCPPING.java`): discovery by asking a static list of hosts.
pub struct TcpPing {
    tcp: Arc<Tcp>,
    config: TcpPingConfig,
    local_logical: Address,
    cluster_name: Mutex<Option<String>>,
    /// Shared with `protocols::gms::Gms` (set at construction by `stack::build_stack`): whether
    /// *this* node currently believes itself to be the coordinator, for the `PingData.coord` flag
    /// on a `GET_MBRS_RSP` (`Discovery.java`'s response construction reads `gms.isCoord()`
    /// indirectly; we don't have a live `gms` reference here to avoid a reference cycle, so `Gms`
    /// just keeps this flag current instead — see `Gms::set_is_coord`).
    is_coord: Arc<AtomicBool>,
    /// One per discovery under way (`Discovery.ping_responses`), each answer with whether it overwrites.
    response_txs: Mutex<Vec<mpsc::UnboundedSender<(PingData, bool)>>>,
    /// `Discovery.is_server`: set by the first view.
    is_server: AtomicBool,
    /// The members of the installed view, coordinator first.
    members: std::sync::Mutex<Vec<Address>>,
    /// `dynamic_hosts`: where members learned of are, asked besides `initial_hosts`.
    dynamic_hosts: Arc<std::sync::Mutex<VecDeque<SocketAddr>>>,
    /// `Discovery.send_cache_on_join`.
    send_cache_on_join: bool,
    /// The disseminations under way, at most [`DISSEMINATIONS`]: one can wait for dials, and views come from the
    /// network.
    disseminating: Arc<Semaphore>,
}

const DISSEMINATIONS: usize = 4;

impl TcpPing {
    /// Builds the protocol over `tcp`.
    pub fn new(tcp: Arc<Tcp>, config: TcpPingConfig, local_logical: Address, is_coord: Arc<AtomicBool>) -> TcpPing {
        TcpPing {
            tcp,
            config,
            local_logical,
            cluster_name: Mutex::new(None),
            is_coord,
            response_txs: Mutex::new(Vec::new()),
            is_server: AtomicBool::new(false),
            members: Default::default(),
            dynamic_hosts: Default::default(),
            send_cache_on_join: true,
            disseminating: Arc::new(Semaphore::new(DISSEMINATIONS)),
        }
    }

    /// `send_cache_on_join` (`Discovery.java`, true unless set): whether a coordinator tells a joiner where the members
    /// are, and them where it is.
    pub fn send_cache_on_join(mut self, send: bool) -> TcpPing {
        self.send_cache_on_join = send;
        self
    }

    /// Sets the cluster name its discovery requests carry and incoming ones are filtered on.
    pub async fn set_cluster_name(&self, name: &str) {
        *self.cluster_name.lock().await = Some(name.to_string());
    }

    /// `TCPPING.findMembers` + the blocking half of `Discovery.findMembers`/`Responses.waitFor`:
    /// sends a `GET_MBRS_REQ` to every configured initial host and collects responses for up to
    /// `timeout` (or until `break_on_coord_rsp` sees a coordinator response). Moved here unchanged
    /// from `crate::channel::JChannel::connect`; `protocols::gms::Gms::join` is now the
    /// only caller.
    pub async fn find_members(&self, cluster_name: &str, break_on_coord_rsp: bool, timeout: Duration) -> Responses {
        self.set_cluster_name(cluster_name).await;
        let (mut targets, _unresolved) = self.config.resolve_initial_hosts();
        self.tcp.set_address_finder(self.address_finder(cluster_name, targets.clone()));
        add_dynamic(&mut targets, &self.dynamic_hosts);
        let local_physical = self.tcp.local_address().clone();

        let (tx, mut rx) = mpsc::unbounded_channel();
        self.response_txs.lock().await.push(tx);
        send_discovery_requests(&self.tcp, &targets, &self.local_logical, &local_physical, cluster_name, true, None, PROT_ID_TCPPING).await;

        let mut responses = Responses::new(0, break_on_coord_rsp);
        let deadline = tokio::time::Instant::now() + timeout;
        while let Ok(Some((pd, overwrite))) = tokio::time::timeout_at(deadline, rx.recv()).await {
            if responses.add_response(pd, overwrite) {
                break;
            }
        }
        drop(rx);
        self.response_txs.lock().await.retain(|tx| !tx.is_closed());
        responses
    }

    /// `findMembers(members, false)` for the transport: asks every host for those members alone.
    fn address_finder(&self, cluster_name: &str, initial: Vec<SocketAddr>) -> AddressFinder {
        // weak: the transport keeps the finder
        let (tcp, local) = (Arc::downgrade(&self.tcp), self.local_logical.clone());
        let (cluster, initial, dynamic): (Arc<str>, Arc<[SocketAddr]>, _) = (cluster_name.into(), initial.into(), self.dynamic_hosts.clone());
        Arc::new(move |mut members| {
            let (tcp, local, cluster, initial, dynamic) = (tcp.clone(), local.clone(), cluster.clone(), initial.clone(), dynamic.clone());
            Box::pin(async move {
                let Some(tcp) = tcp.upgrade() else { return };
                members.retain(|m| *m != local);
                if members.is_empty() {
                    return;
                }
                let mut targets = initial.to_vec();
                add_dynamic(&mut targets, &dynamic);
                send_discovery_requests(&tcp, &targets, &local, tcp.local_address(), &cluster, false, wanted(&members), PROT_ID_TCPPING).await;
            })
        })
    }

    /// `Discovery.startCacheDissemination`: in a task of its own, for the members `members` has and `old` had not.
    async fn disseminate_to(&self, old: &[Address], members: &[Address]) {
        let old: HashSet<&Address> = old.iter().collect();
        let new: Vec<Address> = members.iter().filter(|m| !old.contains(m) && **m != self.local_logical).cloned().collect();
        if new.is_empty() {
            return;
        }
        let Ok(turn) = self.disseminating.clone().try_acquire_owned() else { return };
        let cluster_name = self.cluster_name.lock().await.clone().unwrap_or_default();
        let (tcp, local, members) = (self.tcp.clone(), self.local_logical.clone(), members.to_vec());
        tokio::spawn(async move {
            disseminate(&tcp, &members, &new, &local, &cluster_name, PROT_ID_TCPPING).await;
            drop(turn);
        });
    }

    /// `dynamic_hosts.addIfAbsent`, a `BoundedList`: the oldest goes when it is full.
    fn add_dynamic_host(&self, physical: &Address) {
        let limit = usize::try_from(self.config.max_dynamic_hosts).unwrap_or(0);
        let &Address::IpAddress { ip, port, .. } = physical else { return };
        let host = SocketAddr::new(ip, port);
        let mut hosts = self.dynamic_hosts.lock().unwrap_or_else(|e| e.into_inner());
        if limit == 0 || hosts.contains(&host) {
            return;
        }
        if hosts.len() >= limit {
            hosts.pop_front();
        }
        hosts.push_back(host);
    }

    async fn handle_ping(&self, hdr: crate::wire::header::PingHeader, msg: &Message, sender_physical: Address) {
        let payload = match &msg.payload {
            Payload::Bytes { array: Some(b), offset, length } => &b[*offset..*offset + *length],
            _ => &[][..],
        };
        let cluster_name = self.cluster_name.lock().await.clone().unwrap_or_default();
        let is_coord = self.is_coord.load(Ordering::SeqCst);
        let event = handle_ping_as(
            &self.tcp,
            &hdr,
            payload,
            &sender_physical,
            &self.local_logical,
            self.tcp.local_address(),
            &cluster_name,
            is_coord,
            self.is_server.load(Ordering::SeqCst),
            PROT_ID_TCPPING,
        )
        .await;
        // `Discovery.handle` adds a requester to the running discovery as it does a response (`addResponse(data, false)`),
        // whether or not it answers: nodes that start together learn of each other from the requests alone
        let response = matches!(event, DiscoveryEvent::Response(_));
        let data = match event {
            DiscoveryEvent::Response(data) | DiscoveryEvent::RequestAnswered(Some(data)) | DiscoveryEvent::RequestIgnored(Some(data)) => data,
            DiscoveryEvent::RequestAnswered(None) | DiscoveryEvent::RequestIgnored(None) | DiscoveryEvent::ClusterMismatch | DiscoveryEvent::Malformed => return,
        };
        remember_member(&self.tcp, &data, msg.src.as_ref(), sender_physical).await;
        if let Some(physical) = &data.physical_addr {
            self.add_dynamic_host(physical);
        }
        // `Discovery.handleDiscoveryResponse`: a member's answer about itself replaces what was known of it
        let overwrite = response && data.sender == msg.src;
        for tx in self.response_txs.lock().await.iter() {
            let _ = tx.send((data.clone(), overwrite));
        }
    }

    /// [`TcpPingConfig::resolve_initial_hosts`] of this protocol's configuration.
    #[allow(dead_code)]
    pub fn resolve_initial_hosts(&self) -> (Vec<SocketAddr>, std::collections::HashSet<String>) {
        self.config.resolve_initial_hosts()
    }
}

/// Appends the dynamic hosts `targets` does not name.
fn add_dynamic(targets: &mut Vec<SocketAddr>, dynamic: &std::sync::Mutex<VecDeque<SocketAddr>>) {
    for host in dynamic.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        if !targets.contains(host) {
            targets.push(*host);
        }
    }
}

impl ViewListener for TcpPing {
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.is_server.store(true, Ordering::SeqCst);
            let old = std::mem::replace(&mut *self.members.lock().unwrap_or_else(|e| e.into_inner()), members.to_vec());
            for member in members {
                if let Some(physical) = Tcp::physical_for(&self.tcp, member).await {
                    self.add_dynamic_host(&physical);
                }
            }
            // `TCPPING` is not dynamic (`Discovery.isDynamic`), so its coordinator passes on what it knows
            if self.send_cache_on_join && members.first() == Some(&self.local_logical) {
                self.disseminate_to(&old, members).await;
            }
        })
    }
}

/// `protocols::discovery::Discovery` face of `TcpPing` — what `protocols::gms::Gms::join` actually
/// calls (see `discovery::mod`'s "Discovery-protocol-agnostic seam" comment) so `Gms` can hold this, `DnsPing`, or `SharedLoopbackDiscovery` behind one `Arc<dyn Discovery>`:
/// a thin wrapper over the inherent `find_members` above, unchanged behaviour. Direct calls to
/// `tcp_ping.find_members(...)` on a concrete `&TcpPing` keep resolving to the inherent method (it
/// shadows the trait one), so this is additive, not a behaviour change for any existing caller.
impl Discovery for TcpPing {
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, timeout: Duration) -> BoxFuture<'a, Responses> {
        Box::pin(async move { TcpPing::find_members(self, cluster_name, break_on_coord_rsp, timeout).await })
    }
}

impl AsyncProtocol for TcpPing {
    fn name(&self) -> &'static str {
        "TCPPING"
    }

    fn up_message<'a>(&'a self, sender_physical: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            if let Some(HeaderValue::Ping(hdr)) = msg.get_header(PROT_ID_TCPPING) {
                let hdr = hdr.clone();
                self.handle_ping(hdr, &msg, sender_physical).await;
                None
            } else {
                Some((sender_physical, msg))
            }
        })
    }
}
