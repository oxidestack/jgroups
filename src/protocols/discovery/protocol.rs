//! `TcpPing`: the `stack::Protocol` face of `TCPPING`. Wraps the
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
use crate::stack::{BoxFuture, Protocol};
use crate::transport::{AddressFinder, Transport};
use crate::wire::address::Address;
use crate::wire::header::HeaderValue;
use crate::wire::ids::PROT_ID_TCPPING;
use crate::wire::message::{Message, Payload};

use super::{disseminate, handle_ping, remember_members, send_discovery_requests, tcpping::TcpPingConfig, wanted, Answers, Discovery, DiscoveryEvent, PingData, Responses};
use crate::protocols::MemberAddress;

/// `TCPPING` (`protocols/TCPPING.java`): discovery by asking a static list of hosts.
pub struct TcpPing {
    tcp: Arc<dyn Transport>,
    config: TcpPingConfig,
    local: MemberAddress,
    cluster_name: Mutex<Option<String>>,
    /// Shared with `protocols::gms::Gms` (set at construction by `stack::build_stack`): whether
    /// *this* node currently believes itself to be the coordinator, for the `PingData.coord` flag
    /// on a `GET_MBRS_RSP` (`Discovery.java`'s response construction reads `gms.isCoord()`
    /// indirectly; we don't have a live `gms` reference here to avoid a reference cycle, so `Gms`
    /// just keeps this flag current instead — see `Gms::set_is_coord`).
    is_coord: Arc<AtomicBool>,
    /// One per discovery running: a join's and `MERGE3`'s can overlap (`Discovery.ping_responses`). The flag of each
    /// answer is whether it overwrites an earlier one.
    response_txs: Mutex<Vec<mpsc::UnboundedSender<(PingData, bool)>>>,
    /// The members of the installed view, coordinator first.
    members: std::sync::Mutex<Vec<Address>>,
    /// `dynamic_hosts`: where members learned of are, asked besides `initial_hosts`.
    dynamic_hosts: Arc<std::sync::Mutex<VecDeque<SocketAddr>>>,
    /// The disseminations under way, at most [`DISSEMINATIONS`]: one can wait for dials, and views come from the
    /// network.
    disseminating: Arc<Semaphore>,
}

const DISSEMINATIONS: usize = 4;

impl TcpPing {
    /// Builds the protocol over `tcp`.
    pub fn new(tcp: Arc<dyn Transport>, config: TcpPingConfig, local_logical: Address, is_coord: Arc<AtomicBool>) -> TcpPing {
        TcpPing { local: MemberAddress::new(local_logical, tcp.local_address().clone()), tcp, config, cluster_name: Mutex::new(None), is_coord, response_txs: Mutex::new(Vec::new()), members: Default::default(), dynamic_hosts: Default::default(), disseminating: Arc::new(Semaphore::new(DISSEMINATIONS)) }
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
        let (mut targets, _unresolved) = match self.tcp.bind_ip() {
            Some(ip) => self.config.resolve_initial_hosts_for(ip),
            None => self.config.resolve_initial_hosts(),
        };
        self.tcp.set_address_finder(self.address_finder(cluster_name, targets.clone()));
        add_dynamic(&mut targets, &self.dynamic_hosts);
        let local_physical = self.local.physical();

        let (tx, mut rx) = mpsc::unbounded_channel();
        self.response_txs.lock().await.push(tx);
        send_discovery_requests(&*self.tcp, &targets, &self.local.logical(), &local_physical, cluster_name, break_on_coord_rsp, None, PROT_ID_TCPPING).await;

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
        let (tcp, local, physical) = (Arc::downgrade(&self.tcp), self.local.logical(), self.local.physical());
        let (cluster, initial, dynamic): (Arc<str>, Arc<[SocketAddr]>, _) = (cluster_name.into(), initial.into(), self.dynamic_hosts.clone());
        Arc::new(move |mut members| {
            let (tcp, local, cluster, initial, dynamic) = (tcp.clone(), local.clone(), cluster.clone(), initial.clone(), dynamic.clone());
            let physical = physical.clone();
            Box::pin(async move {
                let Some(tcp) = tcp.upgrade() else { return };
                members.retain(|m| *m != local);
                if members.is_empty() {
                    return;
                }
                let mut targets = initial.to_vec();
                add_dynamic(&mut targets, &dynamic);
                let wanted = wanted(&members);
                send_discovery_requests(&*tcp, &targets, &local, &physical, &cluster, false, wanted, PROT_ID_TCPPING).await;
            })
        })
    }

    /// `Discovery.startCacheDissemination`: in a task of its own, for the members `members` has and `old` had not.
    async fn disseminate_to(&self, old: &[Address], members: &[Address]) {
        let old: HashSet<&Address> = old.iter().collect();
        let new: Vec<Address> = members.iter().filter(|m| !old.contains(m) && !self.local.is(m)).cloned().collect();
        if new.is_empty() {
            return;
        }
        let Ok(turn) = self.disseminating.clone().try_acquire_owned() else { return };
        let cluster_name = self.cluster_name.lock().await.clone().unwrap_or_default();
        let answers = Answers { members: members.to_vec(), is_coord: true, ..Answers::default() };
        let (tcp, local) = (self.tcp.clone(), self.local.logical());
        tokio::spawn(async move {
            disseminate(&*tcp, &answers, &new, &local, &cluster_name, PROT_ID_TCPPING).await;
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
        let answers = Answers {
            members: self.members.lock().unwrap().clone(),
            is_coord,
            return_entire_cache: self.config.return_entire_cache,
            max_rank_to_reply: self.config.max_rank_to_reply,
        };
        let event = handle_ping(
            &*self.tcp,
            &hdr,
            payload,
            &sender_physical,
            &self.local.logical(),
            &self.local.physical(),
            &cluster_name,
            &answers,
            PROT_ID_TCPPING,
        )
        .await;
        // `Discovery.handle` adds a requester to the running discovery as it does a response (`addResponse(data, false)`),
        // whether or not it answers: nodes that start together learn of each other from the requests alone
        // an answer a member gives about itself overwrites what was known of it (`handleDiscoveryResponse`)
        let response = matches!(event, DiscoveryEvent::Response(_));
        let list = match event {
            DiscoveryEvent::Response(list) | DiscoveryEvent::RequestAnswered(list) | DiscoveryEvent::RequestIgnored(list) => list,
            DiscoveryEvent::ClusterMismatch | DiscoveryEvent::Malformed => return,
        };
        remember_members(&*self.tcp, &list, msg.src.as_ref(), sender_physical).await;
        for physical in list.iter().filter_map(|d| d.physical_addr.as_ref()) {
            self.add_dynamic_host(physical);
        }
        for tx in self.response_txs.lock().await.iter() {
            for pd in &list {
                let _ = tx.send((pd.clone(), response && pd.sender == msg.src));
            }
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

impl ViewListener for TcpPing {
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        let old = std::mem::replace(&mut *self.members.lock().unwrap(), members.to_vec());
        Box::pin(async move {
            for member in members {
                if let Some(physical) = self.tcp.cached_physical(member).await {
                    self.add_dynamic_host(&physical);
                }
            }
            // `TCPPING` is not dynamic (`Discovery.isDynamic`), so its coordinator passes on what it knows
            if self.config.send_cache_on_join && members.first().is_some_and(|m| self.local.is(m)) {
                self.disseminate_to(&old, members).await;
            }
        })
    }
}

impl Protocol for TcpPing {
    fn set_address(&self, local: &Address, physical: &Address) {
        self.local.set(local, physical);
        self.members.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(PROT_ID_TCPPING).is_none()
    }

    fn passes_down(&self, _msg: &Message) -> bool {
        true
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::channel::JChannel;

    async fn channel(initial_hosts: &str) -> JChannel {
        let xml = format!(
            "<config><TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/>\
             <TCPPING initial_hosts=\"{initial_hosts}\" port_range=\"0\"/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/>\
             <pbcast.GMS join_timeout=\"1000\"/></config>"
        );
        let channel = JChannel::new(&xml).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), channel.connect("cluster")).await.unwrap().unwrap();
        channel
    }

    /// `DiscoveryTest.testLeak` (JGRP-1983): no discovery stays in the table of running ones.
    async fn leak_from(initiator: usize) {
        let a = channel("").await;
        let Address::IpAddress { port, .. } = a.physical_address() else { panic!("no port") };
        let hosts = format!("127.0.0.1[{port}]");
        let channels = [a, channel(&hosts).await, channel(&hosts).await, channel(&hosts).await];
        tokio::time::timeout(Duration::from_secs(10), async {
            for c in &channels {
                while c.view().await.is_none_or(|v| v.size() != 4) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        })
        .await
        .expect("no view of four");

        let ping = channels[initiator].stack().find::<TcpPing>().unwrap();
        let discoveries: Vec<_> = (0..10)
            .map(|_| {
                let ping = ping.clone();
                tokio::spawn(async move { ping.find_members("cluster", false, Duration::from_secs(1)).await })
            })
            .collect();
        for discovery in discoveries {
            tokio::time::timeout(Duration::from_secs(10), discovery).await.unwrap().unwrap();
        }
        let running = ping.response_txs.lock().await.len();
        assert_eq!(running, 0, "the table of running discoveries has {running} elements");
        for c in channels.iter().rev() {
            c.close().await;
        }
    }

    // DiscoveryTest#testLeakFromCoord
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leak_from_coord() {
        leak_from(0).await;
    }

    // DiscoveryTest#testLeakFromParticipant
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leak_from_participant() {
        leak_from(3).await;
    }
}
