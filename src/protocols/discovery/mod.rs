//! Discovery protocols. `org.jgroups.protocols.Discovery` (the shared base class) is mostly out of
//! scope — see `tcpping.rs`'s module doc comment — but its actual request/response wire behaviour
//! (`Discovery.handle`, `TCPPING.findMembers`, with a `Responses` collector) is ported here.
//! Anything multi-round (`num_discovery_runs > 1`) is out of scope; see `responses.rs`'s doc comment for why
//! `Responses` itself is a non-blocking stand-in rather than a literal port.
//!
//! **`send_discovery_requests`/`handle_ping_message` take a `prot_id`**: `Discovery.java`'s own `findMembers`/`handle` are shared by every subclass, but each
//! subclass's messages are keyed under *its own* protocol id (`Message#putHeader(this.getId(),
//! hdr)`, `this` being the concrete `TCPPING`/`DNS_PING` instance) — `jg-protocol-ids.xml` gives
//! `TCPPING` and `dns.DNS_PING` different ids. `PingHeader`/`PingData` are otherwise byte-identical
//! between the two (`jg-magic-map.xml` lists `PingHeader` under 53 for both), so only the protocol id
//! parameter differs; the wire logic itself is not duplicated per protocol.

use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::conf::ProtocolConfig;
use crate::stack::BoxFuture;
use crate::transport::Transport;

pub mod dns_ping;
pub mod file_ping;
pub mod jdbc_ping2;
pub mod ping_data;
pub mod ping_table;
pub mod ping_text;
pub mod protocol;
pub mod resolver;
pub mod responses;
pub mod tcpping;

pub use dns_ping::{DnsPing, DnsPingConfig};
pub use ping_data::{marshal, unmarshal, PingData};
pub use protocol::TcpPing;
pub use resolver::{DnsRecordType, DnsResolver, FixtureDnsResolver, ServerDnsResolver, SystemDnsResolver, MAX_ANSWERS, MAX_HOSTS};
pub use responses::Responses;

use crate::util::name_cache;
use crate::wire::address::Address;
use crate::wire::header::{PingHeader, PING_GET_MBRS_REQ, PING_GET_MBRS_RSP};
use crate::wire::message::{self, Message};

/// What `protocols::gms::protocol::Gms` needs from a discovery protocol, object-safe so `Gms` can
/// hold a ported one or the application's own ([`ProtocolClass::discovery`](crate::stack::ProtocolClass::discovery)) behind one
/// `Arc<dyn Discovery>`. Mirrors `transport::Transport`'s shape/reasoning exactly.
pub trait Discovery: Send + Sync {
    /// `Discovery.findMembers`: asks the cluster `cluster_name` for its members and collects the answers until `timeout`, or the first coordinator's answer if `break_on_coord_rsp`,
    /// which also says this is the initial discovery of a join (a request's `initial_discovery`).
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, timeout: Duration) -> BoxFuture<'a, Responses>;
}

/// The `Discovery` defaults the protocols share.
pub(crate) const DISCOVERY_RSP_EXPIRY_TIME: Duration = Duration::from_secs(60);
pub(crate) const MAX_MEMBERS_IN_DISCOVERY_REQUEST: i32 = 500;

/// A time of a `Discovery` attribute in milliseconds, `None` when left out; `Discovery.init` refuses a negative
/// `stagger_timeout`, and no time here is one.
pub(crate) fn millis(cfg: &ProtocolConfig, name: &str) -> Result<Option<Duration>, String> {
    let parse = |v: &str| v.trim().parse().map(Duration::from_millis).map_err(|_| format!("invalid {name}: {v:?}"));
    cfg.get(name).map(parse).transpose()
}

/// `Discovery.max_members_in_discovery_request`: a request names the members it is for only up to this many.
pub(crate) fn wanted(members: &[Address], max: i32) -> Option<&[Address]> {
    usize::try_from(max).is_ok_and(|max| members.len() <= max).then_some(members)
}

/// `TCPPING.findMembers`, `protocols/TCPPING.java:180-211`, restricted to the parts discovery
/// uses here: build one `PingData` describing this node (logical address, physical address, and —
/// when given — the known membership, matching `data.mbrs(members)`), wrap it in a `GET_MBRS_REQ`
/// and send it to every resolved initial host except ourselves. Errors from an individual send are
/// swallowed (`TCPPING.sendDiscoveryRequest`'s own try/log, `:213-220`) — one unreachable host must
/// not stop discovery against the rest.
#[allow(clippy::too_many_arguments)]
pub async fn send_discovery_requests(
    tcp: &dyn Transport,
    physical_targets: &[SocketAddr],
    local_logical: &Address,
    local_physical: &Address,
    cluster_name: &str,
    initial_discovery: bool,
    known_members: Option<&[Address]>,
    prot_id: i16,
) {
    let mut pd = PingData::full(Some(local_logical.clone()), false, name_cache::get(local_logical).as_deref(), Some(local_physical.clone()));
    if let Some(mbrs) = known_members {
        pd = pd.mbrs(mbrs.to_vec());
    }
    let mut payload = Vec::new();
    marshal(&[pd], &mut payload);

    let mut hdr = PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some(cluster_name));
    hdr.initial_discovery = initial_discovery;

    for target in physical_targets {
        let dest = socket_addr_to_address(*target);
        if &dest == local_physical {
            continue; // "no need to send the request to myself", TCPPING.java:198
        }
        let mut msg = Message::bytes(Some(dest.clone()), payload.clone());
        msg.src = Some(local_logical.clone());
        msg.set_flag(message::FLAG_OOB);
        msg.set_flag(message::FLAG_DONT_BUNDLE);
        msg.transient_flags |= message::TRANSIENT_FLAG_DONT_LOOPBACK;
        msg.put_header(prot_id, crate::wire::header::HeaderValue::Ping(hdr.clone()));
        let _ = tcp.send_wire(Some(&dest), &msg).await; // best-effort, matching TCPPING.java:213-220
    }
}

/// `Discovery.addDiscoveryResponseToCaches`, the address part: each member is reached where its own `PingData` says,
/// whoever sent the message (a coordinator also answers about other members). A member that describes itself without
/// an address is reached where the frame came from.
async fn remember_members(tcp: &dyn Transport, data: &[PingData], sender: Option<&Address>, sender_physical: Address) {
    for d in data {
        let Some(logical) = d.sender.as_ref().or(sender) else { continue };
        let own = (Some(logical) == sender).then(|| sender_physical.clone());
        if let Some(physical) = d.physical_addr.clone().or(own) {
            tcp.remember_physical(logical.clone(), physical).await;
        }
    }
}

fn socket_addr_to_address(sa: SocketAddr) -> Address {
    Address::IpAddress { ip: sa.ip(), scope_id: 0, port: sa.port() }
}

/// What `handle_ping_message` did with an incoming `PingHeader`-carrying message — `channel.rs`
/// acts on this (recording a response, learning a logical<->physical mapping) without needing to
/// know the wire-level details itself.
#[derive(Debug)]
pub enum DiscoveryEvent {
    /// A `GET_MBRS_RSP` arrived, carrying one `PingData` per member the responder reports (never empty).
    Response(Vec<PingData>),
    /// A `GET_MBRS_REQ` arrived and a `GET_MBRS_RSP` reply was already sent back; carries the
    /// requester's own `PingData` (present unless `use_ip_addrs` — never the case here — made the
    /// payload empty, `Discovery.handle`'s `data != null` guard, `Discovery.java:316-326`) so the
    /// caller can learn its logical<->physical mapping too.
    RequestAnswered(Vec<PingData>),
    /// A `GET_MBRS_REQ` arrived, named our cluster, but named specific members we aren't one of
    /// (`Discovery.java:367-371`'s `mbrs != null && !mbrs.contains(local_addr)` guard) — no reply
    /// was sent, but the requester's `PingData` (if present) is still returned so the caller can
    /// learn its logical<->physical mapping, matching upstream recording it unconditionally before
    /// that guard runs (`Discovery.java:319-323`).
    RequestIgnored(Vec<PingData>),
    /// The request named a different cluster; nothing was sent or recorded
    /// (`Discovery.java:333-338`).
    ClusterMismatch,
    /// A `GET_MBRS_RSP` carried no `PingData` payload — malformed, nothing to record.
    Malformed,
}

/// `Discovery.handle(PingHeader, Message)`, `protocols/Discovery.java:290-330` (the `GET_MBRS_REQ`/
/// `GET_MBRS_RSP` cases only). `sender_physical` is the physical peer address the frame actually arrived
/// from (what `Tcp`/`TcpServer` key connections by); the reply, when one is sent, is routed there
/// directly rather than through the logical-address cache (the requester's physical address is
/// already known — it's who just connected to us).
#[allow(clippy::too_many_arguments)]
pub async fn handle_ping_message(
    tcp: &dyn Transport,
    hdr: &PingHeader,
    payload: &[u8],
    sender_physical: &Address,
    local_logical: &Address,
    local_physical: &Address,
    cluster_name: &str,
    is_coord: bool,
    prot_id: i16,
) -> DiscoveryEvent {
    // a server on its own: what a caller without a view can say
    let answers = Answers { members: vec![local_logical.clone()], is_coord, ..Answers::default() };
    handle_ping(tcp, hdr, payload, sender_physical, local_logical, local_physical, cluster_name, &answers, prot_id).await
}

/// What a `GET_MBRS_REQ` is answered from.
#[derive(Default)]
pub(crate) struct Answers {
    /// The members of the installed view, coordinator first; empty until this node is a server.
    pub members: Vec<Address>,
    pub is_coord: bool,
    /// `Discovery.return_entire_cache`.
    pub return_entire_cache: bool,
    /// `Discovery.max_rank_to_reply`; 0 answers whatever the rank.
    pub max_rank_to_reply: usize,
    /// `Discovery.stagger_timeout` and the transport the delayed answer goes out on; `None` answers at once.
    pub stagger: Option<(Arc<dyn Transport>, Duration)>,
}

impl Answers {
    /// `Util.getRank`: the place in the view, 1 for the coordinator, 0 outside it.
    fn rank(&self, member: &Address) -> usize {
        self.members.iter().position(|m| m == member).map_or(0, |i| i + 1)
    }

    /// `Discovery.sendDiscoveryResponse`'s `sleep_time`: members of the view answer one after the other, the
    /// coordinator at once; one outside it picks a time in the window.
    fn stagger_delay(&self, local: &Address, window: Duration) -> Duration {
        let window = window.as_millis().min(u64::MAX.into()) as u64;
        let (rank, size) = (self.rank(local) as u64, self.members.len() as u64);
        let millis = match rank {
            // `Util.random(n)`: 1 to n
            0 => RandomState::new().hash_one(0u8) % window.max(1) + 1,
            _ => (window.saturating_mul(rank) / size).saturating_sub(window / size),
        };
        Duration::from_millis(millis)
    }

    /// The `PingData` of `member` as this node reports it.
    fn describe(&self, member: &Address, local_logical: &Address, physical: Address) -> PingData {
        let coord = if member == local_logical { self.is_coord } else { self.members.first() == Some(member) };
        let name = name_cache::get(member);
        PingData::full(Some(member.clone()), !self.members.is_empty(), name.as_deref(), Some(physical)).coord(coord)
    }

    async fn entire_cache(&self, tcp: &dyn Transport, local_logical: &Address, local_physical: &Address) -> Vec<PingData> {
        let mut list = vec![self.describe(local_logical, local_logical, local_physical.clone())];
        for member in self.members.iter().filter(|m| *m != local_logical) {
            if let Some(physical) = tcp.cached_physical(member).await {
                list.push(self.describe(member, local_logical, physical));
            }
        }
        list
    }
}

/// `Discovery.sendDiscoveryResponse(List<PingData>, Address)`.
#[allow(clippy::too_many_arguments)]
async fn send_response(
    tcp: &dyn Transport, answers: &Answers, requester: &[PingData], list: Vec<PingData>, sender_physical: &Address,
    local_logical: &Address, cluster_name: &str, prot_id: i16,
) {
    // Addressed to the requester's logical address (`msg.getSrc()`), which a JGroups peer checks
    // (`TP.unicastDestMismatch`) before accepting a unicast frame. Falls back to our own address when the request
    // carried no `PingData` (nothing to learn the requester's logical address from).
    let dest = requester.first().and_then(|d| d.sender.clone()).unwrap_or_else(|| local_logical.clone());
    if let Some((transport, window)) = &answers.stagger {
        let delay = answers.stagger_delay(local_logical, *window);
        let (transport, physical) = (transport.clone(), sender_physical.clone());
        let (local, cluster) = (local_logical.clone(), cluster_name.to_string());
        // off the receive path: the sender of the request waits, nobody else
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            send_response_to(&*transport, dest, list, &physical, &local, &cluster, prot_id).await;
        });
        return;
    }
    send_response_to(tcp, dest, list, sender_physical, local_logical, cluster_name, prot_id).await;
}

async fn send_response_to(
    tcp: &dyn Transport, dest: Address, list: Vec<PingData>, physical: &Address, local_logical: &Address, cluster_name: &str,
    prot_id: i16,
) {
    let mut payload = Vec::new();
    marshal(&list, &mut payload);
    let hdr = PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some(cluster_name));

    let mut msg = Message::bytes(Some(dest), payload);
    msg.src = Some(local_logical.clone());
    msg.set_flag(message::FLAG_OOB);
    msg.set_flag(message::FLAG_DONT_BUNDLE);
    msg.transient_flags |= message::TRANSIENT_FLAG_DONT_BLOCK;
    msg.put_header(prot_id, crate::wire::header::HeaderValue::Ping(hdr));
    let _ = tcp.send_wire(Some(physical), &msg).await;
}

/// `Discovery.disseminateDiscoveryInformation`: tells each of `new` where every other member of `answers.members` is,
/// and every member that was there before where each of `new` is. One response names one member; a member whose address
/// is unknown is left out.
pub(crate) async fn disseminate(
    tcp: &dyn Transport, answers: &Answers, new: &[Address], local_logical: &Address, cluster_name: &str, prot_id: i16,
) {
    // hashed: a view's size comes from the network
    let joined: HashSet<&Address> = new.iter().collect();
    let mut targets = Vec::new();
    let mut known = Vec::new();
    for member in answers.members.iter().filter(|m| *m != local_logical) {
        if let Some(physical) = tcp.cached_physical(member).await {
            targets.push((member, physical.clone()));
            known.push((member, physical));
        }
    }
    let tell = |about: &Address, at: &Address| answers.describe(about, local_logical, at.clone());
    for (about, at) in &known {
        for (target, physical) in targets.iter().filter(|(t, _)| joined.contains(t)) {
            send_response_to(tcp, (*target).clone(), vec![tell(about, at)], physical, local_logical, cluster_name, prot_id).await;
        }
    }
    for (about, at) in known.iter().filter(|(m, _)| joined.contains(m)) {
        for (target, physical) in targets.iter().filter(|(t, _)| !joined.contains(t)) {
            send_response_to(tcp, (*target).clone(), vec![tell(about, at)], physical, local_logical, cluster_name, prot_id).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_ping(
    tcp: &dyn Transport,
    hdr: &PingHeader,
    payload: &[u8],
    sender_physical: &Address,
    local_logical: &Address,
    local_physical: &Address,
    cluster_name: &str,
    answers: &Answers,
    prot_id: i16,
) -> DiscoveryEvent {
    // `Discovery.readPingData`: a payload that does not decode is no data
    let data = if payload.is_empty() { Vec::new() } else { unmarshal(&mut crate::wire::stream::WireReader::new(payload)).unwrap_or_default() };
    // `Discovery.addDiscoveryResponseToCaches`: each sender's logical name goes into the `NameCache`. Run for a
    // request after the cluster-name check and before the member filter, and for a response
    // (`handleDiscoveryResponse`).
    let learn_names = |list: &[PingData]| {
        for d in list {
            if let (Some(addr), Some(name)) = (&d.sender, &d.logical_name) {
                name_cache::add(addr, name);
            }
        }
    };

    match hdr.kind {
        PING_GET_MBRS_REQ => {
            if hdr.cluster_name.as_deref() != Some(cluster_name) {
                return DiscoveryEvent::ClusterMismatch; // Discovery.java:332-338
            }
            learn_names(&data);
            if answers.return_entire_cache {
                // JGRP-1492, JGRP-2741: one response naming this member and every member of the view whose address is
                // known, whatever the request names
                let list = answers.entire_cache(tcp, local_logical, local_physical).await;
                send_response(tcp, answers, &data, list, sender_physical, local_logical, cluster_name, prot_id).await;
                return DiscoveryEvent::RequestAnswered(data);
            }
            if answers.max_rank_to_reply > 0 && hdr.initial_discovery && answers.rank(local_logical) > answers.max_rank_to_reply {
                return DiscoveryEvent::RequestIgnored(data);
            }
            // "Drop the response if PingData.mbrs is not empty/null and doesn't contain myself" — the members of
            // every entry together
            let named = data.iter().any(|d| d.mbrs.as_ref().is_some_and(|m| !m.is_empty()));
            if named && !data.iter().any(|d| d.mbrs.as_ref().is_some_and(|m| m.contains(local_logical))) {
                return DiscoveryEvent::RequestIgnored(data);
            }

            let response = answers.describe(local_logical, local_logical, local_physical.clone());
            send_response(tcp, answers, &data, vec![response], sender_physical, local_logical, cluster_name, prot_id).await;

            DiscoveryEvent::RequestAnswered(data)
        }
        PING_GET_MBRS_RSP => {
            if data.is_empty() {
                return DiscoveryEvent::Malformed;
            }
            learn_names(&data);
            DiscoveryEvent::Response(data)
        }
        other => panic!("PingHeader kind {other} is out of scope (only GET_MBRS_REQ/RSP exist)"),
    }
}

// ==================================================================================
// Discovery-protocol-agnostic seam
// ==================================================================================
//
// The object-safe `Discovery` trait above (named to mirror the sibling `transport::Transport`
// trait) is the one seam between `Gms` and its discovery protocol. `TcpPing`, `DnsPing` and
// `SharedLoopbackDiscovery` all implement it, so `Gms` holds one `Arc<dyn Discovery>` regardless
// of which protocol the stack XML named.

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::tcp::{Tcp, TcpConfig};
    use crate::wire::header::HeaderValue;
    use crate::wire::ids::PROT_ID_TCPPING;
    use crate::wire::message::Payload;

    #[test]
    fn socket_addr_converts_to_ip_address() {
        let sa: SocketAddr = "127.0.0.1:7800".parse().unwrap();
        assert_eq!(socket_addr_to_address(sa), Address::ip4(127, 0, 0, 1, 7800));
    }

    async fn bound() -> (Tcp, tokio::sync::mpsc::UnboundedReceiver<crate::transport::tcp::server::Received>) {
        let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: true };
        Tcp::bind(&cfg).await.unwrap()
    }

    fn ip_to_socket_addr(a: &Address) -> SocketAddr {
        match a {
            Address::IpAddress { ip, port, .. } => SocketAddr::new(*ip, *port),
            other => panic!("expected an IpAddress, got {other:?}"),
        }
    }

    // TCPPING.findMembers + Discovery.handle over real loopback sockets: a full GET_MBRS_REQ /
    // GET_MBRS_RSP round trip, end to end.
    #[tokio::test]
    async fn request_and_response_round_trip_over_real_sockets() {
        let (a, mut a_rx) = bound().await;
        let (b, mut b_rx) = bound().await;
        let a_logical = Address::random_uuid();
        let b_logical = Address::random_uuid();
        let a_physical = a.local_address().clone();
        let b_physical = b.local_address().clone();

        name_cache::add(&a_logical, "node-a-1");
        name_cache::add(&b_logical, "node-b-2");
        send_discovery_requests(&a, &[ip_to_socket_addr(&b_physical)], &a_logical, &a_physical, "cluster", true, None, PROT_ID_TCPPING).await;

        let (sender_physical, bytes) = b_rx.recv().await.expect("B should receive A's discovery request");
        let (_ignored, msg) = b.decode_received(sender_physical.clone(), &bytes).unwrap();
        let hdr = match msg.get_header(PROT_ID_TCPPING) {
            Some(HeaderValue::Ping(h)) => h.clone(),
            other => panic!("expected a PingHeader, got {other:?}"),
        };
        let payload = match &msg.payload {
            Payload::Bytes { array: Some(a), .. } => a.clone(),
            other => panic!("expected a Bytes payload, got {other:?}"),
        };
        let event = handle_ping_message(&b, &hdr, &payload, &sender_physical, &b_logical, &b_physical, "cluster", true, PROT_ID_TCPPING).await;
        match event {
            DiscoveryEvent::RequestAnswered(requester) => {
                let [requester] = &requester[..] else { panic!("expected the requester's PingData, got {requester:?}") };
                assert_eq!(requester.sender, Some(a_logical.clone()));
                assert_eq!(requester.logical_name.as_deref(), Some("node-a-1"), "the request carries the local logical name");
            }
            other => panic!("expected RequestAnswered(Some(..)), got {other:?}"),
        }

        let (sender_physical2, bytes2) = a_rx.recv().await.expect("A should receive B's discovery response");
        let (_ignored2, msg2) = a.decode_received(sender_physical2.clone(), &bytes2).unwrap();
        let hdr2 = match msg2.get_header(PROT_ID_TCPPING) {
            Some(HeaderValue::Ping(h)) => h.clone(),
            other => panic!("expected a PingHeader, got {other:?}"),
        };
        let payload2 = match &msg2.payload {
            Payload::Bytes { array: Some(a), .. } => a.clone(),
            other => panic!("expected a Bytes payload, got {other:?}"),
        };
        let event2 = handle_ping_message(&a, &hdr2, &payload2, &sender_physical2, &a_logical, &a_physical, "cluster", false, PROT_ID_TCPPING).await;
        match event2 {
            DiscoveryEvent::Response(list) => {
                let [pd] = &list[..] else { panic!("expected one PingData, got {list:?}") };
                assert_eq!(pd.sender, Some(b_logical));
                assert_eq!(pd.logical_name.as_deref(), Some("node-b-2"), "the response carries the responder's logical name");
                assert_eq!(pd.physical_addr, Some(b_physical));
                assert!(pd.is_coord());
            }
            other => panic!("expected Response(..), got {other:?}"),
        }

        a.stop().await;
        b.stop().await;
    }

    // `Discovery.addDiscoveryResponseToCaches`: a request or response teaches the NameCache the sender's name; a request
    // for another cluster teaches nothing.
    #[tokio::test]
    async fn a_ping_teaches_the_name_cache_the_senders_logical_name() {
        let (b, _b_rx) = bound().await;
        let b_logical = Address::random_uuid();
        let b_physical = b.local_address().clone();
        let (from_req, from_rsp, from_other) = (Address::random_uuid(), Address::random_uuid(), Address::random_uuid());
        let ping = |from: &Address| {
            let mut payload = Vec::new();
            marshal(&[PingData::full(Some(from.clone()), false, Some("learned-9"), None)], &mut payload);
            payload
        };

        let req = PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("cluster"));
        handle_ping_message(&b, &req, &ping(&from_req), &b_physical, &b_logical, &b_physical, "cluster", true, PROT_ID_TCPPING).await;
        assert_eq!(name_cache::get(&from_req).as_deref(), Some("learned-9"));

        let rsp = PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some("cluster"));
        handle_ping_message(&b, &rsp, &ping(&from_rsp), &b_physical, &b_logical, &b_physical, "cluster", false, PROT_ID_TCPPING).await;
        assert_eq!(name_cache::get(&from_rsp).as_deref(), Some("learned-9"));

        let other = PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("other"));
        handle_ping_message(&b, &other, &ping(&from_other), &b_physical, &b_logical, &b_physical, "cluster", true, PROT_ID_TCPPING).await;
        assert_eq!(name_cache::get(&from_other), None);
        b.stop().await;
    }

    // A response naming several members (a `return_entire_cache` peer) reports and learns every one of them.
    #[tokio::test]
    async fn a_response_with_several_members_reports_each() {
        let (b, _b_rx) = bound().await;
        let b_logical = Address::random_uuid();
        let b_physical = b.local_address().clone();
        let (first, second) = (Address::random_uuid(), Address::random_uuid());
        let mut payload = Vec::new();
        let list = [&first, &second].map(|a| PingData::full(Some(a.clone()), true, Some("learned-many"), Some(Address::ip4(10, 0, 0, 1, 7800))));
        marshal(&list, &mut payload);

        let rsp = PingHeader::new(PING_GET_MBRS_RSP).cluster_name(Some("cluster"));
        let event = handle_ping_message(&b, &rsp, &payload, &b_physical, &b_logical, &b_physical, "cluster", false, PROT_ID_TCPPING).await;
        let DiscoveryEvent::Response(got) = event else { panic!("expected Response(..), got {event:?}") };
        assert_eq!(got, list);
        assert_eq!(name_cache::get(&second).as_deref(), Some("learned-many"));
        b.stop().await;
    }

    // `Discovery.is_server`: false until `BECOME_SERVER`, so a node still joining says so in its answers.
    #[tokio::test]
    async fn a_node_without_a_view_does_not_claim_to_be_a_server() {
        let (a, mut a_rx) = bound().await;
        let (b, _b_rx) = bound().await;
        let (a_logical, b_logical) = (Address::random_uuid(), Address::random_uuid());
        let mut payload = Vec::new();
        marshal(&[PingData::full(Some(a_logical), false, None, None)], &mut payload);
        let req = PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("cluster"));

        let answers = Answers::default();
        handle_ping(&b, &req, &payload, a.local_address(), &b_logical, b.local_address(), "cluster", &answers, PROT_ID_TCPPING).await;

        let (sender, bytes) = a_rx.recv().await.unwrap();
        let (_, msg) = a.decode_received(sender, &bytes).unwrap();
        let Payload::Bytes { array: Some(array), .. } = &msg.payload else { panic!("{:?}", msg.payload) };
        let list = unmarshal(&mut crate::wire::stream::WireReader::new(array)).unwrap();
        assert!(!list[0].is_server(), "{list:?}");
        a.stop().await;
        b.stop().await;
    }

    #[tokio::test]
    async fn cluster_name_mismatch_is_dropped_silently() {
        let (b, mut b_rx) = bound().await;
        let a_logical = Address::random_uuid();
        let b_logical = Address::random_uuid();
        let b_physical = b.local_address().clone();

        let mut hdr = PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("other-cluster"));
        hdr.initial_discovery = true;
        let pd = PingData::full(Some(a_logical), false, None, None);
        let mut payload = Vec::new();
        marshal(&[pd], &mut payload);

        let event = handle_ping_message(&b, &hdr, &payload, &b_physical, &b_logical, &b_physical, "cluster", true, PROT_ID_TCPPING).await;
        assert!(matches!(event, DiscoveryEvent::ClusterMismatch));
        // handle_ping_message sent no reply, so nothing ever lands on b_rx.
        assert!(b_rx.try_recv().is_err());
        b.stop().await;
    }

    /// The `initial_discovery` of the request `peer` receives.
    async fn asked_as_initial(peer: &Tcp, received: &mut tokio::sync::mpsc::UnboundedReceiver<crate::transport::tcp::server::Received>) -> bool {
        let (sender, bytes) = received.recv().await.expect("a discovery request");
        let (_, msg) = peer.decode_received(sender, &bytes).unwrap();
        match msg.get_header(PROT_ID_TCPPING) {
            Some(HeaderValue::Ping(h)) => h.initial_discovery,
            other => panic!("expected a PingHeader, got {other:?}"),
        }
    }

    // `TCPPING.init()` takes the family from `bind_addr`, not from the external address the transport advertises
    #[tokio::test]
    async fn initial_hosts_of_the_bound_family_are_asked_behind_an_external_address() {
        let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        peer.set_nonblocking(true).unwrap();
        let config = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: false };
        let defaults = crate::conf::parse("<config><TCP/></config>").unwrap();
        let external = crate::transport::tcp::SocketSettings {
            external_addr: Some("::1".parse().unwrap()),
            ..crate::transport::tcp::SocketSettings::from_protocol_config(&defaults[0]).unwrap()
        };
        let (a, _rx) = Tcp::bind_configured(&config, &external, std::sync::Arc::new(crate::transport::tcp::socket::PlainSockets)).await.unwrap();
        let hosts = format!("127.0.0.1[{}]", peer.local_addr().unwrap().port());
        let config = tcpping::TcpPingConfig { initial_hosts_str: hosts, port_range: 0, ..Default::default() };
        let ping = protocol::TcpPing::new(std::sync::Arc::new(a), config, Address::random_uuid(), Default::default());
        ping.find_members("cluster", true, Duration::from_millis(100)).await;
        peer.accept().expect("the IPv4 host is asked");
    }

    // `Discovery.down`: `FIND_MBRS` (a join) is an initial discovery, `FIND_MBRS_ASYNC` (`MERGE3`) is not
    #[tokio::test]
    async fn only_the_discovery_of_a_join_is_an_initial_one() {
        let (a, _a_rx) = bound().await;
        let (b, mut b_rx) = bound().await;
        let hosts = match b.local_address() {
            Address::IpAddress { ip, port, .. } => format!("{ip}[{port}]"),
            other => panic!("expected an IpAddress, got {other:?}"),
        };
        let config = tcpping::TcpPingConfig { initial_hosts_str: hosts, port_range: 0, ..Default::default() };
        let ping = protocol::TcpPing::new(std::sync::Arc::new(a), config, Address::random_uuid(), Default::default());
        for initial in [true, false] {
            ping.find_members("cluster", initial, Duration::from_millis(100)).await;
            assert_eq!(asked_as_initial(&b, &mut b_rx).await, initial);
        }
    }
}
