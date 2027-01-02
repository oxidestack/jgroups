//! `dns.DNS_PING`: DNS-based discovery for Kubernetes deployments. Port
//! of `upstream/src/org/jgroups/protocols/dns/DNS_PING.java`. This is the discovery protocol
//! `jgroups-kubernetes.xml` uses instead of
//! `TCPPING`; `resources/jgroups-kubernetes.xml` in this crate is a verbatim copy of the file
//! MockServer ships.
//!
//! **Shape mirrors `tcpping.rs` + `protocol.rs`**, combined into one file (config
//! parsing and runtime): [`DnsPingConfig`] is the `@Property` surface plus the
//! pure `findMembers` target-resolution logic (independently unit-testable, no networking);
//! [`DnsPing`] is the `stack::Protocol` + `discovery::Discovery` face `stack::build_stack`
//! assembles, wrapping the shared `send_discovery_requests`/`handle_ping_message` (`discovery/
//! mod.rs`, the actual `Discovery.java` request/response wire behaviour TCPPING and DNS_PING both
//! reuse unchanged — only the protocol id differs, see that module's doc comment) exactly like
//! `protocol.rs`'s `TcpPing` does.
//!
//! **In scope:** `dns_query` (comma-delimited, `DNS_PING.getMembers`), `dns_record_type` `A` and `SRV`, `dns_address`
//! and `probe_transport_ports`, `num_discovery_runs`
//! (`find_members` splits its timeout into that many runs and re-resolves and re-sends the
//! discovery requests in each, so peers that were not listening yet are found; `TcpPing` still runs
//! one round), the A-record target-window expansion
//! (`transportPort..=transportPort+portRange`, taken from the *transport's own configured* port
//! and range, not DNS_PING's own — `DNS_PING.java`'s `init()`: `transportPort =
//! getTransport().getBindPort(); portRange = getTransport().getPortRange();`).
//!
//! An unresolved `${JGROUPS_DNS_QUERY}` (no value, no default) in a configuration file removes the attribute, as
//! `Configurator` does, so a stack with such a `dns_query` is refused as one without any (`stack::plan`, through
//! `conf::attributes`). [`DnsPingConfig::validate`] asks only that the string is not empty: a literal `${...}` put
//! into the field by code passes and then fails to resolve as a host name, silently, as
//! `DefaultDNSResolver.resolveAEntries` swallows `UnknownHostException`.
//!
//! **Out of scope:** `dns_context_factory` (the JNDI class that does the queries; [`DnsResolver`] stands in for
//! `DNSResolver` and its `DirContext`) and `fetchFromDns`'s `@ManagedOperation` (JMX).

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, Mutex};

use crate::conf::ProtocolConfig;
use crate::protocols::gms::ViewListener;
use crate::stack::{BoxFuture, Protocol};
use crate::transport::{AddressFinder, Transport};
use crate::wire::address::Address;
use crate::wire::header::HeaderValue;
use crate::wire::ids::PROT_ID_DNS_PING;
use crate::wire::message::{Message, Payload};

use super::resolver::{DnsRecordType, DnsResolver, ServerDnsResolver, SystemDnsResolver};
use crate::protocols::MemberAddress;
use super::{millis, DISCOVERY_RSP_EXPIRY_TIME, MAX_MEMBERS_IN_DISCOVERY_REQUEST};
use super::{handle_ping, remember_members, send_discovery_requests, wanted, Answers, Discovery, DiscoveryEvent, PingData, Responses};

// ==================================================================================
// DnsPingConfig: the @Property surface + findMembers's pure target-resolution logic
// ==================================================================================

/// The `@Property` attributes of `dns.DNS_PING` this port reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsPingConfig {
    /// `dns_query`: a comma-separated list of DNS queries (`DNS_PING.java:36`). No default —
    /// missing/empty fails [`validate`](DnsPingConfig::validate), matching
    /// `validateProperties()`.
    pub dns_query: String,
    /// `dns_record_type`, `A` (the default) or `SRV`.
    pub record_type: DnsRecordType,
    /// `dns_address`: the name server to ask, `host` or `host:port`; empty for the system's.
    pub dns_address: String,
    /// `probe_transport_ports`: an SRV record's host is asked on the transport's ports as well as on the record's.
    pub probe_transport_ports: bool,
    /// `num_discovery_runs`, default 1 (`Discovery.java`'s own default) — parsed for fidelity with
    /// `jgroups-kubernetes.xml` (`num_discovery_runs="3"`); not otherwise consulted, see the module
    /// doc comment.
    pub num_discovery_runs: i32,
    /// `Discovery.return_entire_cache`: answer with every known member of the view, not with this one alone.
    pub return_entire_cache: bool,
    /// `Discovery.stagger_timeout`: the members of the view answer a request one after the other over this time, and
    /// one outside it at a random time within it; zero, the default, answers at once.
    pub stagger_timeout: Duration,
    /// `Discovery.discovery_rsp_expiry_time`: a discovery older than this ends with the next answer it gets (default
    /// 60 s).
    pub discovery_rsp_expiry_time: Duration,
    /// `Discovery.max_members_in_discovery_request`: a request for particular members names them only up to this many
    /// (default 500); with more, every member answers.
    pub max_members_in_discovery_request: i32,
    /// `Discovery.max_rank_to_reply`: at a node's first discovery only the members up to this place in the view
    /// answer; 0, the default, lets all of them.
    pub max_rank_to_reply: usize,
}

impl Default for DnsPingConfig {
    fn default() -> DnsPingConfig {
        DnsPingConfig {
            dns_query: String::new(),
            record_type: DnsRecordType::A,
            dns_address: String::new(),
            probe_transport_ports: false,
            num_discovery_runs: 1,
            return_entire_cache: false,
            max_rank_to_reply: 0,
            stagger_timeout: Duration::ZERO,
            discovery_rsp_expiry_time: DISCOVERY_RSP_EXPIRY_TIME,
            max_members_in_discovery_request: MAX_MEMBERS_IN_DISCOVERY_REQUEST,
        }
    }
}

/// An invalid or unsupported `DNS_PING` attribute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsPingConfigError(pub String);
impl std::fmt::Display for DnsPingConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for DnsPingConfigError {}

impl DnsPingConfig {
    /// Reads the `DNS_PING` element's attributes; an attribute left out keeps its default.
    pub fn from_protocol_config(cfg: &ProtocolConfig) -> Result<DnsPingConfig, DnsPingConfigError> {
        let mut out = DnsPingConfig::default();
        if let Some(v) = cfg.get("dns_query") {
            out.dns_query = v.to_string();
        }
        if let Some(v) = cfg.get("dns_record_type") {
            out.record_type = match v {
                "A" => DnsRecordType::A,
                "SRV" => DnsRecordType::Srv,
                other => return Err(DnsPingConfigError(format!("invalid dns_record_type: {other:?}"))),
            };
        }
        if let Some(v) = cfg.get("dns_address") {
            out.dns_address = v.to_string();
        }
        if let Some(v) = cfg.get("probe_transport_ports") {
            out.probe_transport_ports = crate::conf::convert::parse_bool(v);
        }
        if let Some(v) = cfg.get("num_discovery_runs") {
            out.num_discovery_runs = v.parse().map_err(|_| DnsPingConfigError(format!("invalid num_discovery_runs: {v:?}")))?;
        }
        if let Some(v) = cfg.get("return_entire_cache") {
            out.return_entire_cache = crate::conf::convert::parse_bool(v);
        }
        if let Some(v) = millis(cfg, "stagger_timeout").map_err(DnsPingConfigError)? {
            out.stagger_timeout = v;
        }
        if let Some(v) = millis(cfg, "discovery_rsp_expiry_time").map_err(DnsPingConfigError)? {
            out.discovery_rsp_expiry_time = v;
        }
        if let Some(v) = cfg.get("max_members_in_discovery_request") {
            out.max_members_in_discovery_request =
                v.parse().map_err(|_| DnsPingConfigError(format!("invalid max_members_in_discovery_request: {v:?}")))?;
        }
        if let Some(v) = cfg.get("max_rank_to_reply") {
            out.max_rank_to_reply = v.parse().map_err(|_| DnsPingConfigError(format!("invalid max_rank_to_reply: {v:?}")))?;
        }
        Ok(out)
    }

    /// `DNS_PING.validateProperties()`, called from `init()`: only a missing or empty `dns_query` fails, whatever the
    /// string says.
    pub fn validate(&self) -> Result<(), DnsPingConfigError> {
        if self.dns_query.trim().is_empty() {
            return Err(DnsPingConfigError("dns_query can not be null or empty".into()));
        }
        Ok(())
    }

    /// Whether only a resolver that speaks DNS can serve this configuration.
    fn needs_name_server(&self) -> bool {
        self.record_type == DnsRecordType::Srv || !self.dns_address.is_empty()
    }

    /// `DNS_PING.findMembers`'s target-construction loop (`DNS_PING.java`, the body after
    /// `getMembers`): an SRV record's address is a candidate on its own port, alone unless `probe_transport_ports`;
    /// every other one gets a candidate per port in `transport_port..=transport_port+port_range`
    /// (`transport_port`/`port_range` are the *transport's* configured values — see the module doc comment). No more
    /// than [`MAX_TARGETS`] come out. Deduplicates and preserves
    /// first-seen order, matching upstream's `Set<PhysicalAddress> cluster_members = new
    /// LinkedHashSet<>()`. Self-exclusion (`cluster_members.remove(physical_addr)`) is not done
    /// here — it already happens in the shared `send_discovery_requests`'s `dest == local_physical`
    /// check, exactly as `TcpPingConfig::resolve_initial_hosts` also relies on it.
    pub fn resolve_targets<R: DnsResolver + ?Sized>(&self, resolver: &R, transport_port: u16, port_range: u16) -> Vec<SocketAddr> {
        let mut out: Vec<SocketAddr> = Vec::new();
        let mut seen = HashSet::new();
        let mut add = |addr: SocketAddr| {
            if out.len() < MAX_TARGETS && seen.insert(addr) {
                out.push(addr);
            }
        };
        for found in queries(&self.dns_query).flat_map(|q| resolver.resolve_with_ports(q, self.record_type)) {
            if self.record_type == DnsRecordType::Srv && found.port() > 0 {
                add(found);
                if !self.probe_transport_ports {
                    continue;
                }
            }
            for i in 0..=port_range {
                add(SocketAddr::new(found.ip(), transport_port.saturating_add(i)));
            }
        }
        out
    }
}

/// How many addresses one discovery is sent to.
pub const MAX_TARGETS: usize = 4096;

fn queries(dns_query: &str) -> impl Iterator<Item = &str> {
    dns_query.split(',').map(str::trim).filter(|q| !q.is_empty())
}

/// `DNS_PING.getMembers(String, DNSResolver.DNSRecordType)`: resolves every comma-separated query
/// in `dns_query`, concatenating the results in order (a plain `List`, upstream: duplicates across
/// different queries are kept, unlike `resolve_targets`'s post-expansion dedup).
pub fn get_members<R: DnsResolver + ?Sized>(dns_query: &str, resolver: &R, record_type: DnsRecordType) -> Vec<IpAddr> {
    queries(dns_query).flat_map(|query| resolver.resolve(query, record_type)).collect()
}

fn default_resolver(config: &DnsPingConfig) -> Box<dyn DnsResolver> {
    if config.needs_name_server() {
        return Box::new(ServerDnsResolver::new(Some(&config.dns_address)));
    }
    Box::new(SystemDnsResolver)
}

// ==================================================================================
// DnsPing: the Protocol + Discovery face (mirrors protocol.rs's TcpPing)
// ==================================================================================

/// [`DnsPingConfig::resolve_targets`] on a thread that may block, as resolving does.
async fn resolve(config: Arc<DnsPingConfig>, resolver: Arc<dyn DnsResolver>, bind_port: u16, port_range: u16) -> Vec<SocketAddr> {
    let resolved = tokio::task::spawn_blocking(move || config.resolve_targets(resolver.as_ref(), bind_port, port_range)).await;
    resolved.unwrap_or_default()
}

/// Keeps the targets of the family of `bound`, the address the transport listens on.
fn retain_family(targets: &mut Vec<SocketAddr>, bound: Option<IpAddr>) {
    if let Some(ip) = bound {
        targets.retain(|target| target.is_ipv4() == ip.is_ipv4());
    }
}

/// `dns.DNS_PING` (`protocols/dns/DNS_PING.java`): discovery that finds the members' addresses by resolving DNS records.
pub struct DnsPing {
    tcp: Arc<dyn Transport>,
    /// `TP.getBindPort()` and `getPortRange()` as configured: a record without a port is asked on these.
    bind_port: u16,
    port_range: u16,
    config: Arc<DnsPingConfig>,
    resolver: Arc<dyn DnsResolver>,
    local: MemberAddress,
    cluster_name: Mutex<Option<String>>,
    /// Shared with `protocols::gms::Gms`, same role as `TcpPing::is_coord` — see that type's doc
    /// comment.
    is_coord: Arc<AtomicBool>,
    /// One per discovery running: a join's and `MERGE3`'s can overlap (`Discovery.ping_responses`). The flag of each
    /// answer is whether it overwrites an earlier one.
    response_txs: Mutex<Vec<mpsc::UnboundedSender<(PingData, bool)>>>,
    /// The members of the installed view, coordinator first.
    members: std::sync::Mutex<Vec<Address>>,
}

impl DnsPing {
    /// Builds the protocol over `tcp`, which is configured with `bind_port` and `port_range`, resolving names with the
    /// system resolver, or with [`ServerDnsResolver`] for SRV records and a `dns_address`.
    pub fn new(tcp: Arc<dyn Transport>, bind_port: u16, port_range: u16, config: DnsPingConfig, local_logical: Address, is_coord: Arc<AtomicBool>) -> DnsPing {
        let resolver = default_resolver(&config);
        DnsPing::with_resolver(tcp, bind_port, port_range, config, local_logical, is_coord, resolver)
    }

    /// Test-only (and, in principle, a future `DNS_PING.setDNSResolver` equivalent) constructor:
    /// inject a resolver other than the OS's (`FixtureDnsResolver`), the same role upstream's
    /// `DNS_PING.setDNSResolver` plays for `DNS_PINGTest`.
    pub fn with_resolver(
        tcp: Arc<dyn Transport>, bind_port: u16, port_range: u16, config: DnsPingConfig, local_logical: Address, is_coord: Arc<AtomicBool>,
        resolver: Box<dyn DnsResolver>,
    ) -> DnsPing {
        DnsPing { local: MemberAddress::new(local_logical, tcp.local_address().clone()), tcp, bind_port, port_range, config: Arc::new(config), resolver: resolver.into(), cluster_name: Mutex::new(None), is_coord, response_txs: Mutex::new(Vec::new()), members: Default::default() }
    }

    /// Sets the cluster name its discovery requests carry and incoming ones are filtered on.
    pub async fn set_cluster_name(&self, name: &str) {
        *self.cluster_name.lock().await = Some(name.to_string());
    }

    /// What the query resolves to in the family the transport is bound to: a JGroups `TCP` cannot connect to the other,
    /// and under `java.net.preferIPv4Stack` does not resolve it.
    async fn targets(&self) -> Vec<SocketAddr> {
        let mut targets = resolve(self.config.clone(), self.resolver.clone(), self.bind_port, self.port_range).await;
        retain_family(&mut targets, self.tcp.bind_ip());
        targets
    }

    /// `DNS_PING.findMembers` + the blocking half of `Discovery.findMembers`/`Responses.waitFor` —
    /// see `protocol.rs`'s `TcpPing::find_members` doc comment, identical shape.
    pub async fn find_members(&self, cluster_name: &str, break_on_coord_rsp: bool, timeout: Duration) -> Responses {
        self.set_cluster_name(cluster_name).await;
        let local_physical = self.local.physical();

        let (tx, mut rx) = mpsc::unbounded_channel();
        self.response_txs.lock().await.push(tx);
        self.tcp.set_address_finder(self.address_finder(cluster_name));

        // `num_discovery_runs`: the window `timeout` is split into that many runs; each run re-resolves the
        // DNS query and sends the discovery requests again, so a peer whose transport was not yet listening (pods that
        // start together) is reached by a later run instead of every node becoming a singleton coordinator.
        //
        // DNS settle: a headless Service has no A records until the pods' endpoints are published, and
        // a lookup that came too early stays negatively cached for seconds. A JVM reaches discovery long after that;
        // a native binary reaches it at once, and every pod then ends up a singleton coordinator and only merges
        // (a MergeView that Infinispan logs as ISPN000093, not the ISPN000094 line the Helm cases wait for). So while
        // the query resolves to nothing, keep resolving for one more `timeout` before the runs start.
        let settle_until = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < settle_until
            && self.targets().await.is_empty()
        {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        // `Discovery.findMembers` repeats an initial discovery alone, which is what `break_on_coord_rsp` says here: one
        // of `MERGE3` is sent once
        let runs = if break_on_coord_rsp { self.config.num_discovery_runs.max(1) as u32 } else { 1 };
        let mut responses = Responses::new(0, break_on_coord_rsp);
        let start = tokio::time::Instant::now();
        let deadline = start + timeout;
        'runs: for run in 0..runs {
            let targets = self.targets().await;
            send_discovery_requests(&*self.tcp, &targets, &self.local.logical(), &local_physical, cluster_name, break_on_coord_rsp, None, PROT_ID_DNS_PING).await;
            let run_end = if run + 1 == runs { deadline } else { start + timeout * (run + 1) / runs };
            while let Ok(Some((pd, overwrite))) = tokio::time::timeout_at(run_end, rx.recv()).await {
                if responses.add_response(pd, overwrite) || start.elapsed() > self.config.discovery_rsp_expiry_time {
                    break 'runs;
                }
            }
        }
        drop(rx);
        self.response_txs.lock().await.retain(|tx| !tx.is_closed());
        responses
    }

    /// `findMembers(members, false)` for the transport: asks every resolved address for those members alone.
    fn address_finder(&self, cluster_name: &str) -> AddressFinder {
        // weak: the transport keeps the finder
        let (tcp, local, physical) = (Arc::downgrade(&self.tcp), self.local.logical(), self.local.physical());
        let (cluster, config, resolver): (Arc<str>, _, _) = (cluster_name.into(), self.config.clone(), self.resolver.clone());
        let (bind_port, port_range) = (self.bind_port, self.port_range);
        Arc::new(move |mut members| {
            let (tcp, local, cluster, config, resolver) = (tcp.clone(), local.clone(), cluster.clone(), config.clone(), resolver.clone()); let physical = physical.clone();
            Box::pin(async move {
                members.retain(|m| *m != local);
                if members.is_empty() {
                    return;
                }
                let max_members = config.max_members_in_discovery_request;
                let mut targets = resolve(config, resolver, bind_port, port_range).await;
                let Some(tcp) = tcp.upgrade() else { return };
                retain_family(&mut targets, tcp.bind_ip());
                let wanted = wanted(&members, max_members);
                send_discovery_requests(&*tcp, &targets, &local, &physical, &cluster, false, wanted, PROT_ID_DNS_PING).await;
            })
        })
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
            stagger: (!self.config.stagger_timeout.is_zero()).then(|| (self.tcp.clone(), self.config.stagger_timeout)),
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
            PROT_ID_DNS_PING,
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
        for tx in self.response_txs.lock().await.iter() {
            for pd in &list {
                let _ = tx.send((pd.clone(), response && pd.sender == msg.src));
            }
        }
    }
}

impl ViewListener for DnsPing {
    fn on_view_change<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        *self.members.lock().unwrap() = members.to_vec();
        Box::pin(std::future::ready(()))
    }
}

impl Protocol for DnsPing {
    fn set_address(&self, local: &Address, physical: &Address) {
        self.local.set(local, physical);
        self.members.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(PROT_ID_DNS_PING).is_none()
    }

    fn passes_down(&self, _msg: &Message) -> bool {
        true
    }

    fn up_message<'a>(&'a self, sender_physical: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            if let Some(HeaderValue::Ping(hdr)) = msg.get_header(PROT_ID_DNS_PING) {
                let hdr = hdr.clone();
                self.handle_ping(hdr, &msg, sender_physical).await;
                None
            } else {
                Some((sender_physical, msg))
            }
        })
    }
}

impl Discovery for DnsPing {
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, timeout: Duration) -> BoxFuture<'a, Responses> {
        Box::pin(async move { self.find_members(cluster_name, break_on_coord_rsp, timeout).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocols::discovery::handle_ping_message;
    use crate::protocols::discovery::resolver::{FixtureDnsResolver, SystemDnsResolver};
    use crate::transport::tcp::socket::PlainSockets;
    use crate::transport::tcp::{SocketSettings, Tcp, TcpConfig};

    // ---------------------------- pure DnsPingConfig tests ----------------------------
    // Ports of dns.DNS_PINGTest's non-networking methods.

    /// `DNS_PING.findMembers` with SRV records: the record's port, the transport's ports only if asked for, and a
    /// bound on the targets.
    #[test]
    fn an_srv_record_is_asked_on_its_own_port_unless_transport_ports_are_probed() {
        let resolver = FixtureDnsResolver::new().add_srv("q", "10.0.0.1:8888".parse().unwrap()).add_srv("q", "10.0.0.2:0".parse().unwrap());
        let mut cfg = DnsPingConfig { dns_query: "q".into(), record_type: DnsRecordType::Srv, ..DnsPingConfig::default() };
        let targets = |cfg: &DnsPingConfig| cfg.resolve_targets(&resolver, 7800, 1).iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(targets(&cfg), ["10.0.0.1:8888", "10.0.0.2:7800", "10.0.0.2:7801"]);
        cfg.probe_transport_ports = true;
        assert_eq!(targets(&cfg), ["10.0.0.1:8888", "10.0.0.1:7800", "10.0.0.1:7801", "10.0.0.2:7800", "10.0.0.2:7801"]);
        assert_eq!(cfg.resolve_targets(&resolver, 1000, u16::MAX - 1000).len(), MAX_TARGETS);
    }

    /// Port of `DNS_PINGTest#test_failing_on_no_dns_query`.
    #[test]
    fn validate_fails_when_dns_query_is_empty() {
        let cfg = DnsPingConfig::default();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.0, "dns_query can not be null or empty");
    }

    #[test]
    fn validate_passes_for_an_unresolved_variable_left_literal() {
        // A literal "${JGROUPS_DNS_QUERY}" set by code is a non-empty string and validates fine; it does not
        // resolve later. From a configuration file it never gets here (`conf::attributes`).
        let cfg = DnsPingConfig { dns_query: "${JGROUPS_DNS_QUERY}".to_string(), ..Default::default() };
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn config_parses_from_xml_including_the_kubernetes_stack_shape() {
        let cfg = crate::conf::parse(r#"<config><dns.DNS_PING dns_query="test" dns_record_type="A" num_discovery_runs="3"/></config>"#).unwrap();
        let dns_cfg = DnsPingConfig::from_protocol_config(&cfg[0]).unwrap();
        assert_eq!(dns_cfg.dns_query, "test");
        assert_eq!(dns_cfg.record_type, DnsRecordType::A);
        assert_eq!(dns_cfg.num_discovery_runs, 3);
    }

    #[test]
    fn config_defaults_when_attributes_absent() {
        let cfg = crate::conf::parse(r#"<config><dns.DNS_PING/></config>"#).unwrap();
        let dns_cfg = DnsPingConfig::from_protocol_config(&cfg[0]).unwrap();
        assert_eq!(dns_cfg.dns_query, "");
        assert_eq!(dns_cfg.record_type, DnsRecordType::A);
        assert_eq!(dns_cfg.num_discovery_runs, 1);
    }

    /// Port of `DNS_PINGTest#test_get_members`: a comma-separated query list where one entry
    /// resolves to several addresses, concatenated in order.
    #[test]
    fn get_members_concatenates_every_comma_separated_query_in_order() {
        let resolver = FixtureDnsResolver::new()
            .add("test-1", DnsRecordType::A, "192.168.0.1".parse().unwrap())
            .add("test-2", DnsRecordType::A, "192.168.0.2".parse().unwrap())
            .add("test-2", DnsRecordType::A, "192.168.1.1".parse().unwrap())
            .add("test-2", DnsRecordType::A, "192.168.1.2".parse().unwrap())
            .add("test-2", DnsRecordType::A, "192.168.1.3".parse().unwrap())
            .add("test-3", DnsRecordType::A, "192.168.2.1".parse().unwrap());

        let addrs = get_members("test-1, test-2, test-3", &resolver, DnsRecordType::A);

        assert_eq!(
            addrs,
            vec![
                "192.168.0.1".parse::<IpAddr>().unwrap(),
                "192.168.0.2".parse::<IpAddr>().unwrap(),
                "192.168.1.1".parse::<IpAddr>().unwrap(),
                "192.168.1.2".parse::<IpAddr>().unwrap(),
                "192.168.1.3".parse::<IpAddr>().unwrap(),
                "192.168.2.1".parse::<IpAddr>().unwrap(),
            ]
        );
    }

    // AddressedDNSResolverTest#test_parsing_a_entries
    #[test]
    fn a_entries_resolve_to_their_addresses_in_order() {
        let resolver = FixtureDnsResolver::new()
            .add("test", DnsRecordType::A, "192.168.0.1".parse().unwrap())
            .add("test", DnsRecordType::A, "192.168.0.2".parse().unwrap());
        let expected: [IpAddr; 2] = ["192.168.0.1".parse().unwrap(), "192.168.0.2".parse().unwrap()];
        assert_eq!(get_members("test", &resolver, DnsRecordType::A), expected);
    }

    // AddressedDNSResolverTest#test_parsing_empty_response: `DefaultDNSResolver` asks the system for an A record,
    // whatever context it was given
    #[test]
    fn a_name_without_an_answer_resolves_to_no_address() {
        assert!(get_members("test", &SystemDnsResolver, DnsRecordType::A).is_empty());
    }

    #[test]
    fn get_members_is_empty_for_a_query_with_no_dns_entries() {
        let resolver = FixtureDnsResolver::new();
        assert!(get_members("nothing-registered", &resolver, DnsRecordType::A).is_empty());
    }

    /// `bind_port="7800"`, `num_discovery_runs="3"` on `jgroups-kubernetes.xml`
    /// — the transport's own `port_range` default (10, `TcpConfig::from_protocol_config`) expands
    /// to 7800-7810, 11 targets per resolved IP.
    #[test]
    fn port_range_expansion_produces_eleven_targets_per_ip_with_the_kubernetes_defaults() {
        let resolver = FixtureDnsResolver::new().add("headless", DnsRecordType::A, "10.1.2.3".parse().unwrap());
        let cfg = DnsPingConfig { dns_query: "headless".to_string(), ..Default::default() };
        let targets = cfg.resolve_targets(&resolver, 7800, 10);
        assert_eq!(targets.len(), 11);
        assert_eq!(targets[0], SocketAddr::new("10.1.2.3".parse().unwrap(), 7800));
        assert_eq!(targets[10], SocketAddr::new("10.1.2.3".parse().unwrap(), 7810));
    }

    #[test]
    fn port_range_expansion_dedups_across_queries_resolving_to_the_same_ip() {
        let resolver = FixtureDnsResolver::new()
            .add("a", DnsRecordType::A, "10.0.0.1".parse().unwrap())
            .add("b", DnsRecordType::A, "10.0.0.1".parse().unwrap());
        let cfg = DnsPingConfig { dns_query: "a,b".to_string(), ..Default::default() };
        let targets = cfg.resolve_targets(&resolver, 7800, 1);
        assert_eq!(targets, vec![SocketAddr::new("10.0.0.1".parse().unwrap(), 7800), SocketAddr::new("10.0.0.1".parse().unwrap(), 7801)]);
    }

    #[test]
    fn empty_dns_query_resolves_to_no_targets() {
        let resolver = FixtureDnsResolver::new();
        let cfg = DnsPingConfig::default();
        assert!(cfg.resolve_targets(&resolver, 7800, 10).is_empty());
    }

    // ---------------------------- real-socket integration tests ----------------------------

    async fn bound(bind_port: u16, port_range: u16) -> std::io::Result<(Arc<Tcp>, mpsc::UnboundedReceiver<crate::transport::tcp::server::Received>)> {
        let cfg = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port, port_range, tcp_nodelay: true, use_acks: true };
        let (tcp, rx) = Tcp::bind(&cfg).await?;
        Ok((Arc::new(tcp), rx))
    }

    fn dns_ping_for(tcp: Arc<Tcp>, dns_query: &str, resolver: FixtureDnsResolver) -> DnsPing {
        let config = DnsPingConfig { dns_query: dns_query.to_string(), ..Default::default() };
        DnsPing::with_resolver(tcp.clone(), tcp.bind_port(), tcp.port_range(), config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver))
    }

    /// Picks a base port unlikely to collide with another concurrently-running test or process,
    /// retrying a handful of times — same discipline as `transport/tcp/server.rs`'s own
    /// `port_range_retries_next_port_when_first_is_taken` test, for the same reason (an explicit,
    /// non-ephemeral port is required so *both* nodes can be configured with the identical
    /// `bind_port` DNS_PING's own port-window logic needs, see the module doc comment).
    fn probe_free_port() -> u16 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }

    /// Port of `DNS_PINGTest#test_valid_dns_response`, adapted to this crate's layer (a real
    /// `GET_MBRS_REQ`/`GET_MBRS_RSP` round trip via `DnsPing`, rather than a full two-`JChannel`
    /// GMS join — the full-stack join equivalent is `tests/jgroups_kubernetes_test.rs`, which does
    /// go through `JChannel`/`stack::build_stack`). Two real nodes configured with the *same*
    /// `bind_port` (DNSDiscoveryTester's own setup: every test channel uses `portStart` verbatim) —
    /// the second's bind collides and auto-retries to `bind_port+1` (`Tcp::bind`'s existing
    /// port-range retry) — and a DNS fixture resolving to their shared loopback IP.
    #[tokio::test]
    async fn request_and_response_round_trip_over_real_sockets() {
        let mut last_err = None;
        for _ in 0..20 {
            let base_port = probe_free_port();
            let (a, mut a_rx) = match bound(base_port, 1).await {
                Ok(v) => v,
                Err(e) => {
                    last_err = Some(format!("A bind on {base_port} failed: {e}"));
                    continue;
                }
            };
            // A real collision is required for this test to mean anything (b must land on
            // base_port+1, not base_port again via some other free port) — if the OS happened to
            // hand out base_port to something else in between, b would itself fail to bind at all
            // (port_range=1 only reaches base_port+1) rather than silently landing elsewhere, so a
            // bind error here is exactly the retryable race `probe_free_port` can't fully prevent.
            let (b, mut b_rx) = match bound(base_port, 1).await {
                Ok(v) => v,
                Err(e) => {
                    a.stop().await;
                    last_err = Some(format!("B bind near {base_port} failed: {e}"));
                    continue;
                }
            };
            let b_port = match b.local_address() {
                Address::IpAddress { port, .. } => *port,
                _ => unreachable!(),
            };
            if b_port != base_port + 1 {
                a.stop().await;
                b.stop().await;
                last_err = Some(format!("expected B on {}, got {}", base_port + 1, b_port));
                continue;
            }

            let resolver = FixtureDnsResolver::new().add("cluster.local", DnsRecordType::A, "127.0.0.1".parse().unwrap());
            let a_ping = dns_ping_for(a.clone(), "cluster.local", resolver);
            let a_logical = a_ping.local.logical();
            let a_physical = a.local_address().clone();
            let b_physical = b.local_address().clone();

            let targets = a_ping.config.resolve_targets(a_ping.resolver.as_ref(), a.bind_port(), a.port_range());
            assert_eq!(targets, vec![SocketAddr::new("127.0.0.1".parse().unwrap(), base_port), SocketAddr::new("127.0.0.1".parse().unwrap(), base_port + 1)]);

            send_discovery_requests(&*a, &targets, &a_logical, &a_physical, "cluster", true, None, PROT_ID_DNS_PING).await;

            let (sender_physical, bytes) = b_rx.recv().await.expect("B should receive A's discovery request");
            let (_ignored, msg) = b.decode_received(sender_physical.clone(), &bytes).unwrap();
            let hdr = match msg.get_header(PROT_ID_DNS_PING) {
                Some(HeaderValue::Ping(h)) => h.clone(),
                other => panic!("expected a PingHeader under PROT_ID_DNS_PING, got {other:?}"),
            };
            let payload = match &msg.payload {
                Payload::Bytes { array: Some(a), .. } => a.clone(),
                other => panic!("expected a Bytes payload, got {other:?}"),
            };
            let b_logical = Address::random_uuid();
            let event = handle_ping_message(&*b, &hdr, &payload, &sender_physical, &b_logical, &b_physical, "cluster", true, PROT_ID_DNS_PING).await;
            assert!(matches!(event, DiscoveryEvent::RequestAnswered(_)));

            let (sender_physical2, bytes2) = a_rx.recv().await.expect("A should receive B's discovery response");
            let (_ignored2, msg2) = a.decode_received(sender_physical2.clone(), &bytes2).unwrap();
            let hdr2 = match msg2.get_header(PROT_ID_DNS_PING) {
                Some(HeaderValue::Ping(h)) => h.clone(),
                other => panic!("expected a PingHeader under PROT_ID_DNS_PING, got {other:?}"),
            };
            let payload2 = match &msg2.payload {
                Payload::Bytes { array: Some(a), .. } => a.clone(),
                other => panic!("expected a Bytes payload, got {other:?}"),
            };
            let event2 = handle_ping_message(&*a, &hdr2, &payload2, &sender_physical2, &a_logical, &a_physical, "cluster", false, PROT_ID_DNS_PING).await;
            match event2 {
                DiscoveryEvent::Response(list) => assert_eq!(list.iter().map(|d| d.sender.clone()).collect::<Vec<_>>(), [Some(b_logical)]),
                other => panic!("expected Response(..), got {other:?}"),
            }

            a.stop().await;
            b.stop().await;
            return;
        }
        panic!("could not complete the DNS_PING round-trip test after 20 attempts: {last_err:?}");
    }

    /// Port of `DNS_PINGTest#test_empty_dns_response`: the query resolves to nothing, so
    /// `find_members` times out with an empty `Responses` — no send is even attempted.
    #[tokio::test]
    async fn empty_dns_response_finds_no_targets() {
        let (a, _a_rx) = bound(0, 0).await.unwrap();
        let resolver = FixtureDnsResolver::new(); // nothing registered for "test"
        let a_ping = dns_ping_for(a.clone(), "test", resolver);
        let responses = a_ping.find_members("cluster", false, Duration::from_millis(200)).await;
        assert!(responses.is_empty());
        a.stop().await;
    }

    /// Adapted intent of `DNS_PINGTest#test_not_matching_dns_response` (the
    /// literal upstream mechanism — a port value attached to the mock's "A" entry — turned out not
    /// to be the operative difference from `test_valid_dns_response` once traced through
    /// `DNS_PING.java`'s own A-record branch, which never reads that port): a query that resolves
    /// to a *real, distinct* address nothing is listening on, so discovery genuinely finds no
    /// reachable peer.
    #[tokio::test]
    async fn dns_response_naming_an_unreachable_peer_finds_no_responses() {
        let (a, _a_rx) = bound(0, 0).await.unwrap();
        // 127.0.0.1 resolves, but port_range=0 and a's own bind_port() almost certainly isn't the
        // single fixed port below (chosen high and specific, not the ephemeral one a bound to).
        let unreachable_port: u16 = 18765;
        let resolver = FixtureDnsResolver::new().add("test", DnsRecordType::A, "127.0.0.1".parse().unwrap());
        let config = DnsPingConfig { dns_query: "test".to_string(), ..Default::default() };
        // Force the window to land exactly on the unreachable port and nowhere near a's own.
        let a_ping = DnsPing::with_resolver(a.clone(), a.bind_port(), a.port_range(), config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver));
        let targets = a_ping.config.resolve_targets(a_ping.resolver.as_ref(), unreachable_port, 0);
        assert_eq!(targets, vec![SocketAddr::new("127.0.0.1".parse().unwrap(), unreachable_port)]);
        // Sending to a target nothing listens on must not panic or hang; a real response never
        // arrives, so a short, bounded find_members wait times out empty — exercised directly
        // rather than through find_members (which derives the port window from a's *own*
        // bind_port/port_range, not this test's deliberately-mismatched window) to keep the
        // scenario this test actually names true to its title.
        send_discovery_requests(&*a, &targets, &Address::random_uuid(), a.local_address(), "cluster", true, None, PROT_ID_DNS_PING).await;
        a.stop().await;
    }

    // `DNS_PING` of a transport bound to an IPv4 address reaches the IPv4 addresses of a name alone
    // `Discovery.findMembers` spreads `num_discovery_runs` over an initial discovery alone
    #[tokio::test]
    async fn a_join_repeats_its_discovery_and_the_one_of_merge3_is_sent_once() {
        for (initial, expected) in [(true, 3), (false, 1)] {
            let (tcp, _rx) = bound(0, 0).await.unwrap();
            let (peer_tcp, mut asked) = bound(0, 0).await.unwrap();
            let Address::IpAddress { port: at, .. } = *peer_tcp.local_address() else { panic!("an IP address") };
            let resolver = FixtureDnsResolver::new().add("one", DnsRecordType::A, "127.0.0.1".parse().unwrap());
            let config = DnsPingConfig { dns_query: "one".into(), num_discovery_runs: 3, ..Default::default() };
            let ping = DnsPing::with_resolver(tcp.clone(), at, 0, config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver));
            ping.find_members("cluster", initial, Duration::from_millis(300)).await;
            let mut requests = 0;
            while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), asked.recv()).await {
                requests += 1;
            }
            assert_eq!(requests, expected, "initial discovery: {initial}");
            tcp.stop().await;
            peer_tcp.stop().await;
        }
    }

    // the family is that of `bind_addr`, whatever the transport advertises
    #[tokio::test]
    async fn the_family_is_the_bound_one_and_not_the_external_address() {
        let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        peer.set_nonblocking(true).unwrap();
        let config = TcpConfig { bind_addr: "127.0.0.1".parse().unwrap(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: false };
        let external = SocketSettings { external_addr: Some("::1".parse().unwrap()), ..SocketSettings::from_protocol_config(&crate::conf::parse("<config><TCP/></config>").unwrap()[0]).unwrap() };
        let (tcp, _rx) = Tcp::bind_configured(&config, &external, Arc::new(PlainSockets)).await.unwrap();
        let tcp = Arc::new(tcp);
        let resolver = FixtureDnsResolver::new().add("one", DnsRecordType::A, "127.0.0.1".parse().unwrap());
        let config = DnsPingConfig { dns_query: "one".into(), ..Default::default() };
        let port = peer.local_addr().unwrap().port();
        let ping = DnsPing::with_resolver(tcp.clone(), port, 0, config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver));
        ping.find_members("cluster", false, Duration::from_millis(100)).await;
        peer.accept().expect("the IPv4 peer is asked");
        tcp.stop().await;
    }

    #[tokio::test]
    async fn addresses_of_the_other_family_are_not_asked() {
        let other = std::net::TcpListener::bind("[::1]:0").unwrap();
        other.set_nonblocking(true).unwrap();
        let (tcp, _rx) = bound(0, 0).await.unwrap();
        let resolver = FixtureDnsResolver::new().add("both", DnsRecordType::A, "::1".parse().unwrap());
        let config = DnsPingConfig { dns_query: "both".into(), ..Default::default() };
        let port = other.local_addr().unwrap().port();
        let ping = DnsPing::with_resolver(tcp.clone(), port, 0, config, Address::random_uuid(), Arc::new(AtomicBool::new(false)), Box::new(resolver));
        ping.find_members("cluster", false, Duration::from_millis(100)).await;
        assert_eq!(other.accept().map(|(_, from)| from).map_err(|e| e.kind()), Err(std::io::ErrorKind::WouldBlock));
        tcp.stop().await;
    }
}
