//! DNS resolution for `dns.DNS_PING`: `DefaultDNSResolver` and `AddressedDNSResolver`
//! (`upstream/src/org/jgroups/protocols/dns/`) behind the [`DnsResolver`] trait, so tests and applications can put in
//! their own.
//!
//! A records come from the system resolver ([`SystemDnsResolver`]). SRV records and a `dns_address` take a resolver
//! that speaks DNS itself: [`ServerDnsResolver`].
//!
//! What a name server answers is untrusted: no more than [`MAX_ANSWERS`] records of an answer are read, and no more
//! than [`MAX_HOSTS`] addresses come out of one query.

use std::net::{IpAddr, SocketAddr};

/// How many records of one answer are read.
pub const MAX_ANSWERS: usize = 256;

/// How many addresses one query gives, its SRV targets' among them.
pub const MAX_HOSTS: usize = 1024;

/// `DNSResolver.DNSRecordType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DnsRecordType {
    /// An A record: an IPv4 or IPv6 address.
    A,
    /// An SRV record: a host and a port.
    Srv,
}

/// `org.jgroups.protocols.dns.DNSResolver`: `resolveIps(String, DNSRecordType)`. Called on a thread that may block.
pub trait DnsResolver: Send + Sync {
    /// Resolves one query. Returns the empty vec on any resolution failure — matches
    /// `DefaultDNSResolver.resolveAEntries`'s own `catch (UnknownHostException)` (logged and
    /// swallowed upstream, never propagated to the caller) and, as a consequence, the acceptance
    /// criterion that an unresolved `${JGROUPS_DNS_QUERY}` (a literal, non-hostname string once
    /// substitution leaves it unresolved) fails to resolve *silently*, not as an error.
    fn resolve(&self, query: &str, record_type: DnsRecordType) -> Vec<IpAddr>;

    /// [`resolve`](Self::resolve) with the port of each address, 0 where the record has none. A resolver of SRV records
    /// overrides it.
    fn resolve_with_ports(&self, query: &str, record_type: DnsRecordType) -> Vec<SocketAddr> {
        self.resolve(query, record_type).into_iter().map(|ip| SocketAddr::new(ip, 0)).collect()
    }
}

/// `DefaultDNSResolver.resolveAEntries`: `InetAddress.getAllByName(dnsQuery)`, the system resolver, which has no SRV
/// records.
pub struct SystemDnsResolver;

impl DnsResolver for SystemDnsResolver {
    fn resolve(&self, query: &str, record_type: DnsRecordType) -> Vec<IpAddr> {
        if record_type != DnsRecordType::A {
            return Vec::new();
        }
        system_addresses(query)
    }
}

fn system_addresses(host: &str) -> Vec<IpAddr> {
    use std::net::ToSocketAddrs;
    (host, 0u16).to_socket_addrs().map(|it| it.take(MAX_ANSWERS).map(|sa| sa.ip()).collect()).unwrap_or_default()
}

mod server;
pub use server::ServerDnsResolver;

/// A fixture resolver for tests: a fixed `(query, record_type) -> addresses` map, matching the role
/// of upstream's `MockDNSResolverBuilder`/`AddressedDNSResolver` test doubles. Preserves insertion
/// order and allows duplicate entries for the same query (upstream's `getMembers` concatenates
/// per-query results into a plain `List`, duplicates included — see `dns_ping::get_members`'s doc
/// comment).
#[derive(Default)]
pub struct FixtureDnsResolver {
    entries: std::collections::HashMap<(String, DnsRecordTypeKey), Vec<SocketAddr>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DnsRecordTypeKey {
    A,
    Srv,
}
impl From<DnsRecordType> for DnsRecordTypeKey {
    fn from(rt: DnsRecordType) -> DnsRecordTypeKey {
        match rt {
            DnsRecordType::A => DnsRecordTypeKey::A,
            DnsRecordType::Srv => DnsRecordTypeKey::Srv,
        }
    }
}

impl FixtureDnsResolver {
    /// A resolver with no fixture: every query resolves to nothing.
    pub fn new() -> FixtureDnsResolver {
        FixtureDnsResolver::default()
    }

    /// `MockDNSResolverBuilder.add(dnsRecord, recordType, address)`.
    pub fn add(mut self, query: &str, record_type: DnsRecordType, addr: IpAddr) -> FixtureDnsResolver {
        self.entries.entry((query.to_string(), record_type.into())).or_default().push(SocketAddr::new(addr, 0));
        self
    }

    /// An SRV record with its target's address already looked up.
    pub fn add_srv(mut self, query: &str, addr: SocketAddr) -> FixtureDnsResolver {
        self.entries.entry((query.to_string(), DnsRecordTypeKey::Srv)).or_default().push(addr);
        self
    }
}

impl DnsResolver for FixtureDnsResolver {
    fn resolve(&self, query: &str, record_type: DnsRecordType) -> Vec<IpAddr> {
        self.resolve_with_ports(query, record_type).into_iter().map(|a| a.ip()).collect()
    }

    fn resolve_with_ports(&self, query: &str, record_type: DnsRecordType) -> Vec<SocketAddr> {
        self.entries.get(&(query.to_string(), record_type.into())).cloned().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_resolver_returns_registered_entries_in_insertion_order() {
        let r = FixtureDnsResolver::new()
            .add("test-2", DnsRecordType::A, "192.168.0.2".parse().unwrap())
            .add("test-2", DnsRecordType::A, "192.168.1.1".parse().unwrap());
        assert_eq!(
            r.resolve("test-2", DnsRecordType::A),
            vec!["192.168.0.2".parse::<IpAddr>().unwrap(), "192.168.1.1".parse::<IpAddr>().unwrap()]
        );
    }

    #[test]
    fn fixture_resolver_returns_empty_for_unregistered_query() {
        let r = FixtureDnsResolver::new();
        assert!(r.resolve("nothing-here", DnsRecordType::A).is_empty());
    }

    #[test]
    fn fixture_resolver_distinguishes_record_type() {
        let r = FixtureDnsResolver::new().add("q", DnsRecordType::A, "10.0.0.1".parse().unwrap());
        assert!(r.resolve("q", DnsRecordType::Srv).is_empty());
    }

    #[test]
    fn system_resolver_resolves_localhost_to_a_loopback_address() {
        let addrs = SystemDnsResolver.resolve("localhost", DnsRecordType::A);
        assert!(!addrs.is_empty(), "localhost should resolve to at least one address");
        assert!(addrs.iter().all(|a| a.is_loopback()), "expected only loopback addresses, got {addrs:?}");
    }

    #[test]
    fn system_resolver_returns_empty_for_an_unresolvable_host() {
        let addrs = SystemDnsResolver.resolve("definitely-not-a-real-host.invalid", DnsRecordType::A);
        assert!(addrs.is_empty());
    }

    #[test]
    fn system_resolver_returns_empty_for_srv_record_type() {
        // `getaddrinfo` has no SRV records
        let addrs = SystemDnsResolver.resolve("localhost", DnsRecordType::Srv);
        assert!(addrs.is_empty());
    }
}
