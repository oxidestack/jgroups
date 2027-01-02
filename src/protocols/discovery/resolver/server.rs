//! [`ServerDnsResolver`]: the queries that go to a name server as DNS messages, over UDP, and over TCP for an answer
//! that does not fit.

use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

use simple_dns::rdata::RData;
use simple_dns::{Name, Packet, PacketFlag, Question, CLASS, QCLASS, QTYPE, RCODE, TYPE};

use super::{system_addresses, DnsRecordType, DnsResolver, MAX_ANSWERS, MAX_HOSTS};

/// How long one server is waited for, and how often the servers are gone through: the JNDI provider's defaults.
const WAIT: Duration = Duration::from_secs(1);
const ROUNDS: usize = 4;
/// How long one query may take, its SRV targets included.
const DEADLINE: Duration = Duration::from_secs(10);

/// The resolver for SRV records and `dns_address`: `DefaultDNSResolver`'s `DirContext` and `AddressedDNSResolver`.
///
/// Without a `dns_address` it asks the host's name servers (`/etc/resolv.conf`) for SRV records and the system resolver
/// for addresses. With one it asks that server for everything, and for a host's addresses for A records alone. A name
/// is asked as it is given: no search domain is added.
pub struct ServerDnsResolver {
    /// `dns_address`: `host` or `host:port`, 53 where none is given.
    server: Option<String>,
}

impl ServerDnsResolver {
    /// `new DefaultDNSResolver(..)` for `None`, `new AddressedDNSResolver(.., dns_address)` otherwise.
    pub fn new(dns_address: Option<&str>) -> ServerDnsResolver {
        ServerDnsResolver { server: dns_address.filter(|a| !a.is_empty()).map(str::to_string) }
    }

    fn servers(&self) -> Vec<SocketAddr> {
        match &self.server {
            Some(server) => server_address(server).into_iter().collect(),
            None => host_servers(&std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default()),
        }
    }
}

impl DnsResolver for ServerDnsResolver {
    fn resolve(&self, query: &str, record_type: DnsRecordType) -> Vec<IpAddr> {
        self.resolve_with_ports(query, record_type).into_iter().map(|a| a.ip()).collect()
    }

    fn resolve_with_ports(&self, query: &str, record_type: DnsRecordType) -> Vec<SocketAddr> {
        let at = |port| move |ip| SocketAddr::new(ip, port);
        if record_type == DnsRecordType::A && self.server.is_none() {
            return system_addresses(query).into_iter().map(at(0)).collect();
        }
        let (servers, deadline) = (self.servers(), Instant::now() + DEADLINE);
        match record_type {
            DnsRecordType::A => addresses(&servers, query, deadline).into_iter().map(at(0)).collect(),
            DnsRecordType::Srv => {
                let mut out = Vec::new();
                for (target, port) in services(&servers, query, deadline) {
                    let found = match self.server {
                        Some(_) => addresses(&servers, &target, deadline),
                        None => system_addresses(&format!("{target}.")),
                    };
                    out.extend(found.into_iter().take(MAX_HOSTS - out.len()).map(at(port)));
                    if out.len() == MAX_HOSTS || Instant::now() >= deadline {
                        break;
                    }
                }
                out
            }
        }
    }
}

/// The addresses of the A records of `name`.
fn addresses(servers: &[SocketAddr], name: &str, deadline: Instant) -> Vec<IpAddr> {
    let address = |data: &RData| match data {
        RData::A(a) => Some(IpAddr::V4(Ipv4Addr::from(a.address))),
        _ => None,
    };
    ask(servers, name, TYPE::A, deadline, address)
}

/// The targets and ports of the SRV records of `name`.
fn services(servers: &[SocketAddr], name: &str, deadline: Instant) -> Vec<(String, u16)> {
    let service = |data: &RData| match data {
        RData::SRV(srv) => Some((srv.target.to_string(), srv.port)).filter(|(target, _)| !target.is_empty()),
        _ => None,
    };
    ask(servers, name, TYPE::SRV, deadline, service)
}

/// What `take` makes of the answer's first [`MAX_ANSWERS`] records, a record that repeats an earlier one left out, as
/// the JNDI provider keeps it once; nothing where no server answers, as `DefaultDNSResolver` swallows
/// `NamingException`.
fn ask<T>(servers: &[SocketAddr], name: &str, record: TYPE, deadline: Instant, take: impl Fn(&RData) -> Option<T>) -> Vec<T> {
    let Ok(qname) = Name::new(name) else {
        log::warn!("DNS_PING: {name:?} is not a DNS name");
        return Vec::new();
    };
    let id = RandomState::new().build_hasher().finish() as u16;
    let mut query = Packet::new_query(id);
    query.set_flags(PacketFlag::RECURSION_DESIRED);
    query.questions.push(Question::new(qname.clone(), QTYPE::TYPE(record), QCLASS::CLASS(CLASS::IN), false));
    let Ok(query) = query.build_bytes_vec() else { return Vec::new() };
    for server in servers.iter().cycle().take(servers.len() * ROUNDS) {
        let Some(wait) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero()) else { break };
        let wait = wait.min(WAIT);
        // the answer to this query, and no other datagram
        let ours = |bytes: &[u8]| {
            Packet::parse(bytes).is_ok_and(|p| {
                p.id() == id && p.has_flags(PacketFlag::RESPONSE) && p.questions.iter().any(|q| q.qname == qname)
            })
        };
        let answer = udp(*server, &query, wait, ours).and_then(|answer| match Packet::parse(&answer) {
            Ok(p) if p.has_flags(PacketFlag::TRUNCATION) => tcp(*server, &query, wait),
            _ => Ok(answer),
        });
        let answer = match answer {
            Ok(answer) => answer,
            Err(e) => {
                log::trace!("DNS_PING: no answer from {server} for {name}: {e}");
                continue;
            }
        };
        let Ok(packet) = Packet::parse(&answer) else { continue };
        if !ours(&answer) || !matches!(packet.rcode(), RCODE::NoError | RCODE::NameError) {
            continue;
        }
        let mut seen = HashSet::new();
        let records = packet.answers.iter().take(MAX_ANSWERS).map(|r| &r.rdata);
        return records.filter(|data| seen.insert(*data)).filter_map(take).collect();
    }
    Vec::new()
}

fn udp(server: SocketAddr, query: &[u8], wait: Duration, ours: impl Fn(&[u8]) -> bool) -> io::Result<Vec<u8>> {
    let any: IpAddr = if server.is_ipv4() { Ipv4Addr::UNSPECIFIED.into() } else { Ipv6Addr::UNSPECIFIED.into() };
    let socket = UdpSocket::bind((any, 0))?;
    socket.connect(server)?;
    socket.send(query)?;
    // an answer to a query without EDNS has at most 512 bytes
    let mut buffer = [0u8; 4096];
    let until = Instant::now() + wait;
    loop {
        let left = until.checked_duration_since(Instant::now()).filter(|d| !d.is_zero());
        socket.set_read_timeout(Some(left.ok_or(io::ErrorKind::TimedOut)?))?;
        let read = socket.recv(&mut buffer)?;
        if ours(&buffer[..read]) {
            return Ok(buffer[..read].to_vec());
        }
    }
}

fn tcp(server: SocketAddr, query: &[u8], wait: Duration) -> io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect_timeout(&server, wait)?;
    stream.set_write_timeout(Some(wait))?;
    let length = u16::try_from(query.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
    stream.write_all(&[&length.to_be_bytes()[..], query].concat())?;
    let until = Instant::now() + wait;
    let mut read_exact = |buffer: &mut [u8]| -> io::Result<()> {
        let mut filled = 0;
        while filled < buffer.len() {
            let left = until.checked_duration_since(Instant::now()).filter(|d| !d.is_zero());
            stream.set_read_timeout(Some(left.ok_or(io::ErrorKind::TimedOut)?))?;
            match stream.read(&mut buffer[filled..])? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                read => filled += read,
            }
        }
        Ok(())
    };
    let mut length = [0u8; 2];
    read_exact(&mut length)?;
    let mut answer = vec![0u8; usize::from(u16::from_be_bytes(length))];
    read_exact(&mut answer)?;
    Ok(answer)
}

fn server_address(server: &str) -> Option<SocketAddr> {
    if let Ok(ip) = server.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>() {
        return Some(SocketAddr::new(ip, 53));
    }
    let found = match server.rsplit_once(':') {
        Some(_) => server.to_socket_addrs(),
        None => (server, 53).to_socket_addrs(),
    };
    let found = found.ok().and_then(|mut addresses| addresses.next());
    if found.is_none() {
        log::warn!("DNS_PING: dns_address {server:?} names no server");
    }
    found
}

/// The `nameserver` lines of `resolv.conf`, the local host where there is none.
fn host_servers(resolv_conf: &str) -> Vec<SocketAddr> {
    let mut servers: Vec<SocketAddr> = resolv_conf
        .lines()
        .filter_map(|line| line.trim().strip_prefix("nameserver")?.trim().parse::<IpAddr>().ok())
        .take(3)
        .map(|ip| SocketAddr::new(ip, 53))
        .collect();
    if servers.is_empty() {
        servers.push((Ipv4Addr::LOCALHOST, 53).into());
    }
    servers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hosts_name_servers_are_those_of_resolv_conf() {
        let conf = "# comment\nsearch a.example\nnameserver 10.96.0.10\n nameserver  fd00::a\nnameserver bad\n";
        assert_eq!(host_servers(conf), ["10.96.0.10:53".parse().unwrap(), "[fd00::a]:53".parse().unwrap()]);
        assert_eq!(host_servers(""), ["127.0.0.1:53".parse().unwrap()]);
    }

    #[test]
    fn a_dns_address_without_a_port_is_asked_on_53() {
        for (text, address) in [("10.0.0.1", "10.0.0.1:53"), ("10.0.0.1:5353", "10.0.0.1:5353"), ("::1", "[::1]:53"), ("[::1]:54", "[::1]:54")] {
            assert_eq!(server_address(text), Some(address.parse().unwrap()), "{text}");
        }
    }
}
