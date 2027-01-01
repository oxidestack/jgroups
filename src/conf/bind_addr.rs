//! `bind_addr` resolution: port of the subset of `upstream/src/org/jgroups/util/Util.java:4440-4470`
//! (`getAddress(String, StackType)`) and the comma-list-first-that-resolves-wins behaviour of
//! `conf/PropertyConverters.java:183-200` (the `InetAddress` branch of `Default.convert`).
//!
//! In scope: a literal IP address, a resolvable hostname, and the `loopback` keyword (`127.0.0.1`, or
//! `::1` under `java.net.preferIPv6Addresses`).
//!
//! As in JGroups, an address is looked up in the family the properties `java.net.preferIPv4Stack` and
//! `java.net.preferIPv6Addresses` name, and one of the other family is left out. Without either, both are
//! taken and a host name with both gives its IPv4 address.
//!
//! Also in scope (`helm_clustered_convergence`: `jgroups-kubernetes.xml` binds
//! `match-interface:eth0,site_local,loopback`, and falling through to loopback left every pod
//! unreachable): the `global`/`site_local`/`link_local`/`non_loopback` `AddressScope` keywords and
//! `match-interface:<regex>` / `match-address:<regex>` (`Util.getAddressByPatternMatch`), over the
//! addresses of the host's interfaces that are up (`getifaddrs`).
//!
//! On a host with several non-loopback addresses the first in `getifaddrs` order is taken. JGroups takes
//! one in the order of a hash of the addresses, so name the address where it matters.
//!
//! Out of scope, and returns a descriptive [`BindAddrError::Unsupported`] rather than silently
//! doing the wrong thing: `match-host:` (reverse lookup) and `custom:` (`Util.getAddressByCustomCode`,
//! reflection-loaded user code — out of scope per this crate's "no classpath/reflection loaders"
//! rule).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};

use super::Properties;

/// Why a `bind_addr` value gave no address to bind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindAddrError {
    /// No entry in the comma list resolved to a usable address.
    Unresolved(String),
    /// A recognized-but-not-yet-ported keyword or scheme (see module doc).
    Unsupported(String),
}

impl std::fmt::Display for BindAddrError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BindAddrError::Unresolved(spec) => write!(f, "could not resolve bind_addr: {spec:?}"),
            BindAddrError::Unsupported(what) => {
                write!(f, "bind_addr keyword/scheme not supported yet: {what}")
            }
        }
    }
}
impl std::error::Error for BindAddrError {}

/// `util/StackType`: which IP family an address is looked up in. `Dual` takes what comes, IPv4 first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StackType {
    /// IPv4 addresses only.
    IPv4,
    /// IPv6 addresses only.
    IPv6,
    /// Both.
    Dual,
}

impl StackType {
    fn takes(self, ip: &IpAddr) -> bool {
        match self {
            StackType::IPv4 => ip.is_ipv4(),
            StackType::IPv6 => ip.is_ipv6(),
            StackType::Dual => true,
        }
    }
}

/// `Util.getIpStackType()` on a host with both kinds of address: `Dual` unless a property names one.
pub(crate) fn stack_of(properties: &Properties) -> StackType {
    let set = |name| super::vars::lookup(name, properties).is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if set("java.net.preferIPv4Stack") {
        StackType::IPv4
    } else if set("java.net.preferIPv6Addresses") {
        StackType::IPv6
    } else {
        StackType::Dual
    }
}

/// `Util.AddressScope`: the keywords a `bind_addr` may be instead of an address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressScope {
    /// Neither loopback, link-local nor site-local.
    Global,
    /// A private network's address.
    SiteLocal,
    /// `169.254/16`, `fe80::/10`.
    LinkLocal,
    /// `127/8`, `::1`.
    Loopback,
    /// Anything but loopback.
    NonLoopback,
}

impl AddressScope {
    /// The scope a keyword names, in any case (`AddressScope.valueOf(value.toUpperCase())`).
    pub fn from_keyword(value: &str) -> Option<AddressScope> {
        [
            ("global", AddressScope::Global),
            ("site_local", AddressScope::SiteLocal),
            ("link_local", AddressScope::LinkLocal),
            ("loopback", AddressScope::Loopback),
            ("non_loopback", AddressScope::NonLoopback),
        ]
        .into_iter()
        .find_map(|(keyword, scope)| value.eq_ignore_ascii_case(keyword).then_some(scope))
    }

    /// `Util.match(InetAddress, AddressScope)`.
    fn matches(self, ip: &IpAddr) -> bool {
        let (loopback, link_local, site_local) = match ip {
            IpAddr::V4(v4) => (v4.is_loopback(), v4.is_link_local(), v4.is_private()),
            // `Inet6Address.isSiteLocalAddress`: the old `fec0::/10`
            IpAddr::V6(v6) => (v6.is_loopback(), v6.is_unicast_link_local(), v6.segments()[0] & 0xffc0 == 0xfec0),
        };
        match self {
            AddressScope::Global => !loopback && !link_local && !site_local,
            AddressScope::SiteLocal => site_local,
            AddressScope::LinkLocal => link_local,
            AddressScope::Loopback => loopback,
            AddressScope::NonLoopback => !loopback,
        }
    }
}

/// `Util.getLoopback(StackType)`.
pub fn get_loopback(stack: StackType) -> IpAddr {
    match stack {
        StackType::IPv6 => IpAddr::V6(Ipv6Addr::LOCALHOST),
        StackType::IPv4 | StackType::Dual => IpAddr::V4(Ipv4Addr::LOCALHOST),
    }
}

/// `Util.getAddress(AddressScope, StackType)`: the first address of the scope among those of the interfaces that are up;
/// `Dual` answers with an IPv4 one.
pub fn get_address_by_scope(scope: AddressScope, stack: StackType) -> Option<IpAddr> {
    let family = if stack == StackType::IPv6 { StackType::IPv6 } else { StackType::IPv4 };
    interfaces().into_iter().map(|(_, ip)| ip).find(|ip| family.takes(ip) && scope.matches(ip))
}

/// `Util.getNonLoopbackAddress(StackType)`.
pub fn get_non_loopback_address(stack: StackType) -> Option<IpAddr> {
    get_address_by_scope(AddressScope::NonLoopback, stack)
}

/// The address `TCP` binds without a `bind_addr` (`Configurator.setDefaultAddressValues`): a non-loopback one, IPv4
/// unless `stack` is IPv6, and loopback on a host with none. A link-local IPv6 address is passed over: it cannot be
/// bound without its scope.
pub(crate) fn default_address(stack: StackType) -> IpAddr {
    let family = if stack == StackType::IPv6 { StackType::IPv6 } else { StackType::IPv4 };
    interfaces()
        .into_iter()
        .map(|(_, ip)| ip)
        .filter(|ip| {
            family.takes(ip) && !ip.is_loopback() && !matches!(ip, IpAddr::V6(v6) if v6.is_unicast_link_local())
        })
        // an IPv4 address the host gave itself (169.254/16) only when there is no other
        .min_by_key(|ip| matches!(ip, IpAddr::V4(v4) if v4.is_link_local()))
        .unwrap_or_else(|| get_loopback(family))
}

/// `Util.getByName(String, StackType)`: a literal address or a host name; `None` when it has no address of the family.
/// `Dual` answers with an IPv4 address of a name that has both (`InetAddress.getByName`).
pub fn get_by_name(host: &str, stack: StackType) -> Option<IpAddr> {
    look_up(host, stack).ok().flatten()
}

/// [`get_by_name`] telling a name that does not resolve (`Err`) from one with no address of the family (`Ok(None)`).
fn look_up(host: &str, stack: StackType) -> std::io::Result<Option<IpAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        let ip = ip.to_canonical();
        return Ok(stack.takes(&ip).then_some(ip));
    }
    Ok((host, 0u16).to_socket_addrs()?.map(|sa| sa.ip()).filter(|ip| stack.takes(ip)).min_by_key(IpAddr::is_ipv6))
}

/// Resolves a `bind_addr` attribute value, which upstream allows as a comma-delimited list of
/// alternatives (`PropertyConverters.java:185-197`): the first entry that resolves wins.
pub fn resolve_bind_addr(spec: &str) -> Result<IpAddr, BindAddrError> {
    resolve_in(spec, StackType::Dual)?.ok_or_else(|| BindAddrError::Unresolved(spec.to_string()))
}

/// [`resolve_bind_addr`] in the family of `stack`. `None`: a lone value with no address of that family, which JGroups
/// leaves out as if the attribute were not there; a list with none is refused.
pub(crate) fn resolve_in(spec: &str, stack: StackType) -> Result<Option<IpAddr>, BindAddrError> {
    let candidates = crate::conf::convert::parse_comma_delimited(spec);
    let candidates = if candidates.is_empty() { vec![spec.trim().to_string()] } else { candidates };

    let mut last_err: Option<BindAddrError> = None;
    for candidate in &candidates {
        match resolve_one(candidate, stack) {
            Ok(Some(addr)) => return Ok(Some(addr)),
            Ok(None) if candidates.len() == 1 => return Ok(None),
            Ok(None) => {}
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| BindAddrError::Unresolved(spec.to_string())))
}

fn resolve_one(value: &str, stack: StackType) -> Result<Option<IpAddr>, BindAddrError> {
    // `AddressScope.valueOf` is tried first, before pattern, custom and host name
    let unresolved = || BindAddrError::Unresolved(value.to_string());
    match AddressScope::from_keyword(value) {
        Some(AddressScope::Loopback) => return Ok(Some(get_loopback(stack))),
        Some(scope) => return get_address_by_scope(scope, stack).map(Some).ok_or_else(unresolved),
        None => {}
    }
    let lower = value.to_ascii_lowercase();
    if let Some(pattern) = value_after(value, "match-interface:") {
        return match_by(pattern, value, stack, |name, _| name.to_string()).map(Some);
    }
    if let Some(pattern) = value_after(value, "match-address:") {
        return match_by(pattern, value, stack, |_, ip| ip.to_string()).map(Some);
    }
    if lower.starts_with("match") {
        return Err(BindAddrError::Unsupported(format!("{value} (match-host)")));
    }
    if lower.starts_with("custom:") {
        return Err(BindAddrError::Unsupported(format!("{value} (custom: reflection-loaded code)")));
    }

    look_up(value, stack).map_err(|_| unresolved())
}

fn value_after<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    if value.len() >= prefix.len() && value.is_char_boundary(prefix.len()) && value[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&value[prefix.len()..])
    } else {
        None
    }
}

/// `Util.getAddressByPatternMatch`: the first address of the first interface whose name (or address string)
/// matches the whole regular expression.
fn match_by(
    pattern: &str,
    value: &str,
    stack: StackType,
    subject: impl Fn(&str, &IpAddr) -> String,
) -> Result<IpAddr, BindAddrError> {
    let re = regex::Regex::new(&format!("^(?:{})$", pattern.trim())).map_err(|e| BindAddrError::Unsupported(format!("{value} ({e})")))?;
    interfaces()
        .into_iter()
        .find(|(name, ip)| ip.is_ipv6() == (stack == StackType::IPv6) && re.is_match(&subject(name, ip)))
        .map(|(_, ip)| ip)
        .ok_or_else(|| BindAddrError::Unresolved(value.to_string()))
}

/// The addresses of this host's interfaces that are up, `(interface name, address)`, in `getifaddrs` order.
#[cfg(unix)]
fn interfaces() -> Vec<(String, IpAddr)> {
    let mut out = Vec::new();
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs fills a linked list that is read only until freeifaddrs; every pointer is checked for null, and
    // an address is read as the structure its family names.
    unsafe {
        if libc::getifaddrs(&mut head) != 0 {
            return out;
        }
        let mut cur = head;
        while !cur.is_null() {
            let ifa = &*cur;
            if ifa.ifa_flags & (libc::IFF_UP as u32) != 0 && !ifa.ifa_addr.is_null() {
                let ip = match i32::from((*ifa.ifa_addr).sa_family) {
                    libc::AF_INET => {
                        let sin = &*(ifa.ifa_addr as *const libc::sockaddr_in);
                        Some(IpAddr::V4(Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr))))
                    }
                    libc::AF_INET6 => {
                        let sin = &*(ifa.ifa_addr as *const libc::sockaddr_in6);
                        Some(IpAddr::V6(Ipv6Addr::from(sin.sin6_addr.s6_addr)))
                    }
                    _ => None,
                };
                if let Some(ip) = ip {
                    let name = std::ffi::CStr::from_ptr(ifa.ifa_name).to_string_lossy().into_owned();
                    out.push((name, ip));
                }
            }
            cur = ifa.ifa_next;
        }
        libc::freeifaddrs(head);
    }
    out
}

#[cfg(not(unix))]
fn interfaces() -> Vec<(String, IpAddr)> {
    vec![("lo".to_string(), get_loopback(StackType::IPv4))]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_keyword_resolves_to_127_0_0_1() {
        assert_eq!(resolve_bind_addr("loopback").unwrap(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn loopback_is_case_insensitive() {
        assert_eq!(resolve_bind_addr("LOOPBACK").unwrap(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn literal_ip_parses_directly() {
        assert_eq!(resolve_bind_addr("10.1.2.3").unwrap(), "10.1.2.3".parse::<IpAddr>().unwrap());
    }

    #[test]
    fn localhost_hostname_resolves() {
        // Resolving "localhost" exercises the hostname path without depending on any specific
        // non-loopback interface being present in CI/sandboxed environments.
        let addr = resolve_bind_addr("localhost").unwrap();
        assert!(addr.is_loopback(), "expected a loopback address, got {addr}");
    }

    #[test]
    fn first_resolving_entry_in_comma_list_wins() {
        // "not-a-real-host.invalid" should fail to resolve; loopback is the fallback.
        let addr = resolve_bind_addr("not-a-real-host.invalid,loopback").unwrap();
        assert_eq!(addr, IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn match_interface_resolves_the_loopback_interface_by_name() {
        // `lo` on Linux, `lo0` on macOS: the whole name must match, so a prefix pattern alone does not.
        assert_eq!(resolve_bind_addr("match-interface:lo0?").unwrap(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert!(matches!(resolve_bind_addr("match-interface:l").unwrap_err(), BindAddrError::Unresolved(_)));
    }

    #[test]
    fn match_address_matches_the_address_string() {
        assert_eq!(resolve_bind_addr(r"match-address:127\..*").unwrap(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn match_host_is_unsupported_not_silently_wrong() {
        assert!(matches!(resolve_bind_addr("match-host:x").unwrap_err(), BindAddrError::Unsupported(_)));
    }

    #[test]
    fn site_local_picks_a_private_address_or_falls_through() {
        if let Ok(ip) = resolve_bind_addr("site_local") {
            assert!(matches!(ip, IpAddr::V4(v4) if v4.is_private()));
        }
        assert!(resolve_bind_addr("site_local,loopback").is_ok());
    }

    #[test]
    fn a_failed_scheme_falls_through_to_the_next_entry() {
        assert_eq!(resolve_bind_addr("match-interface:no-such-nic,loopback").unwrap(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn unresolvable_host_errors() {
        let err = resolve_bind_addr("definitely-not-a-real-host.invalid").unwrap_err();
        assert!(matches!(err, BindAddrError::Unresolved(_)));
    }
}
