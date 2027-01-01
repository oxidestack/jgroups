//! The text forms `FILE_PING`'s files and `JDBC_PING2`'s rows hold: `Util.addressToString`/`addressFromString`,
//! `UUID.toStringLong`/`fromString` and `IpAddress.toString`/`new IpAddress(String)`.

use std::fmt::Write as _;
use std::net::{IpAddr, ToSocketAddrs};

use crate::util::name_cache::uuid_text;
use crate::wire::address::Address;

const UUID_PREFIX: &str = "uuid://";
const IP_PREFIX: &str = "ip://";

/// `Util.addressToString`: `uuid://…` or `ip://ip:port`; `None` for any other class, `ExtendedUUID` among them.
pub fn address_to_string(address: &Address) -> Option<String> {
    match address {
        Address::Uuid { most_sig_bits, least_sig_bits } => Some(format!("{UUID_PREFIX}{}", uuid_text(*most_sig_bits, *least_sig_bits))),
        Address::IpAddress { .. } | Address::IpAddressNoHost { .. } => Some(format!("{IP_PREFIX}{}", ip_to_string(address))),
        Address::ExtendedUuid { .. } => None,
    }
}

/// `Util.addressFromString`: what [`address_to_string`] writes; `None` for text of no known kind or that does not
/// parse. A `SiteUUID` (`site-addr://`) is not ported.
pub fn address_from_string(text: &str) -> Option<Address> {
    if let Some(at) = text.find(UUID_PREFIX) {
        return uuid_from_string(&text[at + UUID_PREFIX.len()..]);
    }
    text.find(IP_PREFIX).and_then(|at| ip_from_string(&text[at + IP_PREFIX.len()..]))
}

/// `Discovery.addressAsString`: a UUID, extended or not, in its long form, anything else as it prints.
pub(super) fn address_as_string(address: &Address) -> String {
    match address {
        Address::Uuid { most_sig_bits, least_sig_bits } | Address::ExtendedUuid { most_sig_bits, least_sig_bits, .. } => {
            uuid_text(*most_sig_bits, *least_sig_bits)
        }
        Address::IpAddress { .. } | Address::IpAddressNoHost { .. } => ip_to_string(address),
    }
}

/// `UUID.fromString`: five groups of hexadecimal digits of any length, joined by `-`.
pub(super) fn uuid_from_string(text: &str) -> Option<Address> {
    let mut groups = [0u64; 5];
    let mut parts = text.split('-');
    for group in &mut groups {
        *group = u64::from_str_radix(parts.next()?, 16).ok().filter(|g| *g <= i64::MAX as u64)?;
    }
    if parts.next().is_some() {
        return None;
    }
    let [a, b, c, d, e] = groups;
    let msb = (((a << 16) | b) << 16) | c;
    let lsb = (d << 48) | e;
    Some(Address::uuid(msb as i64, lsb as i64))
}

/// `IpAddress.toString`: `InetAddress.getHostAddress()`, which writes all eight groups of an IPv6 address, then
/// `:port`. A UUID prints in its long form.
pub(crate) fn ip_to_string(address: &Address) -> String {
    if let Address::IpAddressNoHost { port } = address {
        return format!("<null>:{port}");
    }
    let Address::IpAddress { ip, scope_id, port } = address else { return address_as_string(address) };
    let mut out = String::with_capacity(48);
    match ip {
        IpAddr::V4(v4) => {
            let _ = write!(out, "{v4}");
        }
        IpAddr::V6(v6) => {
            for (i, group) in v6.segments().iter().enumerate() {
                let _ = write!(out, "{}{group:x}", if i == 0 { "" } else { ":" });
            }
            if *scope_id != 0 {
                let _ = write!(out, "%{scope_id}");
            }
        }
    }
    let _ = write!(out, ":{port}");
    out
}

/// `new IpAddress(String)`: the port after the last `:`, what is before it an address or a host name. Without a `:`
/// the port is 0. Of a name with addresses of both kinds the IPv4 one is taken, as `InetAddress.getByName` does.
pub(super) fn ip_from_string(text: &str) -> Option<Address> {
    let (host, port) = match text.rsplit_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().ok()?),
        None => (text, 0),
    };
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
    let (host, scope) = host.split_once('%').map_or((host, None), |(h, s)| (h, Some(s)));
    let scope_id = match scope {
        None => 0,
        Some(s) => s.parse::<i32>().ok().or_else(|| interface_index(s))?,
    };
    let ip = match host.parse::<IpAddr>() {
        // `InetAddress.getByName` makes an `Inet4Address` of an IPv4-mapped address
        Ok(IpAddr::V6(v6)) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        Ok(ip) => ip,
        Err(_) => (host, port).to_socket_addrs().ok()?.map(|a| a.ip()).min_by_key(IpAddr::is_ipv6)?,
    };
    Some(Address::IpAddress { ip, scope_id, port })
}

fn interface_index(name: &str) -> Option<i32> {
    let name = std::ffi::CString::new(name).ok()?;
    // SAFETY: the string is NUL-terminated and outlives the call.
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    i32::try_from(index).ok().filter(|i| *i != 0)
}
