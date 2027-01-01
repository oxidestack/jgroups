//! `plan_chain`: the order and validation `Configurator.setupProtocolStack` applies to a stack XML,
//! computed from the `ProtocolStack` before anything is bound or spawned.
//!
//! Upstream (`upstream/src/org/jgroups/stack/Configurator.java:64-70, 142-160`) builds the chain in
//! the XML's own order, first element at the bottom, and never reorders it. It then runs
//! `sanityCheck` (:243-278) over that list, which rejects (1) a protocol id seen twice and (2) a
//! protocol whose `requiredDownServices()`/`requiredUpServices()` are not all provided by the
//! protocols below/above it (`providedUpServices()`/`providedDownServices()`). Only the protocols
//! this crate can run declare any: `GMS` requires `GET_DIGEST`, `SET_DIGEST`, `FIND_INITIAL_MBRS`,
//! `FIND_MBRS` from below (GMS.java:309); `STABLE` requires `GET_DIGEST` from below
//! (STABLE.java:169); `NAKACK2` provides `GET_DIGEST`, `SET_DIGEST`, `OVERWRITE_DIGEST`,
//! `MERGE_DIGEST` (NAKACK2.java:542) and every `Discovery` provides `FIND_INITIAL_MBRS`,
//! `GET_PHYSICAL_ADDRESS`, `FIND_MBRS` (Discovery.java:185). So a `<GMS/>` or `<STABLE/>` written
//! below `<NAKACK2/>` is an error upstream, not a chain with a silently dead unicast path.
//!
//! One deliberate extension over upstream: `NAKACK2`, `UNICAST3`,
//! `STABLE` and `GMS` that the XML does not name are still defaulted in (upstream would run without
//! them, or reject the stack for GMS/STABLE). They go at their canonical place (`NAKACK2, UNICAST3,
//! STABLE, GMS`, closest to the transport first): directly above the last named protocol that
//! canonically precedes them, else directly below the first named one that follows them, else on
//! top. A misordered named pair thus fails on the protocol the XML names, not on a defaulted one. A stack that names all four therefore
//! gets exactly the chain the XML spells out, validated as upstream validates it.

use super::protocol_stack::{ProtocolStack, StackProtocol};
use super::registry::{self, Loaded, ProtocolClass};
use super::BuildError;
use crate::conf::{attributes, Properties, ProtocolConfig};
use crate::protocols::discovery::file_ping::{self, FilePingConfig};
use crate::protocols::frag4::{self, Frag4Config};
use crate::protocols::red::{self, RedConfig};

/// Canonical bottom-to-top order of the four protocols that are defaulted in when absent.
const DEFAULTED: [&str; 4] = ["NAKACK2", "UNICAST3", "STABLE", "GMS"];

/// Services (`Event` constants), by their `Event.type2String` names.
const DISCOVERY_PROVIDES: [&str; 3] = ["FIND_INITIAL_MBRS", "GET_PHYSICAL_ADDRESS", "FIND_MBRS"];
const NAKACK2_PROVIDES: [&str; 4] = ["GET_DIGEST", "SET_DIGEST", "OVERWRITE_DIGEST", "MERGE_DIGEST"];
const GMS_REQUIRES_DOWN: [&str; 4] = ["GET_DIGEST", "SET_DIGEST", "FIND_INITIAL_MBRS", "FIND_MBRS"];
const STABLE_REQUIRES_DOWN: [&str; 1] = ["GET_DIGEST"];

/// One protocol of a planned stack.
#[derive(Debug, Clone)]
pub(super) struct Planned {
    /// The name without its package, `GMS`.
    pub(super) name: String,
    /// `Protocol.getId()`; 0 for an application's protocol without one.
    pub(super) id: i16,
    /// `None` for a protocol the configuration does not mention.
    pub(super) config: Option<ProtocolConfig>,
    /// The class of a protocol of the application's.
    pub(super) class: Option<ProtocolClass>,
}

impl Planned {
    fn defaulted(name: &str) -> Planned {
        let id = match registry::load(name) {
            Ok(Loaded::JGroups(_, id)) => id,
            _ => 0,
        };
        Planned { name: name.to_string(), id, config: None, class: None }
    }

    /// Finds the protocol a stack names, as `Configurator.createProtocols` loads its class.
    fn load(protocol: &StackProtocol, properties: &Properties) -> Result<Planned, BuildError> {
        let resolved = |short: &str, config: &ProtocolConfig| {
            let mut config = config.clone();
            attributes::resolve(short, &mut config, properties).map_err(|e| BuildError(e.0))?;
            Ok::<_, BuildError>(config)
        };
        let (class, id, config) = match protocol {
            StackProtocol::Config(config) if red::is_red(&config.name) => (red::class(RedConfig::default()), 0, resolved("RED", config)?),
            StackProtocol::Class(class) => (class.clone(), registry::protocol_id(class.name()), ProtocolConfig::new(class.name())),
            StackProtocol::Config(config) => match registry::load(&config.name)? {
                // ported as an application's protocol is made, so that it hears of views and of start and stop
                Loaded::JGroups("FILE_PING", id) => (file_ping::class(FilePingConfig::default()), id, resolved("FILE_PING", config)?),
                Loaded::JGroups("FRAG4", id) => (frag4::class(Frag4Config::default()), id, resolved("FRAG4", config)?),
                Loaded::JGroups(name, id) => return Ok(Planned { name: name.to_string(), id, config: Some(resolved(name, config)?), class: None }),
                Loaded::Application(class, id) => (class, id, config.clone()),
            },
        };
        let id = match config.get("id") {
            Some(id) => id.trim().parse().map_err(|_| BuildError(format!("{}: id {id:?} is not a protocol id", config.name)))?,
            None => id,
        };
        Ok(Planned { name: registry::short_name(class.name()).to_string(), id, config: Some(config), class: Some(class) })
    }

    /// A ported protocol of this name: an application's may share the name of one, not its place.
    pub(super) fn is(&self, name: &str) -> bool {
        self.class.is_none() && self.name == name
    }

    pub(super) fn is_discovery(&self) -> bool {
        match &self.class {
            Some(class) => class.is_discovery(),
            None => matches!(self.name.as_str(), "TCPPING" | "DNS_PING" | "SHARED_LOOPBACK_PING"),
        }
    }

    fn is_transport(&self) -> bool {
        TRANSPORTS.iter().any(|t| self.is(t))
    }
}

fn provided_up(p: &Planned) -> &'static [&'static str] {
    if p.is_discovery() {
        &DISCOVERY_PROVIDES
    } else if p.is("NAKACK2") {
        &NAKACK2_PROVIDES
    } else {
        &[]
    }
}

fn required_down(p: &Planned) -> &'static [&'static str] {
    if p.is("GMS") {
        &GMS_REQUIRES_DOWN
    } else if p.is("STABLE") {
        &STABLE_REQUIRES_DOWN
    } else {
        &[]
    }
}

const TRANSPORTS: [&str; 2] = ["TCP", "SHARED_LOOPBACK"];
const KNOWN: [&str; 17] = [
    "TCPPING", "DNS_PING", "SHARED_LOOPBACK_PING", "MERGE3", "FD_SOCK2", "FD_ALL3", "VERIFY_SUSPECT2", "NAKACK2", "UNICAST3", "STABLE", "GMS", "UFC", "MFC", "FRAG2",
    "FILE_PING", "FRAG4", "RED",
];

/// Whether this crate runs the protocol with this short name (`TCP`, `DNS_PING`, ...): the transports and `KNOWN`,
/// the set `reject_unsupported` admits. MockServer's `migrate` reports the others.
pub fn is_supported_protocol(short_name: &str) -> bool {
    TRANSPORTS.contains(&short_name) || KNOWN.contains(&short_name)
}

/// The protocols this crate runs, transports first, in the order the unsupported-protocol error lists them.
pub fn supported_protocols() -> Vec<&'static str> {
    TRANSPORTS.iter().chain(KNOWN.iter()).copied().collect()
}

/// A user-supplied stack may name any JGroups
/// protocol (UDP, MPING, JDBC_PING, FD_SOCK, ...); only the transports, `KNOWN` and what the application
/// brings exist here, and running a stack without the rest silently would be a different cluster than the one the
/// user configured. This crate refuses at startup, before anything binds; a class JGroups does not have either fails
/// with JGroups's own JGRP000002.
fn load_all(stack: &ProtocolStack) -> Result<Vec<Planned>, BuildError> {
    let mut planned = Vec::with_capacity(stack.protocols().len() + DEFAULTED.len());
    for protocol in stack.protocols() {
        let p = Planned::load(protocol, stack.properties())?;
        if p.class.is_none() && !is_supported_protocol(&p.name) {
            let name = p.config.as_ref().map_or(p.name.as_str(), |c| c.name.as_str());
            return Err(BuildError(format!("unsupported protocol {name}: jgroups-rs runs {}, {}", TRANSPORTS.join(", "), KNOWN.join(", "))));
        }
        planned.push(p);
    }
    Ok(planned)
}

/// [`ProtocolStack::effective_attributes`].
pub(super) fn effective(stack: &ProtocolStack) -> Result<Vec<ProtocolConfig>, BuildError> {
    // one this crate does not run is listed too: an application reads `JDBC_PING2`'s before putting its class there
    let planned = stack.protocols().iter().map(|p| Planned::load(p, stack.properties()));
    planned.map(|p| p.map(|p| p.config.unwrap_or_else(|| ProtocolConfig::new(&p.name)))).collect()
}

/// The transport of the stack and the protocols above it in the stack's own order (bottom first), with the defaulted
/// four placed as the module doc comment says. On a `SHARED_LOOPBACK` stack that names no discovery protocol,
/// `SHARED_LOOPBACK_PING` is the bottom-most one, as an XML conventionally lists it right above the transport.
///
/// Fails as `Configurator.sanityCheck` fails.
pub(super) fn plan_chain(stack: &ProtocolStack) -> Result<(Planned, Vec<Planned>), BuildError> {
    let mut order = load_all(stack)?;
    // a stack that names both runs on SHARED_LOOPBACK
    let at = order
        .iter()
        .position(|p| p.is("SHARED_LOOPBACK"))
        .or_else(|| order.iter().position(|p| p.is("TCP")))
        .ok_or_else(|| BuildError("stack config has no TCP protocol".into()))?;
    let transport = order.remove(at);
    order.retain(|p| !p.is_transport());

    // `Gms` asks one discovery protocol: of the ported ones the one for the transport, and TCPPING wins over DNS_PING.
    // The others are not second chain members.
    let over_tcp = transport.is("TCP");
    let tcpping = order.iter().any(|p| p.is("TCPPING"));
    order.retain(|p| match (p.class.is_none(), p.name.as_str()) {
        (true, "SHARED_LOOPBACK_PING") => !over_tcp,
        (true, "TCPPING") => over_tcp,
        (true, "DNS_PING") => over_tcp && !tcpping,
        _ => true,
    });
    if !order.iter().any(Planned::is_discovery) {
        if over_tcp {
            return Err(BuildError("stack config has no TCPPING or dns.DNS_PING protocol".into()));
        }
        order.insert(0, Planned::defaulted("SHARED_LOOPBACK_PING"));
    }

    for (i, name) in DEFAULTED.iter().enumerate() {
        if order.iter().any(|p| p.is(name)) {
            continue;
        }
        let (earlier, later) = (&DEFAULTED[..i], &DEFAULTED[i + 1..]);
        let at = if let Some(at) = order.iter().rposition(|p| earlier.iter().any(|n| p.is(n))) {
            at + 1
        } else {
            order.iter().position(|p| later.iter().any(|n| p.is(n))).unwrap_or(order.len())
        };
        order.insert(at, Planned::defaulted(name));
    }

    sanity_check(&order)?;
    // `UNICAST3.init`
    let without_xmits = order.iter().find(|p| p.is("UNICAST3")).and_then(|p| p.config.as_ref()?.get("xmits_enabled")) == Some("false");
    if without_xmits && order.iter().any(|p| p.name == "RED") {
        return Err(BuildError(
            "found RED: when retransmission is disabled (xmits_enabled=false), this can lead to message loss. Please remove RED or enable retransmission"
                .into(),
        ));
    }
    Ok((transport, order))
}

/// `Configurator.sanityCheck` (:243-278) over a bottom-first list.
fn sanity_check(order: &[Planned]) -> Result<(), BuildError> {
    for (i, p) in order.iter().enumerate() {
        if p.id > 0 && order[..i].iter().any(|below| below.id == p.id) {
            return Err(BuildError(format!("Protocol ID {} (name={}) is duplicate; IDs have to be unique", p.id, p.name)));
        }
    }
    for (i, p) in order.iter().enumerate() {
        let mut missing: Vec<&str> = required_down(p).to_vec();
        for below in &order[..i] {
            missing.retain(|e| !provided_up(below).contains(e));
        }
        if !missing.is_empty() {
            return Err(BuildError(format!("events [{}] are required by {}, but not provided by any of the protocols below it", missing.join(" "), p.name)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(xml: &str) -> Result<Vec<String>, String> {
        let (_, order) = plan_chain(&ProtocolStack::from_xml(xml).unwrap()).map_err(|e| e.0)?;
        Ok(order.into_iter().map(|p| p.name).collect())
    }

    #[test]
    fn a_protocol_this_crate_cannot_run_is_refused_not_skipped() {
        for name in ["UDP", "MPING", "JDBC_PING", "FD_SOCK", "pbcast.FLUSH"] {
            let e = plan(&format!("<config><TCP/><TCPPING/><{name}/><GMS/></config>")).unwrap_err();
            assert!(e.starts_with(&format!("unsupported protocol {name}: jgroups-rs runs TCP, SHARED_LOOPBACK, TCPPING")), "{e}");
        }
    }

    // The text is `UNICAST3.init`'s.
    #[test]
    fn red_without_retransmission_is_refused() {
        let stack = |xmits: &str| plan(&format!("<config><TCP/><RED/><TCPPING/><UNICAST3 xmits_enabled=\"{xmits}\"/><GMS/></config>"));
        let e = stack("false").unwrap_err();
        assert!(e.starts_with("found RED: when retransmission is disabled (xmits_enabled=false), this can lead to message loss."), "{e}");
        assert!(stack("true").is_ok());
    }

    #[test]
    fn a_protocol_jgroups_does_not_have_either_is_not_loaded() {
        // KUBE_PING is a jar of its own: JGroups without it answers the same
        for name in ["KUBE_PING", "org.example.MyProtocol"] {
            let e = plan(&format!("<config><TCP/><TCPPING/><{name}/><GMS/></config>")).unwrap_err();
            assert!(e.starts_with(&format!("JGRP000002: unable to load protocol {name} (either with relative - {name} - or absolute - ")), "{e}");
        }
    }

    #[test]
    fn qualified_names_of_the_supported_protocols_are_accepted() {
        let got = plan("<config><TCP/><dns.DNS_PING/><pbcast.NAKACK2/><pbcast.STABLE/><pbcast.GMS/></config>").unwrap();
        assert_eq!(got, ["DNS_PING", "NAKACK2", "UNICAST3", "STABLE", "GMS"]);
    }

    #[test]
    fn explicit_canonical_order_is_kept_verbatim() {
        let got = plan("<config><TCP/><TCPPING/><MERGE3/><FD_ALL3/><VERIFY_SUSPECT2/><NAKACK2/><UNICAST3/><STABLE/><GMS/><UFC/><MFC/><FRAG2/></config>").unwrap();
        assert_eq!(got, ["TCPPING", "MERGE3", "FD_ALL3", "VERIFY_SUSPECT2", "NAKACK2", "UNICAST3", "STABLE", "GMS", "UFC", "MFC", "FRAG2"]);
    }

    #[test]
    fn xml_order_is_never_reordered_when_valid() {
        // UNICAST3 before NAKACK2 is legal upstream: neither requires the other.
        let got = plan("<config><TCP/><TCPPING/><UNICAST3/><NAKACK2/><GMS/><STABLE/></config>").unwrap();
        assert_eq!(got, ["TCPPING", "UNICAST3", "NAKACK2", "GMS", "STABLE"]);
    }

    #[test]
    fn absent_defaults_go_below_the_first_later_present_protocol() {
        // Only GMS named: the other three sit below it, not above (above GMS, unicast never arrived).
        assert_eq!(plan("<config><TCP/><TCPPING/><GMS/></config>").unwrap(), ["TCPPING", "NAKACK2", "UNICAST3", "STABLE", "GMS"]);
        assert_eq!(plan("<config><TCP/><TCPPING/><FRAG2/></config>").unwrap(), ["TCPPING", "FRAG2", "NAKACK2", "UNICAST3", "STABLE", "GMS"]);
        assert_eq!(plan("<config><TCP/><TCPPING/><STABLE/></config>").unwrap(), ["TCPPING", "NAKACK2", "UNICAST3", "STABLE", "GMS"]);
    }

    #[test]
    fn gms_below_nakack2_is_rejected_as_upstream() {
        let e = plan("<config><TCP/><TCPPING/><GMS/><NAKACK2/><UNICAST3/><STABLE/></config>").unwrap_err();
        assert_eq!(e, "events [GET_DIGEST SET_DIGEST] are required by GMS, but not provided by any of the protocols below it");
    }

    #[test]
    fn stable_below_nakack2_is_rejected_as_upstream() {
        let e = plan("<config><TCP/><TCPPING/><STABLE/><NAKACK2/><UNICAST3/><GMS/></config>").unwrap_err();
        assert_eq!(e, "events [GET_DIGEST] are required by STABLE, but not provided by any of the protocols below it");
    }

    #[test]
    fn gms_below_discovery_is_rejected_as_upstream() {
        let e = plan("<config><TCP/><NAKACK2/><GMS/><TCPPING/></config>").unwrap_err();
        assert_eq!(e, "events [FIND_INITIAL_MBRS FIND_MBRS] are required by GMS, but not provided by any of the protocols below it");
    }

    #[test]
    fn duplicate_protocol_is_rejected_as_upstream() {
        let e = plan("<config><TCP/><TCPPING/><NAKACK2/><GMS/><GMS/></config>").unwrap_err();
        assert_eq!(e, "Protocol ID 12 (name=GMS) is duplicate; IDs have to be unique");
    }

    #[test]
    fn a_defaulted_layer_never_masks_the_named_offender() {
        let e = plan("<config><TCP/><TCPPING/><GMS/><NAKACK2/></config>").unwrap_err();
        assert!(e.contains("required by GMS"), "{e}");
    }

    #[test]
    fn lowest_offender_is_reported_first() {
        // sanityCheck walks bottom first: STABLE (lower) is reported before GMS.
        let e = plan("<config><TCP/><TCPPING/><STABLE/><GMS/><NAKACK2/></config>").unwrap_err();
        assert!(e.contains("required by STABLE"), "{e}");
    }

    #[test]
    fn shared_loopback_has_an_implicit_discovery_at_the_bottom() {
        assert_eq!(plan("<config><SHARED_LOOPBACK/><GMS/></config>").unwrap(), ["SHARED_LOOPBACK_PING", "NAKACK2", "UNICAST3", "STABLE", "GMS"]);
        let e = plan("<config><SHARED_LOOPBACK/><NAKACK2/><GMS/><SHARED_LOOPBACK_PING/></config>").unwrap_err();
        assert!(e.contains("FIND_INITIAL_MBRS"), "{e}");
    }
}
