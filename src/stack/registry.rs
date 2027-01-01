//! Which protocol a name in a stack configuration means: `ClassConfigurator`'s protocol ids and
//! `Util.loadProtocolClass` (`upstream/src/org/jgroups/conf/ClassConfigurator.java`, `util/Util.java`).
//!
//! JGroups finds a protocol by its class name on the class path. Here the ported protocols are known, and an
//! application adds its own with [`add_protocol`].

use std::sync::Arc;

use super::{BuildError, Protocol, ProtocolContext};
use crate::conf::ProtocolConfig;
use crate::protocols::discovery::Discovery;
use crate::wire::registry::{AppendOnly, RegistryError};

/// The first protocol id an application may register (`ClassConfigurator.MIN_CUSTOM_PROTOCOL_ID`). JGroups reserves the
/// ids below 1024 for its own add-ons and asks applications to start there.
pub const MIN_CUSTOM_PROTOCOL_ID: i16 = 512;

/// `Global.PREFIX`: the package a name in a configuration is looked for in first.
pub(super) const PREFIX: &str = "org.jgroups.protocols.";

/// `conf/jg-protocol-ids.xml`: JGroups's own classes, without the external ones, which take no part in a lookup.
const PROTOCOL_IDS: [(i16, &str); 67] = [
    (2, "org.jgroups.protocols.FD_SOCK"),
    (3, "org.jgroups.protocols.FRAG"),
    (4, "org.jgroups.protocols.FRAG2"),
    (5, "org.jgroups.protocols.PING"),
    (6, "org.jgroups.protocols.MPING"),
    (8, "org.jgroups.protocols.FILE_PING"),
    (9, "org.jgroups.protocols.TCPPING"),
    (10, "org.jgroups.protocols.TCPGOSSIP"),
    (11, "org.jgroups.protocols.VERIFY_SUSPECT"),
    (12, "org.jgroups.protocols.pbcast.GMS"),
    (13, "org.jgroups.protocols.pbcast.STABLE"),
    (14, "org.jgroups.protocols.pbcast.STATE_TRANSFER"),
    (15, "org.jgroups.protocols.COMPRESS"),
    (16, "org.jgroups.protocols.UDP"),
    (17, "org.jgroups.protocols.TCP"),
    (18, "org.jgroups.protocols.TUNNEL"),
    (19, "org.jgroups.protocols.SEQUENCER"),
    (20, "org.jgroups.protocols.FD_ALL"),
    (21, "org.jgroups.protocols.FD_ALL2"),
    (22, "org.jgroups.protocols.pbcast.FLUSH"),
    (23, "org.jgroups.protocols.AUTH"),
    (24, "org.jgroups.protocols.pbcast.STATE"),
    (25, "org.jgroups.protocols.pbcast.STATE_SOCK"),
    (26, "org.jgroups.protocols.DISCARD"),
    (27, "org.jgroups.protocols.SHARED_LOOPBACK"),
    (28, "org.jgroups.protocols.DAISYCHAIN"),
    (30, "org.jgroups.protocols.MFC"),
    (31, "org.jgroups.protocols.UFC"),
    (32, "org.jgroups.protocols.JDBC_PING"),
    (33, "org.jgroups.protocols.STOMP"),
    (34, "org.jgroups.protocols.BPING"),
    (35, "org.jgroups.protocols.CENTRAL_LOCK"),
    (37, "org.jgroups.protocols.COUNTER"),
    (38, "org.jgroups.protocols.MERGE3"),
    (39, "org.jgroups.protocols.RSVP"),
    (40, "org.jgroups.protocols.RACKSPACE_PING"),
    (41, "org.jgroups.protocols.pbcast.NAKACK2"),
    (43, "org.jgroups.protocols.SWIFT_PING"),
    (44, "org.jgroups.protocols.relay.RELAY2"),
    (45, "org.jgroups.protocols.relay.RELAY3"),
    (46, "org.jgroups.protocols.PDC"),
    (48, "org.jgroups.protocols.UNICAST3"),
    (49, "org.jgroups.protocols.PERF"),
    (50, "org.jgroups.protocols.SHARED_LOOPBACK_PING"),
    (53, "org.jgroups.protocols.SEQUENCER2"),
    (54, "org.jgroups.protocols.FD_HOST"),
    (56, "org.jgroups.protocols.TCP_NIO2"),
    (57, "org.jgroups.protocols.TP"),
    (58, "org.jgroups.protocols.SYM_ENCRYPT"),
    (59, "org.jgroups.protocols.ASYM_ENCRYPT"),
    (61, "org.jgroups.protocols.dns.DNS_PING"),
    (62, "org.jgroups.protocols.FRAG3"),
    (63, "org.jgroups.protocols.UFC_NB"),
    (64, "org.jgroups.protocols.MFC_NB"),
    (65, "org.jgroups.protocols.DH_KEY_EXCHANGE"),
    (67, "org.jgroups.protocols.CENTRAL_LOCK2"),
    (68, "org.jgroups.protocols.LOCAL_PING"),
    (69, "org.jgroups.protocols.FRAG4"),
    (70, "org.jgroups.protocols.FD_ALL3"),
    (71, "org.jgroups.protocols.FD_SOCK2"),
    (72, "org.jgroups.protocols.VERIFY_SUSPECT2"),
    (73, "org.jgroups.protocols.BATCH"),
    (74, "org.jgroups.protocols.BATCH2"),
    (75, "org.jgroups.protocols.JDBC_PING2"),
    (200, "org.jgroups.blocks.RequestCorrelator"),
    (202, "org.jgroups.tests.perf.MPerf"),
    (203, "org.jgroups.protocols.FORK"),
];

pub(super) struct Created {
    pub(super) protocol: Arc<dyn Protocol>,
    pub(super) discovery: Option<Arc<dyn Discovery>>,
}

type Create = dyn Fn(&ProtocolConfig, &ProtocolContext) -> Result<Created, BuildError> + Send + Sync;

/// An application's protocol as the stack knows it: a name and how to create it. Register it under an id with
/// [`add_protocol`] for a configuration to name it, or put it in a [`ProtocolStack`](super::ProtocolStack) as it is.
#[derive(Clone)]
pub struct ProtocolClass {
    name: Arc<str>,
    discovery: bool,
    /// The protocol takes its address as it is made, and a reconnect has to make it anew.
    keeps_address: bool,
    create: Arc<Create>,
}

impl ProtocolClass {
    /// The protocol `name`, a class name such as `org.example.TRACE`, whose last part names it in the stack. `create`
    /// is called for each stack that has it, with the attributes its configuration gives and its place in that stack.
    pub fn new<P: Protocol>(
        name: &str, create: impl Fn(&ProtocolConfig, &ProtocolContext) -> Result<Arc<P>, BuildError> + Send + Sync + 'static,
    ) -> ProtocolClass {
        let create = move |cfg: &ProtocolConfig, ctx: &ProtocolContext| Ok(Created { protocol: create(cfg, ctx)?, discovery: None });
        ProtocolClass { name: name.into(), discovery: false, keeps_address: false, create: Arc::new(create) }
    }

    /// [`new`](Self::new) for a discovery protocol: `GMS` asks it for the cluster's members, as it asks `TCPPING`.
    pub fn discovery<P: Protocol + Discovery>(
        name: &str, create: impl Fn(&ProtocolConfig, &ProtocolContext) -> Result<Arc<P>, BuildError> + Send + Sync + 'static,
    ) -> ProtocolClass {
        let create = move |cfg: &ProtocolConfig, ctx: &ProtocolContext| {
            let protocol = create(cfg, ctx)?;
            Ok(Created { protocol: protocol.clone(), discovery: Some(protocol) })
        };
        ProtocolClass { name: name.into(), discovery: true, keeps_address: false, create: Arc::new(create) }
    }

    /// The protocol `name` that `protocol` already is, for one that needs neither attributes nor a
    /// [`ProtocolContext`]. Use the class in one stack only.
    pub fn instance<P: Protocol>(name: &str, protocol: Arc<P>) -> ProtocolClass {
        ProtocolClass::new(name, move |_, _| Ok(protocol.clone()))
    }

    /// The name given to [`new`](Self::new).
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl ProtocolClass {
    pub(super) fn is_discovery(&self) -> bool {
        self.discovery
    }

    pub(crate) fn made_anew(mut self) -> ProtocolClass {
        self.keeps_address = true;
        self
    }

    pub(super) fn keeps_address(&self) -> bool {
        self.keeps_address
    }

    pub(super) fn create(&self, config: &ProtocolConfig, context: &ProtocolContext) -> Result<Created, BuildError> {
        (self.create)(config, context)
    }
}

impl std::fmt::Debug for ProtocolClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ProtocolClass").field(&self.name).finish()
    }
}

struct Registered {
    id: i16,
    class: ProtocolClass,
}

static PROTOCOLS: AppendOnly<Registered> = AppendOnly::new();

/// `ClassConfigurator.addProtocol(id, class)`: from now on a stack configuration that names `class` gets it, and its
/// messages carry its headers under `id`. The registry is the process's; a name and an id are registered once.
pub fn add_protocol(id: i16, class: ProtocolClass) -> Result<(), RegistryError> {
    if id < MIN_CUSTOM_PROTOCOL_ID {
        return Err(RegistryError(format!("protocol ID ({id}) needs to be greater than or equal to {MIN_CUSTOM_PROTOCOL_ID}")));
    }
    let name = class.name.clone();
    let taken = || RegistryError(format!("ID {id} ({name}) is already in protocol-ids map; make sure that all protocol IDs are unique"));
    if PROTOCOL_IDS.iter().any(|(_, n)| *n == &*name) {
        return Err(taken());
    }
    PROTOCOLS.add(Registered { id, class }, |r| {
        if r.class.name == name {
            Some(taken())
        } else {
            (r.id == id).then(|| RegistryError(format!("duplicate key {id} (value: class {})", r.class.name)))
        }
    })
}

/// `ClassConfigurator.getProtocolId(class)`: the id of the protocol with this class name, JGroups's own or registered; 0
/// for any other.
pub fn protocol_id(class_name: &str) -> i16 {
    let ported = PROTOCOL_IDS.iter().find(|(_, n)| *n == class_name).map(|(id, _)| *id);
    ported.or_else(|| PROTOCOLS.iter().find(|r| &*r.class.name == class_name).map(|r| r.id)).unwrap_or(0)
}

/// `ClassConfigurator.getProtocol(id)`: the class name of the protocol with this id.
pub fn protocol_name(id: i16) -> Option<&'static str> {
    let ported = PROTOCOL_IDS.iter().find(|(i, _)| *i == id).map(|(_, n)| *n);
    ported.or_else(|| PROTOCOLS.iter().find(|r| r.id == id).map(|r| &*r.class.name))
}

/// What a configuration's protocol name means.
pub(super) enum Loaded {
    /// A class of JGroups's own: its short name and id. Not necessarily one this crate runs.
    JGroups(&'static str, i16),
    /// A registered class.
    Application(ProtocolClass, i16),
}

/// `Util.loadProtocolClass`: `name` in JGroups's package, else as it is. JGroups wants `pbcast.GMS` for a class of a
/// sub-package; the bare `GMS` is accepted here too.
pub(super) fn load(name: &str) -> Result<Loaded, BuildError> {
    let relative = name.strip_prefix(PREFIX).unwrap_or(name);
    for (id, class) in PROTOCOL_IDS {
        let Some(class) = class.strip_prefix(PREFIX) else { continue };
        let short = short_name(class);
        if relative == class || relative == short {
            return Ok(Loaded::JGroups(short, id));
        }
    }
    if let Some(r) = PROTOCOLS.iter().find(|r| &*r.class.name == name || r.class.name.strip_prefix(PREFIX) == Some(relative)) {
        return Ok(Loaded::Application(r.class.clone(), r.id));
    }
    Err(BuildError(format!(
        "JGRP000002: unable to load protocol {name} (either with relative - {name} - or absolute - {PREFIX}{name} - class name)"
    )))
}

/// `Protocol.getName()`: the class name without its package, nor the class it is nested in.
pub(super) fn short_name(class: &str) -> &str {
    class.rsplit(['.', '$']).next().unwrap_or(class)
}
