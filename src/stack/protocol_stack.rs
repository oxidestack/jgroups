//! [`ProtocolStack`]: which protocols a channel is made of, before there is a channel
//! (`upstream/src/org/jgroups/stack/ProtocolStack.java`, `Configurator.java`).

use super::registry::{self, Loaded, ProtocolClass, PREFIX};
use super::BuildError;
use crate::conf::{self, Properties, ProtocolConfig, StackConfig, XmlParseError};

/// `ProtocolStack.Position`: on which side of its neighbor a protocol is inserted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    /// Nearer to the application.
    Above,
    /// Nearer to the transport.
    Below,
}

/// One protocol of a [`ProtocolStack`]: a configuration, whose name is looked up when the stack is built, or a class.
#[derive(Debug, Clone)]
pub enum StackProtocol {
    /// A ported protocol, or one registered with [`add_protocol`](super::add_protocol), and its attributes.
    Config(ProtocolConfig),
    /// A protocol of the application's, registered or not.
    Class(ProtocolClass),
}

impl StackProtocol {
    fn name(&self) -> &str {
        registry::short_name(match self {
            StackProtocol::Config(c) => &c.name,
            StackProtocol::Class(c) => c.name(),
        })
    }
}

impl From<ProtocolConfig> for StackProtocol {
    fn from(mut config: ProtocolConfig) -> StackProtocol {
        conf::substitute(&mut config, &Properties::new());
        StackProtocol::Config(config)
    }
}

impl From<ProtocolClass> for StackProtocol {
    fn from(class: ProtocolClass) -> StackProtocol {
        StackProtocol::Class(class)
    }
}

/// A protocol by name without attributes.
impl From<&str> for StackProtocol {
    fn from(name: &str) -> StackProtocol {
        StackProtocol::Config(ProtocolConfig::new(name))
    }
}

/// The protocols a channel will have, transport first, as in a stack XML. Take one from an XML document or a list of
/// configurations, change it by position, and give it to [`JChannel::builder`](crate::channel::JChannel::builder).
/// Whether the protocols fit together is checked when the channel is built, as `Configurator.sanityCheck` does.
///
/// ```
/// use jgroups::conf::ProtocolConfig;
/// use jgroups::stack::{Position, ProtocolStack};
///
/// let mut stack = ProtocolStack::from_xml("<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><pbcast.GMS/></config>").unwrap();
/// stack.insert(ProtocolConfig::new("MERGE3").with("max_interval", "3000"), Position::Below, "GMS").unwrap();
/// stack.push("UFC");
/// assert_eq!(stack.names(), ["SHARED_LOOPBACK", "SHARED_LOOPBACK_PING", "MERGE3", "GMS", "UFC"]);
/// ```
#[derive(Debug, Clone, Default)]
pub struct ProtocolStack {
    protocols: Vec<StackProtocol>,
    properties: Properties,
}

impl ProtocolStack {
    /// The stack a `<config>` document describes.
    pub fn from_xml(xml: &str) -> Result<ProtocolStack, XmlParseError> {
        ProtocolStack::from_xml_with_properties(xml, Properties::new())
    }

    /// [`from_xml`](Self::from_xml) with the application's properties, which JGroups would read from the JVM's system
    /// properties: variables are looked up in them first, and the `jgroups.*` ones override the transport's attributes
    /// when the channel is built (see [`Properties`]).
    pub fn from_xml_with_properties(xml: &str, properties: Properties) -> Result<ProtocolStack, XmlParseError> {
        let protocols = conf::parse_with(xml, &properties)?.into_iter().map(StackProtocol::Config).collect();
        Ok(ProtocolStack { protocols, properties })
    }

    /// The protocols in stack order with the attributes a channel reads: overrides applied, sizes and times as plain
    /// numbers. Fails for a name or a value a channel would refuse; whether the protocols are supported and fit together
    /// is checked when the channel is built.
    pub fn effective_attributes(&self) -> Result<Vec<ProtocolConfig>, BuildError> {
        super::plan::effective(self)
    }

    pub(super) fn properties(&self) -> &Properties {
        &self.properties
    }

    /// `ProtocolStack.addProtocol(protocol)`: puts a protocol on top.
    pub fn push(&mut self, protocol: impl Into<StackProtocol>) {
        self.protocols.push(protocol.into());
    }

    /// `ProtocolStack.insertProtocol(protocol, position, neighbor)`: puts a protocol next to the topmost one named
    /// `neighbor`.
    pub fn insert(&mut self, protocol: impl Into<StackProtocol>, position: Position, neighbor: &str) -> Result<(), BuildError> {
        let protocol = protocol.into();
        let at = self.position(neighbor)?;
        if at == 0 && position == Position::Below {
            return Err(cannot_insert_below_transport(protocol.name()));
        }
        self.protocols.insert(at + usize::from(position == Position::Above), protocol);
        Ok(())
    }

    /// `ProtocolStack.removeProtocol(name)`: takes the topmost protocol of this name out; `None` if there is none.
    pub fn remove(&mut self, name: &str) -> Option<StackProtocol> {
        let at = self.position(name).ok()?;
        Some(self.protocols.remove(at))
    }

    /// `ProtocolStack.replaceProtocol(existing, protocol)`: puts a protocol in the place of the topmost one named
    /// `name`, which it returns.
    pub fn replace(&mut self, name: &str, protocol: impl Into<StackProtocol>) -> Result<StackProtocol, BuildError> {
        let at = self.position(name)?;
        Ok(std::mem::replace(&mut self.protocols[at], protocol.into()))
    }

    /// The protocols' names without their packages, transport first.
    pub fn names(&self) -> Vec<&str> {
        self.protocols.iter().map(StackProtocol::name).collect()
    }

    pub(super) fn protocols(&self) -> &[StackProtocol] {
        &self.protocols
    }

    fn position(&self, name: &str) -> Result<usize, BuildError> {
        self.protocols.iter().rposition(|p| p.name() == name).ok_or_else(|| not_found(name, self.protocols.iter().map(StackProtocol::name)))
    }
}

/// A stack of these configurations, variables substituted in their attributes.
impl From<StackConfig> for ProtocolStack {
    fn from(config: StackConfig) -> ProtocolStack {
        config.into_iter().collect()
    }
}

impl<P: Into<StackProtocol>> FromIterator<P> for ProtocolStack {
    fn from_iter<I: IntoIterator<Item = P>>(protocols: I) -> ProtocolStack {
        ProtocolStack { protocols: protocols.into_iter().map(Into::into).collect(), properties: Properties::new() }
    }
}

pub(super) fn cannot_insert_below_transport(name: &str) -> BuildError {
    BuildError(format!("Cannot insert protocol {name} below transport protocol"))
}

/// The error for a neighbor that is not there, with `ProtocolStack.printProtocolSpec(false)`.
pub(super) fn not_found<'a>(name: &str, stack: impl Iterator<Item = &'a str>) -> BuildError {
    let spec: Vec<String> = stack
        .map(|name| match registry::load(name) {
            Ok(Loaded::JGroups(_, id)) => registry::protocol_name(id).and_then(|n| n.strip_prefix(PREFIX)).unwrap_or(name).to_string(),
            _ => name.to_string(),
        })
        .collect();
    BuildError(format!("protocol {name} not found in {}", spec.join(":")))
}
