//! XML stack configuration: parsing (`xml.rs`), `${VAR:default}` substitution (`vars.rs`),
//! property converters (`convert.rs`) and `bind_addr` resolution (`bind_addr.rs`). Together these
//! port the subset of `upstream/src/org/jgroups/conf/` and `stack/Configurator.java` this crate's
//! protocols need — see each submodule's doc comment for exactly which upstream
//! methods and lines.

pub(crate) mod attributes;
pub mod bind_addr;
pub mod convert;
pub mod vars;
pub mod xml;

pub use xml::{ProtocolConfig, XmlParseError};

/// The properties an application gives a stack configuration: what Java's system properties are to JGroups. A
/// `${name}` in an attribute value is looked up in them before the environment, and `jgroups.bind_addr`,
/// `jgroups.bind_port`, `jgroups.external_addr` and `jgroups.external_port` override the transport's attributes as
/// they do in JGroups.
pub type Properties = std::collections::HashMap<String, String>;

/// An ordered protocol stack configuration, `${VAR:default}`-substituted, ready to make a
/// [`ProtocolStack`](crate::stack::ProtocolStack) of.
pub type StackConfig = Vec<ProtocolConfig>;

/// Parses a stack XML document and substitutes `${VAR:default}` in every attribute value from the environment.
pub fn parse(xml: &str) -> Result<StackConfig, XmlParseError> {
    parse_with(xml, &Properties::new())
}

/// [`parse`] with the application's `properties`, which come before the environment
/// (`ProtocolConfiguration.substituteVariables`).
pub fn parse_with(xml: &str, properties: &Properties) -> Result<StackConfig, XmlParseError> {
    let mut protocols = xml::parse_stack(xml)?;
    for protocol in &mut protocols {
        substitute(protocol, properties);
    }
    Ok(protocols)
}

/// Substitutes the variables of every attribute; one whose value comes out empty is removed, as JGroups removes it.
pub(crate) fn substitute(protocol: &mut ProtocolConfig, properties: &Properties) {
    protocol.attrs.retain_mut(|(_, value)| {
        if !value.contains("${") {
            return true;
        }
        match vars::substitute_with(value, properties) {
            Some(substituted) => {
                *value = substituted;
                true
            }
            None => false,
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substitutes_variables_in_attributes() {
        unsafe { std::env::set_var("JGROUPS_RS_TEST_CONF_MOD_PORT", "7801") };
        let cfg = parse(r#"<config><TCP bind_port="${JGROUPS_RS_TEST_CONF_MOD_PORT}"/></config>"#).unwrap();
        assert_eq!(cfg[0].get("bind_port"), Some("7801"));
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_CONF_MOD_PORT") };
    }

    #[test]
    fn unresolved_variable_without_default_removes_the_attribute() {
        unsafe { std::env::remove_var("JGROUPS_RS_TEST_CONF_MOD_UNSET") };
        let cfg = parse(r#"<config><TCP bind_addr="${JGROUPS_RS_TEST_CONF_MOD_UNSET}"/></config>"#).unwrap();
        assert_eq!(cfg[0].get("bind_addr"), None);
    }
}
