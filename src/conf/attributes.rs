//! What a stack configuration's attributes become before a protocol reads them, as `Configurator.initializeAttrs`
//! treats them: a name JGroups does not have is refused, `jgroups.*` properties override the transport's, and a value
//! is converted to the type the attribute has (`PropertyConverters.Default`).
//!
//! `attributes.txt` is every attribute of the protocols this crate runs, as the 5.3.16 jar declares them
//! (`upstream-tools/stack-probe`). An attribute in it that no protocol here reads has no effect
//! (`docs/stack-attributes.md`), except the TLS ones, which are refused.

use super::convert::{read_bytes_f64, read_millis, ConvertError};
use super::{vars, Properties, ProtocolConfig};

const ATTRIBUTES: &str = include_str!("attributes.txt");

/// The `@Property(systemProperty=...)` attributes: protocol, attribute, property, and whether the property beats the
/// configuration. It does for an address; another attribute takes it only when the configuration leaves it out.
const SYSTEM: [(&str, &str, &str, bool); 9] = [
    ("TCP", "bind_addr", "jgroups.bind_addr", true),
    ("TCP", "bind_port", "jgroups.bind_port", false),
    ("TCP", "external_addr", "jgroups.external_addr", true),
    ("TCP", "external_port", "jgroups.external_port", false),
    ("TCP", "client_bind_addr", "jgroups.tcp.client_bind_addr", true),
    ("SHARED_LOOPBACK", "bind_addr", "jgroups.bind_addr", true),
    ("FD_SOCK2", "bind_addr", "jgroups.bind_addr", true),
    ("FD_SOCK2", "external_addr", "jgroups.external_addr", true),
    ("FD_SOCK2", "external_port", "jgroups.external_port", false),
];

/// The attributes JGroups acts on and this crate does not (`docs/stack-attributes.md`): a protocol and one of its
/// attributes. Those the jar ignores too, and those of the JVM's own, which every shipped stack sets, are not here.
const NOT_ACTED_ON: [(&str, &str); 12] = [
    ("TCP", "conn_expire_time"),
    ("TCP", "reaper_interval"),
    ("TCP", "client_bind_addr"),
    ("TCP", "client_bind_port"),
    ("TCP", "defer_client_bind_addr"),
    ("TCP", "message_processing_policy"),
    ("TCP", "who_has_cache_timeout"),
    ("NAKACK2", "become_server_queue_size"),
    ("GMS", "membership_change_policy"),
    ("DNS_PING", "dns_context_factory"),
    ("FILE_PING", "discovery_rsp_expiry_time"),
    ("SHARED_LOOPBACK", "message_processing_policy"),
];

/// A record for each attribute of `config` that is set and changes nothing here, naming the protocol.
pub(crate) fn warn_without_effect(protocol: &str, config: &ProtocolConfig) {
    for (name, value) in &config.attrs {
        // off in every shipped stack; on, it asks for a server that would not be there
        let diagnostics = name == "diag.enabled" && protocol == "TCP" && super::convert::parse_bool(value);
        if diagnostics || NOT_ACTED_ON.contains(&(protocol, name.as_str())) {
            log::warn!("{protocol}: the attribute {name} is set and has no effect in jgroups-rs");
        }
    }
}

/// The names `TP.createBundler` knows.
const BUNDLERS: [&str; 23] = [
    "transfer-queue", "tq", "simplified-transfer-queue", "stq", "sender-sends", "ss", "ring-buffer", "rb",
    "ring-buffer-lockless", "rbl", "ring-buffer-lockless2", "rbl2", "no-bundler", "nb", "async-no-bundler", "anb", "ab",
    "alternating-bundler", "rqb", "rq", "remove-queue-bundler", "remove-queue", "per-destination",
];

fn attributes(protocol: &str) -> impl Iterator<Item = (&'static str, &'static str)> {
    ATTRIBUTES.lines().filter_map(move |line| {
        let mut fields = line.split('\t');
        (fields.next()? == protocol).then_some(())?;
        Some((fields.next()?, fields.next()?))
    })
}

/// Resolves the attributes of the protocol with the short name `protocol`.
pub(crate) fn resolve(protocol: &str, config: &mut ProtocolConfig, properties: &Properties) -> Result<(), ConvertError> {
    let known: Vec<(&str, &str)> = attributes(protocol).collect();
    if known.is_empty() {
        return Ok(());
    }
    refuse_tls(protocol, config)?;
    refuse_unknown(config, &known)?;
    for (of, attribute, property, beats) in SYSTEM {
        if of != protocol || (!beats && config.get(attribute).is_some()) {
            continue;
        }
        if let Some(value) = vars::lookup(property, properties) {
            config.attrs.retain(|(name, _)| name != attribute);
            config.attrs.push((attribute.to_string(), value));
        }
    }
    for (name, value) in &mut config.attrs {
        let Some((_, kind)) = known.iter().find(|(known, _)| known == name) else { continue };
        *value = convert(kind, value).map_err(|e| ConvertError(format!("{} {name}={value:?}: {}", config.name, e.0)))?;
        if name == "bundler_type" && !BUNDLERS.contains(&value.as_str()) && !value.contains('.') && value != "pd" && value != "pdb" {
            // a class name is an application's bundler, which only a JVM can load
            return Err(ConvertError(format!("{} bundler_type: unknown bundler {value:?}", config.name)));
        }
    }
    Ok(())
}

/// A TLS setting this crate would not act on is never accepted.
fn refuse_tls(protocol: &str, config: &ProtocolConfig) -> Result<(), ConvertError> {
    let tls = config.attrs.iter().find(|(name, value)| {
        name.starts_with("tls.") && (name != "tls.enabled" || super::convert::parse_bool(value))
    });
    match tls {
        Some((name, _)) => Err(ConvertError(format!(
            "{protocol} {name} is not supported: give the channel a TLS socket factory instead (JChannelBuilder::socket_factory)"
        ))),
        None => Ok(()),
    }
}

fn refuse_unknown(config: &ProtocolConfig, known: &[(&str, &str)]) -> Result<(), ConvertError> {
    let unknown: Vec<String> = config
        .attrs
        .iter()
        // `id` is the protocol's id in the stack
        .filter(|(name, _)| name != "id" && !known.iter().any(|(k, _)| k == name))
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(ConvertError(format!(
        "JGRP000001: configuration error: the following properties in {} are not recognized: {{{}}}",
        config.name,
        unknown.join(", ")
    )))
}

/// The value as the protocol's own parser takes it: a number or a time without suffixes, `true` or `false`.
fn convert(kind: &str, value: &str) -> Result<String, ConvertError> {
    let time = || read_millis(value).ok_or_else(|| ConvertError("not a time".into()));
    Ok(match kind.split_once('(').map_or(kind, |(kind, _)| kind) {
        "boolean" => super::convert::parse_bool(value).to_string(),
        // `(int)` and `(long)` of a double saturate, as `as` does
        "int" => (read_bytes_f64(value)? as i32).to_string(),
        "long" => (read_bytes_f64(value)? as i64).to_string(),
        "int-time" | "long-time" => time()?.to_string(),
        "double" => read_bytes_f64(value)?.to_string(),
        "short" => value.parse::<i16>().map_err(|_| ConvertError(format!("For input string: {value:?}")))?.to_string(),
        _ => value.to_string(),
    })
}
