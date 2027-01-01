//! XML stack parsing: `<config>` with one child element per protocol, attributes are that
//! protocol's properties.
//!
//! Port of JGroups's own reader, `upstream/src/org/jgroups/conf/XmlConfigurator.java` (`parseXmlDocument`,
//! `parseProtocols`). It is not an XML parser, and a stack file is read here as JGroups reads it, not as XML says:
//!
//! - a comment may stand anywhere, inside a tag or an attribute value too, and comments nest;
//! - a node ends at the first `>`, also one inside quotes; `<` and `/>` are dropped from its text;
//! - an attribute value is what stands between double quotes, `\` escapes a quote and disappears, and entities
//!   (`&amp;`) are not decoded. A single-quoted or unquoted value reads as empty;
//! - of an attribute given twice the last wins; a document that stops short is read as far as it goes;
//! - the text is taken byte by byte, so a character outside ASCII arrives as JGroups sees it: garbled.
//!
//! The answers are pinned by `tests/vectors/xml.vectors`, recorded from the jar (`upstream-tools/xml-probe`). Nested
//! per-protocol subnodes are out of scope: none of the protocols this crate runs uses one.

use std::cell::RefCell;
use std::rc::Rc;

/// One `<Protocol attr="val" .../>` element: the protocol's short name as written in the XML
/// (before `org.jgroups.protocols.` resolution) and its attributes, in document order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProtocolConfig {
    /// The element's name as written, `TCP` or `pbcast.NAKACK2`.
    pub name: String,
    /// The element's attributes, name and value, in document order.
    pub attrs: Vec<(String, String)>,
}

impl ProtocolConfig {
    /// `new ProtocolConfiguration(name, properties)` without properties; add them with [`with`](Self::with).
    pub fn new(name: &str) -> ProtocolConfig {
        ProtocolConfig { name: name.to_string(), attrs: Vec::new() }
    }

    /// Adds an attribute.
    pub fn with(mut self, key: &str, value: &str) -> ProtocolConfig {
        self.attrs.push((key.to_string(), value.to_string()));
        self
    }

    /// The value of the attribute `key`, if the element has it.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.attrs.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    /// `stack/Configurator.java`'s class-name resolution (`Global.java:74`): a name containing a
    /// `.` is already namespaced under `org.jgroups.protocols` (e.g. `pbcast.NAKACK2` ->
    /// `org.jgroups.protocols.pbcast.NAKACK2`); a bare name gets `org.jgroups.protocols.` directly.
    /// This crate only ever needs to recognize the *last* segment (`TCP`, `TCPPING`) to pick a
    /// concrete Rust type, but the full class name is kept for diagnostics.
    pub fn fully_qualified_name(&self) -> String {
        format!("org.jgroups.protocols.{}", self.name)
    }

    /// The bare protocol identifier used to select an implementation, e.g. `"NAKACK2"` out of
    /// `"pbcast.NAKACK2"`.
    pub fn short_name(&self) -> &str {
        self.name.rsplit('.').next().unwrap_or(&self.name)
    }
}

/// A stack configuration that is not well-formed XML or not a JGroups stack (`<config>` of protocol elements).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlParseError(pub String);

impl std::fmt::Display for XmlParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "XML stack parse error: {}", self.0)
    }
}
impl std::error::Error for XmlParseError {}

/// Parses a `<config>...</config>` document into an ordered list of protocol configurations, one per direct child of
/// the root: its element name the protocol, its attributes the properties. The root's name must be `config`, in any
/// case, and it must have a child.
pub fn parse_stack(xml: &str) -> Result<Vec<ProtocolConfig>, XmlParseError> {
    let mut input = xml.as_bytes();
    // the open elements, each with whether it is the root: the protocols are the children of the returned root
    let mut open: Vec<Node> = Vec::new();
    // `current` of `parseXmlDocument`: the element that was innermost when the last node was read
    let mut current: Option<Node> = None;
    while let Some(raw) = read_node(&mut input)? {
        let text = sanitize(&chars(&raw));
        let kind = element_type(&text);
        if kind == ElementType::Comment {
            continue;
        }
        let text = text.replace('<', "").replace("/>", "").replace('>', "");
        let node = node(trim(&text))?;
        current = open.last().cloned();
        match kind {
            ElementType::Complete => match open.last() {
                Some(parent) => parent.borrow_mut().children.push(node),
                None => return Err(XmlParseError(format!("<{}/> stands outside any element", node.borrow().config.name))),
            },
            ElementType::Start => {
                if let Some(parent) = open.last() {
                    parent.borrow_mut().children.push(node.clone());
                }
                open.push(node);
            }
            ElementType::End => {
                if open.pop().is_none() {
                    return Err(XmlParseError("an element is closed that none opened".into()));
                }
            }
            ElementType::Comment | ElementType::Undefined => {}
        }
    }

    let Some(root) = current else {
        return Err(XmlParseError("no <config> element with protocols in it".into()));
    };
    let root = root.borrow();
    let name = trim(&root.config.name).to_lowercase();
    if name != "config" {
        return Err(XmlParseError(format!("the configuration does not start with a <config> element: {name}")));
    }
    if root.children.is_empty() {
        return Err(XmlParseError("the <config> element has no protocol in it".into()));
    }
    Ok(root.children.iter().map(|child| child.borrow().config.clone()).collect())
}

/// `XmlNode`, without the subtree of a protocol beyond what closing it needs.
#[derive(Default)]
struct Element {
    config: ProtocolConfig,
    children: Vec<Node>,
}

type Node = Rc<RefCell<Element>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ElementType {
    Start,
    End,
    Complete,
    Comment,
    Undefined,
}

/// Java's `(char) in.read()`: every byte a character of its own.
fn chars(bytes: &[u8]) -> String {
    bytes.iter().map(|&b| char::from(b)).collect()
}

/// `String.trim()`: everything up to and including the space.
fn trim(s: &str) -> &str {
    s.trim_matches(|c| c <= ' ')
}

/// `InputStream.read()` over what is left of the document.
fn read(input: &mut &[u8]) -> Option<u8> {
    let (&first, rest) = input.split_first()?;
    *input = rest;
    Some(first)
}

/// `readNode`: the text up to the next `>` outside a comment, comments left out; `None` at the end of the document.
fn read_node(input: &mut &[u8]) -> Result<Option<Vec<u8>>, XmlParseError> {
    let mut node = Vec::new();
    let mut comments = 0u32;
    while let Some(byte) = read(input) {
        match byte {
            b'<' => {
                if find(b'<', b"!--", input, &mut node, comments > 0) {
                    comments += 1;
                }
                continue;
            }
            b'-' => {
                if find(b'-', b"->", input, &mut node, comments > 0) {
                    let Some(left) = comments.checked_sub(1) else {
                        return Err(XmlParseError("found '-->' without corresponding '<!--'".into()));
                    };
                    comments = left;
                }
                continue;
            }
            b'>' if comments == 0 => {
                node.push(byte);
                return Ok(Some(node));
            }
            _ => {}
        }
        if comments == 0 {
            node.push(byte);
        }
    }
    let blank = node.iter().all(|&b| b <= b' ');
    Ok((!blank).then_some(node))
}

/// `find`: whether `rest` follows, whitespace between its characters or not. When it does not, what was read goes back
/// into `node`, unless a comment drops it.
fn find(first: u8, rest: &[u8], input: &mut &[u8], node: &mut Vec<u8>, drop: bool) -> bool {
    let from = *input;
    for &wanted in rest {
        loop {
            let Some(byte) = read(input) else {
                node.push(first);
                node.extend_from_slice(from);
                return false;
            };
            if is_whitespace(byte) {
                continue;
            }
            if byte != wanted {
                if !drop {
                    node.push(first);
                    node.extend_from_slice(&from[..from.len() - input.len()]);
                }
                return false;
            }
            break;
        }
    }
    true
}

/// `Character.isWhitespace` of a byte.
fn is_whitespace(byte: u8) -> bool {
    matches!(byte, b'\t'..=b'\r' | 0x1c..=b' ')
}

/// `sanitize`: `/  >` is `/>` (the whitespace of the regular expression's `\s`).
fn sanitize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find('/') {
        out.push_str(&rest[..=at]);
        rest = &rest[at + 1..];
        let after = rest.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
        if after.starts_with('>') {
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn element_type(s: &str) -> ElementType {
    let s = trim(s);
    if s.starts_with("<!--") {
        ElementType::Comment
    } else if s.starts_with("</") {
        ElementType::End
    } else if s.ends_with("/>") {
        ElementType::Complete
    } else if s.ends_with('>') {
        ElementType::Start
    } else {
        ElementType::Undefined
    }
}

/// The element of a node's text: its first word the name (`Util.readToken`), the rest its attributes.
fn node(text: &str) -> Result<Node, XmlParseError> {
    // `s.getBytes()`: the text goes back to bytes and is read byte by byte again
    let bytes = text.as_bytes();
    let start = bytes.iter().position(|&b| !is_whitespace(b)).unwrap_or(bytes.len());
    let end = bytes[start..].iter().position(|&b| is_whitespace(b)).map_or(bytes.len(), |at| start + at);
    if start == end {
        return Err(XmlParseError("an element without a name".into()));
    }
    let mut config = ProtocolConfig { name: chars(&bytes[start..end]), attrs: Vec::new() };
    let mut input = &bytes[(end + 1).min(bytes.len())..];
    while let Some((name, value)) = read_attribute(&mut input) {
        match config.attrs.iter_mut().find(|(k, _)| *k == name) {
            Some(attr) => attr.1 = value,
            None => config.attrs.push((name, value)),
        }
    }
    Ok(Rc::new(RefCell::new(Element { config, children: Vec::new() })))
}

/// `readTillMatchingCharacter`: up to and including `c`, trimmed; `None` for nothing but whitespace at the end.
fn read_till(input: &mut &[u8], c: u8) -> Option<String> {
    let (taken, found) = match input.iter().position(|&b| b == c) {
        Some(at) => (at + 1, true),
        None => (input.len(), false),
    };
    let text = chars(&input[..taken]);
    *input = &input[taken..];
    let text = trim(&text);
    (found || !text.is_empty()).then(|| text.to_string())
}

/// `readAttribute`: a name up to `=`, then the quoted value.
fn read_attribute(input: &mut &[u8]) -> Option<(String, String)> {
    let name = read_till(input, b'=')?.replace('=', "");
    // `readQuotedString`: what stands before the opening quote is dropped
    read_till(input, b'"')?;
    let mut value = String::new();
    let mut escaped = false;
    while let Some(byte) = read(input) {
        if byte == b'\\' {
            escaped = true;
            continue;
        }
        if escaped {
            escaped = false;
        } else if byte == b'"' {
            break;
        }
        value.push(char::from(byte));
    }
    Some((trim(&name).to_string(), value))
}

#[cfg(test)]
mod tests {
    use super::*;

    // tests/jgroups_kubernetes_test.rs and tests/shared_loopback_test.rs parse the real
    // `jgroups-kubernetes.xml`/`jgroups-loopback.xml`; these unit tests cover the parser itself with
    // a minimal TCP+TCPPING fragment.
    #[test]
    fn parses_minimal_tcp_tcpping_stack() {
        let xml = r#"<config>
            <TCP bind_addr="127.0.0.1" bind_port="7800" tcp_nodelay="true"/>
            <TCPPING initial_hosts="127.0.0.1[7800],127.0.0.1[7801]" port_range="1"/>
        </config>"#;
        let protocols = parse_stack(xml).unwrap();
        assert_eq!(protocols.len(), 2);
        assert_eq!(protocols[0].name, "TCP");
        assert_eq!(protocols[0].get("bind_addr"), Some("127.0.0.1"));
        assert_eq!(protocols[0].get("bind_port"), Some("7800"));
        assert_eq!(protocols[1].name, "TCPPING");
        assert_eq!(protocols[1].get("initial_hosts"), Some("127.0.0.1[7800],127.0.0.1[7801]"));
        assert_eq!(protocols[0].fully_qualified_name(), "org.jgroups.protocols.TCP");
    }

    #[test]
    fn dotted_name_short_name_resolves_last_segment() {
        let xml = r#"<config><pbcast.NAKACK2 use_mcast_xmit="false"/></config>"#;
        let protocols = parse_stack(xml).unwrap();
        assert_eq!(protocols[0].name, "pbcast.NAKACK2");
        assert_eq!(protocols[0].short_name(), "NAKACK2");
        assert_eq!(protocols[0].fully_qualified_name(), "org.jgroups.protocols.pbcast.NAKACK2");
    }

    #[test]
    fn rejects_non_config_root() {
        let err = parse_stack(r#"<stack><TCP/></stack>"#).unwrap_err();
        assert!(err.0.contains("does not start with a <config> element"), "{}", err.0);
    }

    #[test]
    fn empty_protocol_has_no_attrs() {
        let protocols = parse_stack(r#"<config><TCPPING/></config>"#).unwrap();
        assert_eq!(protocols[0].attrs.len(), 0);
    }

    #[test]
    fn of_a_duplicate_attribute_the_last_wins() {
        let protocols = parse_stack(r#"<config><TCP bind_port="7800" bind_port="7801"/></config>"#).unwrap();
        assert_eq!(protocols[0].attrs, [("bind_port".to_string(), "7801".to_string())]);
    }
}
