//! `XmlParseTest` (`upstream/tests/junit-functional/org/jgroups/tests/XmlParseTest.java`): the XML of a stack is read
//! as JGroups's own reader reads it, which is not how an XML parser reads it.

use jgroups::channel::JChannel;
use jgroups::conf::{self, ProtocolConfig};

/// `upstream/conf/comment-test.xml`, as it is: comments nested in comments and inside elements.
const COMMENT_TEST: &str = include_str!("vectors/comment-test.xml");

fn unhex(hex: &str) -> String {
    let bytes = (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect();
    String::from_utf8(bytes).unwrap()
}

/// `name key=value ...` per protocol, attributes by name: `ProtocolConfiguration` keeps them in a `HashMap`.
fn shown(protocols: &[ProtocolConfig]) -> Vec<String> {
    protocols
        .iter()
        .map(|p| {
            let mut attrs: Vec<&(String, String)> = p.attrs.iter().collect();
            attrs.sort();
            attrs.iter().fold(p.name.clone(), |line, (k, v)| format!("{line} {k}={v}"))
        })
        .collect()
}

#[test]
fn documents_are_read_as_jgroups_reads_them() {
    let mut differences = Vec::new();
    for line in include_str!("vectors/xml.vectors").lines() {
        let mut fields = line.split('\t').skip(1);
        let document = unhex(fields.next().unwrap());
        let jgroups = (fields.next().unwrap() == "ok").then(|| {
            fields
                .map(|protocol| {
                    let mut parts = protocol.split(' ');
                    let name = unhex(parts.next().unwrap());
                    parts.fold(name, |line, pair| {
                        let (k, v) = pair.split_once('=').unwrap();
                        format!("{line} {}={}", unhex(k), unhex(v))
                    })
                })
                .collect::<Vec<_>>()
        });
        let ours = conf::parse(&document).ok().map(|p| shown(&p));
        if ours != jgroups {
            differences.push(format!("{document:?}: JGroups {jgroups:?}, here {ours:?}"));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[tokio::test]
async fn xml() {
    let parsed = conf::parse(COMMENT_TEST).unwrap();
    let names: Vec<&str> = parsed.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "SHARED_LOOPBACK", "RED", "LOCAL_PING", "MERGE3", "VERIFY_SUSPECT2", "BARRIER", "pbcast.NAKACK2", "UNICAST3",
            "pbcast.STABLE", "pbcast.GMS", "UFC", "MFC", "FRAG2"
        ]
    );
    // LOCAL_PING and BARRIER are not run here: a channel refuses a stack that names them
    let runnable: Vec<ProtocolConfig> =
        parsed.into_iter().filter(|p| !matches!(p.name.as_str(), "LOCAL_PING" | "BARRIER")).collect();
    let channel = JChannel::builder(runnable).name("X").build().await.unwrap();
    channel.connect("XmlParseTest").await.unwrap();
    assert!(channel.is_connected());
    channel.close().await;
}
