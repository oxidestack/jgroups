//! Infinispan's `tcp` stack with `JDBC_PING2` in `MPING`'s place, against what JGroups 5.3.16 makes of the same file
//! (`tests/vectors/stack.vectors`, recorded by `upstream-tools/stack-probe`).

use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use tokio::net::{TcpListener, TcpStream};
use jgroups::conf::{Properties, ProtocolConfig};
use jgroups::protocols::discovery::jdbc_ping2::{self, JdbcPing2Config};
use jgroups::protocols::discovery::ping_table::MemoryPingTable;
use jgroups::protocols::fc::FlowControlConfig;
use jgroups::protocols::fd_all3::FdAll3Config;
use jgroups::protocols::fd_sock2::FdSock2Config;
use jgroups::protocols::gms::GmsConfig;
use jgroups::protocols::merge3::Merge3Config;
use jgroups::protocols::nakack2::Nakack2Config;
use jgroups::protocols::stable::StableConfig;
use jgroups::protocols::unicast3::Unicast3Config;
use jgroups::protocols::verify_suspect2::VerifySuspect2Config;
use jgroups::stack::ProtocolStack;
use jgroups::transport::tcp::{sock_conn_timeout, SocketSettings, TcpConfig};

const STACK: &str = include_str!("../upstream-tools/stack-probe/infinispan-tcp.xml");
const VECTORS: &str = include_str!("vectors/stack.vectors");
const MINIMAL: &str = "<config><TCP/><TCPPING/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS/></config>";

fn properties(pairs: &[(&str, &str)]) -> Properties {
    pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// The properties the probe set for each case; the environment variables of `environment` are looked up as
/// properties are.
fn cases() -> Vec<(&'static str, &'static str, Properties)> {
    vec![
        ("file", STACK, properties(&[])),
        (
            "properties",
            STACK,
            properties(&[
                ("jgroups.bind_addr", "127.0.0.1"),
                ("jgroups.bind_port", "7900"),
                ("jgroups.external_addr", "10.1.2.3"),
                ("jgroups.external_port", "12345"),
            ]),
        ),
        (
            "variables",
            STACK,
            properties(&[
                ("jgroups.bind.address", "127.0.0.1"),
                ("jgroups.tcp.port", "7777"),
                ("jgroups.port_range", "3"),
                ("jgroups.frag_size", "30k"),
                ("jgroups.max_credits", "2m"),
                ("jgroups.tcp.linger", "5"),
                ("jgroups.thread_pool.max_threads", "7"),
            ]),
        ),
        ("environment", STACK, properties(&[("jgroups.bind_port", "7901"), ("jgroups.external_addr", "10.9.8.7")])),
        ("both", STACK, properties(&[("jgroups.bind_port", "7902")])),
        (
            "absent",
            MINIMAL,
            properties(&[("jgroups.bind_addr", "127.0.0.1"), ("jgroups.bind_port", "7905"), ("jgroups.external_port", "7")]),
        ),
    ]
}

fn recorded<'a>(kind: &str, case: &str) -> Vec<Vec<&'a str>>
where
    'static: 'a,
{
    VECTORS
        .lines()
        .map(|l| l.split('\t').collect::<Vec<_>>())
        .filter(|f| f[0] == kind && f.get(1) == Some(&case))
        .collect()
}

fn java(case: &str, protocol: &str, attribute: &str) -> Option<&'static str> {
    recorded("spec", case).iter().find(|f| f[2] == protocol && f[3] == attribute).map(|f| f.get(4).copied().unwrap_or(""))
}

fn effective(xml: &str, properties: Properties) -> Vec<ProtocolConfig> {
    ProtocolStack::from_xml_with_properties(xml, properties).unwrap().effective_attributes().unwrap()
}

#[test]
fn the_protocol_list_is_jgroups_own() {
    let stack = recorded("stack", "file");
    let java: Vec<&str> = stack[0][2].split(':').map(|n| n.rsplit('.').next().unwrap()).collect();
    let ours = effective(STACK, Properties::new());
    assert_eq!(ours.iter().map(ProtocolConfig::short_name).collect::<Vec<_>>(), java);
}

#[test]
fn every_attribute_the_file_or_a_property_sets_has_jgroups_value() {
    for (case, xml, properties) in cases() {
        for protocol in effective(xml, properties) {
            let name = protocol.short_name();
            for (attribute, ours) in &protocol.attrs {
                let theirs = java(case, name, attribute).unwrap_or_else(|| panic!("{case}: JGroups has no {name}.{attribute}"));
                if matches!(attribute.as_str(), "bind_addr" | "external_addr") {
                    // a keyword names an address of the recording host, which was a private one
                    let theirs: IpAddr = theirs.parse().unwrap_or_else(|e| panic!("{case}: {name}.{attribute}={theirs:?}: {e}"));
                    match ours.as_str() {
                        "SITE_LOCAL" => assert!(matches!(theirs, IpAddr::V4(a) if a.is_private()), "{case}: {theirs}"),
                        literal => assert_eq!(literal.parse::<IpAddr>().ok(), Some(theirs), "{case}: {name}.{attribute}"),
                    }
                } else {
                    assert_eq!(ours, theirs, "{case}: {name}.{attribute}");
                }
            }
        }
    }
}

#[test]
fn an_override_the_configuration_lacks_is_jgroups_value_too() {
    // the other direction: what JGroups took from a property, we take as well
    for (case, xml, properties) in cases() {
        let ours = effective(xml, properties);
        let tcp = &ours[0];
        for attribute in ["bind_port", "external_addr", "external_port"] {
            let theirs = java(case, "TCP", attribute).filter(|v| *v != "0");
            assert_eq!(tcp.get(attribute), theirs, "{case}: {attribute}");
        }
    }
}

/// What each protocol's own settings hold, defaults included, against the channel of the same file.
#[test]
fn the_protocols_settings_are_jgroups_effective_values() {
    for (case, xml, properties) in cases().into_iter().filter(|(case, ..)| *case != "absent") {
        let stack = effective(xml, properties);
        let config = |name: &str| stack.iter().find(|p| p.short_name() == name).unwrap();
        let check = |protocol: &str, attribute: &str, ours: String| {
            assert_eq!(Some(ours.as_str()), java(case, protocol, attribute), "{case}: {protocol}.{attribute}");
        };
        let millis = |d: Duration| d.as_millis().to_string();

        let tcp = TcpConfig::from_protocol_config(config("TCP")).unwrap();
        check("TCP", "bind_port", tcp.bind_port.to_string());
        check("TCP", "port_range", tcp.port_range.to_string());
        check("TCP", "tcp_nodelay", tcp.tcp_nodelay.to_string());
        check("TCP", "use_acks", tcp.use_acks.to_string());
        check("TCP", "sock_conn_timeout", millis(sock_conn_timeout(config("TCP")).unwrap()));
        let sockets = SocketSettings::from_protocol_config(config("TCP")).unwrap();
        check("TCP", "send_buf_size", sockets.send_buf_size.to_string());
        check("TCP", "external_port", sockets.external_port.to_string());
        check("TCP", "linger", sockets.linger.map_or("-1".into(), |d| d.as_secs().to_string()));

        let m = Merge3Config::from_protocol_config(config("MERGE3"));
        check("MERGE3", "min_interval", millis(m.min_interval));
        check("MERGE3", "max_interval", millis(m.max_interval));
        check("MERGE3", "max_participants_in_merge", m.max_participants_in_merge.to_string());
        check("MERGE3", "check_interval", millis(m.check_interval()));

        let f = FdSock2Config::from_protocol_config(config("FD_SOCK2")).unwrap();
        check("FD_SOCK2", "offset", f.offset.to_string());
        check("FD_SOCK2", "port_range", f.port_range.to_string());
        check("FD_SOCK2", "client_bind_port", f.client_bind_port.to_string());
        check("FD_SOCK2", "suspect_msg_interval", millis(f.suspect_msg_interval));
        check("FD_SOCK2", "connect_timeout", millis(f.connect_timeout));
        check("FD_SOCK2", "min_port", f.min_port.to_string());
        check("FD_SOCK2", "max_port", f.max_port.to_string());
        check("FD_SOCK2", "external_port", f.external_port.to_string());
        assert_eq!(f.external_addr.map(|a| a.to_string()).as_deref(), java(case, "FD_SOCK2", "external_addr"), "{case}");

        let f = FdAll3Config::from_protocol_config(config("FD_ALL3"));
        check("FD_ALL3", "timeout", millis(f.timeout));
        check("FD_ALL3", "interval", millis(f.interval));

        let v = VerifySuspect2Config::from_protocol_config(config("VERIFY_SUSPECT2"));
        check("VERIFY_SUSPECT2", "timeout", millis(v.timeout));
        check("VERIFY_SUSPECT2", "num_msgs", v.num_msgs.to_string());

        let n = Nakack2Config::from_protocol_config(config("NAKACK2"));
        check("NAKACK2", "xmit_interval", millis(n.xmit_interval));
        check("NAKACK2", "max_xmit_req_size", n.max_xmit_req_size.to_string());
        check("NAKACK2", "resend_last_seqno", n.resend_last_seqno.to_string());
        check("NAKACK2", "resend_last_seqno_max_times", n.resend_last_seqno_max_times.to_string());

        let u = Unicast3Config::from_protocol_config(config("UNICAST3"));
        check("UNICAST3", "xmit_interval", millis(u.xmit_interval));
        check("UNICAST3", "conn_expiry_timeout", millis(u.conn_expiry_timeout));
        check("UNICAST3", "conn_close_timeout", millis(u.conn_close_timeout));

        let s = StableConfig::from_protocol_config(config("STABLE"));
        check("STABLE", "desired_avg_gossip", millis(s.gossip_interval));
        check("STABLE", "max_bytes", s.max_bytes.to_string());

        let g = GmsConfig::from_protocol_config(config("GMS"));
        check("GMS", "join_timeout", millis(g.join_timeout));
        check("GMS", "max_join_attempts", g.max_join_attempts.to_string());
        check("GMS", "leave_timeout", millis(g.leave_timeout));
        check("GMS", "view_ack_collection_timeout", millis(g.view_ack_collection_timeout));
        check("GMS", "merge_timeout", millis(g.merge_timeout));
        check("GMS", "use_delta_views", g.use_delta_views.to_string());

        for name in ["UFC", "MFC"] {
            let f = FlowControlConfig::from_protocol_config(config(name)).unwrap();
            check(name, "max_credits", f.max_credits.to_string());
            check(name, "max_block_time", millis(f.max_block_time));
            check(name, "min_credits", f.min_credits.to_string());
        }
    }
}

#[test]
fn variables_are_substituted_as_jgroups_substitutes_them() {
    let set = properties(&[("probe.set", "abc"), ("probe.empty", "")]);
    let mut seen = 0;
    for line in VECTORS.lines().filter(|l| l.starts_with("subst\t")) {
        let f: Vec<&str> = line.split('\t').collect();
        let ours = jgroups::conf::vars::substitute_with(f[1], &set);
        // HOME is the recording container's
        if f[1].contains("HOME") {
            continue;
        }
        assert_eq!(ours.map_or("null".to_string(), |v| format!("={v}")), f[2], "{}", f[1]);
        seen += 1;
    }
    assert!(seen > 20);
}

/// The attribute of `TCP` after conversion, or `None` where it is refused.
fn converted(attribute: &str, value: &str) -> Option<String> {
    let config = ProtocolConfig::new("TCP").with(attribute, value);
    let stack = ProtocolStack::from(vec![config]);
    Some(stack.effective_attributes().ok()?[0].get(attribute)?.to_string())
}

#[test]
fn sizes_and_times_convert_as_jgroups_converts_them() {
    for line in VECTORS.lines().filter(|l| l.starts_with("bytes\t") || l.starts_with("time\t")) {
        let f: Vec<&str> = line.split('\t').collect();
        let java = |v: &str| (!v.starts_with('!')).then(|| v.to_string());
        if f[0] == "bytes" {
            assert_eq!(converted("send_buf_size", f[1]), java(f[3]), "int {:?}", f[1]);
            assert_eq!(converted("bundler.max_size", f[1]), java(f[3]), "int {:?}", f[1]);
        } else {
            // a long-time attribute
            assert_eq!(converted("reaper_interval", f[1]), java(f[2]), "time {:?}", f[1]);
        }
    }
}

#[test]
fn what_jgroups_refuses_is_refused() {
    let mut seen = 0;
    for line in VECTORS.lines().filter(|l| l.starts_with("error\t")) {
        let f: Vec<&str> = line.split('\t').collect();
        let (label, xml, java) = (f[1], f[2], f[3]);
        let ours = ProtocolStack::from_xml(xml).unwrap().effective_attributes();
        match label {
            "unknown-attribute" | "unknown-gms" => {
                assert_eq!(ours.unwrap_err().0, java.split_once(": ").unwrap().1, "{label}")
            }
            "bad-bytes" | "bad-int" | "bad-double" => {
                let message = ours.unwrap_err().0;
                assert!(message.ends_with(java.split_once(": ").unwrap().1), "{label}: {message} / {java}");
            }
            // an address is resolved when the channel is built
            "bad-bind-addr" => assert!(TcpConfig::from_protocol_config(&ours.unwrap()[0]).is_err()),
            _ if java == "none" => assert!(ours.is_ok(), "{label}: {ours:?}"),
            _ => assert!(ours.is_err(), "{label}: {java}"),
        }
        seen += 1;
    }
    assert_eq!(seen, 11);
}

#[test]
fn a_tls_attribute_is_never_accepted_silently() {
    for attributes in [r#"tls.enabled="true""#, r#"tls.client_auth="NEED""#, r#"tls.enabled="false" tls.keystore_path="a.p12""#] {
        let stack = ProtocolStack::from_xml(&format!("<config><TCP {attributes}/></config>")).unwrap();
        let message = stack.effective_attributes().unwrap_err().0;
        assert!(message.contains("is not supported"), "{message}");
    }
    let stack = ProtocolStack::from_xml(r#"<config><TCP tls.enabled="false"/></config>"#).unwrap();
    assert!(stack.effective_attributes().is_ok());
}

#[tokio::test]
async fn a_fragment_that_does_not_fit_the_configured_bundle_is_refused() {
    let xml = r#"<config><TCP bind_addr="loopback" bundler.max_size="20k"/><TCPPING/><pbcast.GMS/><FRAG4/></config>"#;
    let error = JChannel::new(xml).await.err().expect("refused");
    assert_eq!(error.0, "frag_size (60000) has to be < TP.max_bundle_size (20000)");
}

/// A NAT in front of one member: forwards a port of its own to `to` and counts the connections it took.
async fn forward(to: u16) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let taken = Arc::new(AtomicUsize::new(0));
    let counted = taken.clone();
    tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut onward = TcpStream::connect(("127.0.0.1", to)).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut from, &mut onward).await;
            });
        }
    });
    (port, taken)
}

/// A member with an `external_addr` and `external_port` is registered under them, and that is where another member
/// connects to it.
#[tokio::test(flavor = "multi_thread")]
async fn the_external_address_is_what_another_member_gets_and_dials() {
    let table = Arc::new(MemoryPingTable::new());
    let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let (outside, taken) = forward(bound).await;
    let member = |tcp: String| {
        let table = table.clone();
        async move {
            let xml = format!(
                "<config><TCP bind_addr=\"127.0.0.1\" {tcp}/><JDBC_PING2/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/>\
                 <pbcast.GMS join_timeout=\"500\"/></config>"
            );
            let mut stack = ProtocolStack::from_xml(&xml).unwrap();
            stack.replace("JDBC_PING2", jdbc_ping2::class(JdbcPing2Config::default(), table)).unwrap();
            JChannel::builder(stack).build().await.unwrap()
        }
    };
    // first, so that the second has to dial it: it is the one the table says to ask
    let behind = member(format!(
        "bind_port=\"{bound}\" port_range=\"0\" external_addr=\"127.0.0.1\" external_port=\"{outside}\""
    ))
    .await;
    behind.connect("nat").await.unwrap();
    let other = member("bind_port=\"0\"".to_string()).await;
    other.connect("nat").await.unwrap();
    view_of(&behind, 2).await;

    let rows = table.rows("nat");
    assert!(rows.iter().any(|r| r.ip == format!("127.0.0.1:{outside}")), "{rows:?}");
    other.send(Some(behind.local_address().clone()), b"through the NAT".to_vec()).await.unwrap();
    assert_eq!(receive(&behind).await, b"through the NAT");
    assert!(taken.load(Ordering::SeqCst) >= 1, "nothing dialled the external address");

    other.close().await;
    behind.close().await;
}

async fn node(table: &Arc<MemoryPingTable>, properties: Properties) -> JChannel {
    let mut stack = ProtocolStack::from_xml_with_properties(STACK, properties).unwrap();
    let ping = stack.effective_attributes().unwrap().into_iter().find(|p| p.short_name() == "JDBC_PING2").unwrap();
    let settings = JdbcPing2Config::from_protocol_config(&ping).unwrap();
    stack.replace("JDBC_PING2", jdbc_ping2::class(settings, table.clone())).unwrap();
    JChannel::builder(stack).build().await.unwrap()
}

async fn receive(channel: &JChannel) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(20), channel.receive()).await.expect("a message arrives").unwrap().1
}

async fn view_of(channel: &JChannel, size: usize) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while channel.view().await.is_none_or(|v| v.size() != size) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the view");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_on_the_stack_form_a_view_exchange_large_messages_and_survive_a_leave() {
    let table = Arc::new(MemoryPingTable::new());
    // loopback, and ports of their own beside whatever else listens on 7800
    let local = || properties(&[("jgroups.bind.address", "127.0.0.1"), ("jgroups.bind.port", "17800"), ("jgroups.port_range", "50")]);
    let a = node(&table, local()).await;
    let b = node(&table, local()).await;
    a.connect("infinispan-tcp").await.unwrap();
    b.connect("infinispan-tcp").await.unwrap();
    view_of(&a, 2).await;
    view_of(&b, 2).await;

    let payload: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    a.send(Some(b.local_address().clone()), payload.clone()).await.unwrap();
    assert_eq!(receive(&b).await, payload, "a unicast of five fragments");
    b.send(None, payload.clone()).await.unwrap();
    assert_eq!(receive(&a).await, payload, "a multicast of five fragments");

    b.close().await;
    view_of(&a, 1).await;
    a.close().await;
}
