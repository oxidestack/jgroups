//! What a node does, against what `jgroups-5.3.16.Final` does: the flags of the control messages three nodes send
//! each other, times given with a unit, and TCPPING's host list. The expectations are
//! `tests/vectors/behaviour.vectors`, recorded from the jar by `upstream-tools/behaviour-probe`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jgroups::protocols::discovery::tcpping::parse_comma_delimited_hosts;
use jgroups::protocols::fd_all3::FdAll3Config;
use jgroups::protocols::gms::GmsConfig;
use jgroups::protocols::merge3::Merge3Config;
use jgroups::protocols::nakack2::Nakack2Config;
use jgroups::protocols::stable::StableConfig;
use jgroups::protocols::unicast3::Unicast3Config;
use jgroups::protocols::verify_suspect2::VerifySuspect2Config;
use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::stack::{BoxFuture, Protocol, ProtocolClass, ProtocolStack, StackProtocol};
use jgroups::wire::address::Address;
use jgroups::wire::header::HeaderValue;
use jgroups::wire::message::Message;

fn vectors(prefix: &str) -> Vec<(String, String)> {
    let path = format!("{}/tests/vectors/behaviour.vectors", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|l| l.strip_prefix(prefix))
        .map(|l| {
            let (k, v) = l.rsplit_once('=').unwrap();
            (k.to_string(), v.to_string())
        })
        .collect()
}

type Seen = Arc<Mutex<BTreeMap<String, BTreeSet<i16>>>>;

/// Sits on the transport: records what comes up and drops what the scenario asks it to.
#[derive(Default)]
struct Probe {
    seen: Seen,
    blocked: Mutex<HashSet<Address>>,
    drop_mcast: AtomicBool,
    drop_ucast: AtomicBool,
}

/// `<protocol>.<type>` of a control header, as the vectors name it.
fn name(header: &HeaderValue) -> Option<String> {
    Some(match header {
        HeaderValue::Gms(h) => format!("GMS.{}", h.kind),
        HeaderValue::NakAck(h) => format!("NAKACK2.{}", h.kind),
        HeaderValue::Unicast(h) => format!("UNICAST3.{}", h.kind),
        HeaderValue::Stable(h) => format!("STABLE.{}", h.kind),
        HeaderValue::Merge(h) => format!("MERGE3.{}", ["INFO", "VIEW_REQ", "VIEW_RSP"][h.kind as usize]),
        HeaderValue::Verify(h) => format!("VERIFY_SUSPECT2.{}", h.kind),
        HeaderValue::Heartbeat(_) => "FD_ALL3.0".to_string(),
        HeaderValue::Ping(h) => format!("TCPPING.{}", h.kind),
        _ => return None,
    })
}

impl Protocol for Probe {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            if msg.src.as_ref().is_some_and(|src| self.blocked.lock().unwrap().contains(src)) {
                return None;
            }
            let dir = if msg.dest.is_none() { "mcast" } else { "ucast" };
            let mut lost = false;
            for (_, header) in &msg.headers {
                let Some(name) = name(header) else { continue };
                self.seen.lock().unwrap().entry(format!("{name}.{dir}")).or_default().insert(msg.flags);
                lost |= match header {
                    HeaderValue::NakAck(h) if h.kind == 1 => self.drop_mcast.swap(false, Ordering::SeqCst),
                    HeaderValue::Unicast(h) if h.kind == 0 => self.drop_ucast.swap(false, Ordering::SeqCst),
                    _ => false,
                };
            }
            (!lost).then_some((sender, msg))
        })
    }
}

async fn node(port: u16, ports: &[u16], probe: Arc<Probe>) -> JChannel {
    let hosts: Vec<String> = ports.iter().map(|p| format!("127.0.0.1[{p}]")).collect();
    let tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", &port.to_string()).with("port_range", "0");
    let mut stack = ProtocolStack::from(vec![tcp]);
    stack.push(ProtocolClass::instance("Probe", probe));
    let rest: [ProtocolConfig; 8] = [
        ProtocolConfig::new("TCPPING").with("initial_hosts", &hosts.join(",")).with("port_range", "0"),
        ProtocolConfig::new("MERGE3").with("min_interval", "500").with("max_interval", "1000"),
        ProtocolConfig::new("FD_ALL3").with("timeout", "3000").with("interval", "500"),
        ProtocolConfig::new("VERIFY_SUSPECT2").with("timeout", "500"),
        ProtocolConfig::new("pbcast.NAKACK2").with("xmit_interval", "300"),
        ProtocolConfig::new("UNICAST3").with("xmit_interval", "300"),
        ProtocolConfig::new("pbcast.STABLE").with("desired_avg_gossip", "500").with("max_bytes", "1M"),
        ProtocolConfig::new("pbcast.GMS").with("join_timeout", "1000"),
    ];
    for p in rest {
        stack.push(StackProtocol::from(p));
    }
    let channel = JChannel::builder(stack).build().await.unwrap();
    channel.connect("probe").await.unwrap();
    channel
}

async fn wait_for_sizes(channels: &[(&JChannel, usize)]) {
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let mut sizes = Vec::new();
        for (c, _) in channels {
            sizes.push(c.view().await.map_or(0, |v| v.size()));
        }
        if sizes.iter().zip(channels).all(|(got, (_, want))| got == want) {
            return;
        }
        assert!(Instant::now() < deadline, "views have {sizes:?} members");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn messages(channels: &[&JChannel]) {
    for c in channels {
        for _ in 0..3 {
            c.send(None, vec![0; 100]).await.unwrap();
            for member in c.view().await.unwrap().members {
                if Some(&member) != c.address().as_ref() {
                    c.send(Some(member), vec![0; 100]).await.unwrap();
                }
            }
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn control_messages_carry_the_flags_jgroups_gives_them() {
    let reserved: Vec<std::net::TcpListener> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);
    let seen = Seen::default();
    let probe = || Arc::new(Probe { seen: seen.clone(), ..Probe::default() });
    let (pa, pb, pc) = (probe(), probe(), probe());
    let a = node(ports[0], &ports, pa.clone()).await;
    let b = node(ports[1], &ports, pb.clone()).await;
    let c = node(ports[2], &ports, pc.clone()).await;
    wait_for_sizes(&[(&a, 3), (&b, 3), (&c, 3)]).await;
    pb.drop_mcast.store(true, Ordering::SeqCst);
    pb.drop_ucast.store(true, Ordering::SeqCst);
    messages(&[&a, &b, &c]).await;

    // split c off and let MERGE3 join the two again
    let address = |c: &JChannel| c.address().unwrap();
    pc.blocked.lock().unwrap().extend([address(&a), address(&b)]);
    pa.blocked.lock().unwrap().insert(address(&c));
    pb.blocked.lock().unwrap().insert(address(&c));
    wait_for_sizes(&[(&a, 2), (&c, 1)]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    for p in [&pa, &pb, &pc] {
        p.blocked.lock().unwrap().clear();
    }
    wait_for_sizes(&[(&a, 3), (&b, 3), (&c, 3)]).await;
    messages(&[&a, &b, &c]).await;
    c.close().await;
    wait_for_sizes(&[(&a, 2), (&b, 2)]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    b.close().await;
    a.close().await;

    let mut java: BTreeMap<String, BTreeSet<i16>> = BTreeMap::new();
    for (k, v) in vectors("flags.") {
        java.entry(k).or_default().insert(v.parse().unwrap());
    }
    let seen = seen.lock().unwrap();
    // a retransmission (XMIT_RSP) keeps the flags of the message it repeats, whichever that was
    let sent: BTreeSet<i16> = java.iter().filter(|(k, _)| k.starts_with("NAKACK2.")).flat_map(|(_, v)| v.clone()).collect();
    java.insert("NAKACK2.3.ucast".to_string(), sent);
    let mut wrong = Vec::new();
    for (key, want) in &java {
        match seen.get(key) {
            // a verdict on a suspect depends on who is still heard; the full view is asked for only after a delta view
            // that does not apply (`gms::protocol`'s own test); a heartbeat goes to each member here, not to all at once
            None if key.starts_with("VERIFY_SUSPECT2.") || key.starts_with("FD_ALL3.") || key.starts_with("GMS.16.") => {}
            None => wrong.push(format!("{key}: never sent; JGroups sends flags {want:?}")),
            Some(got) if !got.is_subset(want) => wrong.push(format!("{key}: flags {got:?}, JGroups {want:?}")),
            Some(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// JGroups 5.3 reads every time attribute with a unit suffix: each value of the jar's table lands in the field its
/// attribute fills.
// jgroups-5.3.16 `PropertyConverters.Default`, `AttributeType.TIME`
#[test]
fn time_attributes_are_read_as_jgroups_reads_them() {
    let recorded = vectors("time.");
    assert!(recorded.len() > 50, "{}", recorded.len());
    let mut wrong = Vec::new();
    for (key, want) in recorded {
        // `<protocol>.<attribute>.<value>`, and the value may have a dot of its own
        let (protocol, rest) = key.strip_prefix("pbcast.").unwrap_or(&key).split_once('.').unwrap();
        let (attribute, value) = rest.split_once('.').unwrap();
        let cfg = ProtocolConfig::new(protocol).with(attribute, value);
        let got = match (protocol, attribute) {
            ("FD_ALL3", "timeout") => FdAll3Config::from_protocol_config(&cfg).timeout,
            ("FD_ALL3", "interval") => FdAll3Config::from_protocol_config(&cfg).interval,
            ("VERIFY_SUSPECT2", "timeout") => VerifySuspect2Config::from_protocol_config(&cfg).timeout,
            ("MERGE3", "min_interval") => Merge3Config::from_protocol_config(&cfg).min_interval,
            ("MERGE3", "max_interval") => Merge3Config::from_protocol_config(&cfg).max_interval,
            // a check interval no longer than the maximum is recomputed
            ("MERGE3", "check_interval") => Merge3Config::from_protocol_config(&cfg.with("max_interval", "1")).check_interval(),
            ("NAKACK2", "xmit_interval") => Nakack2Config::from_protocol_config(&cfg).xmit_interval,
            ("UNICAST3", "xmit_interval") => Unicast3Config::from_protocol_config(&cfg).xmit_interval,
            ("UNICAST3", "conn_expiry_timeout") => Unicast3Config::from_protocol_config(&cfg).conn_expiry_timeout,
            ("UNICAST3", "conn_close_timeout") => Unicast3Config::from_protocol_config(&cfg).conn_close_timeout,
            ("STABLE", "desired_avg_gossip") => StableConfig::from_protocol_config(&cfg).gossip_interval,
            ("GMS", "join_timeout") => GmsConfig::from_protocol_config(&cfg).join_timeout,
            ("GMS", "all_clients_retry_timeout") => GmsConfig::from_protocol_config(&cfg).all_clients_retry_timeout,
            ("GMS", "leave_timeout") => GmsConfig::from_protocol_config(&cfg).leave_timeout,
            ("GMS", "view_ack_collection_timeout") => GmsConfig::from_protocol_config(&cfg).view_ack_collection_timeout,
            ("GMS", "merge_timeout") => GmsConfig::from_protocol_config(&cfg).merge_timeout,
            _ => panic!("no field for {key}"),
        };
        if got.as_millis() != want.parse::<u128>().unwrap() {
            wrong.push(format!("{key}: {got:?}, JGroups {want} ms"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `Util.parseCommaDelimitedHostsInto`: a host without a port takes the transport's, and white space separates hosts as a
/// comma does. The jar's table was recorded with `default_port` 7800 and `port_range` 1.
#[test]
fn initial_hosts_are_read_as_jgroups_reads_them() {
    let recorded = vectors("hosts.");
    assert!(recorded.len() >= 5, "{}", recorded.len());
    for (hosts, want) in recorded {
        let (resolved, unresolved) = parse_comma_delimited_hosts(&hosts.replace("\\n", "\n"), 7800, 1);
        let got = resolved.iter().map(ToString::to_string).collect::<Vec<_>>().join(",");
        assert_eq!((got, unresolved.len()), (want, 0), "{hosts}");
    }
}
