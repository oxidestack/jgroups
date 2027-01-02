//! What a node does, against what `jgroups-5.3.16.Final` does: the flags of the control messages three nodes send
//! each other, which of them carry `DONT_BLOCK`, times given with a unit, and TCPPING's host list. The expectations are
//! `tests/vectors/behaviour.vectors`, recorded from the jar by `upstream-tools/behaviour-probe`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jgroups::protocols::discovery::tcpping::parse_comma_delimited_hosts;
use jgroups::protocols::discovery::{Discovery, PingData, Responses};
use jgroups::protocols::fd_all3::FdAll3Config;
use jgroups::protocols::fd_all3::SuspectTarget;
use jgroups::protocols::gms::{Gms, GmsConfig, ViewListener};
use jgroups::protocols::merge3::{Merge3, Merge3Config};
use jgroups::protocols::nakack2::{Nakack2, Nakack2Config};
use jgroups::protocols::stable::StableConfig;
use jgroups::protocols::unicast3::{Unicast3, Unicast3Config};
use jgroups::protocols::verify_suspect2::{VerifySuspect2, VerifySuspect2Config};
use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::stack::{BoxFuture, Protocol, ProtocolClass, ProtocolStack, StackProtocol};
use jgroups::transport::Transport;
use jgroups::util::seqno_list::SeqnoList;
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, MergeHeader, NakAckHeader2, UnicastHeader3, VerifyHeader, VERIFY_ARE_YOU_DEAD};
use jgroups::wire::ids::{PROT_ID_MERGE3, PROT_ID_NAKACK2, PROT_ID_UNICAST3, PROT_ID_VERIFY_SUSPECT2};
use jgroups::wire::message::{Message, ObjectPayload, TRANSIENT_FLAG_DONT_BLOCK};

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
    /// Loses a unicast that is not the first of its connection. One that is makes the receiver ask for the
    /// connection's first number (`SEND_FIRST_SEQNO`) and not for a retransmission (`XMIT_REQ`).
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
                    HeaderValue::Unicast(h) if h.kind == 0 && !h.first => self.drop_ucast.swap(false, Ordering::SeqCst),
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
}

/// Waits until one of the nodes was sent each of these; what is still missing then, the comparison names.
async fn wait_for_control(seen: &Seen, keys: impl IntoIterator<Item = &str>) {
    let keys: Vec<&str> = keys.into_iter().collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && !keys.iter().all(|k| seen.lock().unwrap().contains_key(*k)) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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
    wait_for_control(&seen, ["NAKACK2.2.ucast", "NAKACK2.3.ucast", "UNICAST3.3.ucast"]).await;

    // split c off and let MERGE3 join the two again
    let address = |c: &JChannel| c.address().unwrap();
    pc.blocked.lock().unwrap().extend([address(&a), address(&b)]);
    pa.blocked.lock().unwrap().insert(address(&c));
    pb.blocked.lock().unwrap().insert(address(&c));
    wait_for_sizes(&[(&a, 2), (&b, 2), (&c, 1)]).await;
    for p in [&pa, &pb, &pc] {
        p.blocked.lock().unwrap().clear();
    }
    wait_for_sizes(&[(&a, 3), (&b, 3), (&c, 3)]).await;
    messages(&[&a, &b, &c]).await;
    let mut java: BTreeMap<String, BTreeSet<i16>> = BTreeMap::new();
    for (k, v) in vectors("flags.") {
        java.entry(k).or_default().insert(v.parse().unwrap());
    }
    // a verdict on a suspect depends on who is still heard; the full view is asked for only after a delta view that
    // does not apply (`gms::protocol`'s own test); a heartbeat goes to each member here, not to all at once
    let depends = |key: &str| ["VERIFY_SUSPECT2.", "FD_ALL3.", "GMS.16."].iter().any(|p| key.starts_with(p));
    let leaving = ["GMS.3.ucast", "GMS.4.ucast"];
    let staying = java.keys().map(String::as_str).filter(|k| !depends(k) && !leaving.contains(k));
    wait_for_control(&seen, staying).await;
    c.close().await;
    wait_for_sizes(&[(&a, 2), (&b, 2)]).await;
    wait_for_control(&seen, leaving).await;
    b.close().await;
    a.close().await;

    let seen = seen.lock().unwrap();
    // a retransmission (XMIT_RSP) keeps the flags of the message it repeats, whichever that was
    let sent: BTreeSet<i16> = java.iter().filter(|(k, _)| k.starts_with("NAKACK2.")).flat_map(|(_, v)| v.clone()).collect();
    java.insert("NAKACK2.3.ucast".to_string(), sent);
    let mut wrong = Vec::new();
    for (key, want) in &java {
        match seen.get(key) {
            None if depends(key) => {}
            None => wrong.push(format!("{key}: never sent; JGroups sends flags {want:?}")),
            Some(got) if !got.is_subset(want) => wrong.push(format!("{key}: flags {got:?}, JGroups {want:?}")),
            Some(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A transport that keeps what it is given to send: a transient flag never reaches a receiver.
#[derive(Default)]
struct Recording {
    sent: Mutex<BTreeMap<String, BTreeSet<bool>>>,
    physical: Mutex<HashMap<Address, Address>>,
    local: Option<Address>,
}

impl Transport for Recording {
    fn local_address(&self) -> &Address {
        self.local.as_ref().unwrap()
    }
    fn remember_physical<'a>(&'a self, logical: Address, physical: Address) -> BoxFuture<'a, ()> {
        self.physical.lock().unwrap().insert(logical, physical);
        Box::pin(std::future::ready(()))
    }
    fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        Box::pin(std::future::ready(self.physical.lock().unwrap().get(logical).cloned()))
    }
    fn send_wire<'a>(&'a self, _dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
        for (_, header) in &msg.headers {
            let Some(name) = name(header) else { continue };
            let flag = msg.is_transient_flag_set(TRANSIENT_FLAG_DONT_BLOCK);
            self.sent.lock().unwrap().entry(name).or_default().insert(flag);
        }
        Box::pin(std::future::ready(Ok(())))
    }
    fn decode_received(&self, _sender: Address, _bytes: &[u8]) -> Option<(Address, Message)> {
        None
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// A discovery that finds one member.
struct Found(PingData);

impl Discovery for Found {
    fn find_members<'a>(&'a self, _cluster: &'a str, break_on_coord_rsp: bool, _timeout: Duration) -> BoxFuture<'a, Responses> {
        let mut responses = Responses::new(0, break_on_coord_rsp);
        responses.add_response(self.0.clone(), false);
        Box::pin(std::future::ready(responses))
    }
}

/// A discovery that finds nobody.
struct Alone;

impl Discovery for Alone {
    fn find_members<'a>(&'a self, _cluster: &'a str, break_on_coord_rsp: bool, _timeout: Duration) -> BoxFuture<'a, Responses> {
        Box::pin(std::future::ready(Responses::new(0, break_on_coord_rsp)))
    }
}

/// `UNICAST3`, `VERIFY_SUSPECT2` and `MERGE3` mark what they send with `DONT_BLOCK` as the jar does, so that `RED` or a
/// transport with a full queue does not drop it.
#[tokio::test]
async fn control_messages_are_marked_dont_block_as_jgroups_marks_them() {
    let (us, peer) = (Address::uuid(1, 1), Address::uuid(2, 2));
    let from = Address::ip4(127, 0, 0, 1, 7801);
    let transport = Arc::new(Recording { local: Some(Address::ip4(127, 0, 0, 1, 7800)), ..Recording::default() });
    let dynamic: Arc<dyn Transport> = transport.clone();
    let received = |protocol: i16, header: HeaderValue| {
        let mut msg = Message::empty(Some(us.clone()));
        msg.src = Some(peer.clone());
        msg.put_header(protocol, header);
        msg
    };

    let unicast = Arc::new(Unicast3::new(us.clone(), dynamic.clone(), Unicast3Config::default()));
    let data = |seqno, conn_id, first| HeaderValue::Unicast(UnicastHeader3::create_data_header(seqno, conn_id, first));
    // unknown connection: asks for its first message; then the first one, which is acknowledged
    unicast.up_message(from.clone(), received(PROT_ID_UNICAST3, data(5, 1, false))).await;
    unicast.up_message(from.clone(), received(PROT_ID_UNICAST3, data(1, 2, true))).await;
    // one message of ours, which the peer asks for again: as its first, and by seqno
    unicast.down_message(Message::bytes(Some(peer.clone()), b"1".to_vec())).await.unwrap();
    let ask_first = HeaderValue::Unicast(UnicastHeader3::create_send_first_seqno_header(0));
    unicast.up_message(from.clone(), received(PROT_ID_UNICAST3, ask_first)).await;
    let mut missing = SeqnoList::new(1, 1);
    missing.add(1);
    let mut request = received(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_xmit_req_header()));
    request.payload = Message::object(None, ObjectPayload::SeqnoList(missing)).payload;
    unicast.up_message(from.clone(), request).await;
    // one message is fewer than `ack_threshold`: its ack is sent as the protocol stops
    unicast.stop().await;

    // one multicast of ours, which the peer asks for again
    let multicast = Nakack2::new(us.clone(), dynamic.clone(), Nakack2Config::default());
    multicast.down_message(Message::bytes(None, b"1".to_vec())).await.unwrap();
    let mut missing = SeqnoList::new(1, 1);
    missing.add(1);
    let mut request = received(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_xmit_request_header(us.clone())));
    request.payload = Message::object(None, ObjectPayload::SeqnoList(missing)).payload;
    multicast.up_message(from.clone(), request).await;

    let verify = VerifySuspect2::new(us.clone(), dynamic.clone(), VerifySuspect2Config::default());
    let ask = HeaderValue::Verify(Box::new(VerifyHeader { kind: VERIFY_ARE_YOU_DEAD, from: Some(peer.clone()) }));
    verify.up_message(from.clone(), received(PROT_ID_VERIFY_SUSPECT2, ask)).await;
    verify.suspect(vec![peer.clone()]).await;

    let mut found = PingData::new(Some(peer.clone()), true);
    found.physical_addr = Some(from.clone());
    let merge = Merge3::new(us.clone(), dynamic.clone(), Arc::new(Found(found)), Merge3Config::default());
    let gms = Arc::new(Gms::new(
        us.clone(), dynamic.clone(), Arc::new(Alone), GmsConfig::default(), Arc::new(AtomicBool::new(false)), Vec::new(),
        Arc::new(Unicast3::new(us.clone(), dynamic.clone(), Unicast3Config::default())),
    ));
    let view = gms.join("dont-block").await.unwrap();
    merge.set_gms(gms);
    merge.on_view_change(&view.members).await;
    merge.send_info().await;
    merge.up_message(from.clone(), received(PROT_ID_MERGE3, HeaderValue::Merge(Box::new(MergeHeader::create_view_request())))).await;
    merge.stop().await;

    let mut java: BTreeMap<String, BTreeSet<bool>> = BTreeMap::new();
    for (k, v) in vectors("dont_block.") {
        java.entry(k).or_default().insert(v.parse().unwrap());
    }
    // the jar's `DATA` is marked when it is sent again on request, not when first sent; only requests are answered here
    java.insert("UNICAST3.0".to_string(), BTreeSet::from([true]));
    let sent = transport.sent.lock().unwrap();
    let keys = ["MERGE3.INFO", "MERGE3.VIEW_RSP", "UNICAST3.0", "UNICAST3.1", "UNICAST3.2", "VERIFY_SUSPECT2.1", "VERIFY_SUSPECT2.2"];
    for key in keys {
        assert_eq!(sent.get(key), java.get(key), "{key}");
    }
    // not in the vectors: `NAKACK2.sendXmitRsp` marks the copy
    assert_eq!(sent.get("NAKACK2.3"), Some(&BTreeSet::from([true])));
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
