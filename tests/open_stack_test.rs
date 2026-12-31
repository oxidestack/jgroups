//! An application's protocols and headers in the stack. What JGroups 5.3.16 answers to the same calls is recorded in
//! `open_stack/open_stack.expected` (by `open_stack/recorder`); [`expected`] reads it.

use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::protocols::discovery::{tcpping::TcpPingConfig, Discovery, Responses, TcpPing};
use jgroups::protocols::frag2::{Frag2, Frag2Config};
use jgroups::stack::{add_protocol, protocol_id, protocol_name, BoxFuture, BuildError, Event, Position, Protocol, ProtocolClass, ProtocolContext, ProtocolStack};
use jgroups::wire::address::{read_address, write_address, Address};
use jgroups::wire::batch::MessageBatch;
use jgroups::wire::bits::{size_utf, try_read_string, write_string};
use jgroups::wire::header::{ApplicationHeader, HeaderValue};
use jgroups::wire::message::{self, Message, Payload};
use jgroups::wire::registry::add_header;
use jgroups::wire::stream::{WireReader, WireResult};

const PROT_ID: i16 = 1025;
const TAG: &str = "org.example.OpenStack$TAG";
const TIMEOUT: Duration = Duration::from_secs(10);

fn expected(key: &str) -> &'static str {
    let all = include_str!("open_stack/open_stack.expected");
    all.lines().find_map(|l| l.strip_prefix(key)?.strip_prefix('=')).unwrap_or_else(|| panic!("no {key} recorded"))
}

/// The recorder's `TagHeader`.
#[derive(Debug)]
struct TagHeader(String);

impl ApplicationHeader for TagHeader {
    const MAGIC_ID: i16 = 1050;
    fn serialized_size(&self) -> usize {
        1 + size_utf(&self.0)
    }
    fn write_to(&self, out: &mut Vec<u8>) {
        write_string(Some(&self.0), out);
    }
    fn try_read_from(inp: &mut WireReader<'_>) -> WireResult<TagHeader> {
        Ok(TagHeader(try_read_string(inp)?.unwrap_or_default()))
    }
}

/// Puts a [`TagHeader`] on every application message going down and records the one of every message coming up.
struct Tag {
    text: String,
    id: i16,
    seen: Mutex<Vec<(Option<String>, Vec<u8>)>>,
    batches: Mutex<Vec<usize>>,
}

impl Tag {
    fn create(cfg: &ProtocolConfig, ctx: &ProtocolContext) -> Result<Arc<Tag>, BuildError> {
        let text = cfg.get("text").unwrap_or("untitled").to_string();
        Ok(Arc::new(Tag { text, id: ctx.id(), seen: Mutex::default(), batches: Mutex::default() }))
    }
}

fn payload(msg: &Message) -> Vec<u8> {
    match &msg.payload {
        Payload::Bytes { array: Some(b), offset, length } => b[*offset..*offset + *length].to_vec(),
        _ => Vec::new(),
    }
}

impl Protocol for Tag {
    fn down_message<'a>(&'a self, mut msg: Message) -> BoxFuture<'a, Option<Message>> {
        if msg.headers.is_empty() {
            msg.put_header(self.id, HeaderValue::application(TagHeader(self.text.clone())));
        }
        Box::pin(std::future::ready(Some(msg)))
    }
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        if let Some(h) = msg.application_header::<TagHeader>(self.id) {
            self.seen.lock().unwrap().push((Some(h.0.clone()), payload(&msg)));
        }
        Box::pin(std::future::ready(Some((sender, msg))))
    }
    fn up_batch<'a>(&'a self, _sender: Address, batch: MessageBatch) -> BoxFuture<'a, MessageBatch> {
        self.batches.lock().unwrap().push(batch.size());
        Box::pin(std::future::ready(batch))
    }
}

/// The registry is the process's: every test wants the same entries.
fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        assert_eq!(protocol_id(TAG).to_string(), expected("protocol_id.unregistered"));
        let decoded = decode(&frame());
        assert!(decoded.unwrap_err().starts_with(expected("create.unregistered").trim_end_matches("{}")), "decoded before its header was registered");
        add_header::<TagHeader>().unwrap();
        add_protocol(PROT_ID, ProtocolClass::new(TAG, Tag::create)).unwrap();
    });
}

fn hex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn frame() -> Vec<u8> {
    hex(expected("frame"))
}

fn decode(bytes: &[u8]) -> Result<Message, String> {
    message::try_read_message(&mut WireReader::new(bytes)).map(|(_, _, msg)| msg).map_err(|e| e.to_string())
}

fn with_magic(magic: i16) -> Vec<u8> {
    let mut bytes = frame();
    let at = bytes.windows(2).position(|w| w == 1050i16.to_be_bytes()).unwrap();
    bytes[at..at + 2].copy_from_slice(&magic.to_be_bytes());
    bytes
}

// ------------------------------- the registries -------------------------------

#[test]
fn a_registered_header_is_read_and_written_as_jgroups_does() {
    register();
    let msg = decode(&frame()).unwrap();
    assert_eq!(msg.application_header::<TagHeader>(PROT_ID).unwrap().0, "trace-1");
    assert_eq!(payload(&msg), b"payload");

    let mut own = Message::bytes(Some(Address::uuid(1, 2)), b"payload".to_vec());
    own.src = Some(Address::uuid(3, 4));
    own.put_header(PROT_ID, HeaderValue::application(TagHeader("trace-1".into())));
    assert_eq!(own.headers, msg.headers);
    let mut out = Vec::new();
    message::write_message(&own, false, &mut out);
    assert_eq!(out, frame());
}

#[test]
fn an_unknown_magic_id_is_refused_at_decode() {
    register();
    let refused = |magic| decode(&with_magic(magic)).unwrap_err();
    assert_eq!(refused(50), expected("create.unassigned"));
    assert_eq!(refused(-2), expected("create.negative"));
    assert_eq!(refused(101), expected("create.above_100"));
    let e = refused(1051);
    assert!(e.starts_with("Class for magic number 1051 cannot be found, map: {1050="), "{e}");
}

/// The recorder's classes are Java's; ours print as the Rust type.
fn with_class(message: &str, java: &str, rust: &str) -> String {
    assert!(message.contains(java), "{message}");
    message.replace(java, rust)
}

#[test]
fn a_header_id_is_registered_once_and_from_1024() {
    register();
    #[derive(Debug)]
    struct Reserved;
    impl ApplicationHeader for Reserved {
        const MAGIC_ID: i16 = 1023;
        fn serialized_size(&self) -> usize {
            0
        }
        fn write_to(&self, _: &mut Vec<u8>) {}
        fn try_read_from(_: &mut WireReader<'_>) -> WireResult<Reserved> {
            Ok(Reserved)
        }
    }
    assert_eq!(add_header::<Reserved>().unwrap_err().0, expected("add.reserved"));
    let again = with_class(expected("add.same_class"), "org.example.OpenStack$TagHeader", std::any::type_name::<TagHeader>());
    assert_eq!(add_header::<TagHeader>().unwrap_err().0, again);
}

#[test]
fn a_protocol_id_is_registered_once_and_from_512() {
    register();
    let class = |name| ProtocolClass::new(name, Tag::create);
    assert_eq!(add_protocol(511, class("org.example.LOW")).unwrap_err().0, expected("add_protocol.reserved"));
    assert_eq!(add_protocol(1027, class(TAG)).unwrap_err().0, expected("add_protocol.same_class"));
    assert_eq!(add_protocol(PROT_ID, class("org.example.OTHER")).unwrap_err().0, expected("add_protocol.same_id"));
    assert_eq!(protocol_id(TAG).to_string(), expected("protocol_id"));
    assert_eq!(protocol_name(PROT_ID), Some(expected("protocol")));
    assert_eq!(protocol_name(12), Some(expected("protocol.ported")));
    assert_eq!(protocol_name(1999), None);
}

// ------------------------------- the stack before the channel -------------------------------

const BASE: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS/></config>";

fn inline() -> ProtocolClass {
    ProtocolClass::new("TAG", Tag::create)
}

#[test]
fn a_stack_is_edited_by_position_as_protocolstack_edits_it() {
    type Edit = fn(&mut ProtocolStack) -> Result<(), BuildError>;
    let edits: [(&str, Edit); 12] = [
        ("edit.none", |_| Ok(())),
        ("edit.insert_above_transport", |s| s.insert(inline(), Position::Above, "SHARED_LOOPBACK")),
        ("edit.insert_below_transport", |s| s.insert(inline(), Position::Below, "SHARED_LOOPBACK")),
        ("edit.insert_above", |s| s.insert(inline(), Position::Above, "NAKACK2")),
        ("edit.insert_below", |s| s.insert(inline(), Position::Below, "NAKACK2")),
        ("edit.insert_above_top", |s| s.insert(inline(), Position::Above, "GMS")),
        ("edit.insert_missing_neighbor", |s| s.insert(inline(), Position::Above, "FRAG2")),
        ("edit.insert_two", |s| {
            s.insert("UFC", Position::Above, "GMS")?;
            s.insert("MFC", Position::Above, "UFC")
        }),
        ("edit.remove", |s| s.remove("STABLE").map(drop).ok_or_else(|| BuildError("nothing removed".into()))),
        ("edit.remove_missing", |s| s.remove("FRAG2").map_or(Ok(()), |p| Err(BuildError(format!("{p:?} removed"))))),
        ("edit.replace", |s| s.replace("SHARED_LOOPBACK_PING", inline()).map(drop)),
        ("edit.replace_top", |s| s.replace("GMS", "FRAG2").map(drop)),
    ];
    for (key, edit) in edits {
        let mut stack = ProtocolStack::from_xml(BASE).unwrap();
        let got = match edit(&mut stack) {
            Ok(()) => stack.names().join(","),
            Err(e) => e.0,
        };
        assert_eq!(got, expected(key), "{key}");
    }
}

#[tokio::test]
async fn a_name_no_class_has_is_refused_as_jgroups_refuses_it() {
    register();
    for (key, name) in [("load.bare", "NOPE"), ("load.qualified", "org.example.NOPE")] {
        let e = JChannel::new(&format!("<config><SHARED_LOOPBACK/><{name}/></config>")).await.err().unwrap();
        assert_eq!(e.0, expected(key));
    }
    let mut twice = ProtocolStack::from_xml(BASE).unwrap();
    twice.push(ProtocolConfig::new(TAG));
    twice.push(ProtocolConfig::new(TAG));
    assert_eq!(JChannel::builder(twice).build().await.err().unwrap().0, expected("load.duplicate_id"));
}

#[tokio::test]
async fn a_stack_from_configurations_is_the_stack_from_xml() {
    register();
    let configs = vec![
        ProtocolConfig::new("SHARED_LOOPBACK"),
        ProtocolConfig::new("SHARED_LOOPBACK_PING"),
        ProtocolConfig::new(TAG).with("text", "configured"),
        ProtocolConfig::new("pbcast.NAKACK2"),
        ProtocolConfig::new("UNICAST3"),
        ProtocolConfig::new("pbcast.STABLE"),
        ProtocolConfig::new("org.jgroups.protocols.pbcast.GMS").with("join_timeout", "${no.such.property:700}"),
    ];
    let a = JChannel::builder(configs).build().await.unwrap();
    assert_eq!(a.stack().protocol_names().join(","), expected("configs"));
    assert_eq!(a.stack().find::<Tag>().unwrap().text, "configured");

    let b = JChannel::new(&BASE.replace("<pbcast.GMS/>", "<pbcast.GMS join_timeout=\"700\"/>")).await.unwrap();
    b.stack().insert(inline(), Position::Below, "NAKACK2").await.unwrap();
    assert_eq!(b.stack().protocol_names(), a.stack().protocol_names());

    // both run: one cluster of the two
    a.connect("open_stack::configs").await.unwrap();
    assert_eq!(b.connect("open_stack::configs").await.unwrap().size(), 2);
    b.disconnect().await;
    a.disconnect().await;
}

// ------------------------------- messages through an application's protocol -------------------------------

async fn receive(ch: &JChannel) -> Vec<u8> {
    tokio::time::timeout(TIMEOUT, ch.receive()).await.expect("a message arrives").unwrap().1
}

/// `TAG` between two ported protocols on both nodes: its header makes the trip, unicast and multicast.
async fn header_survives_a_round_trip(stack: impl Fn(Option<u16>) -> ProtocolStack, cluster: &str) {
    register();
    let a = JChannel::builder(stack(None)).build().await.unwrap();
    a.connect(cluster).await.unwrap();
    let port = match a.physical_address() {
        Address::IpAddress { port, .. } => Some(*port),
        _ => None,
    };
    let b = JChannel::builder(stack(port)).build().await.unwrap();
    assert_eq!(b.connect(cluster).await.unwrap().size(), 2);

    a.send(Some(b.local_address().clone()), b"ping".to_vec()).await.unwrap();
    assert_eq!(receive(&b).await, b"ping");
    b.send(Some(a.local_address().clone()), b"pong".to_vec()).await.unwrap();
    assert_eq!(receive(&a).await, b"pong");
    a.send(None, b"all".to_vec()).await.unwrap();
    assert_eq!(receive(&b).await, b"all");

    let seen = |ch: &JChannel| ch.stack().find::<Tag>().unwrap().seen.lock().unwrap().clone();
    let tag = |text: &str| Some(text.to_string());
    assert_eq!(seen(&b), [(tag("span"), b"ping".to_vec()), (tag("span"), b"all".to_vec())]);
    assert_eq!(seen(&a), [(tag("span"), b"pong".to_vec())]);
    b.disconnect().await;
    a.disconnect().await;
}

#[tokio::test]
async fn header_survives_a_round_trip_on_shared_loopback() {
    let stack = |_| {
        let mut s = ProtocolStack::from_xml(BASE).unwrap();
        s.insert(ProtocolConfig::new(TAG).with("text", "span"), Position::Above, "UNICAST3").unwrap();
        s
    };
    header_survives_a_round_trip(stack, "open_stack::loopback").await;
}

fn tcp_stack(peer: Option<u16>) -> ProtocolStack {
    let hosts = peer.map(|p| format!("127.0.0.1[{p}]")).unwrap_or_default();
    ProtocolStack::from_xml(&format!(
        "<config><TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/><TCPPING initial_hosts=\"{hosts}\" port_range=\"0\"/>\
         <pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"2000\"/></config>"
    ))
    .unwrap()
}

#[tokio::test]
async fn header_survives_a_round_trip_on_tcp() {
    let stack = |peer| {
        let mut s = tcp_stack(peer);
        s.insert(ProtocolConfig::new(TAG).with("text", "span"), Position::Above, "UNICAST3").unwrap();
        s
    };
    header_survives_a_round_trip(stack, "open_stack::tcp").await;
}

/// Two protocols of one class talk to each other past the application.
struct Echo {
    ctx: ProtocolContext,
    answers: tokio::sync::Notify,
}

impl Protocol for Echo {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        Box::pin(async move {
            match msg.application_header::<TagHeader>(2000).map(|h| h.0.as_str()) {
                Some("ask") => {
                    let mut answer = Message::bytes(msg.src.clone(), Vec::new());
                    answer.put_header(2000, HeaderValue::application(TagHeader("answer".into())));
                    self.ctx.down(answer).await.unwrap();
                    None
                }
                Some(_) => {
                    self.answers.notify_one();
                    None
                }
                None => Some((sender, msg)),
            }
        })
    }
}

#[tokio::test]
async fn a_protocol_sends_and_raises_messages_of_its_own() {
    register();
    let stack = || {
        let mut s = ProtocolStack::from_xml(BASE).unwrap();
        s.push(ProtocolClass::new("ECHO", |_, ctx| Ok(Arc::new(Echo { ctx: ctx.clone(), answers: Default::default() }))));
        s
    };
    let a = JChannel::builder(stack()).build().await.unwrap();
    a.connect("open_stack::echo").await.unwrap();
    let b = JChannel::builder(stack()).build().await.unwrap();
    b.connect("open_stack::echo").await.unwrap();

    let echo = a.stack().find::<Echo>().unwrap();
    let mut ask = Message::bytes(Some(b.local_address().clone()), Vec::new());
    ask.put_header(2000, HeaderValue::application(TagHeader("ask".into())));
    echo.ctx.down(ask).await.unwrap();
    tokio::time::timeout(TIMEOUT, echo.answers.notified()).await.expect("B's protocol answers");

    let mut raised = Message::bytes(None, b"from inside".to_vec());
    raised.src = Some(b.local_address().clone());
    echo.ctx.up(raised);
    assert_eq!(receive(&a).await, b"from inside");
    b.disconnect().await;
    a.disconnect().await;
}

// ------------------------------- life cycle -------------------------------

struct Recorder {
    name: &'static str,
    calls: Arc<Mutex<Vec<String>>>,
}

impl Recorder {
    fn call(&self, what: &str) {
        self.calls.lock().unwrap().push(format!("{}.{what}", self.name));
    }
}

impl Protocol for Recorder {
    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        self.call("start");
        Box::pin(std::future::ready(Ok(())))
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        self.call("stop");
        Box::pin(std::future::ready(()))
    }
    fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
        match event {
            Event::Connect(cluster) => {
                assert_eq!(cluster, "open_stack::lifecycle");
                self.call("CONNECT")
            }
            Event::Disconnect => self.call("DISCONNECT"),
            Event::ViewChange { view, .. } => {
                assert_eq!(view.members.len(), 1);
                self.call("VIEW_CHANGE")
            }
            _ => {}
        }
        Box::pin(std::future::ready(()))
    }
}

#[tokio::test]
async fn protocols_start_hear_events_and_stop_in_jgroups_order() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorder = |name| ProtocolClass::instance(name, Arc::new(Recorder { name, calls: calls.clone() }));
    let mut stack = ProtocolStack::from_xml(BASE).unwrap();
    stack.insert(recorder("ABOVE_TRANSPORT"), Position::Above, "SHARED_LOOPBACK").unwrap();
    stack.insert(recorder("BELOW_GMS"), Position::Below, "GMS").unwrap();
    stack.insert(recorder("ABOVE_GMS"), Position::Above, "GMS").unwrap();
    let ch = JChannel::builder(stack).build().await.unwrap();
    ch.connect("open_stack::lifecycle").await.unwrap();
    ch.disconnect().await;
    assert_eq!(calls.lock().unwrap().join(","), expected("lifecycle"));
}

#[tokio::test]
async fn a_running_stack_starts_what_is_inserted_and_stops_what_is_taken_out() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorder = |name| ProtocolClass::instance(name, Arc::new(Recorder { name, calls: calls.clone() }));
    let ch = JChannel::new(BASE).await.unwrap();
    ch.connect("open_stack::running").await.unwrap();
    let stack = ch.stack();
    stack.insert(recorder("ONE"), Position::Above, "SHARED_LOOPBACK").await.unwrap();
    stack.replace("ONE", recorder("TWO")).await.unwrap();
    assert_eq!(stack.protocol_names()[..3], ["SHARED_LOOPBACK", "TWO", "SHARED_LOOPBACK_PING"]);
    assert_eq!(stack.remove("TWO").await, Ok(true));
    assert_eq!(stack.remove("TWO").await, Ok(false));
    assert_eq!(calls.lock().unwrap().join(","), "ONE.start,ONE.stop,TWO.start,TWO.stop");

    assert_eq!(stack.insert(recorder("X"), Position::Below, "SHARED_LOOPBACK").await.unwrap_err().0, "Cannot insert protocol X below transport protocol");
    assert_eq!(stack.insert(inline(), Position::Above, "FRAG2").await.unwrap_err().0, expected("edit.insert_missing_neighbor"));
    assert!(stack.remove("GMS").await.is_err(), "the ported protocols stay");
    assert_eq!(stack.protocol_names().join(","), expected("edit.none"));
    ch.disconnect().await;
}

struct Failing;
impl Protocol for Failing {
    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        Box::pin(std::future::ready(Err(BuildError("no database".into()))))
    }
}

#[tokio::test]
async fn a_protocol_that_cannot_start_fails_the_connect() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut stack = ProtocolStack::from_xml(BASE).unwrap();
    stack.insert(ProtocolClass::instance("LOW", Arc::new(Recorder { name: "LOW", calls: calls.clone() })), Position::Below, "GMS").unwrap();
    stack.push(ProtocolClass::instance("FAILING", Arc::new(Failing)));
    let ch = JChannel::builder(stack).build().await.unwrap();
    assert_eq!(ch.connect("open_stack::failing").await.unwrap_err().0, "no database");
    assert!(!ch.is_connected());
    assert_eq!(*calls.lock().unwrap(), ["LOW.start", "LOW.stop"]);
}

// ------------------------------- extending a ported protocol -------------------------------

/// `TCPPING` whose hosts come from elsewhere, and that counts the discoveries `GMS` asks for.
struct OwnPing {
    base: TcpPing,
    asked: std::sync::atomic::AtomicUsize,
}

impl Protocol for OwnPing {
    fn base(&self) -> Option<&dyn Protocol> {
        Some(&self.base)
    }
}

impl Discovery for OwnPing {
    fn find_members<'a>(&'a self, cluster_name: &'a str, break_on_coord_rsp: bool, timeout: Duration) -> BoxFuture<'a, Responses> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Discovery::find_members(&self.base, cluster_name, break_on_coord_rsp, timeout)
    }
}

/// `FRAG2` that counts the messages it is given to send.
struct CountingFrag2 {
    base: Arc<Frag2>,
    down: Mutex<Vec<usize>>,
}

impl Protocol for CountingFrag2 {
    fn base(&self) -> Option<&dyn Protocol> {
        Some(&*self.base)
    }
    fn down_fanout<'a>(&'a self, msg: Message) -> BoxFuture<'a, Vec<Message>> {
        Box::pin(async move {
            let fragments = self.base.down_fanout(msg).await;
            self.down.lock().unwrap().push(fragments.len());
            fragments
        })
    }
}

#[tokio::test]
async fn a_subclass_of_a_ported_protocol_changes_what_it_overrides() {
    register();
    let stack = |peer: Option<u16>| {
        let mut s = tcp_stack(None);
        let own_ping = ProtocolClass::discovery("org.example.OWN_PING", move |_, ctx| {
            let mut cfg = ProtocolConfig::new("TCPPING").with("port_range", "0");
            if let Some(p) = peer {
                cfg = cfg.with("initial_hosts", &format!("127.0.0.1[{p}]"));
            }
            let config = TcpPingConfig::from_protocol_config(&cfg).map_err(|e| BuildError(e.to_string()))?;
            let base = TcpPing::new(ctx.transport().clone(), config, ctx.local_address().clone(), ctx.coordinator_flag().clone());
            Ok(Arc::new(OwnPing { base, asked: Default::default() }))
        });
        s.replace("TCPPING", own_ping).unwrap();
        // the discovery messages OWN_PING sends pass a protocol below it
        s.insert(ProtocolConfig::new(TAG), Position::Above, "TCP").unwrap();
        s.push(ProtocolClass::new("COUNTING_FRAG2", |_, _| {
            Ok(Arc::new(CountingFrag2 { base: Frag2::new(Frag2Config { frag_size: 1000 }), down: Mutex::default() }))
        }));
        s
    };
    let a = JChannel::builder(stack(None)).build().await.unwrap();
    a.connect("open_stack::subclass").await.unwrap();
    let Address::IpAddress { port, .. } = a.physical_address() else { panic!("TCP has an IP address") };
    let b = JChannel::builder(stack(Some(*port))).build().await.unwrap();
    assert_eq!(b.connect("open_stack::subclass").await.unwrap().size(), 2, "B found A through its own discovery protocol");
    assert!(b.stack().find::<OwnPing>().unwrap().asked.load(std::sync::atomic::Ordering::SeqCst) > 0);

    let big = vec![7u8; 2500];
    b.send(Some(a.local_address().clone()), big.clone()).await.unwrap();
    assert_eq!(receive(&a).await, big, "put together again by the base's up_message");
    assert_eq!(*b.stack().find::<CountingFrag2>().unwrap().down.lock().unwrap(), [3]);
    b.disconnect().await;
    a.disconnect().await;
}

// ------------------------------- batches -------------------------------

#[tokio::test]
async fn messages_that_come_up_together_reach_a_protocol_as_a_batch() {
    register();
    let mut stack = ProtocolStack::from_xml(BASE).unwrap();
    stack.push(ProtocolConfig::new(TAG));
    let b = JChannel::builder(stack).build().await.unwrap();
    b.connect("open_stack::batch").await.unwrap();
    let a = JChannel::new(BASE).await.unwrap();

    // hold the first message back, so that UNICAST3 releases three at once
    struct HoldFirst(ProtocolContext, Mutex<Option<Message>>);
    impl Protocol for HoldFirst {
        fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
            let mut held = self.1.lock().unwrap();
            let hold = held.is_none() && payload(&msg) == b"1";
            let out = if hold { held.replace(msg); None } else { Some(msg) };
            Box::pin(std::future::ready(out))
        }
    }
    a.connect("open_stack::batch").await.unwrap();
    let hold = ProtocolClass::new("HOLD_FIRST", |_, ctx| Ok(Arc::new(HoldFirst(ctx.clone(), Mutex::default()))));
    a.stack().insert(hold, Position::Below, "UNICAST3").await.unwrap();
    for p in [b"1", b"2", b"3"] {
        a.send(Some(b.local_address().clone()), p.to_vec()).await.unwrap();
    }
    let hold = a.stack().find::<HoldFirst>().unwrap();
    let first = hold.1.lock().unwrap().clone().expect("held back");
    hold.0.down(first).await.unwrap();
    for p in [b"1", b"2", b"3"] {
        assert_eq!(receive(&b).await, p);
    }
    assert_eq!(*b.stack().find::<Tag>().unwrap().batches.lock().unwrap(), [3]);
    a.disconnect().await;
    b.disconnect().await;
}

// ------------------------------- address generators -------------------------------

fn extended(lsb: i64, flags: i32, entries: &[(&str, &str)]) -> Address {
    let entries = entries.iter().map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec())).collect();
    Address::ExtendedUuid { most_sig_bits: 0, least_sig_bits: lsb, flags, entries }
}

fn recorded_address(key: &str) -> Address {
    read_address(&mut WireReader::new(&hex(expected(key)))).unwrap()
}

#[tokio::test]
async fn a_channel_has_the_address_its_generator_makes() {
    let ch = JChannel::builder(ProtocolStack::from_xml(BASE).unwrap())
        .name("A")
        .address_generator(|name| {
            assert_eq!(name, "A");
            extended(7, 0, &[("site", "x")])
        })
        .build()
        .await
        .unwrap();
    let view = ch.connect("open_stack::generator").await.unwrap();
    assert_eq!(view.members, [recorded_address("generator.one")]);
    assert_eq!(ch.address(), Some(recorded_address("generator.one")));
    let mut out = Vec::new();
    write_address(ch.address().as_ref(), &mut out);
    assert_eq!(out, hex(expected("generator.one")));
    ch.disconnect().await;
}

#[tokio::test]
async fn several_generators_make_one_address() {
    let ch = JChannel::builder(ProtocolStack::from_xml(BASE).unwrap())
        .address_generator(|name| {
            assert!(!name.is_empty(), "a channel without a name gets one first");
            extended(7, 1, &[("site", "x")])
        })
        .address_generator(|_| Address::uuid(5, 6))
        .address_generator(|_| extended(8, 4, &[("rack", "r"), ("site", "y")]))
        .build()
        .await
        .unwrap();
    // `Debug`, not `==`: equality looks past an `ExtendedUUID`'s flags and entries
    assert_eq!(format!("{:?}", ch.local_address()), format!("{:?}", recorded_address("generator.merged")));
}
