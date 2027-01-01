//! When flow-control credits come back. Each scenario is a line of `tests/vectors/flow_control.vectors`, recorded from
//! JGroups (`upstream-tools/fc-probe/`): 100 messages of 1,000 bytes against `max_credits` of 10,000. JGroups has one
//! way to receive, a callback; here the callback is an [`UpHandler`], and a channel whose `receive()` nobody calls is
//! a second way of not consuming. Every wait has a timeout of its own.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::conf::ProtocolConfig;
use jgroups::protocols::fc::FlowControlConfig;
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolClass, ProtocolContext};
use jgroups::wire::address::Address;
use jgroups::wire::message::{Message, Payload};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const VECTORS: &str = include_str!("vectors/flow_control.vectors");
const COUNT: usize = 100;
const SIZE: usize = 1_000;
/// Longer than any test: no credit request is ever due.
const NEVER: u64 = 60_000;
/// How long a sender has before it counts as stalled.
const HELD: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_secs(5);

fn vector(scenario: &str) -> String {
    let line = VECTORS.lines().find(|l| l.strip_prefix(scenario).is_some_and(|r| r.starts_with(' ')));
    line.unwrap_or_else(|| panic!("no vector for {scenario}")).to_string()
}

fn transport(tcp: bool) -> &'static str {
    if tcp { "tcp" } else { "shared_loopback" }
}

#[derive(Clone, Copy, PartialEq)]
enum To {
    All,
    Peer,
    Own,
}

/// What a member's application does with what arrives.
struct App {
    got: AtomicUsize,
    replies: AtomicUsize,
    open: watch::Sender<bool>,
    replying: std::sync::atomic::AtomicBool,
    panicking: std::sync::atomic::AtomicBool,
    channel: OnceLock<Weak<JChannel>>,
}

impl Default for App {
    fn default() -> App {
        App {
            got: AtomicUsize::new(0),
            replies: AtomicUsize::new(0),
            open: watch::Sender::new(true),
            replying: Default::default(),
            panicking: Default::default(),
            channel: OnceLock::new(),
        }
    }
}

impl App {
    fn block(&self) {
        self.open.send_replace(false);
    }
    fn release(&self) {
        self.open.send_replace(true);
    }
    fn got(&self) -> usize {
        self.got.load(Ordering::SeqCst)
    }
}

struct Handler(Arc<App>);

impl UpHandler for Handler {
    fn up<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let app = &self.0;
            let _ = app.open.subscribe().wait_for(|open| *open).await;
            let Payload::Bytes { length, .. } = msg.payload else { return };
            if length == SIZE + 1 {
                app.replies.fetch_add(1, Ordering::SeqCst);
                return;
            }
            app.got.fetch_add(1, Ordering::SeqCst);
            if app.replying.load(Ordering::SeqCst)
                && let Some(channel) = app.channel.get().and_then(Weak::upgrade)
            {
                channel.send(Some(sender), vec![0; SIZE + 1]).await.unwrap();
            }
            assert!(!app.panicking.load(Ordering::SeqCst), "the application fails");
        })
    }
}

struct Member {
    channel: Arc<JChannel>,
    app: Arc<App>,
}

/// A connected member with `UFC`, `MFC` and, with `frag`, `FRAG2`; `handler` installs the application's callback.
async fn member(tcp: bool, cluster: &str, seed: Option<&Address>, block_time: u64, frag: bool, handler: bool) -> Member {
    let bottom = if tcp {
        let hosts = match seed {
            Some(Address::IpAddress { port, .. }) => format!("127.0.0.1[{port}]"),
            _ => String::new(),
        };
        format!("<TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/><TCPPING initial_hosts=\"{hosts}\" port_range=\"0\"/>")
    } else {
        "<SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>".into()
    };
    let fc = format!("max_credits=\"10000\" min_threshold=\"0.2\" max_block_time=\"{block_time}\"");
    let frag = if frag { "<FRAG2 frag_size=\"1000\"/>" } else { "" };
    let xml = format!(
        "<config>{bottom}<pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"2000\"/><UFC {fc}/><MFC {fc}/>{frag}</config>"
    );
    let channel = Arc::new(JChannel::new(&xml).await.unwrap());
    let app = Arc::new(App::default());
    app.channel.set(Arc::downgrade(&channel)).unwrap();
    if handler {
        channel.set_up_handler(Some(Arc::new(Handler(app.clone())))).await;
    }
    tokio::time::timeout(WAIT, channel.connect(cluster)).await.unwrap().unwrap();
    Member { channel, app }
}

async fn pair(tcp: bool, cluster: &str, block_time: u64, frag: bool, handler: bool) -> (Member, Member) {
    let a = member(tcp, cluster, None, block_time, frag, handler).await;
    let b = member(tcp, cluster, Some(&a.channel.physical_address()), block_time, frag, handler).await;
    assert_eq!(a.channel.view().await.unwrap().members.len(), 2, "{cluster}: no cluster");
    (a, b)
}

fn dest(to: To, a: &Member, b: &Member) -> Option<Address> {
    match to {
        To::All => None,
        To::Peer => Some(b.channel.local_address().clone()),
        To::Own => Some(a.channel.local_address().clone()),
    }
}

fn send(channel: Arc<JChannel>, dest: Option<Address>, count: usize, size: usize) -> (Arc<AtomicUsize>, JoinHandle<()>) {
    let sent = Arc::new(AtomicUsize::new(0));
    let counter = sent.clone();
    let task = tokio::spawn(async move {
        for _ in 0..count {
            // a closed channel refuses the send
            if channel.send(dest.clone(), vec![0; size]).await.is_err() {
                return;
            }
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    (sent, task)
}

/// Whether the sender is still running after `time`. A finished task is not polled again.
async fn running(task: &mut JoinHandle<()>, time: Duration) -> bool {
    !task.is_finished() && tokio::time::timeout(time, task).await.is_err()
}

async fn eventually(what: impl Fn() -> bool) {
    let _ = tokio::time::timeout(WAIT, async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

async fn close(members: [&Member; 2]) {
    for m in members {
        m.app.release();
    }
    for m in members.iter().rev() {
        let _ = tokio::time::timeout(WAIT, m.channel.close()).await;
    }
}

/// The receiver holds its callback, or with `queue` never calls `receive()`.
async fn blocked(tcp: bool, to: To, own: bool, queue: bool) {
    let protocol = if to == To::All { "mfc" } else { "ufc" };
    let who = if own { "self" } else { "peer" };
    let scenario = format!("{} {protocol}_blocked_{who}", transport(tcp));
    let (a, b) = pair(tcp, &format!("{scenario} {queue}"), NEVER, false, !queue).await;
    let target = if own { &a } else { &b };
    // the other member consumes, so that only the target holds credits back
    let other = if own { &b } else { &a };
    if queue {
        let channel = other.channel.clone();
        tokio::spawn(async move { while channel.receive().await.is_some() {} });
    } else {
        target.app.block();
    }

    let (sent, mut task) = send(a.channel.clone(), dest(to, &a, target), COUNT, SIZE);
    let stalled = running(&mut task, HELD).await;
    let held = format!("sent={} stalled={stalled}", sent.load(Ordering::SeqCst));

    if queue {
        let (channel, app) = (target.channel.clone(), target.app.clone());
        tokio::spawn(async move {
            while channel.receive().await.is_some() {
                app.got.fetch_add(1, Ordering::SeqCst);
            }
        });
    } else {
        target.app.release();
    }
    running(&mut task, WAIT).await;
    eventually(|| target.app.got() == COUNT).await;
    let line = format!("{scenario} {held} then_sent={} received={}", sent.load(Ordering::SeqCst), target.app.got());
    assert_eq!(line, vector(&scenario));
    task.abort();
    close([&a, &b]).await;
}

/// With `max_block_time` of 500 ms a blocked receiver still answers credit requests.
async fn credit_requests(tcp: bool, to: To) {
    let protocol = if to == To::All { "mfc" } else { "ufc" };
    let scenario = format!("{} {protocol}_credit_requests", transport(tcp));
    let (a, b) = pair(tcp, &scenario, 500, false, true).await;
    b.app.block();
    let (sent, task) = send(a.channel.clone(), dest(to, &a, &b), COUNT, SIZE);
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let sent = sent.load(Ordering::SeqCst);
    assert_eq!(format!("{scenario} past_max_credits={} bounded={}", sent > 10, sent <= 60), vector(&scenario), "sent={sent}");
    task.abort();
    close([&a, &b]).await;
}

/// Consumes every message above flow control.
#[derive(Default)]
struct Sink(AtomicUsize);

impl Protocol for Sink {
    fn up_message<'a>(&'a self, _sender: Address, _msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(None))
    }
}

async fn completes(tcp: bool, to: To, consume: bool) {
    let protocol = if to == To::All { "mfc" } else { "ufc" };
    let how = if consume { "consumed_above" } else { "receiver_throws" };
    let scenario = format!("{} {protocol}_{how}", transport(tcp));
    let (a, b) = pair(tcp, &scenario, NEVER, false, true).await;
    if consume {
        let class = ProtocolClass::new("org.example.Sink", |_, _| Ok(Arc::new(Sink::default())));
        b.channel.stack().insert(class, Position::Above, "MFC").await.unwrap();
    } else {
        b.app.panicking.store(true, Ordering::SeqCst);
    }
    let received = || match b.channel.stack().find::<Sink>() {
        Some(sink) => sink.0.load(Ordering::SeqCst),
        None => b.app.got(),
    };
    let (sent, mut task) = send(a.channel.clone(), dest(to, &a, &b), COUNT, SIZE);
    let stalled = running(&mut task, WAIT).await;
    eventually(|| received() == COUNT).await;
    let line = format!("{scenario} sent={} stalled={stalled} received={}", sent.load(Ordering::SeqCst), received());
    assert_eq!(line, vector(&scenario));
    task.abort();
    close([&a, &b]).await;
}

/// A sender waiting for credits, and then its channel closes or the member it waits for leaves.
async fn unblocked(tcp: bool, to: To, close_sender: bool) {
    let protocol = if to == To::All { "mfc" } else { "ufc" };
    let how = if close_sender { "sender_closes" } else { "member_leaves" };
    let scenario = format!("{} {protocol}_{how}", transport(tcp));
    let (a, b) = pair(tcp, &scenario, NEVER, false, true).await;
    b.app.block();
    let (_, mut task) = send(a.channel.clone(), dest(to, &a, &b), COUNT, SIZE);
    let stalled = running(&mut task, HELD).await;
    let leaver = if close_sender { &a } else { &b };
    let channel = leaver.channel.clone();
    let closing = tokio::spawn(async move { channel.close().await });
    let released = !running(&mut task, WAIT).await;
    assert_eq!(format!("{scenario} stalled={stalled} released={released}"), vector(&scenario));
    task.abort();
    let _ = tokio::time::timeout(WAIT, closing).await;
    close([&a, &b]).await;
}

/// Messages larger than `max_credits`, which `FRAG2` cuts up above flow control.
async fn fragmented(tcp: bool, to: To, own: bool) {
    let protocol = if to == To::All { "mfc" } else { "ufc" };
    let who = if own { "self" } else { "peer" };
    let scenario = format!("{} {protocol}_fragmented_{who}", transport(tcp));
    let (a, b) = pair(tcp, &scenario, NEVER, true, true).await;
    let target = if own { &a } else { &b };
    let (sent, mut task) = send(a.channel.clone(), dest(to, &a, target), 4, 25_000);
    let stalled = running(&mut task, WAIT).await;
    eventually(|| target.app.got() == 4).await;
    let line = format!("{scenario} sent={} stalled={stalled} received={}", sent.load(Ordering::SeqCst), target.app.got());
    assert_eq!(line, vector(&scenario));
    task.abort();
    close([&a, &b]).await;
}

async fn discards_own(tcp: bool) {
    let scenario = format!("{} mfc_discards_own", transport(tcp));
    let (a, b) = pair(tcp, &scenario, NEVER, false, true).await;
    a.channel.set_discard_own_messages(true);
    let (sent, mut task) = send(a.channel.clone(), None, COUNT, SIZE);
    let stalled = running(&mut task, WAIT).await;
    eventually(|| b.app.got() == COUNT).await;
    let line = format!(
        "{scenario} sent={} stalled={stalled} received_a={} received_b={}",
        sent.load(Ordering::SeqCst),
        a.app.got(),
        b.app.got()
    );
    assert_eq!(line, vector(&scenario));
    task.abort();
    close([&a, &b]).await;
}

/// Callbacks that send while the peer waits for their credits.
async fn replies(tcp: bool, both: bool) {
    let name = if both { "replies_from_both_callbacks" } else { "reply_from_callback" };
    let scenario = format!("{} {name}", transport(tcp));
    let (a, b) = pair(tcp, &scenario, 500, false, true).await;
    b.app.replying.store(true, Ordering::SeqCst);
    a.app.replying.store(both, Ordering::SeqCst);
    let (_, ta) = send(a.channel.clone(), dest(To::Peer, &a, &b), COUNT, SIZE);
    let tb = both.then(|| send(b.channel.clone(), Some(a.channel.local_address().clone()), COUNT, SIZE).1);
    let want_b = if both { COUNT } else { 0 };
    let replies = || (a.app.replies.load(Ordering::SeqCst), b.app.replies.load(Ordering::SeqCst));
    // a cycle of blocked callbacks moves on one credit request at a time
    let _ = tokio::time::timeout(Duration::from_secs(60), async {
        while replies() != (COUNT, want_b) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let (ra, rb) = replies();
    assert_eq!(format!("{scenario} replies_a={ra} replies_b={rb}"), vector(&scenario));
    ta.abort();
    if let Some(tb) = tb {
        tb.abort();
    }
    close([&a, &b]).await;
}

/// What an application's protocol sends on its own has no looped back copy to give the sender its credits back.
#[derive(Default)]
struct Keep(OnceLock<ProtocolContext>);

impl Protocol for Keep {}

#[tokio::test]
async fn multicasts_an_application_protocol_sends_do_not_use_up_the_senders_own_credits() {
    let (a, b) = pair(false, "context multicasts", NEVER, false, true).await;
    let keep = Arc::new(Keep::default());
    let made = keep.clone();
    let class = ProtocolClass::new("org.example.Keep", move |_, ctx| {
        let _ = made.0.set(ctx.clone());
        Ok(made.clone())
    });
    a.channel.stack().insert(class, Position::Above, "MFC").await.unwrap();
    let context = keep.0.get().unwrap().clone();
    tokio::time::timeout(WAIT, async {
        for _ in 0..COUNT {
            context.down(Message::bytes(None, vec![0; SIZE])).await.unwrap();
        }
    })
    .await
    .expect("the sender stalled");
    eventually(|| b.app.got() == COUNT).await;
    assert_eq!(b.app.got(), COUNT);
    close([&a, &b]).await;
}

#[test]
fn defaults_are_those_of_ufc_and_mfc() {
    let config = FlowControlConfig::default();
    for name in ["UFC", "MFC"] {
        let read = FlowControlConfig::from_protocol_config(&ProtocolConfig::new(name)).unwrap();
        for config in [&config, &read] {
            let line = format!(
                "defaults {name} max_credits={} max_block_time={} min_threshold=0.2 min_credits={}",
                config.max_credits,
                config.max_block_time.as_millis(),
                config.min_credits
            );
            assert_eq!(line, vector(&format!("defaults {name}")));
        }
    }
}

macro_rules! scenarios {
    ($($name:ident = $body:expr;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            $body.await;
        }
    )*};
}

mod shared_loopback {
    use super::*;
    scenarios! {
        mfc_blocked_peer = blocked(false, To::All, false, false);
        mfc_blocked_self = blocked(false, To::All, true, false);
        ufc_blocked_peer = blocked(false, To::Peer, false, false);
        ufc_blocked_self = blocked(false, To::Own, true, false);
        mfc_unread_peer = blocked(false, To::All, false, true);
        ufc_unread_peer = blocked(false, To::Peer, false, true);
        mfc_unread_self = blocked(false, To::All, true, true);
        mfc_credit_requests = credit_requests(false, To::All);
        ufc_credit_requests = credit_requests(false, To::Peer);
        mfc_consumed_above = completes(false, To::All, true);
        ufc_consumed_above = completes(false, To::Peer, true);
        mfc_receiver_throws = completes(false, To::All, false);
        ufc_receiver_throws = completes(false, To::Peer, false);
        mfc_sender_closes = unblocked(false, To::All, true);
        ufc_sender_closes = unblocked(false, To::Peer, true);
        mfc_member_leaves = unblocked(false, To::All, false);
        ufc_member_leaves = unblocked(false, To::Peer, false);
        mfc_fragmented_peer = fragmented(false, To::All, false);
        mfc_fragmented_self = fragmented(false, To::All, true);
        ufc_fragmented_peer = fragmented(false, To::Peer, false);
        ufc_fragmented_self = fragmented(false, To::Own, true);
        mfc_discards_own = discards_own(false);
        reply_from_callback = replies(false, false);
        replies_from_both_callbacks = replies(false, true);
    }
}

mod tcp {
    use super::*;
    scenarios! {
        mfc_blocked_peer = blocked(true, To::All, false, false);
        mfc_blocked_self = blocked(true, To::All, true, false);
        ufc_blocked_peer = blocked(true, To::Peer, false, false);
        ufc_blocked_self = blocked(true, To::Own, true, false);
        mfc_unread_peer = blocked(true, To::All, false, true);
        ufc_unread_peer = blocked(true, To::Peer, false, true);
        mfc_unread_self = blocked(true, To::All, true, true);
        mfc_credit_requests = credit_requests(true, To::All);
        ufc_credit_requests = credit_requests(true, To::Peer);
        mfc_consumed_above = completes(true, To::All, true);
        ufc_consumed_above = completes(true, To::Peer, true);
        mfc_receiver_throws = completes(true, To::All, false);
        ufc_receiver_throws = completes(true, To::Peer, false);
        mfc_sender_closes = unblocked(true, To::All, true);
        ufc_sender_closes = unblocked(true, To::Peer, true);
        mfc_member_leaves = unblocked(true, To::All, false);
        ufc_member_leaves = unblocked(true, To::Peer, false);
        mfc_fragmented_peer = fragmented(true, To::All, false);
        mfc_fragmented_self = fragmented(true, To::All, true);
        ufc_fragmented_peer = fragmented(true, To::Peer, false);
        ufc_fragmented_self = fragmented(true, To::Own, true);
        mfc_discards_own = discards_own(true);
        reply_from_callback = replies(true, false);
        replies_from_both_callbacks = replies(true, true);
    }
}
