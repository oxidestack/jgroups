//! Upstream's UNICAST3 classes under `tests/junit-functional/`: `UNICAST_ConnectionTests`, the
//! `testSecondMessageReceivedFirst*` cases of `UNICAST_OOB_Test`, the batching and partition cases of
//! `UnicastUnitTest`, `UNICAST_ContentionTest`, `UNICAST_DropFirstAndLastTest`, `UNICAST_MessagesToSelfTest` and
//! `UNICAST_DroppedAckTest`.
//!
//! Every stack runs over `SHARED_LOOPBACK`, which always has NAKACK2 and GMS where upstream's has them or not, and the
//! test protocols upstream splices in are written as an application's [`Protocol`]s. A member's unicast to itself
//! passes no protocol here: it goes from `send` to the receiver.

mod nakack_support;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolContext};
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, UnicastHeader3};
use jgroups::wire::ids::PROT_ID_UNICAST3;
use jgroups::wire::message::{FLAG_OOB, Message, TRANSIENT_FLAG_DONT_LOOPBACK};
use nakack_support::*;

/// A cluster name of its own for each test: `SHARED_LOOPBACK` routes by name over the whole process.
fn cluster(test: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!("{test}-{}", NEXT.fetch_add(1, Ordering::SeqCst))
}

/// `Util.waitUntil` for what has to be asked of a channel.
macro_rules! eventually {
    ($seconds:expr, $what:expr, $done:expr) => {{
        let deadline = tokio::time::Instant::now() + Duration::from_secs($seconds);
        while !$done {
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

/// A stack of `SHARED_LOOPBACK`, discovery and `UNICAST3` with these attributes; the rest is defaulted.
fn stack(unicast: &str, more: &str) -> String {
    format!(
        "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>{more}<NAKACK2/><UNICAST3 {unicast}/>\
         <STABLE max_bytes=\"4000000\"/><GMS print_local_addr=\"false\" join_timeout=\"500\"/></config>"
    )
}

async fn pair(xml: &str, test: &str) -> (JChannel, JChannel) {
    let cluster = cluster(test);
    let a = channel(xml, "A").await;
    a.connect(&cluster).await.unwrap();
    let b = channel(xml, "B").await;
    b.connect(&cluster).await.unwrap();
    same_view(&[&a, &b]).await;
    (a, b)
}

async fn close(channels: &[&JChannel]) {
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}

async fn send(from: &JChannel, dest: &Address, n: u64) {
    from.send_message(numbered(Some(dest.clone()), n)).await.unwrap();
}

// ------------------------------------------- UNICAST_ConnectionTests -------------------------------------------

struct Connected {
    a: JChannel,
    b: JChannel,
    r1: Arc<Inbox>,
    r2: Arc<Inbox>,
    a_addr: Address,
    b_addr: Address,
}

impl Connected {
    async fn setup(unicast: &str) -> Connected {
        let (a, b) = pair(&stack(unicast, ""), "UNICAST_ConnectionTests").await;
        let (r1, r2) = (receiver(&a).await, receiver(&b).await);
        let (a_addr, b_addr) = (a.local_address().clone(), b.local_address().clone());
        Connected { a, b, r1, r2, a_addr, b_addr }
    }

    async fn close(self) {
        close(&[&self.a, &self.b]).await;
    }
}

/// `sendToEachOtherAndCheck`.
async fn send_to_each_other_and_check(t: &Connected, num: u64) {
    for i in 1..=num {
        send(&t.a, &t.b_addr, i).await;
        send(&t.b, &t.a_addr, i).await;
    }
    wait_until(5, "both lists", || t.r1.len() == num as usize && t.r2.len() == num as usize).await;
}

/// `sendAndCheck`.
async fn send_and_check(channel: &JChannel, dest: &Address, num: u64, receiver: &Inbox) {
    receiver.clear();
    for i in 1..=num {
        send(channel, dest, i).await;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while receiver.len() != num as usize && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(receiver.len(), num as usize, "list is {:?}", receiver.numbers());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn regular_message_reception() {
    let t = Connected::setup("").await;
    send_and_check(&t.a, &t.b_addr, 100, &t.r2).await;
    send_and_check(&t.b, &t.a_addr, 50, &t.r1).await;
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_channels_closing() {
    let t = Connected::setup("").await;
    send_to_each_other_and_check(&t, 10).await;
    t.a.unicast3().close_send_connection(&t.b_addr).await;
    t.a.unicast3().close_receive_connection(&t.b_addr).await;
    t.b.unicast3().close_send_connection(&t.a_addr).await;
    t.b.unicast3().close_receive_connection(&t.a_addr).await;
    t.r1.clear();
    t.r2.clear();
    send_to_each_other_and_check(&t, 10).await;
    t.close().await;
}

/// `removeConnection(u, target)`: `UNICAST3.closeConnection`.
async fn close_connection(ch: &JChannel, target: &Address) {
    ch.unicast3().close_send_connection(target).await;
    ch.unicast3().close_receive_connection(target).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closing_unilaterally() {
    let t = Connected::setup("").await;
    send_to_each_other_and_check(&t, 10).await;
    close_connection(&t.a, &t.b_addr).await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b_closing_unilaterally() {
    let t = Connected::setup("").await;
    send_to_each_other_and_check(&t, 10).await;
    close_connection(&t.b, &t.a_addr).await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b_removing_unilaterally() {
    let t = Connected::setup("").await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    t.b.unicast3().remove_receive_connection(&t.a_addr).await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closing_unilaterally_but_losing_first_message() {
    let t = Connected::setup("").await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    close_connection(&t.a, &t.b_addr).await;
    // `Drop`: the next message A sends to one member is lost
    let drop_next = Arc::new(AtomicBool::new(true));
    let flag = drop_next.clone();
    splice(&t.a, "Drop", Position::Below, "UNICAST3", move |_| {
        let flag = flag.clone();
        DropDown(move |msg: &Message| msg.dest.is_some() && flag.swap(false, Ordering::SeqCst))
    })
    .await;
    send_and_check(&t.a, &t.b_addr, 10, &t.r2).await;
    assert!(!drop_next.load(Ordering::SeqCst), "nothing was dropped");
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn multiple_concurrent_resets() {
    const NUM: usize = 10;
    let t = Connected::setup("").await;
    send_and_check(&t.a, &t.b_addr, 1, &t.r2).await;
    close_connection(&t.a, &t.b_addr).await;
    t.r2.clear();

    let ucast = t.b.unicast3();
    let barrier = Arc::new(tokio::sync::Barrier::new(NUM));
    let tasks: Vec<_> = (1..=NUM as u64)
        .map(|i| {
            let mut msg = numbered(Some(t.b_addr.clone()), i);
            msg.src = Some(t.a_addr.clone());
            msg.put_header(PROT_ID_UNICAST3, HeaderValue::Unicast(UnicastHeader3::create_data_header(1, 2, true)));
            let (ucast, barrier, from) = (ucast.clone(), barrier.clone(), t.a_addr.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                assert!(ucast.up_message(from, msg).await.is_none());
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    // called directly, UNICAST3 has nobody take what it made ready
    let ready = ucast.drain_ready().await.len();
    let list = t.r2.numbers();
    assert_eq!(ready + list.len(), 1, "list must have 1 element: {ready} ready, {list:?}");
    t.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_to_non_existing_member() {
    let t = Connected::setup("max_retransmit_time=\"5000\"").await;
    let target = Address::random_uuid();
    t.a.send_message(numbered(Some(target.clone()), 1)).await.unwrap();
    let ucast = t.a.unicast3();
    assert!(ucast.has_send_connection_to(&target).await);
    eventually!(10, "the connection to close", !ucast.has_send_connection_to(&target).await);
    t.close().await;
}

// --------------------------------------------- UNICAST_OOB_Test ---------------------------------------------

const XMIT_INTERVAL: u64 = 500;

/// `REVERSE`: holds the first `NUM` messages of `from` that come up and passes them on in the opposite order, one at a
/// time or, for `MAKE_BATCH`, as one batch.
struct Reverse {
    context: ProtocolContext,
    from: Address,
    batch: bool,
    held: Mutex<Vec<(Address, Message)>>,
    released: Mutex<Vec<(Address, Message)>>,
    done: AtomicBool,
}

impl Protocol for Reverse {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        const NUM: usize = 5;
        let matches = msg.dest.is_some() && msg.src.as_ref() == Some(&self.from) && (msg.flags == 0 || msg.is_flag_set(FLAG_OOB));
        if !matches || self.done.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Some((sender, msg))));
        }
        let mut held = self.held.lock().unwrap();
        held.push((sender, msg));
        if held.len() == NUM {
            self.done.store(true, Ordering::SeqCst);
            held.reverse();
            if self.batch {
                // what is drained after a pass goes on up together
                self.released.lock().unwrap().append(&mut held);
            } else {
                for (_, msg) in held.drain(..) {
                    self.context.up(msg);
                }
            }
        }
        Box::pin(std::future::ready(None))
    }

    fn drain_ready<'a>(&'a self) -> BoxFuture<'a, Vec<(Address, Message)>> {
        let released = std::mem::take(&mut *self.released.lock().unwrap());
        Box::pin(std::future::ready(released))
    }
}

async fn second_message_received_first(oob: bool, use_batches: bool) {
    let xml = stack(&format!("xmit_interval=\"{XMIT_INTERVAL}\""), "");
    let (a, b) = pair(&xml, "UNICAST_OOB_Test").await;
    let (dest, src) = (a.local_address().clone(), b.local_address().clone());
    let (u_a, u_b) = (a.unicast3(), b.unicast3());
    // The join's own unicasts are acknowledged first: one still unacknowledged when a connection is removed is
    // retransmitted on request, and its first-message flag makes the receiver replace the new connection's window with
    // it, which delivers the new messages twice.
    eventually!(10, "the join's unicasts to be acknowledged", u_a.num_unacked_messages().await + u_b.num_unacked_messages().await == 0);
    u_a.remove_receive_connection(&src).await;
    u_a.remove_send_connection(&src).await;
    u_b.remove_receive_connection(&dest).await;
    u_b.remove_send_connection(&dest).await;

    let from = src.clone();
    splice(&a, "REVERSE", Position::Below, "UNICAST3", move |context| Reverse {
        context,
        from: from.clone(),
        batch: use_batches,
        held: Mutex::default(),
        released: Mutex::default(),
        done: AtomicBool::new(false),
    })
    .await;
    let r = receiver(&a).await;

    let start = tokio::time::Instant::now();
    for i in 1..=5 {
        let mut msg = numbered(Some(dest.clone()), i);
        if oob {
            msg.set_flag(FLAG_OOB);
        }
        b.send_message(msg).await.unwrap();
    }
    wait_until(10, "five messages", || r.len() == 5).await;
    let time = start.elapsed();
    assert!(time < Duration::from_millis(XMIT_INTERVAL * 2), "{:?} took {time:?}", r.numbers());
    close(&[&a, &b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_message_received_first_regular() {
    second_message_received_first(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_message_received_first_regular_batched() {
    second_message_received_first(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_message_received_first_oob() {
    second_message_received_first(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_message_received_first_oob_batched() {
    second_message_received_first(true, true).await;
}

// ---------------------------------------------- UnicastUnitTest ----------------------------------------------

/// `MAKE_BATCH` with `unicasts(true)` and `sleepTime(100)`, directly under `UNICAST3`: what came up within 100 ms goes
/// on as one batch. The release is a message raised below it, which it swallows.
struct Batcher {
    tap: Arc<Tap>,
    held: Arc<Mutex<Vec<(Address, Message)>>>,
    due: Arc<AtomicBool>,
}

const RELEASE: u64 = u64::MAX - 1;

/// Below [`Batcher`], to raise its release from.
struct Tap(ProtocolContext);

impl Protocol for Tap {}

impl Protocol for Batcher {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        if msg.dest.is_none() {
            return Box::pin(std::future::ready(Some((sender, msg))));
        }
        if number(&msg) == RELEASE {
            self.due.store(true, Ordering::SeqCst);
            return Box::pin(std::future::ready(None));
        }
        let mut held = self.held.lock().unwrap();
        held.push((sender, msg));
        if held.len() == 1 {
            let (tap, dest) = (self.tap.clone(), held[0].1.dest.clone());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                tap.0.up(numbered(dest, RELEASE));
            });
        }
        Box::pin(std::future::ready(None))
    }

    fn drain_ready<'a>(&'a self) -> BoxFuture<'a, Vec<(Address, Message)>> {
        let out = if self.due.swap(false, Ordering::SeqCst) { std::mem::take(&mut *self.held.lock().unwrap()) } else { Vec::new() };
        Box::pin(std::future::ready(out))
    }
}

/// `create(name, use_batching, mcast_addr)`.
async fn unit_channel(name: &str, use_batching: bool) -> JChannel {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
        <MERGE3 min_interval=\"500\" max_interval=\"3000\" check_interval=\"4000\"/>\
        <FD_ALL3 timeout=\"2000\" interval=\"500\"/><NAKACK2/><UNICAST3/><STABLE/>\
        <GMS print_local_addr=\"false\" join_timeout=\"1000\"/><FRAG2 frag_size=\"8000\"/></config>";
    let ch = channel(xml, name).await;
    if use_batching {
        let tap = splice(&ch, "TAP", Position::Below, "UNICAST3", Tap).await;
        splice(&ch, "MAKE_BATCH", Position::Below, "UNICAST3", move |_| Batcher {
            tap: tap.clone(),
            held: Arc::default(),
            due: Arc::default(),
        })
        .await;
    }
    ch
}

async fn unit_pair(use_batching: bool) -> (JChannel, JChannel) {
    let cluster = cluster("UnicastUnitTest");
    let (a, b) = (unit_channel("A", use_batching).await, unit_channel("B", use_batching).await);
    a.connect(&cluster).await.unwrap();
    b.connect(&cluster).await.unwrap();
    same_view(&[&a, &b]).await;
    (a, b)
}

/// `send(ch, msgs)` then `checkReception(receiver, false, expected)`: message `i` carries `i`.
async fn send_and_check_reception(from: &JChannel, receiver: &Inbox, flags: &[(bool, bool)], dest: &Address, expected: &[u64]) {
    for (i, &(oob, dont_loopback)) in (1..).zip(flags) {
        let mut msg = numbered(Some(dest.clone()), i);
        if oob {
            msg.set_flag(FLAG_OOB);
        }
        if dont_loopback {
            msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;
        }
        from.send_message(msg).await.unwrap();
    }
    wait_until(5, "the messages", || receiver.len() == expected.len()).await;
    let mut received = receiver.numbers();
    received.sort_unstable();
    assert_eq!(received, expected, "received in the order {:?}", receiver.numbers());
}

const REG: (bool, bool) = (false, false);
const OOB: (bool, bool) = (true, false);
const NOLOOP: (bool, bool) = (false, true);
const OOB_NOLOOP: (bool, bool) = (true, true);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_to_other_batching() {
    let (a, b) = unit_pair(true).await;
    let dest = b.local_address().clone();
    let r = receiver(&b).await;
    send_and_check_reception(&a, &r, &[REG, REG, OOB, NOLOOP, REG], &dest, &[1, 2, 3, 4, 5]).await;
    close(&[&a, &b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_to_self_batching() {
    let (a, b) = unit_pair(true).await;
    let dest = a.local_address().clone();
    let r = receiver(&a).await;
    let msgs = [REG, REG, OOB, NOLOOP, REG, NOLOOP, NOLOOP, REG, REG];
    send_and_check_reception(&a, &r, &msgs, &dest, &[1, 2, 3, 5, 8, 9]).await;
    close(&[&a, &b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_to_self2_batching() {
    let (a, b) = unit_pair(true).await;
    let dest = a.local_address().clone();
    let r = receiver(&a).await;
    let msgs = [OOB_NOLOOP, OOB, OOB_NOLOOP, OOB_NOLOOP, OOB, OOB, OOB_NOLOOP, OOB_NOLOOP, OOB_NOLOOP, REG, OOB_NOLOOP];
    send_and_check_reception(&a, &r, &msgs, &dest, &[2, 5, 6, 10]).await;
    close(&[&a, &b]).await;
}

/// Upstream prints the views and asserts nothing; the views it waits for are asserted here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition() {
    let (a, b) = unit_pair(false).await;
    for ch in [&a, &b] {
        ch.discard().unwrap().discard_all(true);
    }
    eventually!(30, "views of one", a.view().await.is_some_and(|v| v.size() == 1) && b.view().await.is_some_and(|v| v.size() == 1));
    for ch in [&a, &b] {
        ch.discard().unwrap().discard_all(false);
    }
    eventually!(60, "the merge", a.view().await.is_some_and(|v| v.size() == 2) && b.view().await.is_some_and(|v| v.size() == 2));
    close(&[&a, &b]).await;
}

// ------------------------------------------ UNICAST_ContentionTest ------------------------------------------

/// A `Receiver` that only counts.
#[derive(Default)]
struct Counter(AtomicUsize);

impl UpHandler for Counter {
    fn up<'a>(&'a self, _sender: Address, _msg: Message) -> BoxFuture<'a, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

async fn contention_pair() -> (Arc<JChannel>, Arc<JChannel>, Arc<Counter>, Arc<Counter>) {
    let xml = stack("xmit_interval=\"500\"", "");
    let cluster = cluster("testSimpleMessageReception");
    let (a, b) = (channel(&xml, "A").await, channel(&xml, "B").await);
    let (r1, r2) = (Arc::new(Counter::default()), Arc::new(Counter::default()));
    a.set_up_handler(Some(r1.clone())).await;
    b.set_up_handler(Some(r2.clone())).await;
    a.connect(&cluster).await.unwrap();
    b.connect(&cluster).await.unwrap();
    (Arc::new(a), Arc::new(b), r1, r2)
}

async fn counts(r1: &Counter, r2: &Counter, expected: usize, seconds: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let get = || (r1.0.load(Ordering::SeqCst), r2.0.load(Ordering::SeqCst));
    while get() != (expected, expected) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(get(), (expected, expected));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simple_message_reception() {
    const NUM: usize = 100;
    let (a, b, r1, r2) = contention_pair().await;
    let (c1, c2) = (a.local_address().clone(), b.local_address().clone());
    for i in 1..=NUM as u64 {
        send(&a, &c1, i).await;
        send(&a, &c2, i).await;
        send(&b, &c2, i).await;
        send(&b, &c1, i).await;
    }
    counts(&r1, &r2, NUM * 2, 5).await;
    close(&[&a, &b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn message_reception_under_high_load() {
    const NUM_THREADS: usize = 100;
    const NUM_MSGS: usize = 100;
    let (a, b, r1, r2) = contention_pair().await;
    let (c1, c2) = (a.local_address().clone(), b.local_address().clone());
    let latch = Arc::new(tokio::sync::Barrier::new(2 * NUM_THREADS));
    let senders: Vec<_> = [(&a, c2), (&b, c1)]
        .into_iter()
        .flat_map(|(ch, dest)| std::iter::repeat_n((ch.clone(), dest), NUM_THREADS))
        .map(|(ch, dest)| {
            let latch = latch.clone();
            tokio::spawn(async move {
                latch.wait().await;
                for _ in 0..NUM_MSGS {
                    ch.send_message(Message::bytes(Some(dest.clone()), vec![0; 1000])).await.unwrap();
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.unwrap();
    }
    counts(&r1, &r2, NUM_THREADS * NUM_MSGS, 40).await;
    close(&[&a, &b]).await;
}

// --------------------------------------- UNICAST_DropFirstAndLastTest ---------------------------------------

async fn drop_pair() -> (JChannel, JChannel, Arc<Inbox>) {
    let xml = stack("xmit_interval=\"500\"", "");
    let cluster = cluster("UNICAST_DropFirstAndLastTest");
    let a = channel(&xml, "A").await;
    a.connect(&cluster).await.unwrap();
    let b = channel(&xml, "B").await;
    let rb = receiver(&b).await;
    b.connect(&cluster).await.unwrap();
    same_view(&[&a, &b]).await;
    (a, b, rb)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_message_dropped() {
    let (a, b, rb) = drop_pair().await;
    let dest = b.local_address().clone();
    for i in 1..=5 {
        if i == 5 {
            a.discard().unwrap().drop_down_unicasts(1);
        }
        send(&a, &dest, i).await;
    }
    wait_until(10, "five messages", || rb.len() == 5).await;
    close(&[&a, &b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_message_dropped() {
    let (a, b, rb) = drop_pair().await;
    for ch in [&a, &b] {
        ch.unicast3().remove_all_connections().await;
    }
    a.discard().unwrap().drop_down_unicasts(1);
    send(&a, &b.local_address(), 1).await;
    // upstream waits up to 500 s
    wait_until(500, "the message", || rb.len() == 1).await;
    close(&[&a, &b]).await;
}

// ------------------------------------------- UNICAST_DroppedAckTest -------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_endless_xmits() {
    let xml = stack("xmit_interval=\"500\"", "<MERGE3 max_interval=\"3000\" min_interval=\"1000\"/>");
    let (a, b) = pair(&xml, "UNICAST_DroppedAckTest").await;
    a.discard().unwrap().drop_down_unicasts(5); // the next 5 ACKs
    for i in 1..=5 {
        send(&b, &a.local_address(), i).await;
    }
    let ub = b.unicast3();
    assert!(ub.num_unacked_messages().await > 0, "nothing was sent that could be unacknowledged");
    eventually!(10, "B's messages to be acknowledged", ub.num_unacked_messages().await == 0);
    close(&[&a, &b]).await;
}

// ---------------------------------------- UNICAST_MessagesToSelfTest ----------------------------------------

/// The seqno at the start of each message's payload.
#[derive(Default)]
struct Seqnos(Mutex<Vec<u64>>);

impl UpHandler for Seqnos {
    fn up<'a>(&'a self, _sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        self.0.lock().unwrap().push(u64::from_be_bytes(payload(&msg)[..8].try_into().unwrap()));
        Box::pin(std::future::ready(()))
    }
}

async fn messages_to_self(discard: bool) {
    const SIZE: usize = 1000;
    const NUM_MSGS: u64 = 10_000;
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/>\
        <STABLE max_bytes=\"50000\"/><GMS print_local_addr=\"false\" join_timeout=\"500\"/></config>";
    let ch = channel(xml, "A").await;
    if discard {
        ch.discard().unwrap().set_down_discard_rate(0.1);
    }
    ch.connect(&cluster("UNICAST_Test.testReceptionOfAllMessages")).await.unwrap();
    let a1 = ch.local_address().clone();
    let r = Arc::new(Seqnos::default());
    ch.set_up_handler(Some(r.clone())).await;
    for i in 1..=NUM_MSGS {
        let mut payload = vec![0; SIZE];
        payload[..8].copy_from_slice(&i.to_be_bytes());
        ch.send_message(Message::bytes(Some(a1.clone()), payload)).await.unwrap();
    }
    wait_until(20, "every message", || r.0.lock().unwrap().len() >= NUM_MSGS as usize).await;
    // `MyReceiver`: 1 to NUM_MSGS in order
    let list = r.0.lock().unwrap().clone();
    assert_eq!(list.len(), NUM_MSGS as usize);
    assert!(list.into_iter().eq(1..=NUM_MSGS), "out of order");
    ch.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reception_of_all_messages() {
    messages_to_self(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reception_of_all_messages_with_discard() {
    messages_to_self(true).await;
}
