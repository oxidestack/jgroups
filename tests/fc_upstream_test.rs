//! Upstream's flow control tests that connect channels: `FlowControlUnitTest`, `UFC_Test`, `MFC_Test` and `FCTest` of JGroups
//! 5.3.16. Their `UFC_NB` and `MFC_NB` rows are not run. A thread blocked in `JChannel.send` is here a send that has not returned, counted by
//! `Ufc::num_waiting_to` or `Mfc::num_waiting`; upstream's `RpcDispatcher` calls are plain messages.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolClass};
use jgroups::wire::address::Address;
use jgroups::wire::header::{FC_REPLENISH, HeaderValue, NAKACK_MSG};
use jgroups::wire::ids::{PROT_ID_MFC, PROT_ID_NAKACK2};
use jgroups::wire::message::{FLAG_OOB, Message, Payload, TRANSIENT_FLAG_DONT_LOOPBACK};
use jgroups::wire::view::View;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// `Util.waitUntil`'s limit in these tests.
const WAIT: Duration = Duration::from_secs(10);

/// `Util.waitUntil`.
async fn wait_until(what: &str, done: impl AsyncFn() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {what}"));
}

/// A connected channel of `SHARED_LOOPBACK` with `above_gms` on top of the protocols `Util.getTestStack` has.
async fn channel(cluster: &str, name: &str, above_gms: &str) -> Arc<JChannel> {
    let xml = format!(
        "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/>\
         <pbcast.GMS join_timeout=\"1000\"/>{above_gms}</config>"
    );
    let channel = Arc::new(JChannel::new(&xml).await.unwrap());
    channel.set_name(name).await;
    tokio::time::timeout(WAIT, channel.connect(cluster)).await.unwrap().unwrap();
    channel
}

/// `Util.waitUntilAllChannelsHaveSameView`.
async fn same_view(channels: &[&Arc<JChannel>]) {
    wait_until("one view of all", async || {
        let mut views = Vec::new();
        for c in channels {
            views.push(c.view().await);
        }
        views.iter().all(|v| *v == views[0] && v.as_ref().is_some_and(|v| v.size() == channels.len()))
    })
    .await;
}

/// `GMS.installView` of the view after `a`'s with these members, in each of them.
async fn install_view_without(members: &[&Arc<JChannel>]) {
    let coord = members[0].local_address().clone();
    let id = members[0].view().await.unwrap().view_id.id + 1;
    let view = View::create(coord, id, members.iter().map(|c| c.local_address().clone()).collect());
    for c in members {
        c.gms().install_view(view.clone(), None).await;
    }
}

/// `count` threads, each sending one message of `size` bytes.
fn senders(channel: &Arc<JChannel>, dest: Option<&Address>, count: usize, size: usize) -> Vec<JoinHandle<()>> {
    (0..count)
        .map(|_| {
            let (channel, dest) = (channel.clone(), dest.cloned());
            // upstream's `send` prints what a closed channel throws and goes on
            tokio::spawn(async move { drop(channel.send(dest, vec![0; size]).await) })
        })
        .collect()
}

async fn terminated(threads: Vec<JoinHandle<()>>) {
    for thread in threads {
        tokio::time::timeout(WAIT, thread).await.expect("a sender is still blocked").unwrap();
    }
}

// -------------------------------------------------- UFC_Test --------------------------------------------------

/// `UFC_Test.inject`: `UFC` with `max_credits` of 100 above `GMS`.
const UFC_100: &str = "<UFC max_credits=\"100\" max_block_time=\"60000\"/><FRAG2 frag_size=\"8000\"/>";

/// A blocks threads on sending messages to C. When A is stopped, the threads should unblock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ufc_blocking_and_stop() {
    let a = channel("UFC_Test", "A", UFC_100).await;
    let b = channel("UFC_Test", "B", UFC_100).await;
    // C has no UFC, it sends no credits: A's threads sending to it block
    let c = channel("UFC_Test", "C", "<FRAG2 frag_size=\"8000\"/>").await;
    let d = channel("UFC_Test", "D", UFC_100).await;
    same_view(&[&a, &b, &c, &d]).await;

    let threads = senders(&a, Some(&c.local_address()), 10, 1000);
    let ufc = a.ufc().unwrap();
    wait_until("ten senders waiting", async || ufc.num_waiting_to(&c.local_address()).await == 10).await;
    assert!(threads.iter().all(|t| !t.is_finished()));

    a.close().await;
    terminated(threads).await;

    install_view_without(&[&b, &d]).await;
    for channel in [&d, &c, &b] {
        channel.close().await;
    }
}

// -------------------------------------------------- MFC_Test --------------------------------------------------

/// `MFC_Test.inject`: `MFC` with `max_credits` of 10,000 above `GMS`.
const MFC_10000: &str = "<MFC max_credits=\"10000\" max_block_time=\"60000\"/><FRAG2 frag_size=\"8000\"/>";

/// A blocks threads on sending messages to C. When A is stopped, the threads should unblock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mfc_blocking_and_stop() {
    let a = channel("MFC_Test", "A", MFC_10000).await;
    let b = channel("MFC_Test", "B", MFC_10000).await;
    // C has no MFC, it sends no credits: A's threads sending to it block
    let c = channel("MFC_Test", "C", "<FRAG2 frag_size=\"8000\"/>").await;
    let d = channel("MFC_Test", "D", MFC_10000).await;
    same_view(&[&a, &b, &c, &d]).await;

    // uses up the 10,000 initial credits, so the next threads block on C
    for ch in [&a, &b, &d] {
        ch.send(None, vec![0; 9950]).await.unwrap();
    }
    let threads = senders(&a, None, 10, 1000);
    let mfc = a.mfc().unwrap();
    wait_until("ten senders waiting", async || mfc.num_waiting() == 10).await;
    assert!(threads.iter().all(|t| !t.is_finished()));

    a.close().await;
    terminated(threads).await;

    install_view_without(&[&b, &d]).await;
    for channel in [&d, &c, &b] {
        channel.close().await;
    }
}

const NUM_SWITCHED: usize = 1000;
/// A little over 1,000 bytes, as upstream's `ObjectMessage` of a `byte[1000]` counts, so that 1,000 of them are more
/// than the credits there are.
const SWITCHED_SIZE: usize = 1005;

/// `DROP` with the two down filters of `testSwitchDiscardingMessages`.
struct Drop1000(AtomicBool);

impl Protocol for Drop1000 {
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        let under_1000 = matches!(msg.get_header(PROT_ID_NAKACK2),
            Some(HeaderValue::NakAck(h)) if h.kind == NAKACK_MSG && h.seqno < NUM_SWITCHED as i64 - 10);
        let credit_rsp = matches!(msg.get_header(PROT_ID_MFC), Some(HeaderValue::Fc(h)) if h.kind == FC_REPLENISH);
        let drop = self.0.load(Ordering::SeqCst) && (under_1000 || credit_rsp);
        Box::pin(std::future::ready((!drop).then_some(msg)))
    }
}

/// `MFC` below `NAKACK2`: every member sends 1,000 messages and blocks, a switch drops messages 1 to 989 and every
/// credit response; once it is back to normal, a `CREDIT_REQUEST` gets the credits and all messages arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn switch_discarding_messages() {
    let xml = format!(
        "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><MFC max_credits=\"{}\" max_block_time=\"2000\"/><pbcast.NAKACK2/>\
         <UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"1000\"/><FRAG2 frag_size=\"8000\"/></config>",
        NUM_SWITCHED * 1000
    );
    let mut channels = Vec::new();
    let mut counts = Vec::new();
    for _ in 0..4 {
        let ch = Arc::new(JChannel::new(&xml).await.unwrap());
        tokio::time::timeout(WAIT, ch.connect("MFC_Test switch")).await.unwrap().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        ch.set_up_handler(Some(Arc::new(Count(count.clone())))).await;
        channels.push(ch);
        counts.push(count);
    }
    same_view(&[&channels[0], &channels[1], &channels[2], &channels[3]]).await;

    let mut switches = Vec::new();
    for ch in &channels {
        let switch = Arc::new(Drop1000(AtomicBool::new(true)));
        let class = ProtocolClass::instance("org.example.DROP", switch.clone());
        ch.stack().insert(class, Position::Above, "SHARED_LOOPBACK").await.unwrap();
        switches.push(switch);
    }

    let all = counts.clone();
    let waiting: Vec<_> = channels.iter().map(|c| c.mfc().unwrap()).collect();
    // removes the switch once a sender blocks for want of credits, as one of the sends below will
    let remover = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            while waiting.iter().all(|m| m.num_waiting() == 0) && all.iter().any(|c| c.load(Ordering::SeqCst) < NUM_SWITCHED * 4) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        for switch in switches {
            switch.0.store(false, Ordering::SeqCst);
        }
    });

    tokio::time::timeout(Duration::from_secs(60), async {
        for _ in 0..NUM_SWITCHED {
            for ch in &channels {
                ch.send(None, vec![0; SWITCHED_SIZE]).await.unwrap();
            }
        }
    })
    .await
    .expect("a sender stalled");
    remover.await.unwrap();

    wait_until("every member has every message", async || counts.iter().all(|c| c.load(Ordering::SeqCst) >= NUM_SWITCHED * 4)).await;
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}

// -------------------------------------------- FlowControlUnitTest ---------------------------------------------

const MAX_CREDITS: i64 = 10_000;
/// What the payload's first byte says a message is.
const FORWARD_ALL: u8 = 1;
const FORWARD_ONE: u8 = 2;
const RECEIVE: u8 = 3;
const RECEIVED: u8 = 4;
const FORWARDED: u8 = 5;

/// The callbacks of `FlowControlUnitTest`: `forward` and `receive`, and what came back.
struct Rpc {
    channel: OnceLock<Weak<JChannel>>,
    received: AtomicUsize,
    /// The answers to `receive`: who from and how many bytes.
    responses: mpsc::UnboundedSender<(Address, usize)>,
    pending: Mutex<Option<mpsc::UnboundedReceiver<(Address, usize)>>>,
    forwarded: mpsc::UnboundedSender<()>,
}

struct Handler(Arc<Rpc>);

fn oob(dest: Option<Address>, payload: Vec<u8>) -> Message {
    let mut msg = Message::bytes(dest, payload);
    msg.set_flag(FLAG_OOB);
    msg
}

impl UpHandler for Handler {
    fn up<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let rpc = &self.0;
            let Payload::Bytes { array: Some(array), offset, length } = msg.payload else { return };
            let bytes = &array[offset..offset + length];
            let channel = rpc.channel.get().and_then(Weak::upgrade).unwrap();
            match bytes[0] {
                // `forward`: calls `receive` with this many bytes and waits for every answer
                kind @ (FORWARD_ALL | FORWARD_ONE) => {
                    let num_bytes = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
                    let (dest, expected) = if kind == FORWARD_ALL { (None, 2) } else { (Some(sender.clone()), 1) };
                    let mut buffer = vec![0; num_bytes];
                    buffer[0] = RECEIVE;
                    let mut pending = rpc.pending.lock().unwrap().take().unwrap();
                    channel.send_message(oob(dest, buffer)).await.unwrap();
                    let mut from = Vec::new();
                    for _ in 0..expected {
                        let (responder, actual) = tokio::time::timeout(Duration::from_secs(5), pending.recv())
                            .await
                            .expect("a response was not received")
                            .unwrap();
                        assert_eq!(actual, num_bytes);
                        assert!(!from.contains(&responder));
                        from.push(responder);
                    }
                    *rpc.pending.lock().unwrap() = Some(pending);
                    channel.send_message(oob(Some(sender), vec![FORWARDED])).await.unwrap();
                }
                RECEIVE => {
                    rpc.received.fetch_add(1, Ordering::SeqCst);
                    let mut answer = vec![RECEIVED];
                    answer.extend_from_slice(&(length as u32).to_be_bytes());
                    channel.send_message(oob(Some(sender), answer)).await.unwrap();
                }
                RECEIVED => drop(rpc.responses.send((sender, u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize))),
                _ => drop(rpc.forwarded.send(())),
            }
        })
    }
}

struct Node {
    channel: Arc<JChannel>,
    forwarded: mpsc::UnboundedReceiver<()>,
}

/// `FlowControlUnitTest.create`: `UFC`, `MFC` and `FRAG2`.
async fn node(cluster: &str, name: &str) -> Node {
    let fc = format!("max_credits=\"{MAX_CREDITS}\" min_threshold=\"0.2\"");
    let channel = channel(cluster, name, &format!("<UFC {fc}/><MFC {fc}/><FRAG2 frag_size=\"1500\"/>")).await;
    let (responses, pending) = mpsc::unbounded_channel();
    let (forwarded, forwarded_rx) = mpsc::unbounded_channel();
    let rpc = Arc::new(Rpc { channel: OnceLock::new(), received: AtomicUsize::new(0), responses, pending: Mutex::new(Some(pending)), forwarded });
    rpc.channel.set(Arc::downgrade(&channel)).unwrap();
    channel.set_up_handler(Some(Arc::new(Handler(rpc)))).await;
    Node { channel, forwarded: forwarded_rx }
}

/// `FlowControlUnitTest.invoke`: B calls `A.forward`, which calls `receive` with 20% more than `max_credits`.
async fn invoke(multicast: bool) {
    let cluster = if multicast { "FlowControlUnitTest multicast" } else { "FlowControlUnitTest unicast" };
    let a = node(cluster, "A").await;
    let mut b = node(cluster, "B").await;
    same_view(&[&a.channel, &b.channel]).await;

    let mut call = vec![if multicast { FORWARD_ALL } else { FORWARD_ONE }];
    call.extend_from_slice(&((MAX_CREDITS * 12 / 10) as u32).to_be_bytes());
    b.channel.send(Some(a.channel.local_address().clone()), call).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), b.forwarded.recv()).await.expect("forward did not return");

    b.channel.close().await;
    a.channel.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicast_blocking() {
    invoke(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multicast_blocking() {
    invoke(true).await;
}

/// A sends half of `max_credits` to itself; the credits are adjusted, or with `DONT_LOOPBACK` stay as they were.
async fn unicast_to_self_of(cluster: &str, dont_loopback: bool) {
    let a = node(cluster, "A").await;
    let b = node(cluster, "B").await;
    same_view(&[&a.channel, &b.channel]).await;
    let own = a.channel.local_address().clone();
    let ufc = a.channel.ufc().unwrap();
    let before = (ufc.sender_credits_for(&own).await, ufc.receiver_credits_for(&own).await);

    let mut buffer = vec![0; MAX_CREDITS as usize / 2];
    buffer[0] = RECEIVE;
    let mut msg = Message::bytes(Some(own.clone()), buffer);
    if dont_loopback {
        msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;
    }
    a.channel.send_message(msg).await.unwrap();
    if dont_loopback {
        assert_eq!((ufc.sender_credits_for(&own).await, ufc.receiver_credits_for(&own).await), before);
    } else {
        wait_until("the credits used", async || {
            ufc.sender_credits_for(&own).await <= before.0 / 2 && ufc.receiver_credits_for(&own).await <= before.1 / 2
        })
        .await;
    }

    b.channel.close().await;
    a.channel.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicast_to_self() {
    unicast_to_self_of("FlowControlUnitTest self", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicast_to_self_with_dont_loopback() {
    unicast_to_self_of("FlowControlUnitTest self, not looped back", true).await;
}

// --------------------------------------------------- FCTest ---------------------------------------------------

const SIZE: usize = 1000;
const NUM_MSGS: usize = 100_000;

struct Count(Arc<AtomicUsize>);

impl UpHandler for Count {
    fn up<'a>(&'a self, _sender: Address, _msg: Message) -> BoxFuture<'a, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reception_of_all_messages() {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><pbcast.NAKACK2 use_mcast_xmit=\"false\"/><UNICAST3/>\
               <pbcast.STABLE max_bytes=\"50000\"/><pbcast.GMS print_local_addr=\"false\"/>\
               <MFC min_credits=\"1000\" max_credits=\"10000\" max_block_time=\"1000\"/><FRAG2 frag_size=\"800\"/></config>";
    let ch = JChannel::new(xml).await.unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    ch.connect("FCTest").await.unwrap();
    ch.set_up_handler(Some(Arc::new(Count(received.clone())))).await;
    for _ in 0..NUM_MSGS {
        ch.send(None, vec![b'0'; SIZE]).await.unwrap();
    }
    wait_until("all messages received", async || received.load(Ordering::SeqCst) >= NUM_MSGS).await;
    ch.close().await;
}
