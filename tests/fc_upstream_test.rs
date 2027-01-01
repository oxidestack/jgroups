//! Upstream's flow control tests that connect channels: `FlowControlUnitTest`, `UFC_Test` and `FCTest` of JGroups
//! 5.3.16. A thread blocked in `JChannel.send` is here a send that has not returned, counted by
//! `Ufc::num_waiting_to` or `Mfc::num_waiting`; upstream's `RpcDispatcher` calls are plain messages.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::stack::BoxFuture;
use jgroups::wire::address::Address;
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

    let threads = senders(&a, Some(c.local_address()), 10, 1000);
    let ufc = a.ufc().unwrap();
    wait_until("ten senders waiting", async || ufc.num_waiting_to(c.local_address()).await == 10).await;
    assert!(threads.iter().all(|t| !t.is_finished()));

    a.close().await;
    terminated(threads).await;

    install_view_without(&[&b, &d]).await;
    for channel in [&d, &c, &b] {
        channel.close().await;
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
        self.0.fetch_add(1, Ordering::Relaxed);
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
    wait_until("all messages received", async || received.load(Ordering::Relaxed) >= NUM_MSGS).await;
    ch.close().await;
}
