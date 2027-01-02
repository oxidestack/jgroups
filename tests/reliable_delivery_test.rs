//! `DiscardTest`, `LastMessageDroppedTest` (`tests/junit/org/jgroups/tests/`), `OrderingTest`
//! (`tests/junit-functional/org/jgroups/tests/`) and `NAKACK_RetransmitTest`
//! (`tests/junit-functional/org/jgroups/protocols/`): NAKACK2 and STABLE recover what a network loses or reorders.
//! Over `SHARED_LOOPBACK`, whose `DISCARD` (`JChannel::discard`) sits where upstream's tests insert theirs.

mod nakack_support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolContext};
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, NAKACK_XMIT_RSP};
use jgroups::wire::ids::PROT_ID_NAKACK2;
use jgroups::wire::message::Message;
use nakack_support::*;

// ------------------------------- DiscardTest -------------------------------

async fn lossless_reception(cluster: &str, discard: bool) {
    const NUM_MSGS: usize = 10_000;
    let a = channel(STACK, "A").await;
    let b = channel(STACK, "B").await;
    let ra = receiver(&a).await;
    let rb = receiver(&b).await;
    a.connect(cluster).await.unwrap();
    b.connect(cluster).await.unwrap();
    same_view(&[&a, &b]).await;
    if discard {
        for ch in [&a, &b] {
            ch.discard().unwrap().set_down_discard_rate(0.1);
        }
    }
    for _ in 0..NUM_MSGS {
        a.send(None, vec![b'x'; 1000]).await.unwrap();
    }
    wait_until(30, "all messages on both members", || ra.len() >= NUM_MSGS && rb.len() >= NUM_MSGS).await;
    assert_eq!((ra.len(), rb.len()), (NUM_MSGS, NUM_MSGS));
    assert_eq!(a.discard().unwrap().num_down() > 0, discard);
    b.close().await;
    a.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_properties() {
    lossless_reception("DiscardTest-discard", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fast_properties() {
    lossless_reception("DiscardTest-fast", false).await;
}

// ------------------------------- LastMessageDroppedTest -------------------------------

/// Counts the retransmitted multicasts coming up.
struct Resent(AtomicUsize);

impl Protocol for Resent {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        if matches!(msg.get_header(PROT_ID_NAKACK2), Some(HeaderValue::NakAck(h)) if h.kind == NAKACK_XMIT_RSP) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(std::future::ready(Some((sender, msg))))
    }
}

async fn last_message_dropped(cluster: &str, drop_last_seqno: bool) {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
        <NAKACK2 resend_last_seqno=\"true\" resend_last_seqno_max_times=\"1\"/><UNICAST3/>\
        <STABLE desired_avg_gossip=\"2000\"/><GMS print_local_addr=\"false\"/></config>";
    let a = channel(xml, "A").await;
    let b = channel(xml, "B").await;
    a.connect(cluster).await.unwrap();
    b.connect(cluster).await.unwrap();
    same_view(&[&a, &b]).await;
    let inbox = receiver(&b).await;
    a.send_message(numbered(None, 1)).await.unwrap();
    a.send_message(numbered(None, 2)).await.unwrap();
    a.discard().unwrap().drop_down_multicasts(1);
    let dropped = Arc::new(AtomicUsize::new(0));
    if drop_last_seqno {
        // `LastSeqnoDropper(1)`: the first NAKACK2 message from here down, which is 3 itself
        let count = dropped.clone();
        splice(&a, "LastSeqnoDropper", Position::Below, "NAKACK2", move |_| {
            let count = count.clone();
            DropDown(move |msg: &Message| msg.get_header(PROT_ID_NAKACK2).is_some() && count.fetch_add(1, Ordering::SeqCst) == 0)
        })
        .await;
    }
    // 3 is lost on the way: it reaches `b` only if it is sent again, which the header says
    let resent = splice(&b, "Resent", Position::Below, "NAKACK2", |_| Resent(AtomicUsize::new(0))).await;
    a.send_message(numbered(None, 3)).await.unwrap();
    wait_until(20, "the three messages", || inbox.len() == 3).await;
    assert_eq!(inbox.numbers(), [1, 2, 3]);
    assert!(resent.0.load(Ordering::SeqCst) > 0, "3 did not come by a retransmission");
    assert_eq!(dropped.load(Ordering::SeqCst) > 0, drop_last_seqno);
    b.close().await;
    a.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_last_message_is_retransmitted() {
    last_message_dropped("LastMessageDroppedTest", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_last_message_and_last_seqno_are_recovered() {
    last_message_dropped("LastMessageDroppedTest-seqno", true).await;
}

// ------------------------------- OrderingTest -------------------------------

/// `SHUFFLE` on the way up: reorders what it has once that is `max_size` messages, or after `max_time`.
struct Shuffle {
    context: ProtocolContext,
    held: Arc<Mutex<Vec<Message>>>,
    on: AtomicBool,
    /// xorshift state
    random: Mutex<u64>,
}

impl Shuffle {
    fn new(context: ProtocolContext) -> Shuffle {
        Shuffle { context, held: Arc::default(), on: false.into(), random: Mutex::new(0x9E37_79B9_7F4A_7C15) }
    }

    fn release(&self, held: &mut Vec<Message>) {
        let mut x = self.random.lock().unwrap();
        for i in (1..held.len()).rev() {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            held.swap(i, (*x % (i as u64 + 1)) as usize);
        }
        for msg in held.drain(..) {
            self.context.up(msg);
        }
    }

    /// `flush(true)`.
    fn stop_shuffling(&self) {
        self.on.store(false, Ordering::SeqCst);
        self.release(&mut self.held.lock().unwrap());
    }

    /// `SHUFFLE`'s timer, which passes up what waited for `max_time`.
    fn start_timer(self: &Arc<Shuffle>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(this) = weak.upgrade() else { return };
                this.release(&mut this.held.lock().unwrap());
            }
        });
    }
}

impl Protocol for Shuffle {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        if !self.on.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Some((sender, msg))));
        }
        let mut held = self.held.lock().unwrap();
        held.push(msg);
        if held.len() >= 200 {
            self.release(&mut held);
        }
        Box::pin(std::future::ready(None))
    }
}

const ORDERED: u64 = 100_000;

async fn fifo_ordering(cluster: &str, unicast: bool) {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
        <NAKACK2 xmit_interval=\"200\"/><UNICAST3/><STABLE max_bytes=\"50000\" desired_avg_gossip=\"1000\"/>\
        <GMS join_timeout=\"500\" print_local_addr=\"false\"/>\
        <UFC max_credits=\"2000000\"/><MFC max_credits=\"2000000\"/><FRAG2/></config>";
    let channels = [Arc::new(channel(xml, "A").await), Arc::new(channel(xml, "B").await)];
    let mut shuffles = Vec::new();
    let mut inboxes = Vec::new();
    for ch in &channels {
        shuffles.push(splice(ch, "SHUFFLE", Position::Below, "NAKACK2", Shuffle::new).await);
        ch.connect(cluster).await.unwrap();
        inboxes.push(receiver(ch).await);
    }
    same_view(&[&channels[0], &channels[1]]).await;
    for shuffle in &shuffles {
        shuffle.on.store(true, Ordering::SeqCst);
        shuffle.start_timer();
    }
    let senders: Vec<_> = (0..2)
        .map(|i| {
            let ch: Arc<JChannel> = channels[i].clone();
            let dest = unicast.then(|| channels[(i + 1) % 2].local_address().clone());
            tokio::spawn(async move {
                for n in 1..=ORDERED {
                    ch.send_message(numbered(dest.clone(), n)).await.unwrap();
                }
            })
        })
        .collect();
    for sender in senders {
        tokio::time::timeout(Duration::from_secs(300), sender).await.expect("the senders are not stuck").unwrap();
    }
    for shuffle in &shuffles {
        shuffle.stop_shuffling();
    }
    // multicasts from both senders reach both; a unicast stream reaches one
    let expected = ORDERED as usize * if unicast { 1 } else { 2 };
    wait_until(60, "all messages", || inboxes.iter().all(|i| i.len() >= expected)).await;
    for (i, inbox) in inboxes.iter().enumerate() {
        assert_eq!(inbox.len(), expected);
        for (s, sender) in channels.iter().enumerate() {
            if unicast && s == i {
                continue;
            }
            assert!(inbox.from(&sender.local_address()).into_iter().eq(1..=ORDERED), "{s}'s messages at {i} are out of order");
        }
    }
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multicast_fifo_ordering() {
    fifo_ordering("OrderingTest-multicast", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicast_fifo_ordering() {
    fifo_ordering("OrderingTest-unicast", true).await;
}

// ------------------------------- NAKACK_RetransmitTest -------------------------------

/// JGRP-1868: every other multicast of A's is lost on the way out, so that what B and C ask back is more than one
/// request holds; they get all of it. Upstream also stops A's retransmit task while it sends, by reflection; what that
/// task does for A's own messages is to announce the last seqno, which is off here instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_retransmission() {
    const NUM_MSGS: u64 = 50_000;
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
        <NAKACK2 xmit_interval=\"500\" max_xmit_req_size=\"5000\" resend_last_seqno=\"false\"/><UNICAST3/><STABLE/>\
        <GMS print_local_addr=\"false\"/><UFC/><MFC/><FRAG2/></config>";
    let channels = [channel(xml, "A").await, channel(xml, "B").await, channel(xml, "C").await];
    for ch in &channels {
        ch.connect("NAKACK_RetransmitTest").await.unwrap();
    }
    same_view(&channels.each_ref()).await;
    let inboxes = [receiver(&channels[0]).await, receiver(&channels[1]).await, receiver(&channels[2]).await];
    // `DiscardEveryOtherMulticastMessage`, above the transport
    let multicasts = Arc::new(AtomicUsize::new(0));
    let count = multicasts.clone();
    splice(&channels[0], "DiscardEveryOtherMulticastMessage", Position::Above, "SHARED_LOOPBACK", move |_| {
        let count = count.clone();
        DropDown(move |msg: &Message| {
            msg.dest.is_none() && matches!(msg.get_header(PROT_ID_NAKACK2), Some(HeaderValue::NakAck(_))) && count.fetch_add(1, Ordering::SeqCst) & 1 == 0
        })
    })
    .await;
    for n in 1..=NUM_MSGS {
        channels[0].send_message(numbered(None, n)).await.unwrap();
    }
    assert!(multicasts.load(Ordering::SeqCst) > 0);
    channels[0].stack().remove("DiscardEveryOtherMulticastMessage").await.unwrap();
    for _ in 0..30 {
        if inboxes.iter().all(|i| i.len() == NUM_MSGS as usize) {
            break;
        }
        channels[0].stable().gc().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for inbox in &inboxes {
        // upstream checks the order of what arrived; that all of it does is the test's stated aim
        assert_eq!(inbox.len(), NUM_MSGS as usize);
        assert!(inbox.numbers().into_iter().eq(1..=NUM_MSGS));
    }
    for ch in channels.iter().rev() {
        ch.close().await;
    }
}
