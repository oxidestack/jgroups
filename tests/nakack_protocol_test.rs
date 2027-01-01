//! `NAKACK_Delivery_Test`, `NAKACK_StressTest`, `NAKACK_SET_DIGEST_Test` and `NAKACK2_NoRetransmissionTest`
//! (`tests/junit-functional/org/jgroups/protocols/`). All but the last drive one `NAKACK2` directly. Upstream's
//! member A is also the protocol's own there; its own multicasts pass no `NAKACK2` here, so A is a third member.

mod nakack_support;

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use jgroups::protocols::gms::ViewListener;
use jgroups::protocols::nakack2::{Nakack2, Nakack2Config};
use jgroups::stack::{BoxFuture, Position, Protocol};
use jgroups::transport::Transport;
use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, NakAckHeader2};
use jgroups::wire::ids::PROT_ID_NAKACK2;
use jgroups::wire::message::{Message, FLAG_NO_RELIABILITY, FLAG_OOB};
use jgroups::wire::view::Digest;
use nakack_support::*;

/// The transport upstream puts under the protocol: it sends nothing.
struct NoTransport(Address);

impl Transport for NoTransport {
    fn local_address(&self) -> &Address {
        &self.0
    }
    fn remember_physical<'a>(&'a self, _logical: Address, _physical: Address) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        Box::pin(std::future::ready(Some(logical.clone())))
    }
    fn send_wire<'a>(&'a self, _dest: Option<&'a Address>, _msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn decode_received(&self, _sender: Address, _bytes: &[u8]) -> Option<(Address, Message)> {
        None
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
}

fn nakack2(local: &Address) -> Nakack2 {
    Nakack2::new(local.clone(), Arc::new(NoTransport(local.clone())), Nakack2Config::default())
}

/// `msg(sender, seqno, number, oob)`.
fn multicast(sender: &Address, seqno: i64, number: u64, oob: bool) -> Message {
    let mut msg = numbered(None, number);
    msg.src = Some(sender.clone());
    if oob {
        msg.set_flag(FLAG_OOB);
    }
    msg.put_header(PROT_ID_NAKACK2, HeaderValue::NakAck(NakAckHeader2::create_message_header(seqno)));
    msg
}

/// The protocol's `up`, and what it delivers for it.
async fn up(nak: &Nakack2, msg: Message, delivered: &Mutex<Vec<Message>>) {
    let sender = msg.src.clone().unwrap();
    if let Some((_, msg)) = nak.up_message(sender, msg).await {
        delivered.lock().unwrap().push(msg);
    }
    let ready = nak.drain_ready().await;
    delivered.lock().unwrap().extend(ready.into_iter().map(|(_, m)| m));
}

/// A member with a view of itself and `members`, all at seqno 0.
async fn member(members: &[Address]) -> (Nakack2, Vec<Address>) {
    let local = Address::random_uuid();
    let nak = nakack2(&local);
    let view: Vec<Address> = std::iter::once(local).chain(members.iter().cloned()).collect();
    nak.set_digest(&Digest { entries: members.iter().map(|m| (m.clone(), 0, 0)).collect() }).await;
    nak.on_view_change(&view).await;
    (nak, view)
}

// ------------------------------- NAKACK_Delivery_Test -------------------------------

/// `testSendingOfRandomMessages`: 50 seqnos of each of two senders, most of them several times, regular or OOB at
/// random, from many tasks at once: each arrives exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sending_of_random_messages() {
    const NUM_MSGS: u64 = 50;
    let (a, b) = (Address::random_uuid(), Address::random_uuid());
    let (nak, _) = member(&[a.clone(), b.clone()]).await;
    let nak = Arc::new(nak);
    let mut x = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64 | 1;
    let mut random = move |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    let mut seqnos = Vec::new();
    for (from, to) in [(1, NUM_MSGS), (1, NUM_MSGS), (15, NUM_MSGS / 2), (2, NUM_MSGS), (5, NUM_MSGS - 10)] {
        let mut part: Vec<u64> = (from..=to).collect();
        for i in (1..part.len()).rev() {
            part.swap(i, random(i as u64 + 1) as usize);
        }
        seqnos.extend(part);
    }
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let tasks: Vec<_> = seqnos
        .iter()
        .flat_map(|&i| [(&b, i), (&a, i)])
        .map(|(sender, i)| {
            let msg = multicast(sender, i as i64, i, random(2) == 0);
            let (nak, delivered) = (nak.clone(), delivered.clone());
            tokio::spawn(async move { up(&nak, msg, &delivered).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    for sender in [&a, &b] {
        let mut got: Vec<u64> = delivered.lock().unwrap().iter().filter(|m| m.src.as_ref() == Some(sender)).map(number).collect();
        got.sort_unstable();
        assert_eq!(got, (1..=NUM_MSGS).collect::<Vec<_>>());
    }
}

/// `testBatchDeliveredWithTrace`, `testBatchDeliveredWithoutTrace` (JGRP-2619): of two messages that come up
/// together, one without a `NAKACK2` header, both are delivered, whichever is first. The stack hands a batch's messages
/// to `NAKACK2` one by one, and upstream's trace flag only changes what is logged.
#[tokio::test]
async fn a_batch_with_a_message_without_a_header_is_delivered() {
    let b = Address::random_uuid();
    let (nak, _) = member(std::slice::from_ref(&b)).await;
    let bare = || {
        let mut msg = Message::empty(None);
        msg.src = Some(b.clone());
        msg.set_flag(FLAG_NO_RELIABILITY);
        msg.set_flag(FLAG_OOB);
        msg
    };
    for batch in [[bare(), multicast(&b, 1, 1, true)], [multicast(&b, 2, 1, true), bare()]] {
        let delivered = Mutex::new(Vec::new());
        for msg in batch {
            up(&nak, msg, &delivered).await;
        }
        assert_eq!(delivered.lock().unwrap().len(), 2);
    }
}

// ------------------------------- NAKACK_StressTest -------------------------------

/// A million multicasts of one sender from 50 tasks at once: all are delivered, in seqno order.
async fn stress(oob: bool) {
    const NUM_MSGS: i64 = 1_000_000;
    let sender = Address::random_uuid();
    let (nak, _) = member(std::slice::from_ref(&sender)).await;
    let nak = Arc::new(nak);
    let next = Arc::new(AtomicI64::new(1));
    let count = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    // one task takes what is ready, so that it is noted in the order the protocol releases it
    let drain = {
        let (nak, count) = (nak.clone(), count.clone());
        tokio::spawn(async move {
            let mut delivered = Vec::with_capacity(NUM_MSGS as usize);
            while delivered.len() < NUM_MSGS as usize && rx.recv().await.is_some() {
                for (_, m) in nak.drain_ready().await {
                    let Some(HeaderValue::NakAck(h)) = m.get_header(PROT_ID_NAKACK2) else { continue };
                    delivered.push(h.seqno);
                }
                count.store(delivered.len(), Ordering::SeqCst);
            }
            delivered
        })
    };
    let adders: Vec<_> = (0..50)
        .map(|_| {
            let (nak, next, sender, tx) = (nak.clone(), next.clone(), sender.clone(), tx.clone());
            tokio::spawn(async move {
                loop {
                    let seqno = next.fetch_add(1, Ordering::SeqCst);
                    if seqno > NUM_MSGS {
                        return;
                    }
                    let msg = multicast(&sender, seqno, 0, oob);
                    assert!(nak.up_message(sender.clone(), msg).await.is_none());
                    let _ = tx.send(());
                }
            })
        })
        .collect();
    drop(tx);
    for adder in adders {
        adder.await.unwrap();
    }
    let mut delivered = tokio::time::timeout(std::time::Duration::from_secs(30), drain).await.expect("all delivered").unwrap();
    if oob {
        delivered.sort_unstable();
    }
    assert_eq!(delivered.len(), NUM_MSGS as usize);
    assert!(delivered.into_iter().eq(1..=NUM_MSGS));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_regular() {
    stress(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_oob() {
    stress(true).await;
}

// ------------------------------- NAKACK_SET_DIGEST_Test -------------------------------

/// JGRP-1060: a digest of two members set over one of three leaves the three.
#[tokio::test]
async fn set_digest() {
    let (a, b, c) = (Address::random_uuid(), Address::random_uuid(), Address::random_uuid());
    // the protocol's own member is `a`, which has sent nothing
    let nak = nakack2(&a);
    let d1 = Digest { entries: vec![(a.clone(), 11, 11), (b.clone(), 30, 35)] };
    let d2 = Digest { entries: vec![(a.clone(), 10, 10), (b.clone(), 30, 30), (c.clone(), 50, 50)] };
    for digest in [d2, d1] {
        nak.set_digest(&digest).await;
        let now = nak.digest().await;
        assert_eq!(now.entries.len(), 3, "{now:?}");
        for member in [&a, &b, &c] {
            assert!(now.get(member).is_some(), "{now:?}");
        }
    }
}

// ------------------------------- NAKACK2_NoRetransmissionTest -------------------------------

/// Holds the answer to C's join until it is released, so that C has no view while B already counts it a member.
/// Upstream holds the `VIEW_CHANGE` event above `NAKACK2` for the same.
struct DelayJoinResponse {
    context: jgroups::stack::ProtocolContext,
    released: std::sync::atomic::AtomicBool,
    held: Mutex<Vec<Message>>,
}

impl Protocol for DelayJoinResponse {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        let join_rsp = matches!(msg.get_header(jgroups::wire::ids::PROT_ID_GMS), Some(HeaderValue::Gms(h)) if h.kind == jgroups::wire::header::GMS_JOIN_RSP);
        if join_rsp && !self.released.load(Ordering::SeqCst) {
            self.held.lock().unwrap().push(msg);
            return Box::pin(std::future::ready(None));
        }
        Box::pin(std::future::ready(Some((sender, msg))))
    }
}

impl DelayJoinResponse {
    fn release(&self) {
        let mut held = self.held.lock().unwrap();
        self.released.store(true, Ordering::SeqCst);
        for msg in held.drain(..) {
            self.context.up(msg);
        }
    }
}

/// JGRP-2675, with retransmission off: C joins, B multicasts before C has its view. C delivers those and the ones
/// after, in order and without gaps.
#[tokio::test(flavor = "multi_thread")]
async fn joiner_getting_correct_digest() {
    let xml = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2 xmit_interval=\"0\"/><UNICAST3/><STABLE/>\
        <GMS join_timeout=\"500\" print_local_addr=\"false\"/></config>";
    let a = channel(xml, "A").await;
    let b = channel(xml, "B").await;
    a.connect("NAKACK2_NoRetransmissionTest").await.unwrap();
    b.connect("NAKACK2_NoRetransmissionTest").await.unwrap();
    same_view(&[&a, &b]).await;
    let c = Arc::new(channel(xml, "C").await);
    let inbox = receiver(&c).await;
    let delay = splice(&c, "DelayJoinResponse", Position::Above, "UNICAST3", |context| DelayJoinResponse {
        context,
        released: Default::default(),
        held: Default::default(),
    })
    .await;
    let connecting = tokio::spawn({
        let c = c.clone();
        async move { c.connect("NAKACK2_NoRetransmissionTest").await.map(drop) }
    });
    let mut joined = false;
    for _ in 0..250 {
        joined = b.view().await.is_some_and(|v| v.size() == 3) && !delay.held.lock().unwrap().is_empty();
        if joined {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(joined, "B has C in its view and C waits for its own");
    for i in 1..=20 {
        b.send_message(numbered(None, i)).await.unwrap();
    }
    // upstream waits until its `become_server_queue` holds ten of them
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(c.view().await.is_none());
    delay.release();
    connecting.await.unwrap().unwrap();
    same_view(&[&a, &b, &c]).await;
    wait_until(5, "20 messages", || inbox.len() == 20).await;
    for i in 21..=50 {
        b.send_message(numbered(None, i)).await.unwrap();
    }
    wait_until(5, "50 messages", || inbox.len() == 50).await;
    assert_eq!(inbox.numbers(), (1..=50).collect::<Vec<_>>());
    c.close().await;
    b.close().await;
    a.close().await;
}
