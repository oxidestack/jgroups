//! What the ports of the NAKACK2 and STABLE classes share: channels over `SHARED_LOOPBACK` (upstream's `udp.xml`), a
//! receiver that notes what arrives, and the test protocols upstream splices into a stack, written as an
//! application's [`Protocol`]s.

#![allow(dead_code)] // each test binary uses a part of it

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolClass, ProtocolContext};
use jgroups::wire::address::Address;
use jgroups::wire::message::{self, Message, Payload};

/// The stack of `udp.xml` as far as it is ported, with the timers shortened for a test.
pub const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
    <NAKACK2 xmit_interval=\"200\"/><UNICAST3 xmit_interval=\"200\"/>\
    <STABLE desired_avg_gossip=\"1000\" max_bytes=\"4000000\"/>\
    <GMS print_local_addr=\"false\" join_timeout=\"500\"/>\
    <UFC max_credits=\"2000000\"/><MFC max_credits=\"2000000\"/><FRAG2 frag_size=\"60000\"/></config>";

/// A message carrying `n`.
pub fn numbered(dest: Option<Address>, n: u64) -> Message {
    Message::bytes(dest, n.to_be_bytes().to_vec())
}

pub fn payload(msg: &Message) -> &[u8] {
    match &msg.payload {
        Payload::Bytes { array: Some(b), offset, length } => &b[*offset..*offset + *length],
        _ => &[],
    }
}

/// The number a [`numbered`] message carries.
pub fn number(msg: &Message) -> u64 {
    payload(msg).try_into().map(u64::from_be_bytes).unwrap_or(u64::MAX)
}

/// A `Receiver` that keeps the sender and the number of every message, in the order they arrive.
#[derive(Default)]
pub struct Inbox {
    messages: Mutex<Vec<(Address, u64)>>,
    size: AtomicUsize,
}

impl Inbox {
    pub fn len(&self) -> usize {
        self.size.load(Ordering::SeqCst)
    }
    pub fn all(&self) -> Vec<(Address, u64)> {
        self.messages.lock().unwrap().clone()
    }
    pub fn numbers(&self) -> Vec<u64> {
        self.messages.lock().unwrap().iter().map(|(_, n)| *n).collect()
    }
    pub fn from(&self, sender: &Address) -> Vec<u64> {
        self.messages.lock().unwrap().iter().filter(|(s, _)| s == sender).map(|(_, n)| *n).collect()
    }
    pub fn clear(&self) {
        let mut messages = self.messages.lock().unwrap();
        messages.clear();
        self.size.store(0, Ordering::SeqCst);
    }
}

struct Handler(Arc<Inbox>);

impl UpHandler for Handler {
    fn up<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        let mut messages = self.0.messages.lock().unwrap();
        messages.push((sender, number(&msg)));
        self.0.size.store(messages.len(), Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

/// `ch.setReceiver(..)`.
pub async fn receiver(ch: &JChannel) -> Arc<Inbox> {
    let inbox = Arc::new(Inbox::default());
    ch.set_up_handler(Some(Arc::new(Handler(inbox.clone())))).await;
    inbox
}

/// A channel named `name` with this stack, not connected.
pub async fn channel(xml: &str, name: &str) -> JChannel {
    let ch = JChannel::new(xml).await.unwrap();
    ch.set_name(name).await;
    ch
}

/// `Util.waitUntil`.
pub async fn wait_until(seconds: u64, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `Util.waitUntilAllChannelsHaveSameView`.
pub async fn same_view(channels: &[&JChannel]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let mut views = Vec::new();
        for ch in channels {
            views.push(ch.view().await);
        }
        if views.iter().all(|v| v.as_ref().is_some_and(|v| v.size() == channels.len()) && *v == views[0]) {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "no common view: {views:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `ProtocolStack.insertProtocol(protocol, position, neighbor)`.
pub async fn splice<P: Protocol>(
    ch: &JChannel, name: &str, position: Position, neighbor: &str, create: impl Fn(ProtocolContext) -> P + Send + Sync + 'static,
) -> Arc<P> {
    let made: Arc<Mutex<Option<Arc<P>>>> = Arc::default();
    let keep = made.clone();
    let class = ProtocolClass::new(name, move |_, ctx| {
        let protocol = Arc::new(create(ctx.clone()));
        *keep.lock().unwrap() = Some(protocol.clone());
        Ok(protocol)
    });
    ch.stack().insert(class, position, neighbor).await.unwrap();
    let protocol = made.lock().unwrap().take();
    protocol.unwrap()
}

/// `DUPL`: every message that passes it goes on once more for each extra copy, in either direction.
pub struct Dupl {
    context: ProtocolContext,
    up: AtomicUsize,
    down: AtomicUsize,
    on: AtomicBool,
}

impl Dupl {
    pub fn new(context: ProtocolContext, incoming_copies: usize, outgoing_copies: usize) -> Dupl {
        Dupl { context, up: incoming_copies.into(), down: outgoing_copies.into(), on: true.into() }
    }
    pub fn off(&self) {
        self.on.store(false, Ordering::SeqCst);
    }
    fn copies(&self, of: &AtomicUsize) -> usize {
        if self.on.load(Ordering::SeqCst) { of.load(Ordering::SeqCst) } else { 0 }
    }
}

impl Protocol for Dupl {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        for _ in 0..self.copies(&self.up) {
            self.context.up(msg.clone());
        }
        Box::pin(std::future::ready(Some((sender, msg))))
    }
    fn fans_out(&self) -> bool {
        true
    }
    fn down_fanout<'a>(&'a self, msg: Message) -> BoxFuture<'a, Vec<Message>> {
        let mut out = vec![msg.clone(); self.copies(&self.down)];
        out.push(msg);
        Box::pin(std::future::ready(out))
    }
}

/// `MAKE_BATCH`: holds the multicasts that come up for `sleep_time` and then passes them on together. The stack here
/// has no batch to hand to `NAKACK2`, so they go up one by one, without a frame of the network between them.
pub struct MakeBatch {
    context: ProtocolContext,
    held: Arc<Mutex<Vec<Message>>>,
    /// `skipOOB`
    skip_oob: bool,
}

impl MakeBatch {
    pub fn new(context: ProtocolContext, skip_oob: bool) -> MakeBatch {
        MakeBatch { context, held: Arc::default(), skip_oob }
    }
}

impl Protocol for MakeBatch {
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        if msg.dest.is_some() || self.skip_oob && msg.is_flag_set(message::FLAG_OOB) {
            return Box::pin(std::future::ready(Some((sender, msg))));
        }
        let mut held = self.held.lock().unwrap();
        held.push(msg);
        if held.len() == 1 {
            let (held, context) = (self.held.clone(), self.context.clone());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let mut held = held.lock().unwrap();
                for msg in held.drain(..) {
                    context.up(msg);
                }
            });
        }
        Box::pin(std::future::ready(None))
    }
}

/// Drops, on the way down, what `drop` says.
pub struct DropDown<F>(pub F);

impl<F: Fn(&Message) -> bool + Send + Sync + 'static> Protocol for DropDown<F> {
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        Box::pin(std::future::ready((!(self.0)(&msg)).then_some(msg)))
    }
}
