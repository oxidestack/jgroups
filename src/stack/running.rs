//! [`RunningStack`]: the protocols of a channel in their order, and the passes messages and events make through them
//! (`upstream/src/org/jgroups/stack/ProtocolStack.java`).
//!
//! JGroups links each protocol to its neighbours and a protocol calls the next one. Here the stack makes the pass and a
//! protocol answers whether the message goes on, so that the receive task alone moves messages up, in order. The
//! protocols are a snapshot a pass takes once: nothing is locked while a protocol runs, and one that calls back into
//! the stack cannot deadlock with a change of the stack.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};

use tokio::sync::mpsc;

use super::protocol_stack::{cannot_insert_below_transport, not_found, Position};
use super::registry::{self, ProtocolClass};
use super::{BoxFuture, BuildError, Event, Protocol};
use crate::conf::ProtocolConfig;
use crate::protocols::fc::receipt::{is_flow_control, Receipt, Tally};
use crate::protocols::discovery::Discovery;
use crate::protocols::gms::MembershipListener;
use crate::transport::tcp::server::Received;
use crate::transport::{AddressFinder, Transport};
use crate::wire::address::Address;
use crate::wire::batch::{MessageBatch, Mode};
use crate::wire::message::{Message, FLAG_OOB, TRANSIENT_FLAG_DONT_BLOCK};
use crate::wire::view::View;

pub(super) struct Entry {
    /// Tells the entries of one stack apart, whatever their names; see [`ProtocolContext`].
    key: u64,
    name: Box<str>,
    /// Not one of the ported protocols: it gets batches and events.
    application: bool,
    /// Is started, stopped and told of `CONNECT` and `DISCONNECT`: the application's protocols, `FD_SOCK2`, and
    /// `UNICAST3`, which sends its last acks as it stops.
    lifecycle: bool,
    fans_out: bool,
    /// Has nothing to do with messages (`SHARED_LOOPBACK_PING`): the passes skip it.
    silent: bool,
    /// `UFC` or `MFC`, or an application's protocol extending one: it counts the messages passing it.
    flow: bool,
    protocol: Arc<dyn Protocol>,
    /// An application's discovery protocol, as the one to ask for the members.
    discovery: Option<Arc<dyn Discovery>>,
}

impl Entry {
    pub(super) fn new(key: u64, name: &str, application: bool, protocol: Arc<dyn Protocol>) -> Entry {
        let silent = !application && name == "SHARED_LOOPBACK_PING";
        let flow = is_flow_control(&*protocol);
        let lifecycle = application || matches!(name, "FD_SOCK2" | "UNICAST3");
        Entry { key, name: name.into(), application, lifecycle, fans_out: protocol.fans_out(), silent, flow, protocol, discovery: None }
    }

    /// An application's protocol, which may be a discovery protocol too.
    pub(super) fn made(key: u64, name: &str, protocol: Arc<dyn Protocol>, discovery: Option<Arc<dyn Discovery>>) -> Entry {
        Entry { discovery, ..Entry::new(key, name, true, protocol) }
    }

    pub(super) fn key(&self) -> u64 {
        self.key
    }

    /// [`Protocol::set_address`] for an application's protocol; the ported ones are made with the new address.
    pub(super) fn set_address(&self, local: &Address, physical: &Address) {
        if self.application {
            self.protocol.set_address(local, physical);
        }
    }

    pub(super) fn discovery(&self) -> Option<Arc<dyn Discovery>> {
        self.discovery.clone()
    }

}

/// The protocols above the transport, bottom first: a stack configuration's own order.
type Chain = Vec<Arc<Entry>>;

/// A channel's stack: its protocols, and the transport below them. It is the channel's for good, as JGroups's
/// `ProtocolStack` is: a `connect` after a `disconnect` gives it a new transport, address and ported protocols, and the
/// application's protocols stay in it.
pub struct RunningStack {
    links: RwLock<Arc<Links>>,
    transport_name: &'static str,
    is_coord: Arc<AtomicBool>,
    /// Whether the chain has a protocol of the application's. Read by every message a ported protocol sends of its own
    /// accord, which without one goes straight to the transport.
    open: Arc<AtomicBool>,
    started: AtomicBool,
    next_key: AtomicU64,
}

/// What a pass takes at once: the protocols and what they stand on.
#[derive(Clone)]
struct Links {
    chain: Arc<Chain>,
    transport: Arc<dyn Transport>,
    local_address: Address,
    /// Messages a protocol passes up of its own accord, for the receive task.
    raised: mpsc::UnboundedSender<Raised>,
}

/// A message to pass up from the protocol with this key.
type Raised = (u64, Message);

/// What the receive task needs besides the stack.
pub(crate) struct Incoming {
    pub(crate) frames: mpsc::UnboundedReceiver<Received>,
    raised: mpsc::UnboundedReceiver<Raised>,
    transport: Arc<dyn Transport>,
    local_address: Address,
}

impl RunningStack {
    pub(super) fn new(
        transport_name: &'static str, transport: Arc<dyn Transport>, frames: mpsc::UnboundedReceiver<Received>, local_address: Address,
        is_coord: Arc<AtomicBool>, first_free_key: u64,
    ) -> (Arc<RunningStack>, Incoming) {
        let (raised, raised_rx) = mpsc::unbounded_channel();
        let links = Links { chain: Arc::default(), transport: transport.clone(), local_address: local_address.clone(), raised };
        let stack = RunningStack {
            links: RwLock::new(Arc::new(links)),
            transport_name,
            is_coord,
            open: Arc::default(),
            started: AtomicBool::new(false),
            next_key: AtomicU64::new(first_free_key),
        };
        (Arc::new(stack), Incoming { frames, raised: raised_rx, transport, local_address })
    }

    /// Puts a new transport and address under the stopped stack; the protocols follow with [`set_chain`] or
    /// [`renew_chain`](Self::renew_chain). Returns what the next receive task takes messages from.
    pub(super) fn relink(
        &self, transport: Arc<dyn Transport>, frames: mpsc::UnboundedReceiver<Received>, local_address: Address,
    ) -> Incoming {
        let (raised, raised_rx) = mpsc::unbounded_channel();
        let mut current = self.links.write().unwrap_or_else(|e| e.into_inner());
        let links = Links { chain: current.chain.clone(), transport: transport.clone(), local_address: local_address.clone(), raised };
        *current = Arc::new(links);
        self.is_coord.store(false, Ordering::SeqCst);
        Incoming { frames, raised: raised_rx, transport, local_address }
    }

    pub(super) fn set_chain(&self, chain: Chain) {
        // only the build and the renewal call this, and neither fails here
        let _ = self.edit(|current| {
            *current = chain;
            Ok(())
        });
    }

    /// The chain with each ported protocol replaced by the one of its key in `ported`. The application's stay, and so
    /// does what was put in or taken out.
    pub(super) fn renew_chain(&self, ported: &[Arc<Entry>]) {
        let _ = self.edit(|current| {
            for entry in current.iter_mut().filter(|e| !e.application) {
                if let Some(new) = ported.iter().find(|new| new.key == entry.key) {
                    *entry = new.clone();
                }
            }
            Ok(())
        });
    }

    fn links(&self) -> Arc<Links> {
        self.links.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(super) fn chain(&self) -> Arc<Chain> {
        self.links().chain.clone()
    }

    pub(super) fn coordinator_flag(&self) -> &Arc<AtomicBool> {
        &self.is_coord
    }

    pub(super) fn context(self: &Arc<Self>, key: u64, id: i16) -> ProtocolContext {
        let links = self.links();
        let transport = Arc::new(TransportBelow {
            stack: Arc::downgrade(self), key, open: self.open.clone(), transport: links.transport.clone(), follow: true,
        });
        ProtocolContext {
            stack: Arc::downgrade(self), key, id, born: links.local_address.clone(), transport, is_coord: self.is_coord.clone(),
        }
    }

    /// The transport for the ported protocol with this key: what the protocol sends to it passes the application's
    /// protocols in between, as the messages the stack sends down do.
    pub(super) fn transport_below(self: &Arc<Self>, key: u64) -> Arc<dyn Transport> {
        let transport = self.links().transport.clone();
        Arc::new(TransportBelow { stack: Arc::downgrade(self), key, open: self.open.clone(), transport, follow: false })
    }

    /// `TP.clearLogicalAddressCache`: the transport forgets where the members are and asks discovery again. JGroups
    /// names it for tests only.
    pub async fn clear_logical_address_cache(&self) {
        let links = self.links();
        links.transport.clear_logical_address_cache().await
    }

    // ------------------------------- what the stack is made of -------------------------------

    /// The transport's name and the protocols' above it, bottom first.
    pub fn protocol_names(&self) -> Vec<String> {
        std::iter::once(self.transport_name.to_string()).chain(self.chain().iter().map(|e| e.name.to_string())).collect()
    }

    /// `ProtocolStack.findProtocol(Class)`: the topmost protocol of type `P`. A subclass is found as itself, not as the
    /// protocol it extends.
    pub fn find<P: Protocol>(&self) -> Option<Arc<P>> {
        self.chain().iter().rev().find_map(|e| {
            let any: Arc<dyn std::any::Any + Send + Sync> = e.protocol.clone();
            any.downcast().ok()
        })
    }

    /// `ProtocolStack.insertProtocol(protocol, position, neighbor)` on a running stack. JGroups leaves starting the
    /// protocol to the caller; here it is started when the stack is.
    pub async fn insert(self: &Arc<Self>, class: ProtocolClass, position: Position, neighbor: &str) -> Result<(), BuildError> {
        let entry = self.create(&class)?;
        self.edit(|chain| {
            let at = if neighbor == self.transport_name {
                if position == Position::Below {
                    return Err(cannot_insert_below_transport(&entry.name));
                }
                0
            } else {
                let at = chain.iter().rposition(|e| &*e.name == neighbor).ok_or_else(|| self.not_found(chain, neighbor))?;
                at + usize::from(position == Position::Above)
            };
            chain.insert(at, entry.clone());
            Ok(())
        })?;
        self.start_late(&entry).await
    }

    /// `ProtocolStack.removeProtocol(name)`: takes one of the application's protocols out and stops it; `false` if the
    /// stack has no protocol of this name. The ported protocols are wired to each other and stay: leave one out of the
    /// [`ProtocolStack`](super::ProtocolStack) the channel is built from instead.
    pub async fn remove(&self, name: &str) -> Result<bool, BuildError> {
        let removed = self.edit(|chain| match chain.iter().rposition(|e| &*e.name == name) {
            Some(at) if chain[at].application => Ok(Some(chain.remove(at))),
            Some(_) => Err(is_wired(name)),
            None => Ok(None),
        })?;
        if let Some(entry) = &removed {
            entry.protocol.stop().await;
        }
        Ok(removed.is_some())
    }

    /// `ProtocolStack.replaceProtocol(existing, protocol)`: puts a protocol in the place of one of the application's
    /// and stops the latter.
    pub async fn replace(self: &Arc<Self>, name: &str, class: ProtocolClass) -> Result<(), BuildError> {
        let entry = self.create(&class)?;
        let old = self.edit(|chain| match chain.iter().rposition(|e| &*e.name == name) {
            Some(at) if chain[at].application => Ok(std::mem::replace(&mut chain[at], entry.clone())),
            Some(_) => Err(is_wired(name)),
            None => Err(self.not_found(chain, name)),
        })?;
        old.protocol.stop().await;
        self.start_late(&entry).await
    }

    fn create(self: &Arc<Self>, class: &ProtocolClass) -> Result<Arc<Entry>, BuildError> {
        let key = self.next_key.fetch_add(1, Ordering::Relaxed);
        let config = ProtocolConfig::new(class.name());
        let context = self.context(key, registry::protocol_id(class.name()));
        let created = class.create(&config, &context)?;
        Ok(Arc::new(Entry::made(key, registry::short_name(class.name()), created.protocol, created.discovery)))
    }

    fn edit<T>(&self, change: impl FnOnce(&mut Chain) -> Result<T, BuildError>) -> Result<T, BuildError> {
        let mut current = self.links.write().unwrap_or_else(|e| e.into_inner());
        let mut chain = Chain::clone(&current.chain);
        let result = change(&mut chain)?;
        self.open.store(chain.iter().any(|e| e.application), Ordering::Release);
        *current = Arc::new(Links { chain: Arc::new(chain), ..Links::clone(&current) });
        Ok(result)
    }

    fn not_found(&self, chain: &Chain, name: &str) -> BuildError {
        not_found(name, std::iter::once(self.transport_name).chain(chain.iter().map(|e| &*e.name)))
    }

    async fn start_late(&self, entry: &Entry) -> Result<(), BuildError> {
        if self.started.load(Ordering::SeqCst) { entry.protocol.start().await } else { Ok(()) }
    }

    // ------------------------------- life cycle and events -------------------------------

    /// `ProtocolStack.startStack()`, then `Event.CONNECT`. A protocol that cannot start stops the ones below it.
    pub(crate) async fn start(&self, cluster_name: &str) -> Result<(), BuildError> {
        let chain = self.chain();
        for (i, e) in chain.iter().enumerate().filter(|(_, e)| e.lifecycle || e.flow) {
            if let Err(error) = e.protocol.start().await {
                for started in chain[..i].iter().rev().filter(|e| e.lifecycle || e.flow) {
                    started.protocol.stop().await;
                }
                return Err(error);
            }
        }
        self.started.store(true, Ordering::SeqCst);
        tell(chain.iter().rev(), &Event::Connect(cluster_name.to_string())).await;
        Ok(())
    }

    /// `Event.DISCONNECT` for the protocols above `GMS`, before the member leaves.
    pub(crate) async fn before_leave(&self) {
        if !self.started.load(Ordering::SeqCst) {
            return;
        }
        let chain = self.chain();
        tell(chain[gms(&chain)..].iter().rev(), &Event::Disconnect).await;
    }

    /// `Event.DISCONNECT` for the protocols below `GMS`, then `ProtocolStack.stopStack()`.
    pub(crate) async fn stop(&self) {
        let chain = self.chain();
        if self.started.swap(false, Ordering::SeqCst) {
            tell(chain[..gms(&chain)].iter().rev(), &Event::Disconnect).await;
            stop_all(chain.iter()).await;
        }
    }

    /// Ends what the application's protocols run, without a word of the channel leaving: `UNICAST3`'s last acks stay
    /// unsent.
    pub(crate) async fn kill(&self) {
        if self.started.swap(false, Ordering::SeqCst) {
            stop_all(self.chain().iter().filter(|e| &*e.name != "UNICAST3")).await;
        }
    }

    // ------------------------------- messages -------------------------------

    /// The receive task: decodes each frame, takes its messages up the stack and hands `deliver` those that come out at
    /// the top, with what flow control is owed once it is done with them. What a protocol consumed is paid for here.
    pub(crate) async fn run(self: Arc<Self>, mut incoming: Incoming, deliver: impl Fn(Vec<(Address, Message)>, Tally)) {
        let mut next: Option<Vec<(Address, Message)>> = None;
        loop {
            let (from, mut messages) = tokio::select! {
                biased;
                // taken off the queue below, and not of the kind that was being merged
                () = std::future::ready(()), if next.is_some() => (0, next.take().unwrap_or_default()),
                Some((key, msg)) = incoming.raised.recv() => {
                    let chain = self.chain();
                    let Some(at) = chain.iter().position(|e| e.key == key) else { continue };
                    let sender = msg.src.clone().unwrap_or_else(|| incoming.local_address.clone());
                    (at + 1, vec![(sender, msg)])
                }
                // one frame can carry several messages (JGroups' bundler sends `LIST` frames)
                frame = incoming.frames.recv() => match frame {
                    Some(frame) => (0, decode(&*incoming.transport, &incoming.local_address, frame).await),
                    None => return,
                },
            };
            // `MaxOneThreadPerSender`: what arrived from a sender while its messages were being delivered is the next
            // batch. Only its regular unicasts: a multicast may have to wait for the view before it.
            if from == 0 && messages.last().is_some_and(mergeable) {
                while messages.len() < MAX_MERGED
                    && let Ok(frame) = incoming.frames.try_recv()
                {
                    let more = decode(&*incoming.transport, &incoming.local_address, frame).await;
                    if more.iter().all(|m| mergeable(m) && m.0 == messages[0].0 && m.1.src == messages[0].1.src) {
                        messages.extend(more);
                    } else {
                        next = Some(more);
                        break;
                    }
                }
            }
            let (out, tally) = up(&self.chain(), from, messages).await;
            // with nothing to deliver, the tally is paid as it drops
            if !out.is_empty() {
                deliver(out, tally);
            }
        }
    }

    /// Takes a message of the application's down the whole stack and sends what comes out. Returns what this member is
    /// owed for its own copy: the caller loops that back with it, or drops it.
    pub(crate) async fn send(&self, msg: Message) -> std::io::Result<Tally> {
        let links = self.links();
        self.send_below(&links, links.chain.len(), msg).await
    }

    /// A unicast to this member never goes down the stack; flow control counts it all the same. `FRAG2` cuts it as it
    /// would on the way down, so that a message larger than `max_credits` passes.
    pub(crate) async fn count_own_unicast(&self, msg: &Message) -> Tally {
        let chain = self.chain();
        let mut tally = Tally::default();
        if chain.iter().any(|e| e.flow) {
            down(chain.iter().rev().filter(|e| e.flow || e.fans_out), msg.clone(), &mut tally).await;
        }
        tally
    }

    async fn send_below(&self, links: &Links, below: usize, msg: Message) -> std::io::Result<Tally> {
        // A sender that never has to wait still lets the tasks of its thread run: the receive task may be one.
        tokio::task::coop::consume_budget().await;
        let mut tally = Tally::default();
        let mut msg = Arc::new(msg);
        let Some(at) = down_now(&links.chain[..below], &mut msg, &mut tally) else {
            let mut waiting = Vec::new();
            if !links.transport.send_now(&msg, &mut waiting) {
                send_all(&*links.transport, msg.dest.clone(), std::slice::from_ref(&*msg)).await?;
            }
            for peer in waiting {
                links.transport.send_wire(Some(&peer), &msg).await?;
            }
            return Ok(tally);
        };
        let msg = Arc::unwrap_or_clone(msg);
        // every fragment `FRAG2` makes keeps the destination
        let dest = msg.dest.clone();
        let below = &links.chain[..=at];
        // With flow control under a protocol that fans out, each fragment goes to the wire before the next one asks
        // for credits: the receiver returns none for what it has not been sent.
        let split = below.iter().rposition(|e| e.fans_out).filter(|at| below[..*at].iter().any(|e| e.flow));
        let Some(at) = split else {
            let messages = down(below.iter().rev(), msg, &mut tally).await;
            send_all(&*links.transport, dest, &messages).await?;
            return Ok(tally);
        };
        for fragment in down(below[at..].iter().rev(), msg, &mut tally).await {
            let messages = down(below[..at].iter().rev(), fragment, &mut tally).await;
            send_all(&*links.transport, dest.clone(), &messages).await?;
        }
        Ok(tally)
    }
}

async fn send_all(transport: &dyn Transport, dest: Option<Address>, messages: &[Message]) -> std::io::Result<()> {
    let Some(dest) = dest else {
        for msg in messages {
            transport.send_wire(None, msg).await?;
        }
        return Ok(());
    };
    if messages.is_empty() {
        return Ok(());
    }
    // discovery addresses a peer it knows no member of yet
    let physical = if let Address::IpAddress { .. } = dest { Some(dest) } else { transport.physical_for(&dest).await };
    if let Some(physical) = physical {
        for msg in messages {
            transport.send_wire(Some(&physical), msg).await?;
        }
    }
    Ok(())
}

/// The messages of a frame, without those of a round-trip-time measurement.
async fn decode(transport: &dyn Transport, local_address: &Address, (sender, bytes): Received) -> Vec<(Address, Message)> {
    let mut messages = transport.decode_received_all(sender, &bytes);
    for (to, mut answer) in transport.take_round_trips(&mut messages) {
        answer.src = Some(local_address.clone());
        answer.transient_flags |= TRANSIENT_FLAG_DONT_BLOCK;
        // a lost answer is a lost sample, no more
        let _ = transport.send_wire(Some(&to), &answer).await;
    }
    messages
}

/// How many messages the receive task takes up the stack at a time, unless one frame has more.
const MAX_MERGED: usize = 512;

/// Whether a message may join those of the frames before it.
fn mergeable((_, msg): &(Address, Message)) -> bool {
    msg.dest.is_some() && !msg.is_flag_set(FLAG_OOB)
}

/// The index of the first protocol above `GMS`.
fn gms(chain: &Chain) -> usize {
    chain.iter().position(|e| &*e.name == "GMS").map_or(chain.len(), |i| i + 1)
}

fn is_wired(name: &str) -> BuildError {
    BuildError(format!("{name} is wired into the running stack; change the ProtocolStack the channel is built from"))
}

/// Stops the application's protocols, `FD_SOCK2`, `UNICAST3`, and flow control: a sender waiting for credits goes on.
async fn stop_all<'a>(chain: impl DoubleEndedIterator<Item = &'a Arc<Entry>>) {
    for e in chain.rev().filter(|e| e.lifecycle || e.flow) {
        e.protocol.stop().await;
    }
}

/// Tells the application's protocols, in this order. The ported ones learn of these events from the channel and `GMS`.
async fn tell<'a>(entries: impl Iterator<Item = &'a Arc<Entry>>, event: &Event) {
    for e in entries.filter(|e| e.lifecycle) {
        e.protocol.event(event).await;
    }
}

/// Takes messages that came together up from `chain[from]`. At every protocol the messages it lets through go on, and
/// after them the ones it had been holding back ([`Protocol::drain_ready`]).
async fn up(chain: &Chain, from: usize, mut messages: Vec<(Address, Message)>) -> (Vec<(Address, Message)>, Tally) {
    let mut next = Vec::new();
    let mut tally = Tally::default();
    for e in chain[from..].iter().filter(|e| !e.silent) {
        if e.flow {
            tally.count(&e.protocol, &messages);
        }
        if !e.application && messages.iter().all(|(_, msg)| e.protocol.passes_up(msg)) {
            // they stay where they are
        } else if messages.len() == 1 {
            if let Some((sender, msg)) = messages.pop() {
                messages.extend(e.protocol.up_message(sender, msg).await);
            }
        } else {
            if e.application {
                for (sender, batch) in batches(messages.drain(..)) {
                    let left = e.protocol.up_batch(sender.clone(), batch).await;
                    next.extend(left.into_messages().map(|m| (sender.clone(), m)));
                }
                std::mem::swap(&mut messages, &mut next);
            } else {
                messages = e.protocol.up_all(std::mem::take(&mut messages)).await;
            }
        }
        let ready = e.protocol.drain_ready().await;
        if messages.is_empty() {
            messages = ready;
        } else {
            messages.extend(ready);
        }
    }
    (messages, tally)
}

/// Groups the messages of a frame as `TP` does: a batch has one sender, one destination and either OOB or regular
/// messages.
fn batches(messages: impl Iterator<Item = (Address, Message)>) -> Vec<(Address, MessageBatch)> {
    let mut out: Vec<(Address, MessageBatch, bool)> = Vec::new();
    for (sender, msg) in messages {
        let oob = msg.is_flag_set(FLAG_OOB);
        match out.last_mut() {
            Some((s, b, o)) if *s == sender && *o == oob && b.dest == msg.dest && b.sender == msg.src => b.add(msg),
            _ => {
                let mut b = MessageBatch::new();
                (b.dest, b.sender, b.multicast) = (msg.dest.clone(), msg.src.clone(), msg.dest.is_none());
                b.mode = Some(if oob { Mode::Oob } else { Mode::Reg });
                b.add(msg);
                out.push((sender, b, oob));
            }
        }
    }
    out.into_iter().map(|(s, b, _)| (s, b)).collect()
}

/// Takes a message down `chain` from its top as far as it goes without waiting. Returns the index of the protocol to
/// wait for, which has not seen the message; `None` when it is through.
fn down_now(chain: &[Arc<Entry>], msg: &mut Arc<Message>, tally: &mut Tally) -> Option<usize> {
    for (at, e) in chain.iter().enumerate().rev().filter(|(_, e)| !e.silent) {
        if e.application {
            return Some(at);
        }
        if e.protocol.passes_down(msg) {
            continue;
        }
        if !e.protocol.down_now(msg) {
            return Some(at);
        }
        // a unicast comes this way only to another member: nothing of it is looped back
        if msg.dest.is_none() {
            count_down(e, msg, tally);
        }
    }
    None
}

/// Takes a message down through `entries`, given top first; what comes out goes to the transport.
async fn down<'a>(entries: impl Iterator<Item = &'a Arc<Entry>>, msg: Message, tally: &mut Tally) -> Vec<Message> {
    let mut messages = vec![msg];
    for e in entries.filter(|e| !e.silent) {
        if !e.application && messages.iter().all(|msg| e.protocol.passes_down(msg)) {
            continue; // flow control counts nothing it passes
        }
        if e.fans_out {
            let mut next = Vec::with_capacity(messages.len());
            for msg in messages {
                next.extend(e.protocol.down_fanout(msg).await);
            }
            messages = next;
        } else if messages.len() == 1 {
            // unless something fragments it there is one message: it stays where it is
            if let Some(msg) = messages.pop() {
                count_down(e, &msg, tally);
                messages.extend(e.protocol.down_message(msg).await);
            }
        } else {
            let mut next = Vec::with_capacity(messages.len());
            for msg in messages {
                count_down(e, &msg, tally);
                next.extend(e.protocol.down_message(msg).await);
            }
            messages = next;
        }
        if messages.is_empty() {
            break;
        }
    }
    messages
}

/// Counts `msg` as it enters a flow control protocol. The receipt is paid when the next one of its queue takes its
/// place, so this is called just before the protocol is asked for the message's credits, one message at a time.
fn count_down(e: &Entry, msg: &Message, tally: &mut Tally) {
    if e.flow
        && let Some(receipt) = Receipt::for_message(&e.protocol, msg)
    {
        tally.replace(receipt);
    }
}

/// `Event.VIEW_CHANGE` for the application's protocols: `GMS` sends it down, then up (`GMS.installView`).
pub(super) struct ViewEvents(pub(super) Weak<RunningStack>);

impl MembershipListener for ViewEvents {
    fn view_accepted<'a>(&'a self, view: &'a View, subgroups: Option<&'a [View]>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let Some(stack) = self.0.upgrade() else { return };
            let chain = stack.chain();
            if !chain.iter().any(|e| e.application) {
                return;
            }
            let event = Event::ViewChange { view: view.clone(), subgroups: subgroups.map(<[View]>::to_vec) };
            let (below, above) = chain.split_at(gms(&chain));
            tell(below.iter().rev(), &event).await;
            tell(above.iter(), &event).await;
        })
    }
}

/// See [`RunningStack::transport_below`].
struct TransportBelow {
    stack: Weak<RunningStack>,
    key: u64,
    open: Arc<AtomicBool>,
    transport: Arc<dyn Transport>,
    /// For a [`ProtocolContext`], which an application's protocol keeps across a reconnect: what it asks goes to the
    /// stack's transport of the moment. `local_address` stays that of `transport`.
    follow: bool,
}

impl TransportBelow {
    /// `None` when no protocol of the application's is below.
    fn chain_below(&self) -> Option<(Arc<Chain>, usize)> {
        if !self.open.load(Ordering::Acquire) {
            return None;
        }
        let chain = self.stack.upgrade()?.chain();
        let at = chain.iter().position(|e| e.key == self.key)?;
        chain[..at].iter().any(|e| e.application).then_some((chain, at))
    }

    /// The stack's transport, for one that follows it.
    fn current(&self) -> Option<Arc<dyn Transport>> {
        if !self.follow {
            return None;
        }
        Some(self.stack.upgrade()?.links().transport.clone())
    }

    fn send_through<'a>(
        &'a self, transport: &'a Arc<dyn Transport>, physical_dest: Option<&'a Address>, msg: &'a Message,
    ) -> BoxFuture<'a, std::io::Result<()>> {
        let Some((chain, at)) = self.chain_below() else { return transport.send_wire(physical_dest, msg) };
        Box::pin(async move {
            // what a ported protocol sends of its own accord has no looped back copy: it is paid for at once
            let mut tally = Tally::default();
            for msg in down(chain[..at].iter().rev().filter(|e| e.application), msg.clone(), &mut tally).await {
                transport.send_wire(physical_dest, &msg).await?;
            }
            Ok(())
        })
    }
}

/// One method of the transport of the moment, boxed again only for a [`TransportBelow`] that follows the stack.
macro_rules! follow {
    ($self:ident, $method:ident($($arg:expr),*)) => {
        match $self.current() {
            Some(transport) => Box::pin(async move { transport.$method($($arg),*).await }),
            None => $self.transport.$method($($arg),*),
        }
    };
}

impl Transport for TransportBelow {
    fn bind_ip(&self) -> Option<std::net::IpAddr> {
        self.transport.bind_ip()
    }

    fn local_address(&self) -> &Address {
        self.transport.local_address()
    }
    fn connect(&self, cluster_name: &str) {
        self.current().as_ref().unwrap_or(&self.transport).connect(cluster_name)
    }
    fn remember_physical<'a>(&'a self, logical: Address, physical: Address) -> BoxFuture<'a, ()> {
        follow!(self, remember_physical(logical, physical))
    }
    fn physical_for<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        follow!(self, physical_for(logical))
    }
    fn cached_physical<'a>(&'a self, logical: &'a Address) -> BoxFuture<'a, Option<Address>> {
        follow!(self, cached_physical(logical))
    }
    fn clear_logical_address_cache<'a>(&'a self) -> BoxFuture<'a, ()> {
        follow!(self, clear_logical_address_cache())
    }
    fn set_address_finder(&self, finder: AddressFinder) {
        self.current().as_ref().unwrap_or(&self.transport).set_address_finder(finder)
    }
    fn set_view_members<'a>(&'a self, members: &'a [Address]) -> BoxFuture<'a, ()> {
        follow!(self, set_view_members(members))
    }
    fn send_wire<'a>(&'a self, physical_dest: Option<&'a Address>, msg: &'a Message) -> BoxFuture<'a, std::io::Result<()>> {
        match self.current() {
            Some(transport) => Box::pin(async move { self.send_through(&transport, physical_dest, msg).await }),
            None => self.send_through(&self.transport, physical_dest, msg),
        }
    }
    fn send_now(&self, msg: &Message, waiting: &mut Vec<Address>) -> bool {
        !self.follow && self.chain_below().is_none() && self.transport.send_now(msg, waiting)
    }
    fn send_queue(&self) -> Option<(usize, usize)> {
        self.current().as_ref().unwrap_or(&self.transport).send_queue()
    }
    fn decode_received(&self, sender: Address, bytes: &[u8]) -> Option<(Address, Message)> {
        self.current().as_ref().unwrap_or(&self.transport).decode_received(sender, bytes)
    }
    fn decode_received_all(&self, sender: Address, bytes: &[u8]) -> Vec<(Address, Message)> {
        self.current().as_ref().unwrap_or(&self.transport).decode_received_all(sender, bytes)
    }
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        follow!(self, stop())
    }
}

/// A protocol's place in a stack: what it sends to its neighbours through, `down_prot` and `up_prot` in JGroups, and
/// what the stack knows. Given to the function that creates the protocol ([`ProtocolClass::new`]); keep a clone to send
/// messages of its own.
#[derive(Clone)]
pub struct ProtocolContext {
    stack: Weak<RunningStack>,
    key: u64,
    id: i16,
    /// The address the stack had when the protocol was made.
    born: Address,
    transport: Arc<dyn Transport>,
    is_coord: Arc<AtomicBool>,
}

impl ProtocolContext {
    /// `Protocol.getId()`: the id the protocol puts its header on a message under. It is the one the class is
    /// registered under, or the configuration's `id` attribute; 0 for a protocol with neither.
    pub fn id(&self) -> i16 {
        self.id
    }

    /// `Protocol.getAddress()`: this member. A `connect` after a `disconnect` gives it a new address, so ask each time
    /// it is needed.
    pub fn local_address(&self) -> Address {
        self.stack.upgrade().map_or_else(|| self.born.clone(), |stack| stack.links().local_address.clone())
    }

    /// `down_prot.down(msg)`: sends a message through the protocols below this one. Its destination is a member, or
    /// `None` for every other member. Once the channel is gone it goes nowhere.
    pub async fn down(&self, mut msg: Message) -> std::io::Result<()> {
        let Some(stack) = self.stack.upgrade() else { return Ok(()) };
        let links = stack.links();
        let Some(at) = links.chain.iter().position(|e| e.key == self.key) else { return Ok(()) };
        if msg.src.is_none() {
            msg.src = Some(links.local_address.clone());
        }
        // nothing is looped back from here: what this member owes itself is paid as the receipts drop
        stack.send_below(&links, at, msg).await.map(drop)
    }

    /// `up_prot.up(msg)`: passes a message up from this protocol, to the application if no protocol above takes it. It
    /// waits its turn behind the message being received now, so this may be called from
    /// [`up_message`](Protocol::up_message).
    pub fn up(&self, msg: Message) {
        if let Some(stack) = self.stack.upgrade() {
            let _ = stack.links().raised.send((self.key, msg));
        }
    }

    /// The transport as this protocol reaches it: for a ported protocol to extend, whose constructor asks for one, and
    /// for the members' physical addresses. It is the stack's transport of the moment, but for its `local_address`,
    /// which is the one of the time the protocol was made.
    pub fn transport(&self) -> &Arc<dyn Transport> {
        &self.transport
    }

    /// Whether this member is the coordinator, kept current by `GMS`; the ported discovery protocols ask for it.
    pub fn coordinator_flag(&self) -> &Arc<AtomicBool> {
        &self.is_coord
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio::io::AsyncReadExt;
    use tokio::time::timeout;

    use super::*;
    use crate::transport::tcp::{Tcp, TcpConfig};
    use crate::wire::message::Payload;

    /// Notes the payload's first byte each time a message passes, and does to it what `then` says.
    struct Step {
        name: &'static str,
        then: Then,
        log: Arc<Mutex<Vec<String>>>,
        held: Mutex<Vec<(Address, Message)>>,
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Then {
        Pass,
        Consume,
        Split,
        /// Holds what comes up until message 1 is there, as `UNICAST3` does.
        HoldUntil1,
    }

    fn number(msg: &Message) -> u8 {
        match &msg.payload {
            crate::wire::message::Payload::Bytes { array: Some(b), offset, .. } => b[*offset],
            _ => 0,
        }
    }

    impl Step {
        fn log(&self, way: &str, what: impl std::fmt::Display) {
            self.log.lock().unwrap().push(format!("{} {way} {what}", self.name));
        }
    }

    impl Protocol for Step {
        fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
            self.log("up", number(&msg));
            let out = match self.then {
                Then::Consume => None,
                Then::HoldUntil1 => {
                    self.held.lock().unwrap().push((sender, msg));
                    None
                }
                _ => Some((sender, msg)),
            };
            Box::pin(std::future::ready(out))
        }
        fn up_batch<'a>(&'a self, _sender: Address, batch: MessageBatch) -> BoxFuture<'a, MessageBatch> {
            self.log("batch", batch.size());
            Box::pin(std::future::ready(batch))
        }
        fn drain_ready<'a>(&'a self) -> BoxFuture<'a, Vec<(Address, Message)>> {
            let mut held = self.held.lock().unwrap();
            let ready = held.iter().any(|(_, m)| number(m) == 1);
            let mut out = if ready { std::mem::take(&mut *held) } else { Vec::new() };
            out.sort_by_key(|(_, m)| number(m));
            Box::pin(std::future::ready(out))
        }
        fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
            self.log("down", number(&msg));
            Box::pin(std::future::ready((self.then != Then::Consume).then_some(msg)))
        }
        fn fans_out(&self) -> bool {
            self.then == Then::Split
        }
        fn down_fanout<'a>(&'a self, msg: Message) -> BoxFuture<'a, Vec<Message>> {
            Box::pin(std::future::ready(vec![msg.clone(), msg]))
        }
    }

    fn chain(steps: &[(&'static str, Then, bool)]) -> (Chain, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let step = |(i, (name, then, application)): (usize, &(&'static str, Then, bool))| {
            let step = Step { name, then: *then, log: log.clone(), held: Mutex::default() };
            Arc::new(Entry::new(i as u64, name, *application, Arc::new(step)))
        };
        (steps.iter().enumerate().map(step).collect(), log)
    }

    fn from_peer(n: u8) -> (Address, Message) {
        let mut msg = Message::bytes(None, vec![n]);
        msg.src = Some(Address::uuid(1, 1));
        (Address::uuid(1, 1), msg)
    }

    fn numbers(out: &[(Address, Message)]) -> Vec<u8> {
        out.iter().map(|(_, m)| number(m)).collect()
    }

    #[tokio::test]
    async fn a_message_passes_up_and_down_until_a_protocol_consumes_it() {
        let (c, log) = chain(&[("LOW", Then::Pass, false), ("MID", Then::Consume, false), ("TOP", Then::Pass, false)]);
        assert!(up(&c, 0, vec![from_peer(5)]).await.0.is_empty());
        assert!(down(c.iter().rev(), from_peer(6).1, &mut Tally::default()).await.is_empty());
        assert_eq!(*log.lock().unwrap(), ["LOW up 5", "MID up 5", "TOP down 6", "MID down 6"]);
    }

    #[tokio::test]
    async fn what_a_protocol_releases_passes_the_protocols_above_it_only() {
        let (c, log) = chain(&[("LOW", Then::Pass, false), ("BUFFER", Then::HoldUntil1, false), ("TOP", Then::Pass, false), ("APP", Then::Pass, true)]);
        assert!(up(&c, 0, vec![from_peer(2)]).await.0.is_empty());
        assert_eq!(numbers(&up(&c, 0, vec![from_peer(1)]).await.0), [1, 2]);
        assert_eq!(*log.lock().unwrap(), ["LOW up 2", "BUFFER up 2", "LOW up 1", "BUFFER up 1", "TOP up 1", "TOP up 2", "APP batch 2"]);
    }

    #[tokio::test]
    async fn fragments_pass_the_protocols_below_one_by_one() {
        let (c, log) = chain(&[("LOW", Then::Pass, false), ("SPLIT", Then::Split, false)]);
        assert_eq!(down(c.iter().rev(), from_peer(9).1, &mut Tally::default()).await.len(), 2);
        assert_eq!(*log.lock().unwrap(), ["LOW down 9", "LOW down 9"]);
    }

    /// What an application's protocol sees of `frames`, all received before the receive task looks.
    async fn run_over(frames: impl IntoIterator<Item = (Address, Message)>) -> Vec<String> {
        let is_coord = Arc::new(AtomicBool::new(false));
        let local = Address::uuid(9, 9);
        let (transport, _) = crate::transport::shared_loopback::SharedLoopback::new(local.clone(), is_coord.clone());
        let (tx, rx) = mpsc::unbounded_channel();
        for (sender, msg) in frames {
            let mut bytes = Vec::new();
            crate::wire::message::write_message(&msg, msg.dest.is_none(), &mut bytes);
            tx.send((sender, bytes)).unwrap();
        }
        drop(tx);
        let (stack, incoming) = RunningStack::new("SHARED_LOOPBACK", Arc::new(transport), rx, local, is_coord, 9);
        let (c, log) = chain(&[("APP", Then::Pass, true)]);
        stack.set_chain(c);
        stack.run(incoming, |_, _| ()).await;
        let log = log.lock().unwrap();
        log.clone()
    }

    fn unicast(sender: Address, n: u8) -> (Address, Message) {
        let mut msg = Message::bytes(Some(Address::uuid(9, 9)), vec![n]);
        msg.src = Some(sender.clone());
        (sender, msg)
    }

    #[tokio::test]
    async fn queued_regular_unicasts_of_one_sender_go_up_together_and_nothing_else_joins_them() {
        let (a, b) = (Address::uuid(1, 1), Address::uuid(2, 2));
        let mut oob = unicast(a.clone(), 5);
        oob.1.set_flag(FLAG_OOB);
        let of_a = |n| unicast(a.clone(), n);
        let frames = [of_a(1), of_a(2), of_a(3), from_peer(4), oob, of_a(6), unicast(b.clone(), 7), unicast(b, 8)];
        assert_eq!(run_over(frames).await, ["APP batch 3", "APP up 4", "APP up 5", "APP up 6", "APP batch 2"]);
    }

    #[tokio::test]
    async fn a_long_queue_goes_up_in_bounded_parts() {
        let frames = (0..MAX_MERGED + 2).map(|_| unicast(Address::uuid(1, 1), 1));
        assert_eq!(run_over(frames).await, [format!("APP batch {MAX_MERGED}"), "APP batch 2".to_string()]);
    }

    #[test]
    fn a_batch_has_one_sender_and_one_destination_and_oob_messages_apart() {
        let mut oob = from_peer(3);
        oob.1.set_flag(FLAG_OOB);
        let mut unicast = from_peer(4);
        unicast.1.dest = Some(Address::uuid(2, 2));
        let sizes: Vec<_> = batches([from_peer(1), from_peer(2), oob, unicast].into_iter()).iter().map(|(_, b)| (b.size(), b.mode, b.multicast)).collect();
        assert_eq!(sizes, [(2, Some(Mode::Reg), true), (1, Some(Mode::Oob), true), (1, Some(Mode::Reg), false)]);
    }

    // No protocol here sends anything again: what is not queued is lost.
    #[tokio::test]
    async fn a_multicast_waits_for_a_member_whose_queue_is_full() {
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = TcpConfig {
            bind_addr: std::net::Ipv4Addr::LOCALHOST.into(), bind_port: 0, port_range: 0, tcp_nodelay: true, use_acks: false,
        };
        let (tcp, frames) = Tcp::bind(&config).await.unwrap();
        tcp.set_cluster_name("queues");
        let tcp = Arc::new(tcp);
        let port = silent.local_addr().unwrap().port();
        tcp.remember_physical(Address::random_uuid(), Address::ip4(127, 0, 0, 1, port)).await;
        let (stack, _incoming) = RunningStack::new("TCP", tcp.clone(), frames, Address::random_uuid(), Arc::default(), 0);
        let message = |n: u32| {
            let mut msg = Message::bytes(None, [&n.to_be_bytes()[..], &[0; 10_000]].concat());
            msg.src = Some(Address::uuid(0, 1));
            msg
        };
        // the first one makes the connection: no multicast waits for a member that is being dialled
        stack.send(message(0)).await.unwrap();
        let (mut socket, _) = silent.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut sent = 1;
        while timeout(Duration::from_millis(500), stack.send(message(sent))).await.is_ok() {
            sent += 1;
            assert!(sent < 5_000, "no send waits for a member that does not read");
        }

        let mut head = [0; 8];
        socket.read_exact(&mut head).await.unwrap();
        socket.read_exact(&mut vec![0; u16::from_be_bytes([head[6], head[7]]) as usize]).await.unwrap();
        let mut numbers = Vec::new();
        while numbers.len() < sent as usize {
            let length = timeout(Duration::from_secs(5), socket.read_u32()).await.expect("all of them come").unwrap();
            let mut frame = vec![0; length as usize];
            socket.read_exact(&mut frame).await.unwrap();
            for (_, msg) in tcp.decode_received_all(Address::ip4(127, 0, 0, 1, 1), &frame) {
                let Payload::Bytes { array: Some(body), offset, .. } = msg.payload else { panic!("no payload") };
                numbers.push(u32::from_be_bytes(body[offset..offset + 4].try_into().unwrap()));
            }
        }
        assert!(numbers.iter().copied().eq(0..sent));
        tcp.stop().await;
    }
}
