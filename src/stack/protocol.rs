//! [`Protocol`]: one layer of the stack, ported or the application's own (`upstream/src/org/jgroups/stack/Protocol.java`).

use std::any::Any;
use std::future::ready;
use std::sync::Arc;

use super::{BoxFuture, BuildError};
use crate::wire::address::Address;
use crate::wire::batch::MessageBatch;
use crate::wire::message::Message;
use crate::wire::view::View;

/// What the stack tells an application's protocols besides messages. JGroups sends each of these past every protocol
/// once, `CONNECT` and `DISCONNECT` down, `VIEW_CHANGE` down below `GMS` and up above it; here they arrive in the same
/// order at [`Protocol::event`]. A protocol cannot withhold one from the others.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// `Event.CONNECT`: the channel is about to join the cluster of this name.
    Connect(String),
    /// `Event.DISCONNECT`: the channel leaves. A protocol above `GMS` hears it before the member has left, one below
    /// afterwards.
    Disconnect,
    /// `Event.VIEW_CHANGE`: a new view is installed; the application has not seen it yet.
    ViewChange {
        /// The view.
        view: View,
        /// The views that merged into it, when it is a `MergeView`.
        subgroups: Option<Vec<View>>,
    },
}

/// The future of an empty `Vec`.
struct Nothing;

impl std::future::Future for Nothing {
    type Output = Vec<(Address, Message)>;
    fn poll(self: std::pin::Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        std::task::Poll::Ready(Vec::new())
    }
}

/// One protocol of the stack. An application implements it to put its own protocol between the ported ones: every
/// method has a default that passes the message on or does nothing, so an implementation is what it changes, as a
/// subclass of `org.jgroups.stack.Protocol` is. [`ProtocolClass`](super::ProtocolClass) names it and creates it.
///
/// # Messages
///
/// A message going down passes the protocols from the top of the stack to the transport, one coming up from the
/// transport to the top. Each returns the message to pass it on, changed or not, or `None` to end its way there. What a
/// protocol sends of its own accord goes through its [`ProtocolContext`](super::ProtocolContext).
///
/// Messages coming up are handled by one task, so a method that waits for another message to arrive never sees
/// it: spawn a task for that. A message a member sends to itself, and its own copy of a multicast, do not pass the
/// protocols; they are handed to the application directly.
///
/// # Extending a ported protocol
///
/// A type that holds a ported protocol and returns it from [`base`](Self::base) is that protocol's subclass: every
/// method it does not define is the ported one's, and one it defines calls `self.base.up_message(..)` where Java calls
/// `super.up(..)`. A subclass of a discovery protocol also implements
/// [`Discovery`](crate::protocols::discovery::Discovery) and is made with
/// [`ProtocolClass::discovery`](super::ProtocolClass::discovery).
///
/// This works for the protocols that need no other one: `TCPPING`, `DNS_PING`, `UFC`, `MFC` and `FRAG2`. The stack wires
/// `NAKACK2`, `UNICAST3`, `STABLE`, `GMS`, `MERGE3`, `FD_ALL3` and `VERIFY_SUSPECT2` to each other by their types, and a
/// subclass cannot take the place of one.
///
/// ```
/// use std::sync::Arc;
/// use jgroups::protocols::frag2::{Frag2, Frag2Config};
/// use jgroups::stack::{BoxFuture, Event, Protocol};
///
/// /// FRAG2 that says when the view changes.
/// struct TalkativeFrag2 {
///     base: Arc<Frag2>,
/// }
///
/// impl Protocol for TalkativeFrag2 {
///     fn base(&self) -> Option<&dyn Protocol> {
///         Some(&*self.base)
///     }
///     fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
///         if let Event::ViewChange { view, .. } = event {
///             println!("{} members", view.members.len());
///         }
///         self.base.event(event)
///     }
/// }
/// ```
pub trait Protocol: Any + Send + Sync {
    /// The ported protocol this one extends; `None` for a protocol of its own.
    fn base(&self) -> Option<&dyn Protocol> {
        None
    }

    /// `Event.SET_LOCAL_ADDRESS`, given to a protocol that stays in the stack over a reconnect: the channel has a new
    /// address and a new transport, which listens at `physical`. The ported protocols that can be extended take them
    /// and drop what they knew of the connection before.
    #[doc(hidden)]
    fn set_address(&self, local: &Address, physical: &Address) {
        if let Some(base) = self.base() {
            base.set_address(local, physical);
        }
    }

    /// `Protocol.up(Message)`. `sender` is the address the frame came from, the peer's physical one on `TCP`;
    /// `msg.src` is the member.
    fn up_message<'a>(&'a self, sender: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        match self.base() {
            Some(base) => base.up_message(sender, msg),
            None => Box::pin(ready(Some((sender, msg)))),
        }
    }

    /// Whether a message coming up goes on as it is, so that [`up_message`](Self::up_message) need not be called for
    /// it. Asked of the ported protocols only.
    #[doc(hidden)]
    fn passes_up(&self, _msg: &Message) -> bool {
        false
    }

    /// Whether a message going down goes on as it is, so that [`down_message`](Self::down_message) or
    /// [`down_fanout`](Self::down_fanout) need not be called for it. Asked of the ported protocols only.
    #[doc(hidden)]
    fn passes_down(&self, _msg: &Message) -> bool {
        false
    }

    /// What came up together, two or more messages of any sender, destination and kind. Returns what goes on. The
    /// default hands each message to [`up_message`](Self::up_message). Called on the ported protocols only; an
    /// application's get [`up_batch`](Self::up_batch).
    #[doc(hidden)]
    fn up_all<'a>(&'a self, messages: Vec<(Address, Message)>) -> BoxFuture<'a, Vec<(Address, Message)>> {
        Box::pin(async move {
            let mut left = Vec::with_capacity(messages.len());
            for (sender, msg) in messages {
                if self.passes_up(&msg) {
                    left.push((sender, msg));
                } else {
                    left.extend(self.up_message(sender, msg).await);
                }
            }
            left
        })
    }

    /// `Protocol.up(MessageBatch)`: messages of one sender that came up together, two or more. What is left in the
    /// batch goes on. The default hands each message to [`up_message`](Self::up_message). Called on the application's
    /// protocols only.
    fn up_batch<'a>(&'a self, sender: Address, batch: MessageBatch) -> BoxFuture<'a, MessageBatch> {
        Box::pin(async move {
            let mut left = MessageBatch::with_capacity(batch.size());
            (left.dest, left.sender, left.cluster_name) = (batch.dest.clone(), batch.sender.clone(), batch.cluster_name.clone());
            (left.multicast, left.mode) = (batch.multicast, batch.mode);
            for msg in batch.into_messages() {
                if let Some((_, msg)) = self.up_message(sender.clone(), msg).await {
                    left.add(msg);
                }
            }
            left
        })
    }

    /// `Protocol.down(Message)`.
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        match self.base() {
            Some(base) => base.down_message(msg),
            None => Box::pin(ready(Some(msg))),
        }
    }

    /// [`down_message`](Self::down_message) when it has nothing to wait for. True: `msg` is what goes on, which the
    /// protocol may have kept too, so a change of it from here on is made to a copy ([`Arc::make_mut`]). False:
    /// nothing has happened, and `down_message` is called. Asked of the ported protocols only.
    #[doc(hidden)]
    fn down_now(&self, _msg: &mut Arc<Message>) -> bool {
        false
    }

    /// Whether [`down_fanout`](Self::down_fanout) is called in place of [`down_message`](Self::down_message). Asked
    /// once, when the protocol enters the stack.
    fn fans_out(&self) -> bool {
        self.base().is_some_and(|base| base.fans_out())
    }

    /// [`down_message`](Self::down_message) for a protocol that makes several messages of one, as `FRAG2` does; for one
    /// whose [`fans_out`](Self::fans_out) is true.
    fn down_fanout<'a>(&'a self, msg: Message) -> BoxFuture<'a, Vec<Message>> {
        match self.base() {
            Some(base) => base.down_fanout(msg),
            None => Box::pin(async move { self.down_message(msg).await.into_iter().collect() }),
        }
    }

    /// The messages a buffering protocol releases: `NAKACK2` and `UNICAST3` keep what arrives in
    /// [`up_message`](Self::up_message) until the messages before it are there, and one message can release many.
    /// Called after every pass through [`up_message`](Self::up_message); what it returns goes on to the protocol above.
    fn drain_ready<'a>(&'a self) -> BoxFuture<'a, Vec<(Address, Message)>> {
        match self.base() {
            Some(base) => base.drain_ready(),
            // asked of every protocol for every frame: a future without a size costs no allocation
            None => Box::pin(Nothing),
        }
    }

    /// `Protocol.up(Event)` and `Protocol.down(Event)`; see [`Event`].
    fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
        match self.base() {
            Some(base) => base.event(event),
            None => Box::pin(ready(())),
        }
    }

    /// `Protocol.start()`: the channel connects. Called from the bottom of the stack to the top, before
    /// [`Event::Connect`]; an error fails the connect.
    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        match self.base() {
            Some(base) => base.start(),
            None => Box::pin(ready(Ok(()))),
        }
    }

    /// `Protocol.stop()`: the channel has left the cluster, or the protocol is taken out of the stack. Called from the
    /// top of the stack to the bottom while the transport still sends. End the tasks [`start`](Self::start) began.
    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        match self.base() {
            Some(base) => base.stop(),
            None => Box::pin(ready(())),
        }
    }
}
