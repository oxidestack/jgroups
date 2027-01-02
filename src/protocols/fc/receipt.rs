//! What flow control owes for a message on its way to the application. `FlowControl.up` gives credits back after
//! `up_prot.up` returns, so an application that blocks throttles its senders. Delivery here runs on tasks of its own,
//! so the debt travels with the message and is paid when this is dropped: after the callback returns, after
//! `receive()` hands the message out, or wherever the message ends before that.

use std::any::Any;
use std::sync::Arc;

use crate::stack::Protocol;
use crate::wire::address::Address;
use crate::wire::message::Message;

use super::{Mfc, Ufc};

/// `UFC` or `MFC`, found in a protocol of the stack.
#[derive(Clone, Copy)]
enum Flow<'a> {
    Ufc(&'a Ufc),
    Mfc(&'a Mfc),
}

impl Flow<'_> {
    /// The bytes of `msg` that are counted.
    fn counts(self, msg: &Message) -> Option<i64> {
        match self {
            Flow::Ufc(ufc) => ufc.counts(msg),
            Flow::Mfc(mfc) => mfc.counts(msg),
        }
    }
}

/// The flow control `protocol` is, or extends.
fn flow(protocol: &dyn Protocol) -> Option<Flow<'_>> {
    let any: &dyn Any = protocol;
    if let Some(ufc) = any.downcast_ref::<Ufc>() {
        Some(Flow::Ufc(ufc))
    } else if let Some(mfc) = any.downcast_ref::<Mfc>() {
        Some(Flow::Mfc(mfc))
    } else {
        flow(protocol.base()?)
    }
}

pub(crate) fn is_flow_control(protocol: &dyn Protocol) -> bool {
    flow(protocol).is_some()
}

/// `bytes` of one sender's messages, unpaid.
pub(crate) struct Receipt {
    protocol: Arc<dyn Protocol>,
    sender: Address,
    bytes: i64,
    multicast: bool,
    oob: bool,
}

impl Receipt {
    /// What `protocol` counts for `msg`, if it counts it.
    pub(crate) fn for_message(protocol: &Arc<dyn Protocol>, msg: &Message) -> Option<Receipt> {
        let bytes = flow(&**protocol)?.counts(msg)?;
        Some(Receipt {
            protocol: protocol.clone(),
            sender: msg.src.clone()?,
            bytes,
            multicast: msg.dest.is_none(),
            oob: msg.is_flag_set(crate::wire::message::FLAG_OOB),
        })
    }

    /// Whether both are owed to one sender for one queue of deliveries.
    fn same_queue(&self, other: &Receipt) -> bool {
        Arc::ptr_eq(&self.protocol, &other.protocol) && self.queue_of(&other.sender, other.multicast, other.oob)
    }

    fn queue_of(&self, sender: &Address, multicast: bool, oob: bool) -> bool {
        self.multicast == multicast && self.oob == oob && self.sender == *sender
    }
}

impl Drop for Receipt {
    fn drop(&mut self) {
        let Some(flow) = flow(&*self.protocol) else { return };
        let grant = match flow {
            Flow::Ufc(ufc) => ufc.charge(&self.sender, self.bytes),
            Flow::Mfc(mfc) => mfc.charge(&self.sender, self.bytes),
        };
        // a grant is due once in many messages: only then is there something to send
        if grant > 0
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (protocol, sender) = (self.protocol.clone(), self.sender.clone());
            runtime.spawn(async move {
                match self::flow(&*protocol) {
                    Some(Flow::Ufc(ufc)) => ufc.send_credit(sender, grant).await,
                    Some(Flow::Mfc(mfc)) => mfc.send_credit(sender, grant).await,
                    None => {}
                }
            });
        }
    }
}

/// The receipts of one pass through the stack. A pass mostly has one, which is kept without an allocation.
#[derive(Default)]
pub(crate) struct Tally {
    first: Option<Receipt>,
    more: Vec<Receipt>,
}

impl Tally {
    fn find(&mut self, like: &Receipt) -> Option<&mut Receipt> {
        self.first.iter_mut().chain(&mut self.more).find(|r| r.same_queue(like))
    }

    fn push(&mut self, receipt: Receipt) {
        match self.first {
            None => self.first = Some(receipt),
            Some(_) => self.more.push(receipt),
        }
    }

    /// Messages coming up through `protocol`: what one queue is owed adds up, and is paid when the last of its messages
    /// is done, as for a `MessageBatch`.
    pub(crate) fn count(&mut self, protocol: &Arc<dyn Protocol>, messages: &[(Address, Message)]) {
        let Some(flow) = flow(&**protocol) else { return };
        for (_, msg) in messages {
            let (Some(bytes), Some(sender)) = (flow.counts(msg), &msg.src) else { continue };
            let (multicast, oob) = (msg.dest.is_none(), msg.is_flag_set(crate::wire::message::FLAG_OOB));
            let mut held = self.first.iter_mut().chain(&mut self.more);
            match held.find(|r| Arc::ptr_eq(&r.protocol, protocol) && r.queue_of(sender, multicast, oob)) {
                Some(held) => held.bytes += bytes,
                None => self.push(Receipt { protocol: protocol.clone(), sender: sender.clone(), bytes, multicast, oob }),
            }
        }
    }

    /// A message going down whose sender gets its own copy: only the last one is held for that copy, the fragments
    /// before it are paid at once, as when `FRAG2` takes the looped back ones in.
    pub(crate) fn replace(&mut self, receipt: Receipt) {
        match self.find(&receipt) {
            Some(held) => *held = receipt,
            None => self.push(receipt),
        }
    }

    /// The only message of a pass, or a looped back copy: what it takes with it. The rest is paid.
    pub(crate) fn take_for(self, msg: &Message) -> Option<Owed> {
        let (sender, multicast, oob) = (msg.src.as_ref()?, msg.dest.is_none(), msg.is_flag_set(crate::wire::message::FLAG_OOB));
        self.first.into_iter().chain(self.more).find(|r| r.queue_of(sender, multicast, oob)).map(Owed::One)
    }

    /// For the several messages of a pass, each sharing the receipt of its queue.
    pub(crate) fn share(self) -> Shares {
        Shares(self.first.into_iter().chain(self.more).map(Arc::new).collect())
    }
}

pub(crate) struct Shares(Vec<Arc<Receipt>>);

impl Shares {
    pub(crate) fn of(&self, msg: &Message) -> Option<Owed> {
        let (sender, multicast, oob) = (msg.src.as_ref()?, msg.dest.is_none(), msg.is_flag_set(crate::wire::message::FLAG_OOB));
        self.0.iter().find(|r| r.queue_of(sender, multicast, oob)).map(|r| Owed::Shared(r.clone()))
    }
}

/// What a message to deliver carries: dropping it pays.
#[allow(dead_code, reason = "held for its drop")]
pub(crate) enum Owed {
    One(Receipt),
    Shared(Arc<Receipt>),
}
