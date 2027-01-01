//! `org.jgroups.util.MessageCache` (`util/MessageCache.java`): messages kept per sender until they are drained.
//! `UNICAST3` keeps what arrives before the first message of its connection in one.

use std::collections::HashMap;

use crate::wire::address::Address;
use crate::wire::message::Message;

/// `MessageCache`: the messages of each sender, in the order they were added.
#[derive(Debug, Default)]
pub struct MessageCache {
    map: HashMap<Address, Vec<Message>>,
}

impl MessageCache {
    /// An empty cache.
    pub fn new() -> MessageCache {
        MessageCache::default()
    }

    /// `add(Address, Message)`: puts the message after the sender's others.
    pub fn add(&mut self, sender: Address, msg: Message) {
        self.map.entry(sender).or_default().push(msg);
    }

    /// `drain(Address)`: takes the sender's messages out; `None` when there are none.
    pub fn drain(&mut self, sender: &Address) -> Option<Vec<Message>> {
        self.map.remove(sender)
    }

    /// Drops the messages of the senders `keep` refuses.
    pub fn retain(&mut self, mut keep: impl FnMut(&Address) -> bool) {
        self.map.retain(|sender, _| keep(sender));
    }

    /// `clear()`.
    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// `size()`: the messages of all senders.
    pub fn len(&self) -> usize {
        self.map.values().map(Vec::len).sum()
    }

    /// `isEmpty()`.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}
