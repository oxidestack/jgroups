//! `MessageBatch` (`upstream/src/org/jgroups/util/MessageBatch.java`) and the batch wire frame
//! (`Util.writeMessageListHeader`/`writeMessageList`/`readMessageBatch`).
//!
//! Upstream keeps the messages in a `FastArray<Message>`: a removed message leaves its slot empty rather than
//! shifting the ones after it. `Vec<Option<Message>>` does the same, beside a count of the messages and the
//! `FastArray`'s capacity, which only ever grows. Where Java walks or changes the array through an iterator, here the
//! slots are read and written by index ([`MessageBatch::get`], [`MessageBatch::replace`], [`MessageBatch::remove`]).

use crate::wire::address::{self, Address};
use crate::wire::message::{self, Message};
use crate::wire::stream::{WireError, WireReader, WireResult, WireWrite};

/// `MessageBatch.Mode`: which kind of messages a batch holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Only OOB messages.
    Oob,
    /// Only regular messages.
    Reg,
}

/// `org.jgroups.util.MessageBatch`: messages from one sender to one destination, passed up the stack together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageBatch {
    /// Where the messages were sent; `None` for a multicast.
    pub dest: Option<Address>,
    /// The member that sent them.
    pub sender: Option<Address>,
    /// The cluster name the transport header carried.
    pub cluster_name: Option<Vec<u8>>,
    /// Whether the messages were multicast.
    pub multicast: bool,
    /// The kind of the batch, set once, by its first message or by whoever built it; `None` until then. A message of the
    /// other kind added later does not change it.
    pub mode: Option<Mode>,
    messages: Vec<Option<Message>>,
    /// The messages in `messages`, removed ones not counted.
    live: usize,
    /// `FastArray.capacity()`: the slots the batch has room for before it grows.
    capacity: usize,
}

/// `FastArray.increment`: the spare slots a batch gets when it grows.
const INCREMENT: usize = 5;

impl MessageBatch {
    /// An empty batch with no mode, sender or destination.
    pub fn new() -> MessageBatch {
        MessageBatch { dest: None, sender: None, cluster_name: None, multicast: false, mode: None, messages: Vec::new(), live: 0, capacity: 0 }
    }

    /// [`Self::new`] with room for `capacity` messages.
    pub fn with_capacity(capacity: usize) -> MessageBatch {
        MessageBatch { messages: Vec::with_capacity(capacity), capacity, ..MessageBatch::new() }
    }

    /// `MessageBatch(Collection<Message>)`, `MessageBatch.java:46-50`.
    pub fn from_messages(msgs: Vec<Message>) -> MessageBatch {
        let mut b = MessageBatch::with_capacity(msgs.len());
        for m in msgs {
            b.add(m);
        }
        b
    }

    /// The messages, in order.
    pub fn into_messages(self) -> impl Iterator<Item = Message> {
        self.messages.into_iter().flatten()
    }

    /// The number of non-null (i.e. not-yet-removed) messages — `MessageBatch.size()`,
    /// `MessageBatch.java:223-225`.
    pub fn size(&self) -> usize {
        self.live
    }

    /// Whether the batch holds no message.
    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }

    /// `capacity()`: how many slots the batch has room for before it grows; [`Self::size`] counts the messages,
    /// [`Self::slots`] the slots in use.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// `MessageBatch.add(Message)`, `MessageBatch.java:114-129`.
    pub fn add(&mut self, msg: Message) {
        if self.messages.len() >= self.capacity {
            self.capacity = self.messages.len() + INCREMENT;
        }
        self.messages.push(Some(msg));
        self.live += 1;
        self.determine_mode();
    }

    /// `add(Message, false)`: adds `msg` only if the batch has room for it. Returns whether it was added.
    pub fn try_add(&mut self, msg: Message) -> bool {
        let room = self.messages.len() < self.capacity;
        if room {
            self.add(msg);
        }
        room
    }

    /// `add(Collection<Message>)` and `add(Message[], int)`: appends `msgs` and returns how many there were.
    pub fn add_all<I>(&mut self, msgs: I) -> usize
    where
        I: IntoIterator<Item = Message>,
        I::IntoIter: ExactSizeIterator,
    {
        let msgs = msgs.into_iter();
        let added = msgs.len();
        self.grow_for(added);
        self.messages.extend(msgs.map(Some));
        self.live += added;
        self.determine_mode();
        added
    }

    /// `add(MessageBatch, boolean)`: appends copies of `other`'s messages, all of them when `resize`, else as many as
    /// there is room for. Returns how many were added. Upstream throws for a batch added to itself; here the borrows
    /// rule that out.
    pub fn add_batch(&mut self, other: &MessageBatch, resize: bool) -> usize {
        if resize {
            self.grow_for(other.live);
        }
        let added = other.live.min(self.capacity.saturating_sub(self.messages.len()));
        self.messages.extend(other.iter().take(added).cloned().map(Some));
        self.live += added;
        self.determine_mode();
        added
    }

    /// `set(Address, Address, Message[])`: replaces the destination, the sender and the messages.
    pub fn set(&mut self, dest: Option<Address>, sender: Option<Address>, msgs: Vec<Message>) {
        (self.dest, self.sender) = (dest, sender);
        (self.live, self.capacity) = (msgs.len(), msgs.len());
        self.messages.clear();
        self.messages.extend(msgs.into_iter().map(Some));
        self.determine_mode();
    }

    /// The slots in use, those of removed messages included: the bound of the indices [`Self::get`] takes. A message
    /// added while walking the indices raises it.
    pub fn slots(&self) -> usize {
        self.messages.len()
    }

    /// The message in slot `index`; `None` if it was removed or the index is out of range (`FastArray.get`).
    pub fn get(&self, index: usize) -> Option<&Message> {
        self.messages.get(index)?.as_ref()
    }

    /// `FastArray.set`: puts `msg` into slot `index`, a removed one too. An index at or past [`Self::slots`] changes
    /// nothing.
    pub fn replace(&mut self, index: usize, msg: Message) {
        if let Some(slot) = self.messages.get_mut(index)
            && slot.replace(msg).is_none()
        {
            self.live += 1;
        }
    }

    /// `FastArray.remove`: takes the message out of slot `index`, leaving the other slots where they are.
    pub fn remove(&mut self, index: usize) -> Option<Message> {
        let msg = self.messages.get_mut(index)?.take();
        self.live -= usize::from(msg.is_some());
        msg
    }

    /// The first message still in the batch.
    pub fn first(&self) -> Option<&Message> {
        self.iter().next()
    }

    /// The last message still in the batch.
    pub fn last(&self) -> Option<&Message> {
        self.messages.iter().rev().flatten().next()
    }

    /// `totalSize()`: the marshalled sizes of the messages added up ([`Message::size`]).
    pub fn total_size(&self) -> usize {
        self.iter().map(Message::size).sum()
    }

    /// `length()`: the payload lengths of the messages added up ([`Message::length`]).
    pub fn length(&self) -> usize {
        self.iter().map(Message::length).sum()
    }

    fn grow_for(&mut self, added: usize) {
        let end = self.messages.len() + added;
        if end > self.capacity {
            self.capacity = end + INCREMENT;
        }
    }

    /// `MessageBatch.clear()`, `MessageBatch.java:205-208`: drops every message but keeps the
    /// batch usable (equivalent to `Vec::clear`, since this crate doesn't reuse capacity the way
    /// `FastArray` does).
    pub fn clear(&mut self) {
        self.messages.clear();
        self.live = 0;
    }

    /// `MessageBatch.removeIf(Predicate, boolean)`: removes every message matching `filter`, or, when `match_all` is
    /// false, the first one only.
    pub fn remove_if(&mut self, mut filter: impl FnMut(&Message) -> bool, match_all: bool) {
        for slot in self.messages.iter_mut() {
            if slot.as_ref().is_some_and(&mut filter) {
                *slot = None;
                self.live -= 1;
                if !match_all {
                    break;
                }
            }
        }
    }

    /// `MessageBatch.transferFrom(MessageBatch, boolean)`: this batch's messages become `other`'s, slot for slot;
    /// what it held is dropped. When `clear` is true they are moved out of `other`, else copied. An `other` without
    /// messages changes nothing. Returns how many messages came over.
    pub fn transfer_from(&mut self, other: &mut MessageBatch, clear: bool) -> usize {
        let n = other.live;
        if n == 0 {
            return 0;
        }
        self.capacity = self.capacity.max(other.capacity);
        if clear {
            self.messages.clear();
            self.messages.append(&mut other.messages);
            other.live = 0;
        } else {
            self.messages.clone_from(&other.messages);
        }
        self.live = n;
        self.determine_mode();
        n
    }

    /// `MessageBatch.resize(int)`: makes room for `new_capacity` messages. A batch never shrinks.
    pub fn resize(&mut self, new_capacity: usize) {
        if new_capacity > self.capacity {
            self.capacity = new_capacity;
            self.messages.reserve(new_capacity - self.messages.len());
        }
    }

    /// The messages still in the batch, in order.
    pub fn iter(&self) -> impl Iterator<Item = &Message> {
        self.messages.iter().filter_map(|m| m.as_ref())
    }

    /// Whether any message in the batch satisfies `pred`.
    pub fn any_match(&self, pred: impl FnMut(&Message) -> bool) -> bool {
        self.iter().any(pred)
    }

    /// `MessageBatch.determineMode()`.
    fn determine_mode(&mut self) {
        if self.mode.is_none() {
            let first = self.messages.iter().flatten().next();
            self.mode = first.map(|m| if m.is_flag_set(message::FLAG_OOB) { Mode::Oob } else { Mode::Reg });
        }
    }
}

impl Default for MessageBatch {
    fn default() -> Self {
        MessageBatch::new()
    }
}

// ------------------------------------- Batch wire frame -------------------------------------

/// `Util.writeMessageListHeader`, `Util.java:1467-1479`: `short version`, `byte flags`
/// (`LIST=1`, plus `MULTICAST=2`), `Addr dest`, `Addr src`, `short cluster_len` + bytes,
/// `int count`.
pub fn write_message_list_header(
    dest: Option<&Address>,
    src: Option<&Address>,
    cluster_name: Option<&[u8]>,
    num_msgs: i32,
    multicast: bool,
    out: &mut Vec<u8>,
) {
    out.write_i16(crate::wire::version::VERSION as i16);
    let mut flags: u8 = 1; // LIST
    if multicast {
        flags += 2; // MULTICAST
    }
    out.write_byte(flags);
    address::write_address(dest, out);
    address::write_address(src, out);
    match cluster_name {
        None => out.write_i16(-1),
        Some(c) => {
            out.write_i16(c.len() as i16);
            out.extend_from_slice(c);
        }
    }
    out.write_i32(num_msgs);
}

/// `Util.writeMessageList(Address, Address, byte[], List<Message>, DataOutput, boolean)`: the header above, then
/// `count` × (`short type` + the message without addresses, `Message::write_to_no_addrs`). Each message keeps all
/// its headers, its `TpHeader` among them.
pub fn write_message_list(
    dest: Option<&Address>,
    src: Option<&Address>,
    cluster_name: Option<&[u8]>,
    msgs: &[Message],
    multicast: bool,
    out: &mut Vec<u8>,
) {
    write_message_list_header(dest, src, cluster_name, msgs.len() as i32, multicast, out);
    for msg in msgs {
        out.write_i16(msg.get_type());
        msg.write_to_no_addrs(src, out);
    }
}

/// `Util.readMessageBatch(DataInput, boolean, MessageFactory)`, `Util.java:1530-1556`, fused with
/// consuming the version/flags fields `writeMessageListHeader` wrote (`Util.java:1467-1479`):
/// upstream's `readMessageBatch` assumes its caller — the transport's own frame dispatcher, which
/// this crate doesn't have — already stripped `short version` and
/// `byte flags` (the `LIST`/`MULTICAST` bits) before handing it the rest of the frame. Here that
/// stripping happens inside this function instead, and `multicast` comes back from the frame
/// rather than being passed in. Splits into `(regular, oob)` batches by each message's `OOB` flag,
/// exactly as upstream returns `[reg, oob]` — spelled here as a
/// `(Option<MessageBatch>, Option<MessageBatch>)` pair instead of a 2-element array.
pub fn read_message_batch(inp: &mut WireReader<'_>) -> (u16, bool, Option<MessageBatch>, Option<MessageBatch>) {
    try_read_message_batch(inp).unwrap_or_else(|e| panic!("{e}"))
}

/// [`read_message_batch`] for bytes from the network: a truncated or malformed frame is an error (upstream's
/// `TP.receive` catches the exception and drops the whole frame).
#[allow(clippy::type_complexity)]
pub fn try_read_message_batch(inp: &mut WireReader<'_>) -> WireResult<(u16, bool, Option<MessageBatch>, Option<MessageBatch>)> {
    let version = inp.try_read_i16()? as u16;
    let frame_flags = inp.try_read_byte()?;
    let multicast = frame_flags & 2 != 0; // TP.MULTICAST
    let dest = address::try_read_address(inp)?;
    let src = address::try_read_address(inp)?;
    let len = inp.try_read_i16()?;
    let cluster_name = if len >= 0 { Some(inp.try_read_bytes(len as usize)?.to_vec()) } else { None };
    let count = inp.try_read_i32()?;
    // every message takes at least its 2-byte type and 3-byte leading/flags: never allocate past the bytes left
    let capacity = (count.max(0) as usize).min(inp.remaining() / 5);
    // every message gets its own copy of the two addresses the frame names once
    let per_message = address::copied_len(dest.as_ref()) + address::copied_len(src.as_ref());
    if per_message.saturating_mul(capacity) > address::MAX_COPIED {
        return Err(WireError::Invalid(format!("{count} messages would copy addresses of {per_message} bytes")));
    }

    let mut reg: Option<MessageBatch> = None;
    let mut oob: Option<MessageBatch> = None;

    for _ in 0..count {
        let msg_type = inp.try_read_i16()?;
        let mut msg = Message::try_read_from(inp, msg_type)?;
        msg.dest = dest.clone();
        if msg.src.is_none() {
            msg.src = src.clone();
        }
        let is_oob = msg.is_flag_set(message::FLAG_OOB);
        let target = if is_oob { &mut oob } else { &mut reg };
        let batch = target.get_or_insert_with(|| MessageBatch {
            dest: dest.clone(),
            sender: src.clone(),
            cluster_name: cluster_name.clone(),
            multicast,
            mode: Some(if is_oob { Mode::Oob } else { Mode::Reg }),
            messages: Vec::with_capacity(capacity),
            live: 0,
            capacity,
        });
        batch.add(msg);
    }
    Ok((version, multicast, reg, oob))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::header::{HeaderValue, TpHeader};
    use crate::wire::ids::PROT_ID_TP;
    use crate::wire::vectors;

    fn msg(oob: bool) -> Message {
        let mut m = Message::empty(None);
        if oob {
            m.set_flag(message::FLAG_OOB);
        }
        m
    }

    #[test]
    fn creation_and_is_empty() {
        let mut b = MessageBatch::new();
        assert!(b.is_empty());
        b.add(msg(false));
        assert!(!b.is_empty());
        assert_eq!(b.size(), 1);
    }

    #[test]
    fn all_oob_mode() {
        let mut b = MessageBatch::new();
        b.add(msg(true));
        b.add(msg(true));
        assert_eq!(b.mode, Some(Mode::Oob));
    }

    // Batch header framing, cross-checked against the real jgroups-5.3.16.Final jar.
    #[test]
    fn matches_upstream_header_vector() {
        let v = vectors::load();
        let ip4 = Address::ip4(192, 168, 1, 5, 7800);
        let u1 = Address::uuid(0x0102030405060708, 0x1112131415161718);
        let mut out = Vec::new();
        write_message_list_header(Some(&ip4), Some(&u1), Some(b"democluster"), 2, false, &mut out);
        assert_eq!(out, vectors::get(&v, "batch.header").bytes);
    }

    // A whole bundled frame from the jar: read, then written back byte for byte.
    #[test]
    fn matches_upstream_list_vector() {
        let v = vectors::load();
        let bytes = &vectors::get(&v, "batch.list").bytes;
        let mut r = WireReader::new(bytes);
        let (version, multicast, reg, oob) = read_message_batch(&mut r);
        assert!(r.is_empty());
        assert_eq!(version, crate::wire::version::VERSION);
        let (reg, oob) = (reg.unwrap(), oob.unwrap());
        // the jar's frame holds the regular message first
        let msgs: Vec<Message> = reg.iter().chain(oob.iter()).cloned().collect();
        let tp = HeaderValue::Tp(TpHeader::new("democluster"));
        assert!(msgs.iter().all(|m| m.get_header(PROT_ID_TP) == Some(&tp)));
        let mut out = Vec::new();
        write_message_list(reg.dest.as_ref(), reg.sender.as_ref(), reg.cluster_name.as_deref(), &msgs, multicast, &mut out);
        assert_eq!(&out, bytes);
    }

    #[test]
    fn write_then_read_batch_roundtrip() {
        let ip4 = Address::ip4(192, 168, 1, 5, 7800);
        let u1 = Address::uuid(1, 2);
        let mut m1 = Message::bytes(None, b"one".to_vec());
        m1.src = Some(u1.clone());
        let m2 = Message::bytes(None, b"two".to_vec());
        let msgs = vec![m1, m2];

        let mut out = Vec::new();
        write_message_list(Some(&ip4), Some(&u1), Some(b"cl"), &msgs, false, &mut out);

        let mut r = WireReader::new(&out);
        let (version, multicast, reg, oob) = read_message_batch(&mut r);
        assert_eq!(version, crate::wire::version::VERSION);
        assert!(!multicast);
        assert!(oob.is_none());
        let reg = reg.unwrap();
        assert_eq!(reg.size(), 2);
        assert_eq!(reg.dest, Some(ip4));
        let received: Vec<_> = reg.iter().collect();
        assert_eq!(received[0].src, Some(u1.clone())); // explicit src kept
        assert_eq!(received[1].src, Some(u1)); // falls back to the batch's src
    }
}
