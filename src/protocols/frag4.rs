//! `FRAG4`: fragments a message larger than `frag_size` and reassembles it on the other side
//! (`upstream/src/org/jgroups/protocols/FRAG4.java`, which extends `FRAG2.java` and uses its `FragHeader`).
//!
//! A `BytesMessage` is cut as `FRAG2` cuts it: every fragment is a `BytesMessage` with a slice of the payload, the
//! first one with the message's headers. A message without a byte array (an `ObjectMessage`) is serialized whole,
//! headers and addresses included, and cut into `FragmentedMessage`s (type `FRAG_MSG`) that carry the slices; the
//! header names the original type, and the receiver reads the message back from the joined slices.
//!
//! What a fragment header says comes from the network: a number of fragments or an index that cannot be is counted in
//! [`Frag4::failures`] and dropped, and nothing is allocated from either.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::conf::convert::read_bytes_i32;
use crate::conf::ProtocolConfig;
use crate::stack::{BoxFuture, BuildError, Event, Protocol, ProtocolClass};
use crate::transport::bundler::BundlerConfig;
use crate::wire::address::Address;
use crate::wire::header::{FragHeader, HeaderValue};
use crate::wire::message::{Message, Payload, BYTES_MSG};
use crate::wire::stream::WireReader;

/// The class name `FRAG4` is known by; its protocol id is the one JGroups gives it.
const NAME: &str = "org.jgroups.protocols.FRAG4";

/// `Fragmentation.frag_size`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frag4Config {
    /// The largest payload sent in one message; a larger one is fragmented.
    pub frag_size: usize,
}

impl Default for Frag4Config {
    fn default() -> Frag4Config {
        Frag4Config { frag_size: 60_000 }
    }
}

impl Frag4Config {
    /// Applies the `FRAG4` element's attributes over these settings, checked as `FRAG2.init()` checks them.
    fn apply(mut self, attributes: &ProtocolConfig) -> Result<Frag4Config, BuildError> {
        if let Some(value) = attributes.get("frag_size") {
            let size = read_bytes_i32(value).map_err(|e| BuildError(e.to_string()))?;
            self.frag_size = usize::try_from(size).unwrap_or(0);
        }
        let max_size = BundlerConfig::default().max_size;
        if self.frag_size == 0 {
            return Err(BuildError("FRAG4: frag_size has to be greater than 0".into()));
        }
        if self.frag_size >= max_size {
            return Err(BuildError(format!("frag_size ({}) has to be < TP.max_bundle_size ({max_size})", self.frag_size)));
        }
        Ok(self)
    }
}

/// The protocol `FRAG4` with these settings; the attributes a stack configuration gives it override them. A stack XML
/// names it as `<FRAG4/>`.
pub fn class(config: Frag4Config) -> ProtocolClass {
    ProtocolClass::new(NAME, move |attributes, context| Ok(Frag4::new(context.id(), config.apply(attributes)?)))
}

/// The fragments of one message that have arrived. It grows with what arrived, not with what the header announces.
struct Entry {
    num_frags: i32,
    fragments: BTreeMap<i32, Message>,
}

/// `FRAG4`. [`class`] puts it in a stack; `channel.stack().find::<Frag4>()` finds it there.
pub struct Frag4 {
    id: i16,
    frag_size: usize,
    /// `FRAG2.curr_id`: the id of the next fragmented message, from 1.
    next_id: AtomicI64,
    /// `FRAG2.fragment_list`: a table per sender.
    fragment_list: Mutex<HashMap<Address, HashMap<i64, Entry>>>,
    /// The members of the last view.
    members: Mutex<Vec<Address>>,
    sent: AtomicU64,
    received: AtomicU64,
    failures: AtomicU64,
}

impl Frag4 {
    fn new(id: i16, config: Frag4Config) -> Arc<Frag4> {
        Arc::new(Frag4 {
            id,
            frag_size: config.frag_size,
            next_id: AtomicI64::new(1),
            fragment_list: Mutex::default(),
            members: Mutex::default(),
            sent: AtomicU64::new(0),
            received: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        })
    }

    /// The largest payload sent unfragmented.
    pub fn frag_size(&self) -> usize {
        self.frag_size
    }

    /// `getNumberOfSentFragments()`.
    pub fn sent_fragments(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// `getNumberOfReceivedFragments()`.
    pub fn received_fragments(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }

    /// How many fragments or reassembled messages were dropped because they could not be what they said.
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// How many messages are waiting for fragments.
    pub fn pending(&self) -> usize {
        self.table().values().map(HashMap::len).sum()
    }

    /// `clearFragmentsFor(mbr)`.
    pub fn clear_fragments_for(&self, member: &Address) {
        self.table().remove(member);
    }

    fn table(&self) -> MutexGuard<'_, HashMap<Address, HashMap<i64, Entry>>> {
        self.fragment_list.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `FRAG4.fragment(Message)`.
    fn fragment(&self, mut msg: Message) -> Vec<Message> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut headers = Vec::new();
        let mut serialized = Vec::new();
        let mut original_type = BYTES_MSG;
        // the bytes to cut, and where they start and end as `Util.computeFragOffsets` is given them
        let (bytes, start, length): (&[u8], usize, usize) = match &msg.payload {
            Payload::Bytes { array: Some(array), offset, length } => {
                headers = std::mem::take(&mut msg.headers);
                (array, *offset, *length)
            }
            _ => {
                original_type = msg.get_type();
                let size = msg.size();
                serialized.reserve_exact(size);
                msg.write_to(&mut serialized);
                (&serialized, 0, size)
            }
        };
        let count = length.div_ceil(self.frag_size);
        let mut fragments = Vec::with_capacity(count);
        for i in 0..count {
            let from = start + i * self.frag_size;
            let to = (from + self.frag_size).min(start + length).min(bytes.len());
            let slice = bytes[from.min(to)..to].to_vec();
            let mut fragment = Message::bytes(msg.dest.clone(), slice);
            (fragment.src, fragment.flags, fragment.transient_flags) = (msg.src.clone(), msg.flags, msg.transient_flags);
            if i == 0 {
                fragment.headers = std::mem::take(&mut headers);
            }
            let mut header = FragHeader::new(id, i as i32, count as i32);
            header.original_type = original_type;
            fragment.put_header(self.id, HeaderValue::Frag(header));
            fragments.push(fragment);
        }
        self.sent.fetch_add(count as u64, Ordering::Relaxed);
        fragments
    }

    /// `FRAG2.unfragment` with `FRAG4.assembleMessage`: the whole message once its last fragment is here.
    fn unfragment(&self, sender: Address, fragment: Message, header: FragHeader) -> Option<Message> {
        self.received.fetch_add(1, Ordering::Relaxed);
        let has_bytes = matches!(fragment.payload, Payload::Bytes { array: Some(_), .. });
        if !has_bytes || header.num_frags < 1 || header.frag_id < 0 || header.frag_id >= header.num_frags {
            return self.fail();
        }
        let entry = {
            let mut table = self.table();
            let per_sender = table.entry(sender.clone()).or_default();
            let entry = per_sender.entry(header.id).or_insert_with(|| Entry { num_frags: header.num_frags, fragments: BTreeMap::new() });
            if entry.num_frags != header.num_frags {
                drop(table);
                return self.fail();
            }
            entry.fragments.entry(header.frag_id).or_insert(fragment);
            if entry.fragments.len() < entry.num_frags as usize {
                return None;
            }
            per_sender.remove(&header.id)?
        };
        match assemble(entry, header.original_type) {
            Some(mut msg) => {
                msg.src = Some(sender);
                Some(msg)
            }
            None => self.fail(),
        }
    }

    fn fail(&self) -> Option<Message> {
        self.failures.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// `FRAG2.handleViewChange`: what the members that left had sent will never be complete.
    fn view_changed(&self, new_members: &[Address]) {
        let mut members = self.members.lock().unwrap_or_else(|e| e.into_inner());
        let mut table = self.table();
        for left in members.iter().filter(|m| !new_members.contains(m)) {
            table.remove(left);
        }
        new_members.clone_into(&mut members);
    }
}

/// Joins the fragments, which are all there and all carry an array.
fn assemble(entry: Entry, original_type: i16) -> Option<Message> {
    let slice = |m: &Message| match &m.payload {
        Payload::Bytes { array: Some(a), offset, length } => a.get(*offset..offset.checked_add(*length)?).map(<[u8]>::len),
        _ => None,
    };
    let total = entry.fragments.values().map(slice).sum::<Option<usize>>()?;
    let mut joined = Vec::with_capacity(total);
    let mut first = None;
    for fragment in entry.fragments.into_values() {
        if let Payload::Bytes { array: Some(a), offset, length } = &fragment.payload {
            joined.extend_from_slice(&a[*offset..*offset + *length]);
        }
        first.get_or_insert(fragment);
    }
    if original_type != BYTES_MSG {
        return Message::try_read_from(&mut WireReader::new(&joined), original_type).ok();
    }
    let mut msg = first?;
    msg.payload = Payload::Bytes { array: Some(joined), offset: 0, length: total };
    Some(msg)
}

impl Protocol for Frag4 {
    fn passes_up(&self, msg: &Message) -> bool {
        msg.get_header(self.id).is_none()
    }

    fn passes_down(&self, msg: &Message) -> bool {
        msg.length() <= self.frag_size
    }

    fn fans_out(&self) -> bool {
        true
    }

    /// `FRAG2.down(Message)`.
    fn down_fanout<'a>(&'a self, msg: Message) -> BoxFuture<'a, Vec<Message>> {
        let out = if msg.length() > self.frag_size { self.fragment(msg) } else { vec![msg] };
        Box::pin(std::future::ready(out))
    }

    /// `FRAG2.up(Message)`.
    fn up_message<'a>(&'a self, sender_physical: Address, msg: Message) -> BoxFuture<'a, Option<(Address, Message)>> {
        let out = match msg.get_header(self.id) {
            Some(HeaderValue::Frag(header)) => {
                let header = *header;
                match msg.src.clone() {
                    Some(sender) => self.unfragment(sender, msg, header),
                    None => self.fail(),
                }
            }
            _ => Some(msg),
        };
        Box::pin(std::future::ready(out.map(|m| (sender_physical, m))))
    }

    fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
        if let Event::ViewChange { view, .. } = event {
            self.view_changed(&view.members);
        }
        Box::pin(std::future::ready(()))
    }

    fn stop<'a>(&'a self) -> BoxFuture<'a, ()> {
        self.table().clear();
        Box::pin(std::future::ready(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::header::HeaderValue;
    use crate::wire::message::{ObjectPayload, FRAG_MSG, OBJ_MSG};
    use crate::wire::view::Digest;

    const VECTORS: &str = include_str!("../../tests/vectors/frag4.vectors");

    fn vector(name: &str) -> &'static str {
        VECTORS.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix('=')).unwrap_or_else(|| panic!("no vector {name}"))
    }

    fn bytes(name: &str) -> Vec<u8> {
        let hex = vector(name);
        (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect()
    }

    fn number(name: &str) -> usize {
        vector(name).parse().unwrap()
    }

    /// A message as the probe writes one: its type, then what `writeTo` writes.
    fn decode(wire: &[u8]) -> Message {
        let mut inp = WireReader::new(wire);
        let msg_type = inp.try_read_i16().unwrap();
        let msg = Message::try_read_from(&mut inp, msg_type).unwrap();
        assert!(inp.is_empty());
        msg
    }

    fn encode(msg: &Message) -> Vec<u8> {
        let mut out = msg.get_type().to_be_bytes().to_vec();
        msg.write_to(&mut out);
        out
    }

    fn addr(n: i64) -> Address {
        Address::uuid(n, n)
    }

    fn frag4(frag_size: usize) -> Arc<Frag4> {
        Frag4::new(69, Frag4Config { frag_size })
    }

    async fn up(frag: &Frag4, msg: Message) -> Option<Message> {
        frag.up_message(addr(99), msg).await.map(|(_, m)| m)
    }

    /// The Java original goes down into the same bytes as Java's fragments, and Java's fragments come up into the same
    /// bytes as Java's reassembled message.
    async fn as_java(case: &str, original: Message) {
        let frag = frag4(number(&format!("{case}.frag_size")));
        assert_eq!(original.size(), number(&format!("{case}.size")), "{case}: size");
        assert_eq!(original.length(), number(&format!("{case}.length")), "{case}: length");
        assert_eq!(encode(&original), bytes(&format!("{case}.original")), "{case}: original");

        let fragments = frag.down_fanout(original).await;
        assert_eq!(fragments.len(), number(&format!("{case}.fragments")), "{case}");
        for (i, fragment) in fragments.iter().enumerate() {
            assert_eq!(encode(fragment), bytes(&format!("{case}.fragment.{i}")), "{case}: fragment {i}");
        }

        let mut assembled = Vec::new();
        // last first: the order does not matter
        for i in (0..fragments.len()).rev() {
            assembled.extend(up(&frag, decode(&bytes(&format!("{case}.fragment.{i}")))).await);
        }
        assert_eq!(assembled.len(), 1, "{case}");
        assert_eq!(encode(&assembled[0]), bytes(&format!("{case}.assembled")), "{case}: assembled");
        assert_eq!((frag.pending(), frag.failures()), (0, 0), "{case}");
    }

    #[tokio::test]
    async fn bytes_messages_are_cut_and_joined_as_java_does() {
        for case in ["bytes_multicast", "bytes_unicast_exact", "bytes_under"] {
            as_java(case, decode(&bytes(&format!("{case}.original")))).await;
        }
        let mut offset = decode(&bytes("bytes_offset.original"));
        offset.payload = Payload::Bytes { array: Some((0..300u32).map(|i| (i % 251) as u8).collect()), offset: 17, length: 230 };
        as_java("bytes_offset", offset).await;
    }

    #[tokio::test]
    async fn object_messages_are_cut_and_joined_as_java_does() {
        for case in ["object_multicast", "object_unicast", "object_seqnos"] {
            let original = decode(&bytes(&format!("{case}.original")));
            assert_eq!(original.get_type(), OBJ_MSG);
            as_java(case, original).await;
        }
    }

    /// `FragmentedMessageTest._testFragmentation`: a message as the `FragmentedMessage`s it becomes, written one after the
    /// other, read back one by one and joined.
    async fn through_the_wire(original: Message) -> Message {
        let frag = frag4(500);
        let mut wire = Vec::new();
        for fragment in frag.fragment(original) {
            assert_eq!(fragment.get_type(), FRAG_MSG);
            wire.extend(encode(&fragment));
        }
        let mut inp = WireReader::new(&wire);
        let mut assembled = None;
        while !inp.is_empty() {
            let msg_type = inp.try_read_i16().unwrap();
            let read = Message::try_read_from(&mut inp, msg_type).unwrap();
            assembled = up(&frag, read).await;
        }
        assembled.expect("the last fragment completes it")
    }

    // FragmentedMessageTest#testFragmentationWithObjectMessage
    #[tokio::test]
    async fn an_object_message_comes_back_from_its_fragments() {
        let entries = (1..=100).map(|i| (addr(i), 1000 + i, 2000 + i)).collect();
        let mut original = Message::object(Some(addr(2)), ObjectPayload::Digest(Digest { entries }));
        original.src = Some(addr(1));
        assert_eq!(through_the_wire(original.clone()).await, original);
    }

    #[test]
    fn the_ids_are_javas() {
        assert_eq!(number("ids.proto.FRAG4"), crate::stack::protocol_id(NAME) as usize);
        assert_eq!(number("ids.msg.FRAG_MSG"), FRAG_MSG as usize);
        assert_eq!(number("ids.magic.FragHeader"), crate::wire::ids::MAGIC_HDR_FRAG as usize);
        assert_eq!(number("defaults.frag_size"), Frag4Config::default().frag_size);
    }

    fn fragment(id: i64, frag_id: i32, num_frags: i32, original_type: i16, payload: Vec<u8>) -> Message {
        let mut msg = Message::bytes(None, payload);
        msg.src = Some(addr(1));
        let mut header = FragHeader::new(id, frag_id, num_frags);
        header.original_type = original_type;
        msg.put_header(69, HeaderValue::Frag(header));
        msg
    }

    #[tokio::test]
    async fn a_header_that_cannot_be_is_dropped_and_counted() {
        let frag = frag4(10);
        for (frag_id, num_frags) in [(0, 0), (0, -1), (-1, 2), (2, 2), (i32::MAX, i32::MAX), (i32::MIN, i32::MIN)] {
            assert_eq!(up(&frag, fragment(1, frag_id, num_frags, BYTES_MSG, vec![1])).await, None);
        }
        assert_eq!((frag.failures(), frag.pending()), (6, 0));

        let mut no_array = fragment(2, 0, 1, BYTES_MSG, vec![]);
        no_array.payload = Payload::Empty;
        assert_eq!(up(&frag, no_array).await, None);
        let mut no_sender = fragment(3, 0, 1, BYTES_MSG, vec![1]);
        no_sender.src = None;
        assert_eq!(up(&frag, no_sender).await, None);
        assert_eq!((frag.failures(), frag.pending()), (8, 0));
    }

    /// Nothing is set aside for the fragments a header announces.
    #[tokio::test]
    async fn a_huge_number_of_fragments_holds_only_what_arrived() {
        let frag = frag4(10);
        assert_eq!(up(&frag, fragment(1, i32::MAX - 1, i32::MAX, BYTES_MSG, vec![1])).await, None);
        assert_eq!((frag.pending(), frag.failures()), (1, 0));
        // the same message cannot have another number of fragments
        assert_eq!(up(&frag, fragment(1, 0, 2, BYTES_MSG, vec![1])).await, None);
        assert_eq!((frag.pending(), frag.failures()), (1, 1));
    }

    #[tokio::test]
    async fn a_fragment_that_comes_twice_counts_once() {
        let frag = frag4(10);
        assert_eq!(up(&frag, fragment(1, 0, 2, BYTES_MSG, vec![1])).await, None);
        assert_eq!(up(&frag, fragment(1, 0, 2, BYTES_MSG, vec![9])).await, None);
        let whole = up(&frag, fragment(1, 1, 2, BYTES_MSG, vec![2])).await.unwrap();
        assert_eq!(whole.payload, Payload::Bytes { array: Some(vec![1, 2]), offset: 0, length: 2 });
    }

    #[tokio::test]
    async fn slices_that_are_no_message_are_an_error() {
        let frag = frag4(10);
        // no bytes at all, garbage, a message cut short, and a type this crate does not have
        let mut whole = Vec::new();
        Message::long(None, 7).write_to(&mut whole);
        for (id, original_type, payload) in [(1, OBJ_MSG, vec![]), (2, OBJ_MSG, vec![0xff; 40]), (3, 4, whole[..2].to_vec()), (4, 5, whole)] {
            assert_eq!(up(&frag, fragment(id, 0, 1, original_type, payload)).await, None);
        }
        assert_eq!((frag.failures(), frag.pending()), (4, 0));
    }

    #[tokio::test]
    async fn only_a_member_that_left_loses_its_fragments() {
        let frag = frag4(10);
        up(&frag, fragment(1, 0, 2, BYTES_MSG, vec![1])).await;
        frag.view_changed(&[addr(2)]);
        assert_eq!(frag.pending(), 1, "a sender that was in no view yet keeps them, as in Java");
        frag.view_changed(&[addr(1), addr(2)]);
        frag.view_changed(&[addr(2)]);
        assert_eq!(frag.pending(), 0);
    }

    #[test]
    fn frag_size_is_checked_as_java_checks_it() {
        let apply = |size: &str| Frag4Config::default().apply(&ProtocolConfig::new("FRAG4").with("frag_size", size)).map(|c| c.frag_size);
        assert_eq!(apply("60K").unwrap(), 60_000);
        assert_eq!(apply("64000").unwrap_err().0, "frag_size (64000) has to be < TP.max_bundle_size (64000)");
        assert!(apply("0").is_err());
        assert!(apply("-1").is_err());
        assert!(apply("large").is_err());
    }
}
