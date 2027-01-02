//! The frames messages leave in. `BundlerConfig` has the properties of JGroups's default bundler,
//! `TransferQueueBundler`, and `Bundle` is one frame being filled: the list of messages it keeps for a destination
//! (`BaseBundler.msgs`) and the output stream it writes them to, in one. Who queues and writes the frames is
//! `transport::tcp::outgoing`.

use crate::wire::address::{self, Address};
use crate::wire::batch;
use crate::wire::header::HeaderValue;
use crate::wire::message::Message;
use crate::wire::stream::WireWrite;
use crate::wire::version;

/// `TransferQueueBundler.max_size`/`capacity`: two of the properties of JGroups's default bundler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BundlerConfig {
    /// The largest bundle in bytes. A larger message travels alone.
    pub max_size: usize,
    /// How many messages JGroups's queue holds: what `RED` takes for the capacity of the queue.
    pub capacity: usize,
}

impl Default for BundlerConfig {
    fn default() -> BundlerConfig {
        BundlerConfig { max_size: 64_000, capacity: 16_384 }
    }
}

/// A frame's length, before the frame on the socket (`TcpConnection.doSend`).
const LENGTH: usize = 4;
/// A message in a batch before its headers, when its source is the batch's: type, leading byte, flags.
const PREFIX: usize = 2 + 1 + 2;
/// `Util.writeAddress(null)`.
const NULL_ADDRESS: usize = 1;

/// A transport's header as it is put on every message that has none, with the cluster name it carries.
pub(crate) struct TransportHeader {
    header: (i16, HeaderValue),
    cluster_name: Vec<u8>,
    size: usize,
}

impl TransportHeader {
    pub(crate) fn new(header: (i16, HeaderValue), cluster_name: &str) -> TransportHeader {
        let size = 4 + header.1.serialized_size();
        TransportHeader { header, cluster_name: cluster_name.as_bytes().to_vec(), size }
    }

    /// The header, for a message that has none under its id.
    fn for_message(&self, msg: &Message) -> Option<&(i16, HeaderValue)> {
        msg.get_header(self.header.0).is_none().then_some(&self.header)
    }
}

/// `Message.size()` with the transport's header on the message.
pub(crate) fn size(msg: &Message, header: Option<&TransportHeader>) -> usize {
    msg.size() + header.filter(|h| h.for_message(msg).is_some()).map_or(0, |h| h.size)
}

/// Messages to one destination, already in the form they have on the wire.
///
/// The first message is written behind room for a batch's header. If no other follows, the shorter header of a plain
/// message goes into that room instead, and the message stays where it is.
pub(crate) struct Bundle {
    dest: Option<Address>,
    /// The source of the first message, which the batch names; the others name their own if it differs.
    src: Option<Address>,
    buf: Vec<u8>,
    /// Where the first message begins.
    messages: usize,
    count: i32,
    /// The messages' sizes added up, as the bundler counts them.
    size: usize,
}

impl Bundle {
    /// A bundle for messages like `msg`, in the allocation of `buf`. `msg` is not in it yet.
    pub(crate) fn new(msg: &Message, header: Option<&TransportHeader>, mut buf: Vec<u8>) -> Bundle {
        buf.clear();
        buf.extend_from_slice(&[0; LENGTH]);
        let cluster = header.map(|h| &h.cluster_name[..]);
        batch::write_message_list_header(msg.dest.as_ref(), msg.src.as_ref(), cluster, 0, msg.dest.is_none(), &mut buf);
        Bundle { dest: msg.dest.clone(), src: msg.src.clone(), messages: buf.len(), buf, count: 0, size: 0 }
    }

    pub(crate) fn is_for(&self, dest: Option<&Address>) -> bool {
        self.dest.as_ref() == dest
    }

    /// Whether a message of this size leaves the bundle within `max_size`. An empty one takes any.
    pub(crate) fn has_room(&self, size: usize, max_size: usize) -> bool {
        self.count == 0 || self.size + size <= max_size
    }

    /// Adds `msg`, of the [`size`] given, with the transport's header if it has none.
    pub(crate) fn add(&mut self, msg: &Message, header: Option<&TransportHeader>, size: usize) {
        self.buf.write_i16(msg.get_type());
        msg.write_no_addrs_with(self.src.as_ref(), header.and_then(|h| h.for_message(msg)), &mut self.buf);
        self.count += 1;
        self.size += size;
    }

    /// The frame with its length in front: the buffer, and where in it the frame starts.
    pub(crate) fn finish(mut self) -> (Vec<u8>, usize) {
        let start = if self.count == 1 { self.make_plain() } else { 0 };
        if self.count != 1 {
            self.buf[self.messages - 4..self.messages].copy_from_slice(&self.count.to_be_bytes());
        }
        let length = (self.buf.len() - start - LENGTH) as i32;
        self.buf[start..start + LENGTH].copy_from_slice(&length.to_be_bytes());
        (self.buf, start)
    }

    /// `Util.writeMessage` for the only message: its header is written right before the message's own.
    fn make_plain(&mut self) -> usize {
        let prefix = &self.buf[self.messages..self.messages + PREFIX];
        let (kind, flags) = ([prefix[0], prefix[1]], [prefix[3], prefix[4]]);
        let mut head = Vec::with_capacity(self.messages + PREFIX);
        head.extend_from_slice(&[0; LENGTH]);
        head.write_i16(version::VERSION as i16);
        head.write_byte(if self.dest.is_none() { 2 } else { 0 });
        head.extend_from_slice(&kind);
        head.write_byte(u8::from(self.dest.is_some()) | if self.src.is_some() { 2 } else { 0 });
        head.extend_from_slice(&flags);
        if self.dest.is_some() {
            address::write_address(self.dest.as_ref(), &mut head);
        }
        let mut end = self.messages + PREFIX;
        if self.src.is_some() {
            address::write_address(self.src.as_ref(), &mut head);
        } else {
            // in a batch without a source the message names a null one of its own
            end += NULL_ADDRESS;
        }
        // never more than what the batch's header and the prefix took: both name the same addresses
        let start = end - head.len();
        self.buf[start..end].copy_from_slice(&head);
        start
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::message;
    use crate::wire::header::TpHeader;
    use crate::wire::ids::PROT_ID_TP;

    #[test]
    fn defaults_match_upstream() {
        let cfg = BundlerConfig::default();
        assert_eq!(cfg.max_size, 64_000);
        assert_eq!(cfg.capacity, 16_384);
    }

    fn header() -> TransportHeader {
        TransportHeader::new((PROT_ID_TP, HeaderValue::Tp(TpHeader::new("demo"))), "demo")
    }

    fn with_header(msg: &Message) -> Message {
        let mut copy = msg.clone();
        copy.put_header(PROT_ID_TP, HeaderValue::Tp(TpHeader::new("demo")));
        copy
    }

    fn frame(msgs: &[Message], header: Option<&TransportHeader>) -> Vec<u8> {
        let mut bundle = Bundle::new(&msgs[0], header, b"what was there before".to_vec());
        for msg in msgs {
            bundle.add(msg, header, size(msg, header));
        }
        let (buf, start) = bundle.finish();
        let length = u32::from_be_bytes(buf[start..start + 4].try_into().unwrap()) as usize;
        assert_eq!(length, buf.len() - start - 4);
        buf[start + 4..].to_vec()
    }

    fn messages() -> Vec<Message> {
        let (a, b) = (Address::uuid(1, 2), Address::ip4(192, 0, 2, 7, 7800));
        let mut out = Vec::new();
        for dest in [None, Some(Address::uuid(3, 4)), Some(b.clone())] {
            for src in [Some(a.clone()), Some(b.clone()), None] {
                let mut bytes = Message::bytes(dest.clone(), b"payload".to_vec());
                bytes.flags = message::FLAG_OOB | message::FLAG_DONT_BUNDLE;
                let mut headed = Message::empty(dest.clone());
                headed.put_header(PROT_ID_TP, HeaderValue::Tp(TpHeader::new("another")));
                for mut msg in [bytes, headed, Message::long(dest.clone(), 77)] {
                    msg.src = src.clone();
                    out.push(msg);
                }
            }
        }
        out
    }

    // `BaseBundler.sendSingleMessage`: `Util.writeMessage`, byte for byte
    #[test]
    fn one_message_is_a_plain_frame() {
        for msg in &messages() {
            let mut plain = Vec::new();
            message::write_message(msg, msg.dest.is_none(), &mut plain);
            assert_eq!(frame(std::slice::from_ref(msg), None), plain);

            plain.clear();
            let headed = if msg.get_header(PROT_ID_TP).is_some() { msg.clone() } else { with_header(msg) };
            message::write_message(&headed, msg.dest.is_none(), &mut plain);
            assert_eq!(frame(std::slice::from_ref(msg), Some(&header())), plain);
            assert_eq!(size(msg, Some(&header())), headed.size());
        }
    }

    // `BaseBundler.sendMessageList`: `Util.writeMessageList` with the first message's source
    #[test]
    fn several_messages_are_a_batch_frame() {
        for msgs in messages().chunks(9) {
            let mut list = Vec::new();
            let headed: Vec<Message> = msgs.iter().map(|m| if m.get_header(PROT_ID_TP).is_some() { m.clone() } else { with_header(m) }).collect();
            let (dest, src) = (msgs[0].dest.as_ref(), msgs[0].src.as_ref());
            batch::write_message_list(dest, src, Some(b"demo"), &headed, dest.is_none(), &mut list);
            assert_eq!(frame(msgs, Some(&header())), list);
        }
    }

    #[test]
    fn a_bundle_takes_messages_up_to_max_size_and_a_larger_one_alone() {
        let msg = Message::bytes(None, vec![0; 100]);
        let size = size(&msg, None);
        let mut bundle = Bundle::new(&msg, None, Vec::new());
        assert!(bundle.has_room(70_000, 64_000));
        bundle.add(&msg, None, size);
        assert!(bundle.has_room(64_000 - size, 64_000));
        assert!(!bundle.has_room(64_001 - size, 64_000));
    }
}
