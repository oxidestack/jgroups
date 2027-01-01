//! `MessageTest` (`upstream/tests/junit-functional/org/jgroups/tests/MessageTest.java`): flags, payload offsets
//! and lengths, copies, and `size()` against the written length.

use jgroups::wire::address::Address;
use jgroups::wire::ids::BLOCKS_START_ID;
use jgroups::wire::header::{ApplicationHeader, HeaderValue, NakAckHeader2, PING_GET_MBRS_REQ, PingHeader, TpHeader};
use jgroups::wire::message::{
    FLAG_DONT_BUNDLE, FLAG_NO_FC, FLAG_NO_RELIABILITY, FLAG_OOB, Message, Payload, TRANSIENT_FLAG_DONT_LOOPBACK,
    TRANSIENT_FLAG_OOB_DELIVERED,
};
use jgroups::wire::stream::{WireReader, WireResult};

/// `new BytesMessage(null, buf, offset, length)`.
fn slice_of(buf: &[u8], offset: usize, length: usize) -> Message {
    Message { payload: Payload::Bytes { array: Some(buf.to_vec()), offset, length }, ..Message::bytes(None, Vec::new()) }
}

fn parts(msg: &Message) -> (&[u8], usize, usize) {
    match &msg.payload {
        Payload::Bytes { array: Some(array), offset, length } => (array, *offset, *length),
        other => panic!("not a byte array: {other:?}"),
    }
}

/// `new BytesMessage()`: no array.
fn null_message() -> Message {
    Message { payload: Payload::Bytes { array: None, offset: 0, length: 0 }, ..Message::bytes(None, Vec::new()) }
}

fn check_size(msg: &Message) {
    let mut out = Vec::new();
    msg.write_to(&mut out);
    assert_eq!(msg.size(), out.len(), "{msg:?}");
}

#[test]
fn flags() {
    let m = null_message();
    assert!(!m.is_flag_set(FLAG_OOB));
    assert_eq!(m.flags, 0);
    assert!(!m.is_flag_set(FLAG_NO_RELIABILITY));
}

#[test]
fn setting_multiple_flags() {
    let mut msg = null_message();
    assert_eq!(msg.flags, 0);
    msg.set_flag(FLAG_OOB | FLAG_NO_FC | FLAG_DONT_BUNDLE);
    assert!(msg.is_flag_set(FLAG_OOB));
    assert!(msg.is_flag_set(FLAG_NO_FC));
    assert!(msg.is_flag_set(FLAG_DONT_BUNDLE));
}

#[test]
fn flags_3() {
    let mut msg = null_message();
    assert!(!msg.is_flag_set(FLAG_OOB));
    msg.set_flag(FLAG_OOB);
    assert!(msg.is_flag_set(FLAG_OOB));
    msg.set_flag(FLAG_OOB);
    assert!(msg.is_flag_set(FLAG_OOB));
}

#[test]
fn clear_flags_2() {
    let mut msg = null_message();
    msg.set_flag(FLAG_OOB);
    msg.set_flag(FLAG_NO_FC);
    assert!(!msg.is_flag_set(FLAG_DONT_BUNDLE));
    assert!(msg.is_flag_set(FLAG_OOB));
    assert!(msg.is_flag_set(FLAG_NO_FC));

    msg.clear_flag(FLAG_OOB);
    assert!(!msg.is_flag_set(FLAG_OOB));
    msg.set_flag(FLAG_DONT_BUNDLE);
    assert!(msg.is_flag_set(FLAG_DONT_BUNDLE));
    assert!(msg.is_flag_set(FLAG_NO_FC));
    msg.clear_flag(FLAG_NO_FC);
    assert!(!msg.is_flag_set(FLAG_NO_FC));
    msg.clear_flag(FLAG_NO_FC);
    assert!(!msg.is_flag_set(FLAG_NO_FC));
    msg.clear_flag(FLAG_DONT_BUNDLE);
    msg.clear_flag(FLAG_OOB);
    assert_eq!(msg.flags, 0);
    assert!(!msg.is_flag_set(FLAG_OOB));
    assert!(!msg.is_flag_set(FLAG_DONT_BUNDLE));
    assert!(!msg.is_flag_set(FLAG_NO_FC));
    msg.set_flag(FLAG_DONT_BUNDLE);
    assert!(msg.is_flag_set(FLAG_DONT_BUNDLE));
    msg.set_flag(FLAG_DONT_BUNDLE);
    assert!(msg.is_flag_set(FLAG_DONT_BUNDLE));
}

#[test]
fn dont_loopback() {
    let dest = Address::random_uuid();
    let mut msg = Message::empty(None);
    msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;

    msg.dest = None;
    msg.dest = Some(dest.clone());

    msg.transient_flags &= !TRANSIENT_FLAG_DONT_LOOPBACK;
    msg.dest = Some(dest);
    msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;

    msg.transient_flags = TRANSIENT_FLAG_DONT_LOOPBACK | TRANSIENT_FLAG_OOB_DELIVERED;
    assert!(msg.is_transient_flag_set(TRANSIENT_FLAG_DONT_LOOPBACK));
}

#[test]
fn buffer_size() {
    let mut m1 = Message::bytes(None, b"bela".to_vec());
    assert_eq!(parts(&m1).0.len(), m1.length());
    let new_buf = b"michelle".to_vec();
    m1.payload = Payload::Bytes { length: new_buf.len(), array: Some(new_buf), offset: 0 };
    assert_eq!(m1.length(), 8);
    assert_eq!(parts(&m1).0.len(), m1.length());
}

#[test]
fn buffer_offset() {
    for (offset, length) in [(0, 4), (4, 3)] {
        let msg = slice_of(b"belaban", offset, length);
        let (array, at, len) = parts(&msg);
        assert_eq!(array[at..at + len].len(), length);
    }
}

#[test]
fn get_raw_buffer() {
    let buf = b"belaban";
    for (offset, length) in [(0, 4), (4, 3)] {
        let msg = slice_of(buf, offset, length);
        assert_eq!(parts(&msg).0.len(), buf.len());
        assert_eq!(msg.length(), length);
    }
}

#[test]
fn copy_with_offset() {
    let buf = b"belaban";
    for (offset, length) in [(0, 4), (4, 3)] {
        let copy = slice_of(buf, offset, length).clone();
        let (_, at, len) = parts(&copy);
        assert_eq!((at, len), (offset, length));
    }
}

#[test]
fn size_null_message() {
    check_size(&null_message());
}

#[test]
fn size_with_empty_array() {
    let msg = Message::bytes(None, Vec::new());
    assert_eq!(parts(&msg).0.len(), 0);
    assert_eq!(msg.length(), 0);
}

#[test]
fn size_message_with_dest() {
    check_size(&Message::empty(Some(Address::random_uuid())));
}

#[test]
fn size_message_with_src() {
    let mut msg = Message::empty(None);
    msg.src = Some(Address::random_uuid());
    check_size(&msg);
}

#[test]
fn size_message_with_dest_and_src() {
    let mut msg = Message::empty(Some(Address::random_uuid()));
    msg.src = Some(Address::random_uuid());
    check_size(&msg);
}

#[test]
fn size_message_with_dest_and_src_and_flags() {
    let mut msg = Message::empty(Some(Address::random_uuid()));
    msg.src = Some(Address::random_uuid());
    msg.set_flag(FLAG_OOB);
    msg.set_flag(FLAG_DONT_BUNDLE);
    check_size(&msg);
}

#[test]
fn size_message_with_buffer() {
    check_size(&Message::bytes(None, b"bela".to_vec()));
}

#[test]
fn size_message_with_buffer_2() {
    check_size(&Message::bytes(None, vec![b'b', b'e', b'l', b'a']));
}

#[test]
fn size_message_with_buffer_3() {
    check_size(&Message::bytes(None, "bela".into()));
}

#[test]
fn size_message_with_dest_and_src_and_headers() {
    let mut msg = Message::bytes(Some(Address::random_uuid()), b"bela".to_vec());
    msg.src = Some(Address::random_uuid());
    msg.put_header(101, HeaderValue::Tp(TpHeader::new("DemoChannel2")));
    msg.put_header(100, HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_REQ).cluster_name(Some("demo-cluster"))));
    msg.put_header(102, HeaderValue::NakAck(NakAckHeader2::create_xmit_request_header(Address::random_uuid())));
    check_size(&msg);
}

#[test]
fn make_reply() {
    let (dest, src) = (Address::random_uuid(), Address::random_uuid());
    let mut msg = Message::bytes(Some(dest), b"Bela".to_vec());
    msg.src = Some(src);

    let mut reply = Message::empty(msg.src.clone());
    reply.src = msg.dest.clone();
    assert_eq!(reply.src, msg.dest);
    assert_eq!(reply.dest, msg.src);
}

#[test]
fn set_buffer_with_null_buffer() {
    let mut m1 = null_message();
    m1.set_array(Some(b"bela".to_vec()), 1, 2); // dummy data with a non-0 offset and length
    assert_eq!((parts(&m1).1, m1.length()), (1, 2));

    m1.set_array(None, 1, 2); // the offset and length are ignored
    assert_eq!(m1.payload, Payload::Bytes { array: None, offset: 0, length: 0 });
    assert_eq!(m1.length(), 0);
}

#[test]
#[should_panic(expected = "out of bounds")]
fn invalid_offset() {
    // Java's offset -1
    null_message().set_array(Some(b"belaban".to_vec()), usize::MAX, 4);
}

#[test]
#[should_panic(expected = "out of bounds")]
fn invalid_length() {
    null_message().set_array(Some(b"belaban".to_vec()), 3, 6);
}

/// `HeadersTest.DummyHeader`: a header with no body.
#[derive(Debug)]
struct Dummy;

impl ApplicationHeader for Dummy {
    const MAGIC_ID: i16 = 1600;
    fn serialized_size(&self) -> usize {
        0
    }
    fn write_to(&self, _out: &mut Vec<u8>) {}
    fn try_read_from(_inp: &mut WireReader<'_>) -> WireResult<Dummy> {
        Ok(Dummy)
    }
}

#[test]
fn copy_headers() {
    let mut m1 = Message::bytes(None, b"hello".to_vec());
    for id in [1, 2, 10, BLOCKS_START_ID, BLOCKS_START_ID + 10] {
        m1.put_header(id, HeaderValue::application(Dummy));
    }
    let m2 = m1.copy_headers_from(BLOCKS_START_ID, &[]);
    assert_eq!(m2.headers.len(), 2);
    assert!(m2.get_header(BLOCKS_START_ID).is_some());
    assert!(m2.get_header(BLOCKS_START_ID + 10).is_some());
    assert_eq!(m2.payload, m1.payload);
    assert_eq!(m1.headers.len(), 5);
}
