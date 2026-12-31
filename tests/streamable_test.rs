//! `StreamableTest` (`upstream/tests/junit-functional/org/jgroups/tests/StreamableTest.java`): messages and views
//! written and read back.

use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, PING_GET_MBRS_REQ, PingHeader, TpHeader};
use jgroups::wire::message::{BYTES_MSG, Message, Payload};
use jgroups::wire::stream::WireReader;
use jgroups::wire::view::{MergeView, View};

const PING_ID: i16 = 100;
const UDP_ID: i16 = 101;

/// `new BytesMessage(dest, buf, offset, length)`.
fn slice_of(dest: Option<Address>, buf: &[u8], offset: usize, length: usize) -> Message {
    Message { payload: Payload::Bytes { array: Some(buf.to_vec()), offset, length }, ..Message::bytes(dest, Vec::new()) }
}

fn read_back(msg: &Message) -> Message {
    let mut out = Vec::new();
    msg.write_to(&mut out);
    let mut inp = WireReader::new(&out);
    let back = Message::try_read_from(&mut inp, BYTES_MSG).unwrap();
    assert!(inp.is_empty());
    back
}

fn stream(msg: &Message) {
    let back = read_back(msg);
    assert_eq!(back.length(), msg.length());
    assert_eq!(back.dest, msg.dest);
    assert_eq!(back.src, msg.src);
    assert_eq!(back.headers.len(), msg.headers.len());
}

#[test]
fn streamable() {
    let buf = b"belaban";
    for (offset, length) in [(0, 4), (4, 3)] {
        let back = read_back(&slice_of(None, buf, offset, length));
        let Payload::Bytes { array: Some(array), offset, length: read } = back.payload else { panic!("{:?}", back.payload) };
        assert_eq!((read, array.len(), offset), (length, length, 0));
    }
}

#[test]
fn streamable_2() {
    stream(&slice_of(None, b"belaban", 0, 4));
}

#[test]
fn streamable_3() {
    stream(&slice_of(None, b"belaban", 4, 3));
}

#[test]
fn null_buffer() {
    let msg = Message { payload: Payload::Bytes { array: None, offset: 0, length: 0 }, ..Message::bytes(None, Vec::new()) };
    stream(&msg);
}

#[test]
fn non_null_buffer() {
    stream(&Message::bytes(None, b"Hello world".to_vec()));
}

#[test]
fn non_null_address() {
    let mut msg = Message::bytes(None, b"Hello world".to_vec());
    msg.src = Some(Address::random_uuid());
    stream(&msg);
}

#[test]
fn headers() {
    let mut msg = Message::bytes(Some(Address::random_uuid()), b"Hello world".to_vec());
    msg.src = Some(Address::random_uuid());
    msg.put_header(PING_ID, HeaderValue::Ping(PingHeader::new(PING_GET_MBRS_REQ)));
    msg.put_header(UDP_ID, HeaderValue::Tp(TpHeader::new("bla")));
    stream(&msg);
}

#[test]
fn merge_view() {
    let [a, b, c, d, e, f] = [1, 2, 3, 4, 5, 6].map(|n| Address::uuid(n, n));
    // v2 and v4 are MergeViews upstream; a subgroup is written as a plain view, the only kind `MergeView` holds here
    let subgroups = vec![
        View::create(a.clone(), 1, vec![a.clone(), b.clone(), c.clone()]),
        View::create(d.clone(), 2, vec![d.clone()]),
        View::create(e.clone(), 3, vec![e.clone(), f.clone()]),
        View::create(e.clone(), 4, vec![d.clone()]),
        View::create(e.clone(), 5, vec![d.clone()]),
    ];
    let all = MergeView::new(View::create(a.clone(), 5, vec![a, b, c, d, e, f]), subgroups);

    let mut buf = Vec::new();
    all.write_to(&mut buf);
    assert!(!buf.is_empty());
    let mut inp = WireReader::new(&buf);
    assert_eq!(MergeView::try_read_from(&mut inp).unwrap(), all);
    assert!(inp.is_empty());
}
