//! `HeadersTest` (`upstream/tests/junit-functional/org/jgroups/tests/HeadersTest.java`). Upstream drives the static
//! helpers over a message's `Header[]`; here the headers are the message's own, `(protocol id, header)` pairs.

use std::collections::HashMap;

use jgroups::wire::header::{ApplicationHeader, HeaderValue};
use jgroups::wire::message::Message;
use jgroups::wire::stream::{WireReader, WireResult};

const NAKACK_ID: i16 = 1;
const FRAG_ID: i16 = 2;
const UDP_ID: i16 = 3;

/// `HeadersTest.MyHeader`: no body. `n` tells two instances apart, as Java's identity does.
#[derive(Debug)]
struct MyHeader(u8);

impl ApplicationHeader for MyHeader {
    const MAGIC_ID: i16 = 1500;
    fn serialized_size(&self) -> usize {
        0
    }
    fn write_to(&self, _out: &mut Vec<u8>) {}
    fn try_read_from(_inp: &mut WireReader<'_>) -> WireResult<MyHeader> {
        Ok(MyHeader(0))
    }
}

fn my(n: u8) -> HeaderValue {
    HeaderValue::application(MyHeader(n))
}

fn which(msg: &Message, id: i16) -> Option<u8> {
    msg.application_header::<MyHeader>(id).map(|h| h.0)
}

fn message() -> Message {
    let mut m = Message::empty(None);
    m.put_header(NAKACK_ID, my(1));
    m.put_header(FRAG_ID, my(2));
    m.put_header(UDP_ID, my(3));
    m
}

#[test]
fn get_header() {
    let m = message();
    assert!(Message::empty(None).get_header(400).is_none());
    assert!(m.get_header(400).is_none());
    assert_eq!(which(&m, UDP_ID), Some(3));
}

#[test]
fn get_headers() {
    let m = message();
    let map: HashMap<i16, u8> = m.headers.iter().map(|(id, _)| (*id, which(&m, *id).unwrap())).collect();
    assert_eq!(map, HashMap::from([(NAKACK_ID, 1), (FRAG_ID, 2), (UDP_ID, 3)]));
}

#[test]
fn put_header() {
    let mut m = message();
    assert_eq!(which(&m, NAKACK_ID), Some(1));
    m.put_header(NAKACK_ID, my(11));
    assert_eq!(m.headers.len(), 3);
    assert_eq!(which(&m, NAKACK_ID), Some(11));
    m.put_header(400, my(4));
    assert_eq!(m.headers.len(), 4);
}

#[test]
fn put_header_if_absent() {
    let mut m = message();
    m.put_header_if_absent(FRAG_ID, my(22));
    assert_eq!(which(&m, FRAG_ID), Some(2));
    assert_eq!(m.headers.len(), 3);
    m.put_header_if_absent(400, my(4));
    assert_eq!(m.headers.len(), 4);

    m.headers.retain(|(id, _)| *id != FRAG_ID);
    assert!(m.get_header(FRAG_ID).is_none());
    m.put_header_if_absent(FRAG_ID, my(23));
    assert_eq!(which(&m, FRAG_ID), Some(23));
}

#[test]
fn copy() {
    let mut m = message();
    m.put_header(400, my(4));
    let copy = m.clone();
    assert_eq!(copy.headers.len(), m.headers.len());
    assert_eq!(copy, m);
}

#[test]
fn size() {
    assert_eq!(message().headers.len(), 3);
}
