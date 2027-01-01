//! `LongMessageTest` (`upstream/tests/junit-functional/org/jgroups/tests/LongMessageTest.java`). A `LongMessage`'s
//! value is the payload of [`Payload::Long`].

use jgroups::wire::message::{LONG_MSG, Message, Payload};
use jgroups::wire::stream::WireReader;

fn value(msg: &Message) -> i64 {
    match msg.payload {
        Payload::Long { value } => value,
        ref other => panic!("not a long: {other:?}"),
    }
}

#[test]
fn constructor() {
    assert_eq!(value(&Message::long(None, 50)), 50);
}

#[test]
fn get_undefined_value() {
    // `new LongMessage()`: the value a long field starts at, which is what a message read without one would hold
    assert_eq!(value(&Message::long(None, i64::default())), 0);
}

#[test]
fn get_object() {
    assert_eq!(value(&Message::long(None, 22)), 22);
}

#[test]
fn set_object() {
    let mut msg = Message::long(None, 0);
    msg.payload = Payload::Long { value: i64::from(22i32) };
    assert_eq!(value(&msg), 22);
    msg.payload = Payload::Long { value: 23 };
    assert_eq!(value(&msg), 23);
    assert_eq!(msg.get_type(), LONG_MSG);
}

#[test]
fn size() {
    let msg = Message::long(None, 22);
    let mut out = Vec::new();
    msg.write_to(&mut out);
    assert_eq!(msg.size(), out.len());
    assert_eq!(Message::read_from(&mut WireReader::new(&out), LONG_MSG), msg);
}
