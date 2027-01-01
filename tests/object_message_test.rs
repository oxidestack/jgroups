//! `ObjectMessageTest` (`upstream/tests/junit-functional/org/jgroups/tests/ObjectMessageTest.java`). An
//! `ObjectMessage` here carries one of the crate's own types (`ObjectPayload`) or nothing, so the cases that put a
//! Java type or an application's object in one are not ported.

use jgroups::util::seqno_list::SeqnoList;
use jgroups::wire::address::Address;
use jgroups::wire::message::{FLAG_SERIALIZED, Message, OBJ_MSG, ObjectPayload, Payload, read_message, write_message};
use jgroups::wire::stream::WireReader;
use jgroups::wire::view::Digest;

fn empty_object(dest: Option<Address>) -> Message {
    let mut msg = Message::empty(dest);
    msg.payload = Payload::Object(None);
    msg
}

fn seqnos() -> ObjectPayload {
    let mut list = SeqnoList::new(16, 5);
    list.add(5).add_range(8, 12);
    ObjectPayload::SeqnoList(list)
}

/// `_testSize` and the round trip: the size is what is written, and what is read back is what was written.
fn round_trip(msg: &Message) -> Message {
    let mut out = Vec::new();
    write_message(msg, false, &mut out);
    // `Util.writeMessage` puts the version and the flags before the message
    assert_eq!(out.len(), 3 + 2 + msg.size());
    let back = read_message(&mut WireReader::new(&out)).2;
    assert_eq!(&back, msg);
    back
}

#[test]
fn constructor() {
    let msg = empty_object(None);
    assert_eq!((msg.get_type(), msg.length()), (OBJ_MSG, 0));
    assert!(!matches!(msg.payload, Payload::Bytes { .. }));
}

#[test]
fn constructor_2() {
    let msg = empty_object(None);
    assert_eq!((msg.dest.as_ref(), msg.get_type(), msg.length()), (None, OBJ_MSG, 0));
}

#[test]
fn object_is_not_marked_serialized() {
    assert!(!Message::object(None, seqnos()).is_flag_set(FLAG_SERIALIZED));
    assert!(!empty_object(None).is_flag_set(FLAG_SERIALIZED));
}

#[test]
fn marshalling() {
    let digest = Digest::one(Address::uuid(1, 1), 3, 4);
    let objects = [seqnos(), ObjectPayload::Digest(digest.clone()), ObjectPayload::MutableDigest(digest)];
    for object in objects {
        round_trip(&Message::object(None, object));
    }
    round_trip(&empty_object(None));
}

#[test]
fn set_null_object() {
    assert_eq!(round_trip(&empty_object(None)).payload, Payload::Object(None));
}

#[test]
fn set_null_object_2() {
    let back = round_trip(&empty_object(Some(Address::uuid(1, 2))));
    assert_eq!(back.payload, Payload::Object(None));
}

#[test]
fn set_object() {
    let mut msg = Message::object(None, seqnos());
    assert!(matches!(msg.payload, Payload::Object(Some(_))));
    let other = ObjectPayload::Digest(Digest::one(Address::uuid(1, 1), 3, 4));
    msg.payload = Payload::Object(Some(other.clone()));
    assert_eq!(round_trip(&msg).payload, Payload::Object(Some(other)));
    msg.payload = Payload::Object(None);
    assert_eq!(msg.length(), 0);
}

#[test]
fn size() {
    assert!(empty_object(None).size() > 1);
}
