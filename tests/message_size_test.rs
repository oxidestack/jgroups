//! `MessageSizeTest` (`upstream/tests/junit-functional/org/jgroups/tests/MessageSizeTest.java`): a multicast and a
//! unicast message marshal to no more than upstream's recorded maxima.

use jgroups::wire::address::Address;
use jgroups::wire::header::{HeaderValue, NakAckHeader2, TpHeader, UnicastHeader3};
use jgroups::wire::message::Message;
use jgroups::wire::stream::WireWrite;
use jgroups::wire::version::VERSION;

const UDP_ID: i16 = 100;
const UNICAST_ID: i16 = 101;
const NAKACK_ID: i16 = 102;
const MULTICAST: u8 = 2;

const MCAST_MAX_SIZE: usize = 84;
const UNICAST_MAX_SIZE: usize = 102;

/// `createMessage` and upstream's own `writeMessage`: the version, the flags and the message, without its type.
fn marshalled(dest: Option<Address>) -> usize {
    let mut msg = Message::bytes(dest, b"hello world".to_vec());
    msg.src = Some(Address::random_uuid());
    msg.put_header(NAKACK_ID, HeaderValue::NakAck(NakAckHeader2::create_message_header(322649)));
    msg.put_header(UNICAST_ID, HeaderValue::Unicast(UnicastHeader3::create_data_header(465784, 23323, true)));
    msg.put_header(UDP_ID, HeaderValue::Tp(TpHeader::new("DrawDemo")));

    let mut out = Vec::with_capacity(msg.size() + 50);
    out.write_i16(VERSION as i16);
    out.write_byte(if msg.dest.is_none() { MULTICAST } else { 0 });
    msg.write_to(&mut out);
    out.len()
}

#[test]
fn multicast() {
    let len = marshalled(None);
    assert!(len <= MCAST_MAX_SIZE, "{len} bytes");
}

#[test]
fn unicast() {
    let len = marshalled(Some(Address::random_uuid()));
    assert!(len <= UNICAST_MAX_SIZE, "{len} bytes");
}
