//! Ports of `ConfiguratorTest` (inserting and removing protocols) and `ConfigTest` (attribute values) of
//! `upstream/tests/junit-functional/org/jgroups/tests/`.

use jgroups::stack::{Position, ProtocolStack, StackProtocol};

/// Bottom first; upstream lists the top first.
const NAMES: [&str; 6] = ["SHARED_LOOPBACK", "SHARED_LOOPBACK_PING", "FD_ALL3", "NAKACK2", "UNICAST3", "MFC"];

fn stack() -> ProtocolStack {
    ProtocolStack::from_xml(
        "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><FD_ALL3/><pbcast.NAKACK2 xmit_interval=\"500\"/><UNICAST3/><MFC/></config>",
    )
    .unwrap()
}

#[test]
fn removal_of_top() {
    let mut stack = stack();
    assert!(stack.remove("MFC").is_some());
    assert_eq!(stack.names(), NAMES[..5]);
}

#[test]
fn removal_of_bottom() {
    let mut stack = stack();
    assert!(stack.remove("SHARED_LOOPBACK").is_some());
    assert_eq!(stack.names(), NAMES[1..]);
}

#[test]
fn adding_above_top() {
    let mut stack = stack();
    stack.insert("TRACE", Position::Above, "MFC").unwrap();
    assert_eq!(stack.names().len(), 7);
    assert_eq!(stack.names()[6], "TRACE");
}

#[test]
fn adding_below_bottom() {
    assert!(stack().insert(StackProtocol::from("TRACE"), Position::Below, "SHARED_LOOPBACK").is_err());
}

#[test]
fn insertion() {
    let mut stack = stack();
    assert_eq!(stack.names(), NAMES);

    stack.insert("TRACE", Position::Below, "UNICAST3").unwrap();
    assert_eq!(stack.names(), ["SHARED_LOOPBACK", "SHARED_LOOPBACK_PING", "FD_ALL3", "NAKACK2", "TRACE", "UNICAST3", "MFC"]);

    assert!(stack.remove("TRACE").is_some());
    assert_eq!(stack.names(), NAMES);

    stack.insert("TRACE", Position::Above, "UNICAST3").unwrap();
    assert_eq!(stack.names(), ["SHARED_LOOPBACK", "SHARED_LOOPBACK_PING", "FD_ALL3", "NAKACK2", "UNICAST3", "TRACE", "MFC"]);
}

/// `ConfigTest.test1`, JGRP-2867.
#[test]
fn attribute_values_are_parsed() {
    let xml = "<config><TCP sock_conn_timeout=\"500ms\" max_send_queue=\"1024\" recv_buf_size=\"2m\" peer_addr_read_timeout=\"0.5m\"/></config>";
    let tcp = ProtocolStack::from_xml(xml).unwrap().effective_attributes().unwrap().remove(0);
    assert_eq!(tcp.get("sock_conn_timeout"), Some("500"));
    assert_eq!(tcp.get("max_send_queue"), Some("1024"));
    assert_eq!(tcp.get("recv_buf_size"), Some("2000000"));
    assert_eq!(tcp.get("peer_addr_read_timeout"), Some("30000"));
}
