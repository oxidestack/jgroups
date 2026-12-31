//! Port of `upstream/tests/junit-functional/org/jgroups/tests/CustomProtocolTest.java`. The upstream stack runs over
//! `UDP` and `PING` with `VERIFY_SUSPECT`; this one has their counterparts here, `TCP`, `TCPPING` and
//! `VERIFY_SUSPECT2`.

use std::sync::Arc;

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::stack::{Protocol, ProtocolClass, ProtocolStack, StackProtocol};

struct MyProtocol;
impl Protocol for MyProtocol {}

// testMyProtocol
#[tokio::test]
async fn a_channel_is_made_with_a_custom_protocol_in_its_stack() {
    let tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", "0").with("port_range", "0");
    let mut stack = ProtocolStack::from(vec![tcp]);
    stack.push(ProtocolClass::instance("MyProtocol", Arc::new(MyProtocol)));
    for name in ["TCPPING", "FD_ALL3", "VERIFY_SUSPECT2", "pbcast.NAKACK2", "UNICAST3", "pbcast.STABLE", "FRAG2", "pbcast.GMS"] {
        stack.push(StackProtocol::from(name));
    }
    let channel = JChannel::builder(stack).build().await.unwrap();
    assert_eq!(
        channel.stack().protocol_names(),
        ["TCP", "MyProtocol", "TCPPING", "FD_ALL3", "VERIFY_SUSPECT2", "NAKACK2", "UNICAST3", "STABLE", "FRAG2", "GMS"]
    );
    channel.close().await;
}
