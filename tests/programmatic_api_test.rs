//! Port of `upstream/tests/junit-functional/org/jgroups/tests/ProgrammaticApiTest.java`.

use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::stack::{Protocol, ProtocolClass, ProtocolContext, ProtocolStack, StackProtocol};
use jgroups::wire::address::Address;
use jgroups::wire::message::Message;

struct MockProtocol1(ProtocolContext);
impl Protocol for MockProtocol1 {}

struct MockProtocol2;
impl Protocol for MockProtocol2 {}

// testChannelCreation. The test calls `transport.up(msg)`; the lowest protocol passes the message up here, because the
// transport is no protocol of this port's stack. The stack also has the protocols every stack of this port has.
#[tokio::test]
async fn a_channel_made_of_protocols_delivers_what_comes_up_from_the_bottom() {
    let stack: ProtocolStack = [
        StackProtocol::from("SHARED_LOOPBACK"),
        ProtocolClass::new("MockProtocol1", |_, ctx| Ok(Arc::new(MockProtocol1(ctx.clone())))).into(),
        ProtocolClass::instance("MockProtocol2", Arc::new(MockProtocol2)).into(),
    ]
    .into_iter()
    .collect();
    let ch = JChannel::builder(stack).name("A").build().await.unwrap();
    ch.connect("demo").await.unwrap();

    let sender = Address::random_uuid();
    let mut msg = Message::bytes(None, b"hello world".to_vec());
    msg.src = Some(sender.clone());
    ch.stack().find::<MockProtocol1>().unwrap().0.up(msg);

    let received = tokio::time::timeout(Duration::from_secs(5), ch.receive()).await.expect("one message is received");
    assert_eq!(received, Some((sender, b"hello world".to_vec())));
    let more = tokio::time::timeout(Duration::from_millis(200), ch.receive()).await;
    assert!(more.is_err(), "only one");
    ch.close().await;
}
