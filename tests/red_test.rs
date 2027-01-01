//! `RED_Test` (`upstream/tests/junit-functional/org/jgroups/protocols/RED_Test.java`): `RED` between the protocols and
//! the transport of a channel.

use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::protocols::red::Red;

const TCP: &str = r#"<config><TCP bind_addr="127.0.0.1" bind_port="0" port_range="0"/><RED/><TCPPING initial_hosts="127.0.0.1[1]"/>
    <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="5"/></config>"#;

// RED_Test#testNoMessageDrops
#[tokio::test]
async fn a_few_messages_are_not_dropped() {
    let channel = JChannel::new(TCP).await.unwrap();
    channel.connect("RED_Test").await.unwrap();
    let red = channel.stack().find::<Red>().expect("the stack has RED");
    assert!(red.is_enabled());
    assert_eq!(red.queue_capacity(), 16_384);
    assert_eq!(channel.stack().protocol_names()[..2], ["TCP", "RED"]);

    // to every member: this one alone, so the message goes down the stack and is looped back
    for i in 0..10u8 {
        channel.send(None, vec![i]).await.unwrap();
    }
    for i in 0..10u8 {
        let (_, payload) = tokio::time::timeout(Duration::from_secs(10), channel.receive()).await.unwrap().unwrap();
        assert_eq!(payload, [i]);
    }
    assert!(red.total_messages() >= 10);
    assert_eq!(red.dropped_messages(), 0);
    channel.close().await;
}

#[tokio::test]
async fn red_is_off_on_a_transport_without_a_queue() {
    let channel = JChannel::new("<config><SHARED_LOOPBACK/><RED/><GMS/></config>").await.unwrap();
    channel.connect("RED_Test.loopback").await.unwrap();
    assert!(!channel.stack().find::<Red>().unwrap().is_enabled());
    channel.close().await;
}
