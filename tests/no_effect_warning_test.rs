//! An attribute that is set and does nothing here is recorded once when the channel starts. The stacks the crate ships
//! and Infinispan's set none.

use std::sync::Mutex;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::conf::{Properties, ProtocolConfig};
use jgroups::stack::ProtocolStack;

struct Records(Mutex<Vec<String>>);

impl log::Log for Records {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Warn
    }

    fn log(&self, record: &log::Record<'_>) {
        let text = record.args().to_string();
        if self.enabled(record.metadata()) && text.contains("has no effect") {
            self.0.lock().unwrap().push(text);
        }
    }

    fn flush(&self) {}
}

static RECORDS: Records = Records(Mutex::new(Vec::new()));

/// What a channel of `stack` records by the time it has connected twice.
async fn recorded(stack: ProtocolStack, cluster: &str) -> Vec<String> {
    RECORDS.0.lock().unwrap().clear();
    let channel = JChannel::builder(stack).build().await.unwrap();
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(60), channel.connect(cluster)).await.unwrap().unwrap();
        channel.disconnect().await;
    }
    channel.close().await;
    RECORDS.0.lock().unwrap().clone()
}

fn loopback(xml: &str) -> ProtocolStack {
    let properties: Properties =
        [("jgroups.bind_addr", "127.0.0.1"), ("jgroups.bind_port", "0"), ("JGROUPS_DNS_QUERY", "localhost")]
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .into_iter()
            .collect();
    ProtocolStack::from_xml_with_properties(xml, properties).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attribute_without_effect_is_recorded_once() {
    log::set_logger(&RECORDS).unwrap();
    log::set_max_level(log::LevelFilter::Warn);

    let records = recorded(
        loopback(
            r#"<config>
                <TCP conn_expire_time="60000" diag.enabled="true" thread_pool.max_threads="3"/>
                <TCPPING initial_hosts="" port_range="0"/>
                <pbcast.NAKACK2 become_server_queue_size="10"/><UNICAST3/><pbcast.STABLE/>
                <pbcast.GMS join_timeout="100" membership_change_policy="org.example.Policy"/>
            </config>"#,
        ),
        "warned",
    )
    .await;
    let named = [
        ("TCP", "conn_expire_time"),
        ("TCP", "diag.enabled"),
        ("NAKACK2", "become_server_queue_size"),
        ("GMS", "membership_change_policy"),
    ];
    assert_eq!(records.len(), named.len(), "{records:?}");
    for (protocol, attribute) in named {
        let expected = format!("{protocol}: the attribute {attribute} ");
        assert!(records.iter().any(|r| r.starts_with(&expected)), "{expected}: {records:?}");
    }

    // Infinispan 15.0.19's `tcp` stack, with a `TCPPING` in the place of the discovery an application brings
    let mut infinispan = loopback(include_str!("../upstream-tools/stack-probe/infinispan-tcp.xml"));
    let mut ping = ProtocolConfig::new("TCPPING");
    ping.attrs.push(("initial_hosts".to_string(), String::new()));
    infinispan.replace("JDBC_PING2", ping).unwrap();
    for (name, stack) in [
        ("infinispan", infinispan),
        ("kubernetes", loopback(include_str!("../resources/jgroups-kubernetes.xml"))),
        ("loopback", loopback(include_str!("../resources/jgroups-loopback.xml"))),
    ] {
        let records = recorded(stack, name).await;
        assert!(records.is_empty(), "{name}: {records:?}");
    }
}
