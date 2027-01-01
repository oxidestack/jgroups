//! `TCPPING_Test` of JGroups 5.3.16.

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::protocols::discovery::protocol::TcpPing;
use jgroups::stack::ProtocolStack;

// TCPPING_Test#testSettingInitialHostsProgrammatically (JGRP-2168): hosts set in code survive the channel's start
#[tokio::test]
async fn setting_initial_hosts_programmatically() {
    let transport = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", "0");
    let ping = ProtocolConfig::new("TCPPING").with("initial_hosts", "127.0.0.1[9800]").with("port_range", "0");
    let mut stack = ProtocolStack::default();
    stack.push(transport);
    stack.push(ping);
    let ch = JChannel::builder(stack).build().await.unwrap();
    let (hosts, _) = ch.stack().find::<TcpPing>().unwrap().resolve_initial_hosts();
    assert!(!hosts.is_empty(), "No initial hosts!");
    ch.close().await;
}
