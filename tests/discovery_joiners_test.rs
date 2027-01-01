//! `Discovery.send_cache_on_join`: members that ask the coordinator alone are told of each other by it.

use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::stack::{ProtocolStack, StackProtocol};

fn stack(port: u16, coordinator: u16) -> ProtocolStack {
    let tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", &port.to_string()).with("port_range", "0");
    let mut stack = ProtocolStack::from(vec![tcp]);
    stack.push(StackProtocol::from(
        ProtocolConfig::new("TCPPING").with("initial_hosts", &format!("127.0.0.1[{coordinator}]")).with("port_range", "0"),
    ));
    for name in ["pbcast.NAKACK2", "UNICAST3", "pbcast.GMS"] {
        stack.push(StackProtocol::from(name));
    }
    stack
}

async fn wait_for_size(channels: &[JChannel], size: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut all = true;
        for c in channels {
            all &= c.view().await.is_some_and(|v| v.size() == size);
        }
        if all {
            return;
        }
        assert!(Instant::now() < deadline, "no common view of {size}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_later_joiners_reach_each_other() {
    let reserved: Vec<std::net::TcpListener> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);

    let mut members = Vec::new();
    for port in &ports {
        let channel = JChannel::builder(stack(*port, ports[0])).build().await.unwrap();
        channel.connect("joiners").await.unwrap();
        members.push(channel);
    }
    wait_for_size(&members, 3).await;

    for (from, to, payload) in [(1, 2, b"b to c"), (2, 1, b"c to b")] {
        members[from].send(members[to].address(), payload.to_vec()).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(10), members[to].receive()).await;
        assert_eq!(got.expect("the unicast never arrived").expect("the channel is open").1, payload);
    }
    for member in members.iter().rev() {
        member.close().await;
    }
}
