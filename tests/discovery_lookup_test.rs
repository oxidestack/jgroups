//! `TP.sendTo` with no physical address for the member: discovery is asked for it (`Event.FIND_MBRS`,
//! `TP.fetchResponsesFromDiscoveryProtocol`), so a member known only from the view becomes reachable.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use jgroups::conf::ProtocolConfig;
use jgroups::stack::{ProtocolStack, StackProtocol};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn stack(port: u16, initial_hosts: &[u16], external_port: Option<u16>) -> ProtocolStack {
    let hosts = initial_hosts.iter().map(|p| format!("127.0.0.1[{p}]")).collect::<Vec<_>>().join(",");
    let mut tcp = ProtocolConfig::new("TCP").with("bind_addr", "127.0.0.1").with("bind_port", &port.to_string()).with("port_range", "0");
    if let Some(external) = external_port {
        tcp = tcp.with("external_addr", "127.0.0.1").with("external_port", &external.to_string());
    }
    let mut stack = ProtocolStack::from(vec![tcp]);
    // with `send_cache_on_join` the coordinator would tell B and C of each other, and there would be nothing to look up
    let ping = ProtocolConfig::new("TCPPING").with("initial_hosts", &hosts).with("port_range", "0").with("send_cache_on_join", "false");
    stack.push(StackProtocol::from(ping));
    for name in ["pbcast.NAKACK2", "UNICAST3", "pbcast.GMS"] {
        stack.push(StackProtocol::from(name));
    }
    stack
}

async fn wait_for_size(channels: &[&JChannel], size: usize) {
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

// C asks the coordinator A alone, so B learns of C from the view and of no address. B's initial hosts name C: asked
// for C's address, C answers. No member is sent the others' addresses by anybody else.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_known_only_from_the_view_is_reached() {
    let reserved: Vec<std::net::TcpListener> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);
    let (pa, pb, pc) = (ports[0], ports[1], ports[2]);

    let a = JChannel::builder(stack(pa, &[pa], None)).build().await.unwrap();
    a.connect("lookup").await.unwrap();
    let b = JChannel::builder(stack(pb, &[pa, pc], None)).build().await.unwrap();
    b.connect("lookup").await.unwrap();
    wait_for_size(&[&a, &b], 2).await;
    let c = JChannel::builder(stack(pc, &[pa], None)).build().await.unwrap();
    c.connect("lookup").await.unwrap();
    wait_for_size(&[&a, &b, &c], 3).await;

    b.send(c.address(), b"to c".to_vec()).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(15), c.receive()).await;
    let (_, payload) = got.expect("C never got B's unicast").expect("C is open");
    assert_eq!(payload, b"to c");

    for member in [&c, &b, &a] {
        member.close().await;
    }
}

/// A NAT in front of one member: forwards a port of its own to `to` and keeps what was sent through it.
async fn forward(to: u16) -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();
    tokio::spawn(async move {
        while let Ok((from, _)) = listener.accept().await {
            let kept = kept.clone();
            tokio::spawn(async move {
                let onward = TcpStream::connect(("127.0.0.1", to)).await.unwrap();
                let (mut from_read, mut from_write) = from.into_split();
                let (mut to_read, mut to_write) = onward.into_split();
                tokio::spawn(async move { tokio::io::copy(&mut to_read, &mut from_write).await });
                let mut chunk = [0; 4096];
                while let Ok(n @ 1..) = from_read.read(&mut chunk).await {
                    kept.lock().unwrap().extend_from_slice(&chunk[..n]);
                    if to_write.write_all(&chunk[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, seen)
}

// As above, with C behind a NAT, named in B's initial hosts by its outside port: what C answers the lookup with is its
// external address, so B's unicast goes through the forwarder. An answer with the bound port would go past it.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_looked_up_answers_with_its_external_address() {
    let reserved: Vec<std::net::TcpListener> = (0..3).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    let ports: Vec<u16> = reserved.iter().map(|l| l.local_addr().unwrap().port()).collect();
    drop(reserved);
    let (pa, pb, pc) = (ports[0], ports[1], ports[2]);
    let (outside, seen) = forward(pc).await;

    let a = JChannel::builder(stack(pa, &[pa], None)).build().await.unwrap();
    a.connect("lookup-nat").await.unwrap();
    let b = JChannel::builder(stack(pb, &[pa, outside], None)).build().await.unwrap();
    b.connect("lookup-nat").await.unwrap();
    wait_for_size(&[&a, &b], 2).await;
    let c = JChannel::builder(stack(pc, &[pa], Some(outside))).build().await.unwrap();
    c.connect("lookup-nat").await.unwrap();
    wait_for_size(&[&a, &b, &c], 3).await;

    let payload = b"to c through the nat".to_vec();
    b.send(c.address(), payload.clone()).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(15), c.receive()).await;
    assert_eq!(got.expect("C never got B's unicast").expect("C is open").1, payload);
    assert!(seen.lock().unwrap().windows(payload.len()).any(|w| w == payload), "B's unicast did not go to C's external address");

    for member in [&c, &b, &a] {
        member.close().await;
    }
}
