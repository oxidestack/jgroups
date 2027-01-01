//! `TP.sendTo` with no physical address for the member: discovery is asked for it (`Event.FIND_MBRS`,
//! `TP.fetchResponsesFromDiscoveryProtocol`), so a member known only from the view becomes reachable.

use std::time::{Duration, Instant};

use jgroups::channel::JChannel;

fn stack(port: u16, initial_hosts: &[u16]) -> String {
    let hosts = initial_hosts.iter().map(|p| format!("127.0.0.1[{p}]")).collect::<Vec<_>>().join(",");
    format!(
        r#"<config><TCP bind_addr="127.0.0.1" bind_port="{port}" port_range="0"/><TCPPING initial_hosts="{hosts}" port_range="0" send_cache_on_join="false"/><pbcast.NAKACK2/><UNICAST3/><pbcast.GMS/></config>"#
    )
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

    let a = JChannel::new(&stack(pa, &[pa])).await.unwrap();
    a.connect("lookup").await.unwrap();
    let b = JChannel::new(&stack(pb, &[pa, pc])).await.unwrap();
    b.connect("lookup").await.unwrap();
    wait_for_size(&[&a, &b], 2).await;
    let c = JChannel::new(&stack(pc, &[pa])).await.unwrap();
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
