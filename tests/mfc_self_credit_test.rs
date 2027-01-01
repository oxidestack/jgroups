//! `MFC` and a sender's own credits. Each scenario is one of `tests/vectors/mfc.vectors`, recorded from JGroups
//! (`upstream-tools/mfc-probe/`): 100 multicasts of 1,000 bytes against `max_credits` of 10,000, on `SHARED_LOOPBACK`
//! and on `TCP`. A sender that stalls fails these tests by their own timeout.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::wire::address::Address;
use jgroups::wire::message::{Message, TRANSIENT_FLAG_DONT_LOOPBACK};

const VECTORS: &str = include_str!("vectors/mfc.vectors");
const COUNT: usize = 100;
const SIZE: usize = 1_000;
/// How long the sender and the deliveries have before the scenario counts as stalled.
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq)]
enum Peer {
    None,
    WithMfc,
    WithoutMfc,
}

async fn channel(tcp: bool, mfc: bool, seed: Option<&Address>) -> JChannel {
    let bottom = if tcp {
        let hosts = match seed {
            Some(Address::IpAddress { port, .. }) => format!("127.0.0.1[{port}]"),
            _ => String::new(),
        };
        format!(
            "<TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/><TCPPING initial_hosts=\"{hosts}\" port_range=\"0\"/>"
        )
    } else {
        "<SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>".into()
    };
    let mfc = if mfc { "<MFC max_credits=\"10000\" min_threshold=\"0.2\"/>" } else { "" };
    let xml = format!("<config>{bottom}<pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS join_timeout=\"2000\"/>{mfc}</config>");
    JChannel::new(&xml).await.unwrap()
}

/// Counts what `channel` delivers.
fn count(channel: Arc<JChannel>) -> Arc<AtomicUsize> {
    let received = Arc::new(AtomicUsize::new(0));
    let counter = received.clone();
    tokio::spawn(async move {
        while channel.receive().await.is_some() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    received
}

async fn run(tcp: bool, name: &str, peer: Peer, dont_loopback: bool) {
    let transport = if tcp { "tcp" } else { "shared_loopback" };
    let scenario = format!("{transport} {name}");
    let expected = VECTORS.lines().find(|l| l.starts_with(&format!("{scenario} "))).expect("no vector for the scenario");
    let cluster = format!("mfc_self_credit::{scenario}");

    let a = Arc::new(channel(tcp, true, None).await);
    a.connect(&cluster).await.unwrap();
    let got_a = count(a.clone());
    let b = match peer {
        Peer::None => None,
        _ => {
            let b = Arc::new(channel(tcp, peer == Peer::WithMfc, Some(&a.physical_address())).await);
            b.connect(&cluster).await.unwrap();
            Some(b)
        }
    };
    let got_b = b.clone().map(count);
    let members = 1 + usize::from(b.is_some());
    assert_eq!(a.view().await.unwrap().members.len(), members, "{scenario}: no cluster");

    let sent = Arc::new(AtomicUsize::new(0));
    let mut sender = tokio::spawn({
        let (a, sent) = (a.clone(), sent.clone());
        async move {
            for _ in 0..COUNT {
                if dont_loopback {
                    let mut msg = Message::bytes(None, vec![0; SIZE]);
                    msg.transient_flags |= TRANSIENT_FLAG_DONT_LOOPBACK;
                    a.send_message(msg).await.unwrap();
                } else {
                    a.send(None, vec![0; SIZE]).await.unwrap();
                }
                sent.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    let stalled = tokio::time::timeout(WAIT, &mut sender).await.is_err();

    let seen = || {
        let sent = sent.load(Ordering::SeqCst);
        let received_a = got_a.load(Ordering::SeqCst);
        let received_b = got_b.as_ref().map_or(0, |c| c.load(Ordering::SeqCst));
        format!("{scenario} sent={sent} stalled={stalled} received_a={received_a} received_b={received_b}")
    };
    // the last deliveries follow the last send
    let _ = tokio::time::timeout(WAIT, async {
        while seen() != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(seen(), expected);

    sender.abort();
    if let Some(b) = b {
        b.disconnect().await;
    }
    a.disconnect().await;
}

#[tokio::test]
async fn multicasts_past_max_credits_reach_both_members_on_shared_loopback() {
    run(false, "two_members", Peer::WithMfc, false).await;
}

#[tokio::test]
async fn multicasts_past_max_credits_reach_both_members_on_tcp() {
    run(true, "two_members", Peer::WithMfc, false).await;
}

#[tokio::test]
async fn a_sole_member_sends_past_max_credits_on_shared_loopback() {
    run(false, "sole_member", Peer::None, false).await;
}

#[tokio::test]
async fn a_sole_member_sends_past_max_credits_on_tcp() {
    run(true, "sole_member", Peer::None, false).await;
}

#[tokio::test]
async fn dont_loopback_multicasts_pass_max_credits_on_shared_loopback() {
    run(false, "dont_loopback", Peer::WithMfc, true).await;
}

#[tokio::test]
async fn dont_loopback_multicasts_pass_max_credits_on_tcp() {
    run(true, "dont_loopback", Peer::WithMfc, true).await;
}

#[tokio::test]
async fn a_member_that_gives_no_credits_back_blocks_the_sender_on_shared_loopback() {
    run(false, "peer_without_mfc", Peer::WithoutMfc, false).await;
}

#[tokio::test]
async fn a_member_that_gives_no_credits_back_blocks_the_sender_on_tcp() {
    run(true, "peer_without_mfc", Peer::WithoutMfc, false).await;
}
