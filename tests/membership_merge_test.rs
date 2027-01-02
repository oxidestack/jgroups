//! Upstream's merge tests over `SHARED_LOOPBACK`, one module per class. `gms.up(new Event(Event.MERGE, views))` is
//! `Gms::merge`, and `DISCARD` is the one every `SHARED_LOOPBACK` stack carries.

mod channel_support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use channel_support::*;
use jgroups::channel::JChannel;
use jgroups::stack::{BoxFuture, Position, Protocol, ProtocolClass};
use jgroups::util::digest;
use jgroups::wire::address::Address;
use jgroups::wire::header::{
    GMS_CANCEL_MERGE, GMS_GET_DIGEST_REQ, GMS_MERGE_REQ, GMS_VIEW, GmsHeader, HeaderValue, MergeId,
};
use jgroups::wire::ids::PROT_ID_GMS;
use jgroups::wire::message::Message;
use jgroups::wire::view::View;

async fn views_by_coordinator(channels: &[&JChannel]) -> HashMap<Address, View> {
    let mut map = HashMap::new();
    for ch in channels {
        map.insert(ch.local_address().clone(), view_of(ch).await);
    }
    map
}

/// `Membership.sort().elementAt(0)`
fn smallest<'a>(channels: &[&'a JChannel]) -> &'a JChannel {
    channels
        .iter()
        .min_by(|a, b| a.local_address().compare_to(&b.local_address()))
        .copied()
        .unwrap()
}

fn sorted(channels: &[&JChannel]) -> Vec<Address> {
    let mut addresses: Vec<Address> = channels.iter().map(|c| c.local_address().clone()).collect();
    addresses.sort_by(|a, b| a.compare_to(b));
    addresses
}

async fn sizes(channels: &[&JChannel]) -> Vec<usize> {
    views(channels)
        .await
        .iter()
        .map(|v| v.as_ref().map_or(0, View::size))
        .collect()
}

/// A message as the transport would bring it up to `GMS`.
async fn gms_receives(ch: &JChannel, from: &Address, kind: u8, id: MergeId, payload: Vec<u8>) {
    let mut header = GmsHeader::new(kind);
    header.merge_id = Some(id);
    let mut msg = Message::bytes(Some(ch.local_address().clone()), payload);
    msg.src = Some(from.clone());
    msg.put_header(PROT_ID_GMS, HeaderValue::Gms(Box::new(header)));
    let _ = ch.gms().up_message(from.clone(), msg).await;
}

fn merge_id(initiator: &Address, id: i32) -> MergeId {
    MergeId {
        initiator: Some(initiator.clone()),
        id,
    }
}

/// `junit-functional/org/jgroups/protocols/GMS_MergeTest.java`
mod gms_merge_test {
    use super::*;

    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><STABLE/>\
         <GMS join_timeout=\"1000\" merge_timeout=\"2000\"/><UFC/><MFC/><FRAG2/></config>";

    // GMS_MergeTest#testMergeRequestTimeout
    #[tokio::test]
    async fn merge_request_timeout() {
        let c1 = channel(STACK, "A").await;
        c1.connect("GMS_MergeTest.testMergeRequestTimeout")
            .await
            .unwrap();
        let gms = c1.gms();
        assert!(gms.merge_id().is_none());
        let mut members = Vec::new();
        jgroups::wire::address::write_addresses(
            std::slice::from_ref(&c1.local_address()),
            &mut members,
        );
        // the leader dies after its MERGE_REQ: no MergeView and no CANCEL_MERGE follows
        let leader = Address::random_uuid();
        gms_receives(&c1, &leader, GMS_MERGE_REQ, merge_id(&leader, 1), members).await;
        wait_until("the merge to start", async || gms.merge_id().is_some()).await;
        wait_until("the merge canceller", async || gms.merge_id().is_none()).await;
        c1.close().await;
    }

    async fn two_partitions(cluster: &str) -> Vec<JChannel> {
        let mut channels = Vec::new();
        for (i, name) in ["A", "B", "C", "D"].into_iter().enumerate() {
            let ch = numbered_channel(STACK, name, i as i64 + 1).await;
            ch.connect(cluster).await.unwrap();
            channels.push(ch);
        }
        wait_until_same_view(&channels.iter().collect::<Vec<_>>()).await;
        for partition in [&channels[..2], &channels[2..]] {
            let members: Vec<Address> = partition
                .iter()
                .map(|c| c.local_address().clone())
                .collect();
            let view = View::create(members[0].clone(), 10, members);
            for ch in partition {
                ch.gms().install_view(view.clone(), None).await;
            }
        }
        for partition in [&channels[..2], &channels[2..]] {
            wait_until_same_view(&partition.iter().collect::<Vec<_>>()).await;
        }
        channels
    }

    /// Injects the merge of `A`'s and `C`'s partitions into their leader until all four have one view.
    async fn merge_until_one(channels: &[JChannel]) {
        let all: Vec<&JChannel> = channels.iter().collect();
        let leader = smallest(&[&channels[0], &channels[2]]);
        let views = views_by_coordinator(&[&channels[0], &channels[2]]).await;
        wait_until("one view of four", async || {
            if sizes(&all).await.iter().all(|&s| s == 4) {
                return true;
            }
            leader.gms().merge(views.clone()).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            false
        })
        .await;
    }

    // GMS_MergeTest#testSimpleMerge
    #[tokio::test(flavor = "multi_thread")]
    async fn simple_merge() {
        let channels = two_partitions("GMS_MergeTest.testSimpleMerge").await;
        merge_until_one(&channels).await;
        wait_until_same_view(&channels.iter().collect::<Vec<_>>()).await;
        close(&channels.iter().rev().collect::<Vec<_>>()).await;
    }

    // GMS_MergeTest#testConcurrentMergeTwoPartitions
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_merge_two_partitions() {
        let channels = two_partitions("GMS_MergeTest.testConcurrentMergeTwoPartitions").await;
        merge_until_one(&channels).await;
        close(&channels.iter().rev().collect::<Vec<_>>()).await;
    }
}

const NO_FD: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2 use_mcast_xmit=\"false\"/><UNICAST3/>\
     <STABLE max_bytes=\"50000\"/><GMS join_timeout=\"{join}\" leave_timeout=\"100\" merge_timeout=\"{merge}\" \
     view_ack_collection_timeout=\"50\"/></config>";

fn no_fd(join: u32, merge: u32) -> String {
    NO_FD
        .replace("{join}", &join.to_string())
        .replace("{merge}", &merge.to_string())
}

/// Connects a channel that discards everything, so that it ends up alone.
async fn isolated(xml: &str, name: &str, cluster: &str) -> JChannel {
    let ch = channel(xml, name).await;
    ch.discard().unwrap().discard_all(true);
    ch.connect(cluster).await.unwrap();
    ch
}

/// `junit-functional/org/jgroups/tests/MergeTest2.java`
mod merge_test2 {
    use super::*;

    // MergeTest2#testMergeWithMissingMergeResponse
    #[tokio::test(flavor = "multi_thread")]
    async fn merge_with_missing_merge_response() {
        let xml = no_fd(500, 3000);
        let mut channels = Vec::new();
        for name in ["A", "B", "C", "D"] {
            channels.push(isolated(&xml, name, "MergeTest2").await);
        }
        let all: Vec<&JChannel> = channels.iter().collect();
        let leader = smallest(&all);
        let faulty = *all
            .iter()
            .filter(|c| c.local_address() != leader.local_address())
            .last()
            .unwrap();
        let healthy: Vec<&JChannel> = all
            .iter()
            .filter(|c| c.local_address() != faulty.local_address())
            .copied()
            .collect();
        assert_eq!(sizes(&all).await, [1, 1, 1, 1]);
        for ch in &healthy {
            ch.discard().unwrap().discard_all(false);
        }

        // the views of all four, the faulty member's too
        leader.gms().merge(views_by_coordinator(&all).await).await;

        wait_until("a view of the three", async || {
            sizes(&healthy).await == [3, 3, 3]
        })
        .await;
        assert_eq!(view_of(faulty).await.size(), 1);
        for ch in &channels {
            ch.kill().await;
        }
    }
}

/// `junit-functional/org/jgroups/tests/MergeTest3.java`
mod merge_test3 {
    use super::*;

    /// A view of `channels` with their digests, installed in each.
    async fn create_partition(channels: &[&JChannel]) {
        let mut view_id = 1;
        for ch in channels {
            view_id = view_id.max(view_of(ch).await.view_id.id);
        }
        let members = sorted(channels);
        let view = View::create(members[0].clone(), view_id + 1, members);
        let mut combined = digest::unset(&view.members);
        for ch in channels {
            digest::merge_digest(&mut combined, &ch.nakack2().own_digest().await);
        }
        for ch in channels {
            ch.gms()
                .install_view(view.clone(), Some(combined.clone()))
                .await;
        }
    }

    /// The view of each of `channels`, keyed by the member reporting it (not by the view's creator).
    async fn views_of(channels: &[&JChannel]) -> HashMap<Address, View> {
        let mut views = HashMap::new();
        for ch in channels {
            views.insert(ch.local_address().clone(), view_of(ch).await);
        }
        views
    }

    // MergeTest3#testMergeWithMissingMergeResponse
    #[tokio::test(flavor = "multi_thread")]
    async fn merge_with_busy_members() {
        let xml = no_fd(1, 5000);
        let mut channels = Vec::new();
        for name in ["A", "B", "C", "D", "E", "F"] {
            channels.push(isolated(&xml, name, "MergeTest3").await);
        }
        let all: Vec<&JChannel> = channels.iter().collect();
        create_partition(&all[..3]).await;
        create_partition(&all[3..]).await;

        let leader = smallest(&all);
        let (first, second) = (sorted(&all[..3]), sorted(&all[3..]));
        let (first_coord, second_coord) = (first[0].clone(), second[0].clone());
        let (busy_first, busy_second) = (first[1].clone(), second[2].clone());
        let by_address = |a: &Address| *all.iter().find(|c| c.local_address() == *a).unwrap();
        let busy = [by_address(&busy_first), by_address(&busy_second)];

        // `getMerger().setMergeId(null, id)`: a GET_DIGEST_REQ of a merge puts a member into it
        let busy_id = merge_id(&all[0].local_address(), 1000);
        for ch in busy {
            gms_receives(
                ch,
                &ch.local_address(),
                GMS_GET_DIGEST_REQ,
                busy_id.clone(),
                Vec::new(),
            )
            .await;
            assert_eq!(ch.gms().merge_id(), Some(busy_id.clone()));
        }
        for ch in &all {
            assert_eq!(view_of(ch).await.size(), 3);
            ch.discard().unwrap().discard_all(false);
        }

        let coords = [by_address(&first_coord), by_address(&second_coord)];
        let expected: Vec<usize> = all
            .iter()
            .map(|c| {
                if c.local_address() == busy_first || c.local_address() == busy_second {
                    3
                } else {
                    4
                }
            })
            .collect();
        wait_until("a view without the busy members", async || {
            if sizes(&all).await == expected {
                return true;
            }
            leader.gms().merge(views_of(&coords).await).await;
            tokio::time::sleep(Duration::from_millis(1000)).await;
            false
        })
        .await;

        // `cancelMerge()` on the busy members, then the whole cluster merges
        for ch in busy {
            gms_receives(
                ch,
                &ch.local_address(),
                GMS_CANCEL_MERGE,
                busy_id.clone(),
                Vec::new(),
            )
            .await;
        }
        wait_until("one view of six", async || {
            if sizes(&all).await.iter().all(|&s| s == 6) {
                return true;
            }
            leader
                .gms()
                .merge(views_of(&[leader, busy[0], busy[1]]).await)
                .await;
            tokio::time::sleep(Duration::from_millis(1000)).await;
            false
        })
        .await;
        for ch in &channels {
            ch.kill().await;
        }
    }
}

const MERGE3_STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
     <MERGE3 min_interval=\"3000\" max_interval=\"4000\" check_interval=\"7000\"/>{fd}\
     <NAKACK2 use_mcast_xmit=\"false\"/><UNICAST3/><STABLE max_bytes=\"50000\"/>\
     <GMS join_timeout=\"100\" leave_timeout=\"100\" merge_timeout=\"5000\" view_ack_collection_timeout=\"50\"/></config>";

/// `junit-functional/org/jgroups/tests/MergeTest5.java`
mod merge_test5 {
    use super::*;

    // MergeTest5#testSplitWithNoCoordinator
    #[tokio::test(flavor = "multi_thread")]
    async fn split_with_no_coordinator() {
        let xml = MERGE3_STACK.replace("{fd}", "");
        let mut channels = Vec::new();
        for name in ["A", "B", "C"] {
            let ch = channel(&xml, name).await;
            ch.connect("MergeTest5").await.unwrap();
            channels.push(ch);
        }
        let (a, b, c) = (&channels[0], &channels[1], &channels[2]);
        wait_until_same_view(&[a, b, c]).await;
        let view = |m: [&JChannel; 3]| {
            let members: Vec<Address> = m.iter().map(|c| c.local_address().clone()).collect();
            View::create(members[0].clone(), 5, members)
        };
        // A: B,A,C  B: C,A,B  C: A,B,C
        a.gms().install_view(view([b, a, c]), None).await;
        b.gms().install_view(view([c, a, b]), None).await;

        wait_until("one view again", async || {
            let v = views(&[a, b, c]).await;
            if v[0] == v[1] && v[0] == v[2] {
                return true;
            }
            for ch in [a, b, c] {
                ch.merge3().unwrap().send_info().await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            false
        })
        .await;
        close(&[a, b, c]).await;
    }
}

/// `junit-functional/org/jgroups/tests/MergeTest6.java`
mod merge_test6 {
    use super::*;

    /// Drops the first VIEW that comes up.
    #[derive(Default)]
    struct DropView(std::sync::atomic::AtomicBool);

    impl Protocol for DropView {
        fn up_message<'a>(
            &'a self,
            sender: Address,
            msg: Message,
        ) -> BoxFuture<'a, Option<(Address, Message)>> {
            let is_view = matches!(msg.get_header(PROT_ID_GMS), Some(HeaderValue::Gms(h)) if h.kind == GMS_VIEW);
            let drop = is_view && !self.0.swap(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { (!drop).then_some((sender, msg)) })
        }
    }

    // MergeTest6#testViewInconsistency
    #[tokio::test(flavor = "multi_thread")]
    async fn view_inconsistency() {
        let xml = MERGE3_STACK.replace("{fd}", "<FD_ALL3 timeout=\"8000\" interval=\"3000\"/>");
        let mut channels = Vec::new();
        for num in 2..=7 {
            let ch = numbered_channel(&xml, &num.to_string(), num).await;
            ch.connect("MergeTest6").await.unwrap();
            channels.push(ch);
        }
        let all: Vec<&JChannel> = channels.iter().collect();
        wait_until_same_view(&all).await;
        let (two, three, seven) = (all[0], all[1], all[5]);
        let dropping = Arc::new(DropView::default());
        seven
            .stack()
            .insert(
                ProtocolClass::instance("DropView", dropping),
                Position::Below,
                "NAKACK2",
            )
            .await
            .unwrap();

        two.close().await;
        wait_until("3 to 6 in one view without 2", async || {
            let v = views(&all[1..5]).await;
            v.iter().all(|x| *x == v[0]) && v[0].as_ref().is_some_and(|v| v.size() == 5)
        })
        .await;
        assert_ne!(view_of(three).await, view_of(seven).await);

        seven.stack().remove("DropView").await.unwrap();
        wait_until_same_view(&all[1..]).await;
        close(&all[1..].iter().rev().copied().collect::<Vec<_>>()).await;
    }
}

/// `junit-functional/org/jgroups/tests/LargeMergeTest.java`
mod large_merge_test {
    use super::*;

    const NUM: usize = 50;
    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>\
         <MERGE3 min_interval=\"1000\" max_interval=\"3000\" check_interval=\"6000\" max_participants_in_merge=\"50\"/>\
         <NAKACK2 use_mcast_xmit=\"false\" xmit_table_num_rows=\"5\" xmit_table_msgs_per_row=\"10\"/>\
         <UNICAST3 xmit_table_num_rows=\"5\" xmit_table_msgs_per_row=\"10\" conn_expiry_timeout=\"10000\"/>\
         <STABLE max_bytes=\"500000\"/>\
         <GMS join_timeout=\"1\" leave_timeout=\"100\" view_ack_collection_timeout=\"2000\"/></config>";

    // LargeMergeTest#testClusterFormationAfterMerge
    #[tokio::test(flavor = "multi_thread")]
    async fn cluster_formation_after_merge() {
        let mut channels = Vec::new();
        for i in 0..NUM {
            channels.push(isolated(STACK, &(i + 1).to_string(), "LargeMergeTest").await);
        }
        let all: Vec<&JChannel> = channels.iter().collect();
        for ch in &all {
            ch.discard().unwrap().discard_all(false);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        while sizes(&all).await.iter().any(|&s| s != NUM) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "sizes: {:?}",
                sizes(&all).await
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        for ch in channels.iter().rev() {
            ch.kill().await;
        }
    }
}

/// `junit/org/jgroups/tests/OverlappingMergeTest.java`
mod overlapping_merge_test {
    use super::*;

    // OverlappingMergeTest#testRegularMessageSending
    #[tokio::test]
    async fn regular_message_sending() {
        let mut channels = Vec::new();
        for name in ["A", "B", "C"] {
            let ch = channel(DEFAULT_STACK, name).await;
            ch.connect("OverlappingMergeTest").await.unwrap();
            channels.push(ch);
        }
        let all: Vec<&JChannel> = channels.iter().collect();
        wait_until_same_view(&all).await;
        for ch in &all {
            for i in 1..=5u8 {
                ch.send(None, vec![i]).await.unwrap();
            }
        }
        for ch in &all {
            assert_eq!(receive(ch, 15).await.len(), 15);
        }
        close(&all).await;
    }
}
