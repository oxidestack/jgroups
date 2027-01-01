//! Upstream's channel life cycle and join tests, one module per class. Upstream runs the stack dependent ones on
//! `udp.xml`; here they run on `SHARED_LOOPBACK` (`channel_support::DEFAULT_STACK`).

mod channel_support;

use std::sync::Arc;

use channel_support::*;
use jgroups::channel::JChannel;
use jgroups::stack::{BoxFuture, Event, Position, Protocol, ProtocolClass};
use jgroups::wire::address::Address;
use jgroups::wire::message::Message;

/// `junit/org/jgroups/tests/CloseTest.java`
mod close_test {
    use super::*;

    async fn two(cluster: &str) -> (JChannel, JChannel) {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        a.connect(cluster).await.unwrap();
        b.connect(cluster).await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        (a, b)
    }

    // CloseTest#testDoubleClose
    #[tokio::test]
    async fn double_close() {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect("CloseTest.testDoubleClose").await.unwrap();
        assert!(a.is_open());
        assert!(a.is_connected());
        a.close().await;
        a.close().await;
        assert!(!a.is_connected());
    }

    // CloseTest#testCreationAndClose
    #[tokio::test]
    async fn creation_and_close() {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect("CloseTest.testCreationAndClose").await.unwrap();
        assert!(a.is_open());
        a.close().await;
        assert!(!a.is_connected());
    }

    // CloseTest#testCreationAndCoordClose
    #[tokio::test]
    async fn creation_and_coord_close() {
        let (a, b) = two("testCreationAndCoordClose").await;
        a.disconnect().await;
        wait_until_same_view(&[&b]).await;
        close(&[&b, &a]).await;
    }

    // CloseTest#testViewChangeReceptionOnChannelCloseByParticipant
    #[tokio::test]
    async fn view_change_reception_on_channel_close_by_participant() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        let seen = Views::install(&a);
        let group = "CloseTest.testViewChangeReceptionOnChannelCloseByParticipant";
        a.connect(group).await.unwrap();
        b.connect(group).await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        b.close().await;
        wait_until_same_view(&[&a]).await;

        let views = seen.all();
        assert_eq!(views[0].size(), 1);
        assert!(views[0].contains_member(&a.local_address()));
        assert_eq!(views[1].size(), 2);
        assert_eq!(views[2].size(), 1);
        a.close().await;
    }

    // CloseTest#testViewChangeReceptionOnChannelCloseByCoordinator
    #[tokio::test]
    async fn view_change_reception_on_channel_close_by_coordinator() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        let (r1, r2) = (Views::install(&a), Views::install(&b));
        let group = "CloseTest.testViewChangeReceptionOnChannelCloseByCoordinator";
        a.connect(group).await.unwrap();
        b.connect(group).await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        let (a_addr, b_addr) = (a.local_address().clone(), b.local_address().clone());
        let first = r2.all()[0].clone();
        assert_eq!(first.size(), 2);
        assert!(first.contains_member(&a_addr));
        r2.clear();
        b.close().await;
        wait_for_size(&a, 1).await;

        let last = r1.all().pop().unwrap();
        assert_eq!(last.size(), 1);
        assert!(last.contains_member(&a_addr));
        assert!(!last.contains_member(&b_addr));
        a.close().await;
    }

    // CloseTest#testConnectDisconnectConnectCloseSequence
    #[tokio::test]
    async fn connect_disconnect_connect_close_sequence() {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect("CloseTest.testConnectDisconnectConnectCloseSequence-CloseTest")
            .await
            .unwrap();
        a.disconnect().await;
        a.connect("CloseTest.testConnectDisconnectConnectCloseSequence-OtherGroup")
            .await
            .unwrap();
        assert!(a.is_connected());
        wait_until_same_view(&[&a]).await;
        a.close().await;
    }

    // CloseTest#testClosedChannel
    #[tokio::test]
    async fn closed_channel() {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect("CloseTest.testClosedChannel").await.unwrap();
        a.close().await;
        let error = a.connect("CloseTest.testClosedChannel").await.unwrap_err();
        assert!(error.0.starts_with("IllegalStateException"), "{error}");
    }

    // CloseTest#testMultipleConnectsAndDisconnects
    #[tokio::test]
    async fn multiple_connects_and_disconnects() {
        let group = "CloseTest.testMultipleConnectsAndDisconnects";
        let a = channel(DEFAULT_STACK, "A").await;
        assert!(a.is_open() && !a.is_connected());
        let b = channel(DEFAULT_STACK, "B").await;
        assert!(b.is_open() && !b.is_connected());

        a.connect(group).await.unwrap();
        assert!(a.is_connected());
        assert_eq!(view_of(&a).await.size(), 1);

        b.connect(group).await.unwrap();
        assert!(b.is_connected());
        wait_until_same_view(&[&a, &b]).await;

        b.disconnect().await;
        assert!(b.is_open() && !b.is_connected());
        wait_until_same_view(&[&a]).await;

        b.connect(group).await.unwrap();
        assert!(b.is_connected());
        wait_until_same_view(&[&a, &b]).await;

        // now the current coordinator leaves and joins again
        a.disconnect().await;
        assert!(a.is_open() && !a.is_connected());
        wait_until_same_view(&[&b]).await;

        a.connect(group).await.unwrap();
        assert!(a.is_open() && a.is_connected());
        wait_until_same_view(&[&a, &b]).await;
        close(&[&b, &a]).await;
    }

    // CloseTest#testMultipleConnectsAndDisconnects2
    #[tokio::test]
    async fn multiple_connects_and_disconnects_2() {
        let (a, b) = two("CloseTest.2").await;
        for _ in 0..10 {
            b.disconnect().await;
            wait_until_same_view(&[&a]).await;
            b.connect("CloseTest.2").await.unwrap();
            wait_until_same_view(&[&a, &b]).await;
        }
        close(&[&b, &a]).await;
    }

    // CloseTest#testAlternatingCoordAndParticipantDisconnects
    #[tokio::test]
    async fn alternating_coord_and_participant_disconnects() {
        let (a, b) = two("CloseTest.alternating").await;
        for i in 1..=10 {
            let (ch, other) = if i % 2 == 0 { (&a, &b) } else { (&b, &a) };
            ch.disconnect().await;
            assert!(!ch.is_connected());
            wait_until_same_view(&[other]).await;
            ch.connect("CloseTest.alternating").await.unwrap();
            wait_until_same_view(&[&a, &b]).await;
        }
        close(&[&b, &a]).await;
    }
}

/// `junit/org/jgroups/tests/ConnectTest.java`
mod connect_test {
    use super::*;

    // ConnectTest#testConnectAndDisconnect
    #[tokio::test]
    async fn connect_and_disconnect() {
        let b = channel(DEFAULT_STACK, "B").await;
        for _ in 0..5 {
            b.connect("ConnectTest").await.unwrap();
            assert!(b.is_connected());
            b.disconnect().await;
        }
        b.close().await;
    }

    // ConnectTest#testDisconnectConnectOne
    #[tokio::test]
    async fn disconnect_connect_one() {
        let b = channel(DEFAULT_STACK, "B").await;
        b.connect("ConnectTest.testgroup-1").await.unwrap();
        b.disconnect().await;
        b.connect("ConnectTest.testgroup-2").await.unwrap();
        let view = view_of(&b).await;
        assert_eq!(view.size(), 1);
        assert!(view.contains_member(&b.local_address()));
        b.close().await;
    }

    // ConnectTest#testDisconnectConnectTwo
    #[tokio::test]
    async fn disconnect_connect_two() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        a.connect("ConnectTest.testgroup-3").await.unwrap();
        assert_eq!(view_of(&a).await.size(), 1);
        b.connect("ConnectTest.testgroup-4").await.unwrap();
        assert_eq!(view_of(&b).await.size(), 1);
        b.disconnect().await;
        b.connect("ConnectTest.testgroup-3").await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        let view = view_of(&b).await;
        assert_eq!(view.size(), 2);
        assert!(view.contains_member(&b.local_address()));
        assert!(view.contains_member(&a.local_address()));
        close(&[&b, &a]).await;
    }

    // ConnectTest#testMultipleConnectsAndDisconnects
    #[tokio::test]
    async fn multiple_connects_and_disconnects() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        let cluster = "ConnectTest.testMultipleConnectsAndDisconnects";
        a.connect(cluster).await.unwrap();
        b.connect(cluster).await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        for _ in 0..50 {
            b.disconnect().await;
            wait_for_size(&a, 1).await;
            assert!(!b.is_connected());
            b.connect(cluster).await.unwrap();
            wait_until_same_view(&[&a, &b]).await;
        }
        close(&[&b, &a]).await;
    }

    async fn send_five_unicasts_and_multicasts(a: &JChannel, b: &JChannel) {
        for i in 1..=5u8 {
            a.send(Some(b.local_address().clone()), vec![i])
                .await
                .unwrap();
            a.send(None, vec![i + 5]).await.unwrap();
        }
    }

    // ConnectTest#testDisconnectConnectedMessageSending
    #[tokio::test]
    async fn disconnect_connected_message_sending() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        a.connect("ConnectTest.sending").await.unwrap();
        b.connect("ConnectTest.sending").await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        for round in 0..2 {
            if round == 1 {
                b.disconnect().await;
                b.connect("ConnectTest.sending").await.unwrap();
                wait_until_same_view(&[&a, &b]).await;
            }
            send_five_unicasts_and_multicasts(&a, &b).await;
            let mut got: Vec<u8> = receive(&b, 10)
                .await
                .into_iter()
                .map(|(_, p)| p[0])
                .collect();
            got.sort_unstable();
            assert_eq!(got, (1..=10).collect::<Vec<u8>>(), "round {round}");
        }
        close(&[&b, &a]).await;
    }

    // ConnectTest#testDisconnectConnectSendTwo
    #[tokio::test]
    async fn disconnect_connect_send_two() {
        let (a, b) = (
            channel(DEFAULT_STACK, "A").await,
            channel(DEFAULT_STACK, "B").await,
        );
        a.connect("ConnectTest.testgroup-5").await.unwrap();
        b.connect("ConnectTest.testgroup-6").await.unwrap();
        b.disconnect().await;
        b.connect("ConnectTest.testgroup-5").await.unwrap();
        b.send(None, b"payload".to_vec()).await.unwrap();
        assert_eq!(receive(&a, 1).await[0].1, b"payload");
        close(&[&b, &a]).await;
    }
}

/// Counts what goes down to the transport: `TP.getMessageStats().getNumMsgsSent()`.
struct CountDown(std::sync::atomic::AtomicUsize);

impl Protocol for CountDown {
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { Some(msg) })
    }
}

/// `junit/org/jgroups/tests/LoopbackTest.java`
mod loopback_test {
    use super::*;

    const NUM: u32 = 1000;

    async fn send_messages_with_loopback(unicast: bool) {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect(if unicast {
            "UnicastLoopbackTest"
        } else {
            "MulticastLoopbackTest"
        })
        .await
        .unwrap();
        let sent = Arc::new(CountDown(Default::default()));
        a.stack()
            .insert(
                ProtocolClass::instance("CountDown", sent.clone()),
                Position::Above,
                "SHARED_LOOPBACK",
            )
            .await
            .unwrap();

        let dest: Option<Address> = unicast.then(|| a.local_address().clone());
        for i in 1..=NUM {
            a.send(dest.clone(), i.to_be_bytes().to_vec())
                .await
                .unwrap();
        }
        let sent = sent.0.load(std::sync::atomic::Ordering::SeqCst);
        // messages to self do not touch the network
        if unicast {
            assert!(sent < NUM as usize / 10, "{sent} messages sent");
        } else {
            assert!(sent >= NUM as usize, "{sent} messages sent");
        }
        assert_eq!(receive(&a, NUM as usize).await.len(), NUM as usize);
        a.close().await;
    }

    // LoopbackTest#testUnicastMsgsWithLoopback
    #[tokio::test]
    async fn unicast_msgs_with_loopback() {
        send_messages_with_loopback(true).await;
    }

    // LoopbackTest#testMulticastMsgsWithLoopback
    #[tokio::test]
    async fn multicast_msgs_with_loopback() {
        send_messages_with_loopback(false).await;
    }
}

/// `junit/org/jgroups/tests/ConcurrentStartupTest.java`
mod concurrent_startup_test {
    use super::*;
    use jgroups::protocols::gms::MembershipListener;
    use jgroups::wire::view::View;

    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><STABLE/>\
         <GMS join_timeout=\"1000\" leave_timeout=\"100\"/></config>";

    /// A first `viewAccepted` that takes a while.
    struct SlowFirstView(u64, std::sync::atomic::AtomicBool);

    impl MembershipListener for SlowFirstView {
        fn view_accepted<'a>(
            &'a self,
            _view: &'a View,
            _subgroups: Option<&'a [View]>,
        ) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                if !self.1.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    tokio::time::sleep(std::time::Duration::from_millis(self.0)).await;
                }
            })
        }
    }

    async fn join_at_once(cluster: &'static str, slow: bool) {
        let mut channels = Vec::new();
        for i in 0..10 {
            let ch = channel(STACK, &(i + 1).to_string()).await;
            if slow {
                ch.gms().add_membership_listener(Arc::new(SlowFirstView(
                    (i * 37 + 11) % 100,
                    Default::default(),
                )));
            }
            channels.push(Arc::new(ch));
        }
        let joiners: Vec<_> = channels
            .iter()
            .map(|ch| {
                let ch = ch.clone();
                tokio::spawn(async move { ch.connect(cluster).await })
            })
            .collect();
        let all: Vec<&JChannel> = channels.iter().map(|c| &**c).collect();
        wait_until_same_view(&all).await;
        for joiner in joiners {
            joiner.await.unwrap().unwrap();
        }
        close(&all).await;
    }

    // ConcurrentStartupTest#testConcurrentJoinWithSHARED_LOOPBACK
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_join_with_shared_loopback() {
        join_at_once("ConcurrentStartupTest-SHARED", false).await;
    }

    // ConcurrentStartupTest#testConcurrentJoinWithLOCAL_PING
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_join_with_a_slow_first_view() {
        join_at_once("ConcurrentStartupTest-LOCAL", true).await;
    }
}

/// `junit/org/jgroups/tests/ConcurrentCloseTest.java`
mod concurrent_close_test {
    use super::*;

    // ConcurrentCloseTest#testConcurrentClose
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_close() {
        let (a, b) = (
            Arc::new(channel(DEFAULT_STACK, "A").await),
            Arc::new(channel(DEFAULT_STACK, "B").await),
        );
        a.connect("ConcurrentCloseTest").await.unwrap();
        b.connect("ConcurrentCloseTest").await.unwrap();
        wait_until_same_view(&[&a, &b]).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let closers = [a.clone(), b.clone()].map(|ch| {
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                ch.close().await;
            })
        });
        for closer in closers {
            tokio::time::timeout(WAIT, closer)
                .await
                .expect("close ends")
                .unwrap();
        }
        assert!(a.is_closed() && b.is_closed());
    }
}

/// `junit/org/jgroups/tests/FifoOrderTest.java`
mod fifo_order_test {
    use super::*;

    const NUM: u8 = 25;

    // FifoOrderTest#testFifoDelivery
    #[tokio::test(flavor = "multi_thread")]
    async fn fifo_delivery() {
        let mut channels = Vec::new();
        for name in ["A", "B", "C"] {
            let ch = Arc::new(channel(DEFAULT_STACK, name).await);
            ch.connect("FifoOrderTest").await.unwrap();
            channels.push(ch);
        }
        wait_until_same_view(&[&channels[0], &channels[1], &channels[2]]).await;
        let senders: Vec<_> = channels
            .iter()
            .map(|ch| {
                let ch = ch.clone();
                tokio::spawn(async move {
                    for i in 1..=NUM {
                        ch.send(None, vec![i]).await.unwrap();
                    }
                })
            })
            .collect();
        // upstream's receivers sleep 50 ms on every message
        for ch in &channels {
            let mut by_sender: Vec<(Address, Vec<u8>)> = Vec::new();
            for _ in 0..usize::from(NUM) * 3 {
                let (src, payload) = receive(ch, 1).await.remove(0);
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                match by_sender.iter_mut().find(|(s, _)| *s == src) {
                    Some((_, list)) => list.push(payload[0]),
                    None => by_sender.push((src, vec![payload[0]])),
                }
            }
            assert_eq!(by_sender.len(), 3);
            for (sender, list) in by_sender {
                assert!(list.is_sorted(), "from {sender:?}: {list:?}");
            }
        }
        for sender in senders {
            sender.await.unwrap();
        }
        close(&[&channels[2], &channels[1], &channels[0]]).await;
    }
}

/// `junit/org/jgroups/tests/JoinTest.java`
mod join_test {
    use super::*;

    // JoinTest#testSingleJoin
    #[tokio::test]
    async fn single_join() {
        let a = channel(DEFAULT_STACK, "A").await;
        a.connect("JoinTest.single").await.unwrap();
        assert_eq!(view_of(&a).await.size(), 1);
        a.close().await;
    }
}

/// `junit-functional/org/jgroups/tests/ConnectStressTest.java`
mod connect_stress_test {
    use super::*;

    const NUM: usize = 20;
    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><MERGE3 min_interval=\"2000\" max_interval=\"5000\"/>\
         <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout=\"1000\"/><FRAG2 frag_size=\"8000\"/></config>";

    // ConnectStressTest#testConcurrentJoining
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_joining() {
        let mut channels = Vec::new();
        for i in 0..NUM {
            channels.push(Arc::new(channel(STACK, &(i + 1).to_string()).await));
        }
        channels[0].connect("ConnectStressTest").await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(NUM));
        let joiners: Vec<_> = channels
            .iter()
            .map(|ch| {
                let (ch, barrier) = (ch.clone(), barrier.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    ch.connect("ConnectStressTest").await
                })
            })
            .collect();
        wait_for_size(&channels[0], NUM).await;
        for joiner in joiners {
            joiner.await.unwrap().unwrap();
        }
        for ch in &channels {
            wait_for_size(ch, NUM).await;
        }
        for ch in channels.iter().rev() {
            ch.kill().await;
        }
    }
}

/// `junit-functional/org/jgroups/tests/FrozenCoordinatorTest.java`
mod frozen_coordinator_test {
    use super::*;

    // FrozenCoordinatorTest#testFrozenCoord
    #[tokio::test]
    async fn frozen_coord() {
        let root =
            std::env::temp_dir().join(format!("jgroups-frozen-coord-{}", std::process::id()));
        let cluster = "FrozenCoordinator";
        std::fs::create_dir_all(root.join(cluster)).unwrap();
        // a coordinator that says it is none, with the lowest address there is
        let lowest = "80000000-0000-0000-8000-000000000000";
        std::fs::write(
            root.join(cluster).join("frozen_coord.A.list"),
            format!("A \t{lowest} \t127.0.0.1:12345 \tF\n"),
        )
        .unwrap();
        let stack = format!(
            "<config><SHARED_LOOPBACK/><FILE_PING location=\"{}\" remove_all_data_on_view_change=\"true\"/><NAKACK2/><UNICAST3/><STABLE/>\
             <GMS join_timeout=\"1000\" max_join_attempts=\"5\"/></config>",
            root.display()
        );

        let b = channel(&stack, "B").await;
        tokio::time::timeout(WAIT, b.connect(cluster))
            .await
            .expect("B does not loop")
            .unwrap();
        let view = view_of(&b).await;
        assert_eq!(view.size(), 1);
        assert!(view.contains_member(&b.local_address()));

        let c = channel(&stack, "C").await;
        tokio::time::timeout(WAIT, c.connect(cluster))
            .await
            .expect("C joins")
            .unwrap();
        for ch in [&b, &c] {
            wait_for_size(ch, 2).await;
            let v = view_of(ch).await;
            assert!(v.contains_member(&b.local_address()) && v.contains_member(&c.local_address()));
        }
        close(&[&c, &b]).await;
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// `byteman/org/jgroups/tests/byteman/{BecomeServerTest,MessageBeforeConnectedTest}.java`. Byteman stops a thread inside
/// `connect`; a view listener does that here, as the view reaches it while the channel is still connecting.
mod connecting_channel {
    use super::*;
    use jgroups::protocols::gms::MembershipListener;
    use jgroups::wire::view::View;

    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><GMS join_timeout=\"500\"/></config>";

    /// Holds `connect` inside the view's installation until the test lets it go.
    struct Hold {
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl MembershipListener for Hold {
        fn view_accepted<'a>(
            &'a self,
            _view: &'a View,
            _subgroups: Option<&'a [View]>,
        ) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                self.reached.notify_one();
                self.release.notified().await;
            })
        }
    }

    // BecomeServerTest#testSendingOfMsgsOnUnconnectedChannel
    #[tokio::test(flavor = "multi_thread")]
    async fn a_message_delivered_to_a_joining_member_can_be_answered() {
        let (a, b) = (
            channel(STACK, "A").await,
            Arc::new(channel(STACK, "B").await),
        );
        a.connect("BecomeServerTest").await.unwrap();
        let hold = Arc::new(Hold {
            reached: Default::default(),
            release: Default::default(),
        });
        b.gms().add_membership_listener(hold.clone());
        let joining = tokio::spawn({
            let b = b.clone();
            async move { b.connect("BecomeServerTest").await }
        });
        hold.reached.notified().await;

        // A multicasts and B sends while `connect` has not returned
        a.send(None, b"hello from A".to_vec()).await.unwrap();
        b.send(None, b"answer".to_vec())
            .await
            .expect("a connecting channel sends");

        // what A sent reaches B while the listener still holds `connect`
        let to_b = receive(&b, 2).await;
        hold.release.notify_one();
        joining.await.unwrap().unwrap();
        wait_until_same_view(&[&a, &b]).await;
        assert!(
            to_b.iter()
                .any(|(from, p)| *from == a.local_address() && p == b"hello from A"),
            "{to_b:?}"
        );
        let to_a = receive(&a, 2).await;
        assert!(
            to_a.iter()
                .any(|(from, p)| *from == b.local_address() && p == b"answer"),
            "{to_a:?}"
        );
        close(&[&b, &a]).await;
    }

    /// Holds `connect` between the stack's start and the join.
    #[derive(Default)]
    struct Gate {
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl Protocol for Gate {
        fn event<'a>(&'a self, event: &'a Event) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                if matches!(event, Event::Connect(_)) {
                    self.reached.notify_one();
                    self.release.notified().await;
                }
            })
        }
    }

    // JChannel.checkClosedOrNotConnected lets a connecting channel send
    #[tokio::test]
    async fn send_is_accepted_while_connecting() {
        let a = Arc::new(channel(STACK, "A").await);
        let gate = Arc::new(Gate::default());
        a.stack()
            .insert(ProtocolClass::instance("GATE", gate.clone()), Position::Above, "GMS")
            .await
            .unwrap();
        let joining = tokio::spawn({
            let a = a.clone();
            async move { a.connect("send-while-connecting").await }
        });
        gate.reached.notified().await;
        assert!(!a.is_connected());
        a.send(None, b"early".to_vec())
            .await
            .expect("a connecting channel sends");
        a.send_message(Message::bytes(None, b"early too".to_vec()))
            .await
            .expect("a connecting channel sends");
        gate.release.notify_one();
        joining.await.unwrap().unwrap();
        let got = receive(&a, 2).await;
        assert_eq!(got.len(), 2);
        a.close().await;
        assert!(a.send(None, Vec::new()).await.is_err(), "a closed channel sends nothing");
    }

    // MessageBeforeConnectedTest#testSendingOfMsgsOnUnconnectedChannel
    #[tokio::test(flavor = "multi_thread")]
    async fn a_message_to_self_before_connected_can_be_answered() {
        let a = Arc::new(channel(STACK, "A").await);
        let hold = Arc::new(Hold {
            reached: Default::default(),
            release: Default::default(),
        });
        a.gms().add_membership_listener(hold.clone());
        let joining = tokio::spawn({
            let a = a.clone();
            async move { a.connect("MessageBeforeConnectedTest").await }
        });
        hold.reached.notified().await;

        a.send(Some(a.local_address().clone()), b"hello-1".to_vec())
            .await
            .expect("a connecting channel sends");
        assert_eq!(receive(&a, 1).await[0].1, b"hello-1");
        a.send(Some(a.local_address().clone()), b"hello-2".to_vec())
            .await
            .unwrap();

        hold.release.notify_one();
        joining.await.unwrap().unwrap();
        assert_eq!(receive(&a, 1).await[0].1, b"hello-2");
        a.close().await;
    }
}

/// `junit-functional/org/jgroups/tests/DynamicDiscardTest.java`
mod dynamic_discard_test {
    use super::*;

    const STACK: &str = "<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><MERGE3/><FD_ALL3 timeout=\"1000\" interval=\"300\"/>\
         <NAKACK2/><UNICAST3/><STABLE/><GMS/></config>";

    // DynamicDiscardTest#testLeaveDuringSend
    #[tokio::test(flavor = "multi_thread")]
    async fn leave_during_send() {
        let (a, b) = (channel(STACK, "A").await, channel(STACK, "B").await);
        for ch in [&a, &b] {
            ch.set_discard_own_messages(true);
            ch.connect("DynamicDiscardTest").await.unwrap();
        }
        wait_until_same_view(&[&a, &b]).await;

        a.discard().unwrap().discard_all(true);
        a.send(None, b"message2".to_vec()).await.unwrap();
        // B is suspected and leaves A's view; it never got the message
        wait_for_size(&a, 1).await;
        assert!(!view_of(&a).await.contains_member(&b.local_address()));
        close(&[&b, &a]).await;
    }
}
