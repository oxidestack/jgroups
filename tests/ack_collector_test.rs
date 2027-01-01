//! `junit-functional/org/jgroups/tests/AckCollectorTest.java`.

use std::sync::Arc;
use std::time::Duration;

use jgroups::util::ack_collector::AckCollector;
use jgroups::wire::address::Address;

fn a(n: i64) -> Address {
    Address::uuid(n, n)
}

/// `one` to `five`.
fn list() -> Vec<Address> {
    (1..=5).map(a).collect()
}

fn full() -> Arc<AckCollector> {
    Arc::new(AckCollector::with_members(&list()))
}

const LONG: Duration = Duration::from_secs(30);

/// `waitForAllAcks()`, which has no deadline of its own.
async fn all_acks(ac: &AckCollector) -> bool {
    tokio::time::timeout(Duration::from_secs(600), ac.wait_for_all_acks(Duration::ZERO)).await.expect("all acks")
}

/// Acks each of [`list`] 100 ms apart.
fn ack_one_by_one(ac: &Arc<AckCollector>) {
    let ac = ac.clone();
    tokio::spawn(async move {
        for member in list() {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ac.ack(&member).await;
        }
    });
}

async fn reset_then_wait(exclude: &Address) {
    let coll = AckCollector::new();
    coll.reset(&list()[..4], exclude).await;
    assert_eq!(coll.size().await, 4);
    for member in &list()[..4] {
        coll.ack(member).await;
    }
    assert_eq!(coll.size().await, 0);
    coll.reset([&a(1)], &a(1)).await;
    assert_eq!(coll.size().await, 0);
    assert!(all_acks(&coll).await);
}

#[tokio::test(start_paused = true)]
async fn add_all() {
    reset_then_wait(&a(5)).await;
}

#[tokio::test(start_paused = true)]
async fn add_all_2() {
    reset_then_wait(&a(5)).await;
}

#[tokio::test(start_paused = true)]
async fn ack() {
    reset_then_wait(&a(5)).await;
}

#[tokio::test(start_paused = true)]
async fn constructor() {
    assert_eq!(full().size().await, 5);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_acks_no_timeout() {
    let ac = full();
    ack_one_by_one(&ac);
    all_acks(&ac).await;
    assert_eq!(ac.size().await, 0);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_acks_with_timeout_exception() {
    assert!(!full().wait_for_all_acks(Duration::from_millis(200)).await);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_acks_with_timeout() {
    let ac = full();
    ack_one_by_one(&ac);
    assert!(ac.wait_for_all_acks(LONG).await);
    assert_eq!(ac.size().await, 0);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_acks_with_timeout_exception_2() {
    let ac = full();
    ack_one_by_one(&ac);
    assert!(!ac.wait_for_all_acks(Duration::from_millis(10)).await);
}

#[tokio::test(start_paused = true)]
async fn reset() {
    let ac = full();
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        other.reset_to(&[a(6), a(7), a(8)]).await;
    });
    assert!(!ac.wait_for_all_acks(Duration::from_millis(1000)).await);
}

#[tokio::test(start_paused = true)]
async fn reset_2() {
    let ac = full();
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        other.reset_to(&[a(6), a(7), a(8)]).await;
        for n in 6..=8 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            other.ack(&a(n)).await;
        }
    });
    assert!(ac.wait_for_all_acks(LONG).await);
}

#[tokio::test(start_paused = true)]
async fn reset_with_duplicate_members() {
    let tmp: Vec<Address> = [1, 2, 1, 3, 4, 1, 5].map(a).into();
    let ac = AckCollector::with_members(&tmp);
    assert_eq!(ac.size().await, 5);
    ac.reset_to(&tmp).await;
    assert_eq!(ac.size().await, 5);
}

#[tokio::test(start_paused = true)]
async fn destroy() {
    let tmp: Vec<Address> = [1, 2, 1, 3, 4, 1, 5].map(a).into();
    let ac = Arc::new(AckCollector::with_members(&tmp));
    assert_eq!(ac.size().await, 5);
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2000)).await;
        other.destroy().await;
    });
    let start = tokio::time::Instant::now();
    assert!(!ac.wait_for_all_acks(Duration::from_millis(10000)).await);
    assert!(start.elapsed() < Duration::from_millis(10000), "woken by destroy, not by the timeout");
}

#[tokio::test(start_paused = true)]
async fn null_list() {
    assert!(AckCollector::new().wait_for_all_acks(Duration::from_millis(1000)).await);
}

#[tokio::test(start_paused = true)]
async fn one_list() {
    let addr = a(9);
    let coll = AckCollector::with_members([&addr]);
    coll.ack(&addr).await;
    assert!(coll.wait_for_all_acks(Duration::from_millis(1000)).await);
}

#[tokio::test(start_paused = true)]
async fn suspect() {
    let ac = full();
    for n in [1, 4, 5] {
        ac.ack(&a(n)).await;
    }
    ac.suspect(&[a(2)]).await;
    ac.suspect(&[a(3)]).await;
    assert_eq!(ac.size().await, 0);
    assert!(all_acks(&ac).await);
}

#[tokio::test(start_paused = true)]
async fn suspect_2() {
    let ac = full();
    for n in [1, 2, 3] {
        ac.ack(&a(n)).await;
    }
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.suspect(&[a(4), a(5)]).await;
    });
    assert!(ac.wait_for_all_acks(Duration::from_millis(10000)).await);
}

#[tokio::test(start_paused = true)]
async fn retain_all() {
    let ac = full();
    ac.retain_all(&[a(1), a(2), a(3)]).await;
    assert_eq!(ac.size().await, 3);
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.suspect(&[a(2)]).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        other.ack(&a(3)).await;
        other.ack(&a(1)).await;
    });
    assert!(ac.wait_for_all_acks(LONG).await);
}

#[tokio::test(start_paused = true)]
async fn retain_all_2() {
    let ac = full();
    assert_eq!(ac.size().await, 5);
    ac.ack(&a(5)).await;
    ac.suspect(&[a(4)]).await;
    let other = ac.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.retain_all(&[a(5)]).await;
    });
    assert!(ac.wait_for_all_acks(LONG).await);
}
