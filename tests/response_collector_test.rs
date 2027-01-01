//! `junit-functional/org/jgroups/tests/ResponseCollectorTest.java`.

use std::sync::Arc;
use std::time::Duration;

use jgroups::util::response_collector::ResponseCollector;
use jgroups::wire::address::Address;

fn a(n: i64) -> Address {
    Address::uuid(n, n)
}

/// `new ResponseCollector<>(members...)`.
async fn expecting(members: &[i64]) -> Arc<ResponseCollector<i32>> {
    let coll = ResponseCollector::new();
    coll.reset(&members.iter().copied().map(a).collect::<Vec<_>>()).await;
    Arc::new(coll)
}

#[tokio::test(start_paused = true)]
async fn add() {
    let coll = expecting(&[1, 2, 3]).await;
    coll.add(a(1), 1).await;
    assert_eq!(coll.size().await, 3);
    assert!(!coll.has_all_responses().await);
    coll.add(a(3), 3).await;
    coll.add(a(2), 2).await;
    assert_eq!(coll.size().await, 3);
    assert!(coll.has_all_responses().await);
}

#[tokio::test(start_paused = true)]
async fn add_non_existent_keys() {
    let coll = expecting(&[1, 2]).await;
    coll.add(a(1), 1).await;
    assert_eq!(coll.size().await, 2);
    assert!(!coll.has_all_responses().await);
    coll.add(a(3), 3).await; // dropped
    coll.add(a(2), 2).await;
    assert_eq!(coll.size().await, 2);
    assert!(coll.has_all_responses().await);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_responses() {
    let coll = expecting(&[1, 2, 3]).await;
    assert!(!coll.wait_for_all_responses(Duration::from_millis(500)).await);
    let other = coll.clone();
    tokio::spawn(async move {
        other.add(a(1), 1).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        other.add(a(2), 2).await;
        other.add(a(3), 3).await;
    });
    assert!(coll.wait_for_all_responses(Duration::from_millis(5000)).await);
    assert!(coll.has_all_responses().await);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_responses_and_timeout() {
    let coll = expecting(&[1, 2, 3]).await;
    let other = coll.clone();
    tokio::spawn(async move {
        other.add(a(1), 1).await;
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.add(a(2), 2).await;
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.add(a(3), 3).await;
    });
    assert!(!coll.wait_for_all_responses(Duration::from_millis(400)).await);
    assert!(!coll.has_all_responses().await);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_responses_and_reset() {
    let coll = expecting(&[1, 2, 3]).await;
    let other = coll.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        other.add(a(1), 1).await;
        other.reset(&[]).await;
    });
    assert!(coll.wait_for_all_responses(Duration::from_millis(5000)).await);
    assert!(coll.has_all_responses().await);
}

#[tokio::test(start_paused = true)]
async fn wait_for_all_responses_and_get_results() {
    let coll = expecting(&[1, 2, 3]).await;
    for n in 1..=3 {
        coll.add(a(n), n as i32).await;
    }
    assert_eq!(coll.get_results().await.len(), 3);
    let other = coll.clone();
    tokio::spawn(async move { other.reset(&[]).await }).await.expect("reset");
    assert_eq!(coll.size().await, 0);
}
