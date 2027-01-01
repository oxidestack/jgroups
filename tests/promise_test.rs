//! `junit-functional/org/jgroups/tests/PromiseTest.java`.

use std::sync::Arc;
use std::time::Duration;

use jgroups::util::promise::Promise;

/// `ResultSetter`.
fn set_after<T: Clone + Send + Sync + 'static>(p: &Arc<Promise<T>>, wait_ms: u64, value: T) {
    let p = p.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        p.set_result(value).await;
    });
}

/// `Promise.getResult()` / `getResult(0)`: no deadline of its own, so the test sets one.
async fn get_forever<T: Clone + Send + 'static>(p: &Promise<T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(60), p.get_result(Duration::ZERO)).await.expect("the result")
}

#[tokio::test(start_paused = true)]
async fn get_with_result_available() {
    let p: Arc<Promise<i32>> = Promise::new();
    p.set_result(22).await;
    assert_eq!(get_forever(&p).await, Some(22));
}

#[tokio::test(start_paused = true)]
async fn get_result_no_timeout() {
    let p: Arc<Promise<bool>> = Promise::new();
    set_after(&p, 500, true);
    assert_eq!(get_forever(&p).await, Some(true));
}

#[tokio::test(start_paused = true)]
async fn get_result_with_reset() {
    let p: Arc<Promise<i32>> = Promise::new();
    p.set_result(22).await;
    assert_eq!(get_forever(&p).await, Some(22));
    assert_eq!(p.take_result(Duration::from_millis(1)).await, Some(22));
    assert!(!p.has_result().await);
    assert_eq!(p.get_result(Duration::from_millis(1)).await, None);
}

#[tokio::test(start_paused = true)]
async fn repeated_get() {
    let p: Arc<Promise<i32>> = Promise::new();
    p.set_result(10).await;
    assert_eq!(p.get_result(Duration::from_millis(100)).await, Some(10));
    assert_eq!(p.get_result(Duration::from_millis(100)).await, Some(10));
}

#[tokio::test(start_paused = true)]
async fn get_result_no_timeout_result_already_set() {
    let p: Arc<Promise<bool>> = Promise::new();
    set_after(&p, 1, true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(get_forever(&p).await, Some(true));
}

#[tokio::test(start_paused = true)]
async fn get_result_with_timeout() {
    let p: Arc<Promise<i32>> = Promise::new();
    assert_eq!(p.get_result(Duration::from_millis(500)).await, None);
}

#[tokio::test(start_paused = true)]
async fn get_result_with_timeout_no_exception() {
    let p: Arc<Promise<i32>> = Promise::new();
    assert_eq!(p.get_result(Duration::from_millis(500)).await, None);
}

#[tokio::test(start_paused = true)]
async fn get_result_with_timeout_and_result_setter() {
    let p: Arc<Promise<&str>> = Promise::new();
    set_after(&p, 500, "Bela");
    let result = p.get_result(Duration::from_secs(30)).await;
    assert_eq!(result, Some("Bela"));
    assert!(p.has_result().await);
    assert_eq!(get_forever(&p).await, Some("Bela"));
}

/// The result set is Java's `null`: a result, not a timeout.
#[tokio::test(start_paused = true)]
async fn reset() {
    let p: Arc<Promise<Option<i32>>> = Promise::new();
    set_after(&p, 2000, None);
    assert_eq!(p.get_result(Duration::from_millis(5000)).await, Some(None));
}

#[tokio::test(start_paused = true)]
async fn reset_2() {
    let p: Arc<Promise<Option<i32>>> = Promise::new();
    set_after(&p, 2000, None);
    assert_eq!(p.take_result(Duration::from_millis(5000)).await, Some(None));
}
