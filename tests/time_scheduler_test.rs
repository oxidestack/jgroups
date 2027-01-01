//! `junit-functional/org/jgroups/tests/TimeSchedulerTest.java`, the methods `stack::timer` has a counterpart for. The
//! port has no scheduler object: every task is a tokio task behind its own `TaskHandle`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::stack::timer::{schedule_with_dynamic_interval, schedule_with_fixed_delay, TaskHandle};
use tokio::time::Instant;

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A dynamic task counting its runs, asking for `next(run)` after each.
fn counting(first: Duration, next: impl Fn(usize) -> Duration + Send + 'static) -> (TaskHandle, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let handle = schedule_with_dynamic_interval(first, move || {
        let run = count.fetch_add(1, Ordering::SeqCst) + 1;
        std::future::ready(next(run))
    });
    (handle, runs)
}

/// `DynamicTask`: each interval in turn, then the last one for ever; a negative one of Java's is zero here.
fn dynamic_task(times: &'static [u64]) -> TaskHandle {
    counting(ms(times[0]), move |run| ms(times[run.min(times.len() - 1)])).0
}

/// `timer.size()`: the tasks the runtime still holds.
async fn no_task_left() {
    tokio::time::sleep(ms(1000)).await;
    assert_eq!(tokio::runtime::Handle::current().metrics().num_alive_tasks(), 0);
}

#[tokio::test(start_paused = true)]
async fn task_cancellation_before_task_has_run() {
    let (handle, runs) = counting(ms(50), |_| ms(50));
    handle.stop();
    tokio::time::sleep(ms(200)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    no_task_left().await;
}

#[tokio::test(start_paused = true)]
async fn task_cancellation_after_has_run() {
    let (handle, runs) = counting(ms(50), |_| ms(50));
    tokio::time::sleep(ms(500)).await;
    handle.stop();
    assert!(runs.load(Ordering::SeqCst) >= 1);
    no_task_left().await;
}

#[tokio::test(start_paused = true)]
async fn repeating_task_with_exception() {
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    let handle = schedule_with_fixed_delay(Duration::ZERO, ms(100), move || {
        let c = c.clone();
        async move {
            if c.load(Ordering::SeqCst) == 10 {
                return;
            }
            let run = c.fetch_add(1, Ordering::SeqCst) + 1;
            assert!(run % 2 == 1, "boooom");
        }
    });
    tokio::time::sleep(ms(2000)).await;
    assert_eq!(count.load(Ordering::SeqCst), 10);
    handle.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn stress() {
    const NUM: usize = 500 * 1000;
    for _ in 0..NUM {
        counting(ms(50), |_| ms(50)).0.stop();
    }
    let alive = || tokio::runtime::Handle::current().metrics().num_alive_tasks();
    tokio::time::timeout(Duration::from_secs(120), async {
        while alive() != 0 {
            tokio::time::sleep(ms(10)).await;
        }
    })
    .await
    .expect("every cancelled task is gone");
}

#[tokio::test(start_paused = true)]
async fn dynamic_task_runs_until_stopped() {
    let handle = dynamic_task(&[1000, 2000, 4000]);
    assert!(handle.is_running());
    tokio::time::sleep(ms(3000)).await;
    assert!(handle.is_running());
    handle.stop();
    assert!(!handle.is_running());
}

#[tokio::test(start_paused = true)]
async fn dynamic_task_cancel() {
    let handle = dynamic_task(&[1000, 2000, 4000]);
    tokio::time::sleep(ms(3000)).await;
    assert!(handle.is_running());
    assert!(handle.stop());
    assert!(!handle.is_running());
    assert!(!handle.stop());
}

#[tokio::test(start_paused = true)]
async fn dynamic_task_with_exception() {
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    let handle = schedule_with_dynamic_interval(ms(100), move || {
        let c = c.clone();
        async move {
            let run = c.fetch_add(1, Ordering::SeqCst) + 1;
            // Java asks `nextInterval()` apart from `run()`, so a run that throws still has one
            assert!(run % 2 == 1 || run == 10, "boooom");
            if run == 10 {
                Duration::ZERO
            } else {
                ms(100)
            }
        }
    });
    tokio::time::sleep(ms(2000)).await;
    assert_eq!(count.load(Ordering::SeqCst), 10);
    assert!(!handle.is_running());
}

#[tokio::test(start_paused = true)]
async fn is_done() {
    let handle = dynamic_task(&[1000, 2000, 4000]);
    assert!(handle.is_running());
    tokio::time::sleep(ms(3000)).await;
    assert!(handle.is_running());
    handle.stop();
    assert!(!handle.is_running());
}

#[tokio::test(start_paused = true)]
async fn is_done_2() {
    let handle = dynamic_task(&[1000, 2000, 0]);
    assert!(handle.is_running());
    tokio::time::sleep(ms(5000)).await;
    assert!(!handle.is_running());
    assert!(!handle.stop(), "cancelling a finished task fails");
}

#[tokio::test(start_paused = true)]
async fn is_done_3() {
    // Java's first interval is -1: run at once, and not again
    let handle = dynamic_task(&[0]);
    tokio::time::sleep(ms(100)).await;
    assert!(!handle.is_running());
    assert!(!handle.stop());
}

#[tokio::test(start_paused = true)]
async fn retransmits() {
    const INTERVALS: [u64; 4] = [1000, 2000, 4000, 8000];
    let runs: Vec<Arc<Mutex<Vec<Instant>>>> = (0..1000).map(|_| Arc::default()).collect();
    let start = Instant::now();
    let handles: Vec<TaskHandle> = runs
        .iter()
        .map(|times| {
            let times = times.clone();
            schedule_with_dynamic_interval(ms(INTERVALS[0]), move || {
                let mut times = times.lock().unwrap();
                times.push(Instant::now());
                std::future::ready(ms(INTERVALS[times.len().min(INTERVALS.len() - 1)]))
            })
        })
        .collect();
    tokio::time::sleep(ms(20_000)).await;
    for times in &runs {
        let times = times.lock().unwrap();
        assert!(times.len() >= INTERVALS.len(), "{} runs", times.len());
        let mut last = start;
        for (&at, expected) in times.iter().zip(INTERVALS) {
            let off = (at - last).as_millis().abs_diff(u128::from(expected));
            assert!(off <= u128::from(expected * 3 / 10), "{off} ms off {expected} ms");
            last = at;
        }
    }
    handles.iter().for_each(|h| {
        h.stop();
    });
}

#[tokio::test(start_paused = true)]
async fn scheduler_with_fixed_delay() {
    for initial in [0, 300] {
        let set = Arc::new(AtomicBool::new(false));
        let flag = set.clone();
        let handle = schedule_with_fixed_delay(ms(initial), ms(3000), move || {
            flag.store(true, Ordering::SeqCst);
            std::future::ready(())
        });
        tokio::time::sleep(ms(1000)).await;
        handle.stop();
        assert!(set.load(Ordering::SeqCst), "initial delay {initial}");
    }
}
