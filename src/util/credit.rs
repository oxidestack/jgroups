//! `org.jgroups.util.Credit`: per-destination credit bookkeeping for [`crate::protocols::fc::ufc`]
//! (`util/Credit.java`). Upstream uses a `ReentrantLock`+`Condition` and blocks a real OS thread in
//! `decrementIfEnoughCredits`; this port uses a mutex for the synchronous state plus
//! a `tokio::sync::Notify` for cross-await wakeups. The waiting future is made while the state is still locked, so a
//! wake-up sent after the check is not missed, as with a `Condition`.
//!
//! Not ported: `getAverageBlockTime`/`resetStats`'s `Average` accumulator (an upstream `@Manager`/JMX
//! statistic nothing in this crate's tests reads) — `num_blockings` (`getNumBlockings`) is kept,
//! since `UFC_Test`-equivalent assertions on "did this destination ever block" need it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::util::lock::Mutex;

struct CreditState {
    credits_left: i64,
    done: bool,
    num_blockings: u32,
    last_credit_request: Option<Instant>,
}

/// One sender in the wait for credits, counted until it leaves it or is dropped.
pub(crate) struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    pub(crate) fn enter(count: &'a AtomicUsize) -> Waiting<'a> {
        count.fetch_add(1, Ordering::SeqCst);
        Waiting(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// `Credit`, `util/Credit.java`.
pub struct Credit {
    state: Mutex<CreditState>,
    notify: Notify,
    waiting: AtomicUsize,
}

impl Credit {
    /// `credits` credits, nobody blocked.
    pub fn new(credits: i64) -> Credit {
        Credit { state: Mutex::new(CreditState { credits_left: credits, done: false, num_blockings: 0, last_credit_request: None }), notify: Notify::new(), waiting: AtomicUsize::new(0) }
    }

    /// `Credit.get()`.
    pub async fn get(&self) -> i64 {
        self.state.lock().credits_left
    }

    /// `Credit.getNumBlockings()`.
    pub async fn get_num_blockings(&self) -> u32 {
        self.state.lock().num_blockings
    }

    /// The senders waiting for credits now. A wake-up sent once a sender is counted reaches it.
    pub fn num_waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    /// `Credit.decrementIfEnoughCredits(Message, int, long)`, `Credit.java:52-78` — the sender
    /// side's blocking decrement. `timeout <= 0` (here: `Duration::ZERO`) means "don't block at
    /// all", matching upstream's `if(timeout <= 0) return false;` (not "block forever" — that's a
    /// separate upstream convention for `max_block_time<=0` handled by the caller, unchanged here).
    pub async fn decrement_if_enough_credits(&self, credits: i64, timeout: Duration) -> bool {
        let (notified, waiting) = {
            let mut st = self.state.lock();
            if st.done {
                return false;
            }
            if decrement(&mut st.credits_left, credits) {
                return true;
            }
            if timeout.is_zero() {
                return false;
            }
            // made under the lock: a wake-up sent after it is released reaches this future
            (self.notify.notified(), Waiting::enter(&self.waiting))
        };
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep(timeout) => {}
        }
        drop(waiting);
        let mut st = self.state.lock();
        if st.done {
            return false;
        }
        st.num_blockings += 1;
        decrement(&mut st.credits_left, credits)
    }

    /// [`decrement_if_enough_credits`](Self::decrement_if_enough_credits) without a wait.
    pub(crate) fn try_decrement(&self, credits: i64) -> bool {
        let mut st = self.state.lock();
        !st.done && decrement(&mut st.credits_left, credits)
    }

    /// `Credit.decrementAndGet(long, long, long)`, `Credit.java:81-95` — the receiver side: always
    /// decrements (clamped at 0), and once the remaining credit drops to/below `min_credits`,
    /// refills to `max_credits` and returns how much to replenish (0 if no replenishment is due
    /// yet).
    pub async fn decrement_and_get(&self, credits: i64, min_credits: i64, max_credits: i64) -> i64 {
        let mut st = self.state.lock();
        st.credits_left = (st.credits_left - credits).max(0);
        if min_credits - st.credits_left >= 0 {
            let credit_response = max_credits.min(max_credits - st.credits_left);
            st.credits_left = max_credits;
            credit_response
        } else {
            0
        }
    }

    /// `Credit.increment(long, long)`: adds credits (clamped at `max_credits`) and wakes every
    /// blocked waiter.
    pub async fn increment(&self, credits: i64, max_credits: i64) {
        {
            let mut st = self.state.lock();
            st.credits_left = max_credits.min(st.credits_left + credits);
        }
        self.notify.notify_waiters();
    }

    /// `Credit.reset()`: marks this credit done (not revertable — a new `Credit` must be created)
    /// and wakes every blocked waiter, which will then observe `done` and return `false`.
    pub async fn reset(&self) {
        {
            let mut st = self.state.lock();
            if st.done {
                return;
            }
            st.done = true;
        }
        self.notify.notify_waiters();
    }

    /// `Credit.needToSendCreditRequest(long)`, `Credit.java:124-138`: rate-limits credit-request
    /// storms — true at most once per `max_block_time`.
    pub async fn need_to_send_credit_request(&self, max_block_time: Duration) -> bool {
        let now = Instant::now();
        let mut st = self.state.lock();
        let due = match st.last_credit_request {
            None => true,
            Some(last) => now.saturating_duration_since(last) >= max_block_time,
        };
        if due {
            st.last_credit_request = Some(now);
        }
        due
    }
}

/// `Credit.decrement(long)`, `Credit.java:147-153` (the `@GuardedBy` helper): succeeds only if the
/// full amount is available.
fn decrement(credits_left: &mut i64, credits: i64) -> bool {
    if *credits_left - credits >= 0 {
        *credits_left -= credits;
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_increment_right_after_the_check_is_not_missed() {
        let c = Arc::new(Credit::new(0));
        for round in 0..20_000 {
            let c2 = c.clone();
            let increment = tokio::spawn(async move { c2.increment(10, 10).await });
            let decrement = c.decrement_if_enough_credits(10, Duration::from_secs(60));
            let taken = tokio::time::timeout(Duration::from_secs(5), decrement).await;
            assert!(taken.unwrap_or_else(|_| panic!("missed a wake-up in round {round}")));
            increment.await.unwrap();
        }
    }

    const MIN_CREDITS: i64 = 2000;
    const MAX_CREDITS: i64 = 10000;
    const HALF_SECOND: Duration = Duration::from_millis(500);

    /// `count` senders of 1,000 credits each, and the wait until every one of them waits.
    async fn decrementers(cred: &Arc<Credit>, count: usize, timeout: Duration) -> Vec<tokio::task::JoinHandle<bool>> {
        let threads = (0..count)
            .map(|_| {
                let cred = cred.clone();
                tokio::spawn(async move { cred.decrement_if_enough_credits(1000, timeout).await })
            })
            .collect();
        tokio::time::timeout(Duration::from_secs(10), async {
            while cred.num_waiting() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("not every sender is waiting");
        threads
    }

    async fn join_all(threads: Vec<tokio::task::JoinHandle<bool>>) {
        for thread in threads {
            tokio::time::timeout(Duration::from_secs(10), thread).await.expect("a sender is still alive").unwrap();
        }
    }

    // CreditTest#testGet
    #[tokio::test]
    async fn get() {
        let cred = Credit::new(MAX_CREDITS);
        assert_eq!(cred.get().await, MAX_CREDITS);
    }

    // CreditTest#testConditionalDecrement
    #[tokio::test]
    async fn conditional_decrement() {
        let cred = Credit::new(MAX_CREDITS);
        assert!(cred.decrement_if_enough_credits(8000, HALF_SECOND).await);
        assert_eq!(cred.get().await, 2000);

        assert!(cred.decrement_if_enough_credits(2000, HALF_SECOND).await);
        assert_eq!(cred.get().await, 0);

        assert!(!cred.decrement_if_enough_credits(1000, HALF_SECOND).await);
        assert_eq!(cred.get().await, 0);
    }

    // CreditTest#testDecrementAndGet
    #[tokio::test]
    async fn decrement_and_get() {
        let cred = Credit::new(MAX_CREDITS);
        assert_eq!(cred.decrement_and_get(2000, MIN_CREDITS, MAX_CREDITS).await, 0);
        assert_eq!(cred.get().await, 8000);

        for (spent, returned) in [(6000, 8000), (9000, 9000), (MAX_CREDITS, MAX_CREDITS), (MAX_CREDITS + 1000, MAX_CREDITS)] {
            assert_eq!(cred.decrement_and_get(spent, MIN_CREDITS, MAX_CREDITS).await, returned);
            assert_eq!(cred.get().await, MAX_CREDITS);
        }
    }

    // CreditTest#testIncrement
    #[tokio::test]
    async fn increment() {
        let cred = Credit::new(MAX_CREDITS);
        assert_eq!(cred.decrement_and_get(5000, MIN_CREDITS, MAX_CREDITS).await, 0);
        assert_eq!(cred.get().await, 5000);

        cred.increment(1000, MAX_CREDITS).await;
        assert_eq!(cred.get().await, 6000);

        cred.increment(9000, MAX_CREDITS).await;
        assert_eq!(cred.get().await, MAX_CREDITS);
    }

    // CreditTest#testIncrementOnMultipleDecrementers
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn increment_on_multiple_decrementers() {
        let cred = Arc::new(Credit::new(0));
        let threads = decrementers(&cred, 20, Duration::from_secs(30)).await;
        cred.increment(20000, 30000).await;
        join_all(threads).await;
        assert_eq!(cred.get().await, 0);
    }

    // CreditTest#testIncrementOnMultipleDecrementersAndReset
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn increment_on_multiple_decrementers_and_reset() {
        let cred = Arc::new(Credit::new(0));
        let threads = decrementers(&cred, 10, Duration::from_secs(20)).await;
        assert_eq!(cred.get().await, 0);

        cred.reset().await;
        join_all(threads).await;
        assert_eq!(cred.get().await, 0);
    }

    // CreditTest#testNeedToSendCredits
    #[tokio::test(start_paused = true)]
    async fn need_to_send_credits() {
        let cred = Credit::new(MAX_CREDITS);
        let rate = Duration::from_millis(10);
        assert!(cred.need_to_send_credit_request(rate).await);
        assert!(!cred.need_to_send_credit_request(rate).await);
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(cred.need_to_send_credit_request(rate).await);
    }

    #[tokio::test]
    async fn decrement_succeeds_without_blocking_when_enough_credits() {
        let c = Credit::new(1000);
        assert!(c.decrement_if_enough_credits(400, Duration::from_millis(100)).await);
        assert_eq!(c.get().await, 600);
        assert_eq!(c.get_num_blockings().await, 0);
    }

    #[tokio::test]
    async fn decrement_with_zero_timeout_fails_fast_when_insufficient() {
        let c = Credit::new(100);
        let start = Instant::now();
        assert!(!c.decrement_if_enough_credits(200, Duration::ZERO).await);
        assert!(start.elapsed() < Duration::from_millis(50));
        assert_eq!(c.get().await, 100);
    }

    #[tokio::test]
    async fn decrement_blocks_then_succeeds_once_replenished_concurrently() {
        let c = Arc::new(Credit::new(100));
        let c2 = c.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            c2.increment(200, 1000).await;
        });
        let start = Instant::now();
        let ok = c.decrement_if_enough_credits(250, Duration::from_secs(5)).await;
        assert!(ok);
        assert!(start.elapsed() < Duration::from_secs(2), "should have woken early, not waited the full timeout");
        assert_eq!(c.get().await, 50);
        assert_eq!(c.get_num_blockings().await, 1);
    }

    #[tokio::test]
    async fn decrement_times_out_and_fails_when_nothing_arrives() {
        let c = Credit::new(50);
        let start = Instant::now();
        assert!(!c.decrement_if_enough_credits(100, Duration::from_millis(50)).await);
        assert!(start.elapsed() >= Duration::from_millis(50));
        assert_eq!(c.get_num_blockings().await, 1);
    }

    #[tokio::test]
    async fn reset_unblocks_a_waiter_and_further_decrements_fail() {
        let c = Arc::new(Credit::new(10));
        let c2 = c.clone();
        let handle = tokio::spawn(async move { c2.decrement_if_enough_credits(1000, Duration::from_secs(30)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        c.reset().await;
        let ok = tokio::time::timeout(Duration::from_secs(2), handle).await.expect("should unblock promptly").unwrap();
        assert!(!ok);
        assert!(!c.decrement_if_enough_credits(1, Duration::ZERO).await);
    }

    #[tokio::test]
    async fn increment_clamps_at_max_credits() {
        let c = Credit::new(900);
        c.increment(500, 1000).await;
        assert_eq!(c.get().await, 1000);
    }

    #[tokio::test]
    async fn decrement_and_get_replenishes_once_below_min_credits() {
        let c = Credit::new(1000);
        // min_credits=600, max_credits=1000: draining 300 leaves 700, still above min -> no refill.
        assert_eq!(c.decrement_and_get(300, 600, 1000).await, 0);
        assert_eq!(c.get().await, 700);
        // draining another 150 leaves 550, at/below min -> refill to max, return the deficit.
        let replenish = c.decrement_and_get(150, 600, 1000).await;
        assert_eq!(replenish, 450);
        assert_eq!(c.get().await, 1000);
    }

    #[tokio::test]
    async fn need_to_send_credit_request_rate_limits() {
        let c = Credit::new(100);
        assert!(c.need_to_send_credit_request(Duration::from_millis(200)).await);
        assert!(!c.need_to_send_credit_request(Duration::from_millis(200)).await);
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(c.need_to_send_credit_request(Duration::from_millis(200)).await);
    }
}
