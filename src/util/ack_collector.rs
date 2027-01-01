//! `org.jgroups.util.AckCollector` (`util/AckCollector.java`): waits for an acknowledgement from each of a set of
//! members. As upstream, the missing members are kept beside a `Promise<Boolean>`: the last acknowledgement sets it
//! to `true`, `destroy` to `false`, and a reset clears it without ending a wait already under way.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, MutexGuard};

use crate::util::promise::Promise;
use crate::wire::address::Address;

/// `AckCollector`: waits for an acknowledgement from each of a set of members.
pub struct AckCollector {
    missing: Mutex<HashSet<Address>>,
    all_acked: Arc<Promise<bool>>,
}

impl AckCollector {
    /// A collector expecting no acknowledgement.
    pub fn new() -> AckCollector {
        AckCollector::with_members([])
    }

    /// `AckCollector(Collection<Address>)`: expects an acknowledgement from each member.
    pub fn with_members<'a>(members: impl IntoIterator<Item = &'a Address>) -> AckCollector {
        AckCollector { missing: Mutex::new(members.into_iter().cloned().collect()), all_acked: Promise::new() }
    }

    /// `AckCollector.reset(Collection<Address>)`.
    pub async fn reset_to(&self, members: &[Address]) {
        let mut missing = self.missing.lock().await;
        missing.clear();
        missing.extend(members.iter().cloned());
        self.all_acked.reset().await;
    }

    /// `AckCollector.reset(Collection<Address>, Address... exclude)`: replaces the missing set with
    /// `expected` minus `exclude` (the coordinator excludes itself: it installs the view locally,
    /// not over the wire, `GMS.java:552`).
    pub async fn reset<'a>(&self, expected: impl IntoIterator<Item = &'a Address>, exclude: &Address) {
        let mut missing = self.missing.lock().await;
        missing.clear();
        missing.extend(expected.into_iter().filter(|m| *m != exclude).cloned());
        self.all_acked.reset().await;
    }

    /// Tells the waiters when a removal emptied the set.
    async fn removed(&self, missing: MutexGuard<'_, HashSet<Address>>, before: usize) {
        if before > 0 && missing.is_empty() {
            self.all_acked.set_result(true).await;
        }
    }

    /// `AckCollector.ack(Address)`: `member` has acknowledged.
    pub async fn ack(&self, member: &Address) {
        self.suspect(std::slice::from_ref(member)).await;
    }

    /// `AckCollector.suspect(Address)`/`suspect(Collection)`: a suspected member's ack is no longer
    /// expected.
    pub async fn suspect(&self, suspects: &[Address]) {
        let mut missing = self.missing.lock().await;
        let before = missing.len();
        for s in suspects {
            missing.remove(s);
        }
        self.removed(missing, before).await;
    }

    /// `AckCollector.retainAll(Collection)`: members that left the view are no longer expected.
    pub async fn retain_all(&self, members: &[Address]) {
        let mut missing = self.missing.lock().await;
        let before = missing.len();
        missing.retain(|m| members.contains(m));
        self.removed(missing, before).await;
    }

    /// `AckCollector.destroy()`: nothing is expected any more, and a waiter is told it was not acknowledged.
    pub async fn destroy(&self) {
        let mut missing = self.missing.lock().await;
        missing.clear();
        self.all_acked.set_result(false).await;
    }

    /// The number of members that have not acknowledged yet.
    pub async fn size(&self) -> usize {
        self.missing.lock().await.len()
    }

    /// `AckCollector.waitForAllAcks(long timeout)`: waits up to `timeout` (zero: without limit) for every expected
    /// member to acknowledge. `false` on the timeout, where upstream throws, and after [`AckCollector::destroy`].
    pub async fn wait_for_all_acks(&self, timeout: Duration) -> bool {
        if self.missing.lock().await.is_empty() {
            return true;
        }
        self.all_acked.get_result(timeout).await == Some(true)
    }
}

impl Default for AckCollector {
    fn default() -> AckCollector {
        AckCollector::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(n: i64) -> Address {
        Address::uuid(n, n)
    }

    #[tokio::test]
    async fn wait_for_all_acks_returns_true_immediately_when_nothing_expected() {
        let c = AckCollector::new();
        assert!(c.wait_for_all_acks(Duration::from_millis(10)).await);
    }

    #[tokio::test]
    async fn reset_excludes_self() {
        let c = AckCollector::new();
        c.reset([&a(1), &a(2)], &a(1)).await;
        assert_eq!(c.size().await, 1);
    }

    #[tokio::test]
    async fn ack_removes_a_missing_member() {
        let c = AckCollector::new();
        c.reset([&a(1), &a(2)], &a(99)).await;
        assert_eq!(c.size().await, 2);
        c.ack(&a(1)).await;
        assert_eq!(c.size().await, 1);
        // Acking a member not in the missing set (or twice) is a no-op, not an error.
        c.ack(&a(1)).await;
        assert_eq!(c.size().await, 1);
    }

    #[tokio::test]
    async fn wait_for_all_acks_times_out_when_one_never_arrives() {
        let c = AckCollector::new();
        c.reset([&a(1), &a(2)], &a(99)).await;
        c.ack(&a(1)).await;
        let start = tokio::time::Instant::now();
        let ok = c.wait_for_all_acks(Duration::from_millis(50)).await;
        assert!(!ok);
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn wait_for_all_acks_wakes_up_as_soon_as_the_last_ack_arrives() {
        let c = std::sync::Arc::new(AckCollector::new());
        c.reset([&a(1), &a(2)], &a(99)).await;
        let c2 = c.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            c2.ack(&a(1)).await;
            c2.ack(&a(2)).await;
        });
        let start = tokio::time::Instant::now();
        let ok = tokio::time::timeout(Duration::from_secs(5), c.wait_for_all_acks(Duration::from_secs(5))).await.unwrap();
        assert!(ok);
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}
