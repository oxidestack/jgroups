//! The lock around the state of a protocol.

use std::sync::{MutexGuard, PoisonError};

/// `std::sync::Mutex` for state that is read and changed without waiting in between: it costs a fraction of tokio's,
/// and a guard cannot be held over an `.await` of a task. A holder that panics leaves the state as it is.
pub(crate) struct Mutex<T>(std::sync::Mutex<T>);

impl<T> Mutex<T> {
    pub(crate) fn new(value: T) -> Mutex<T> {
        Mutex(std::sync::Mutex::new(value))
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
