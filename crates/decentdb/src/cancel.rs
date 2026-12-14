//! Cooperative statement cancellation and deadlines.
//!
//! A [`CancellationToken`] may be signalled from any thread while a statement
//! executes. Execution checks the active token at cooperative checkpoints
//! (scans, joins, sorts, aggregates, subqueries) and returns
//! [`crate::DbError::Canceled`] promptly without killing the process.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::error::{DbError, Result};

#[derive(Debug)]
struct CancelState {
    cancelled: AtomicBool,
    deadline: Mutex<Option<Instant>>,
}

/// A cloneable cancellation handle for one statement.
///
/// Clones share the same state, so a token can be cloned into another thread
/// and signalled there. Tokens are cheap (one `Arc` clone).
#[derive(Clone, Debug)]
pub struct CancellationToken {
    state: Arc<CancelState>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    /// Creates a token that is not cancelled and has no deadline.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Arc::new(CancelState {
                cancelled: AtomicBool::new(false),
                deadline: Mutex::new(None),
            }),
        }
    }

    /// Creates a token that cancels itself after `duration`.
    #[must_use]
    pub fn with_deadline(duration: Duration) -> Self {
        let token = Self::new();
        token.set_deadline(duration);
        token
    }

    /// Sets (or replaces) a relative deadline.
    pub fn set_deadline(&self, duration: Duration) {
        if let Ok(mut deadline) = self.state.deadline.lock() {
            *deadline = Some(Instant::now() + duration);
        }
    }

    /// Cancels the statement. Safe to call repeatedly and from any thread.
    pub fn cancel(&self) {
        self.state.cancelled.store(true, Ordering::Release);
    }

    /// Returns true once cancelled or once a configured deadline has passed.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        if self.state.cancelled.load(Ordering::Acquire) {
            return true;
        }
        self.state
            .deadline
            .lock()
            .ok()
            .and_then(|deadline| *deadline)
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// Clears a previous cancellation so the token can be reused.
    pub fn reset(&self) {
        self.state.cancelled.store(false, Ordering::Release);
        if let Ok(mut deadline) = self.state.deadline.lock() {
            *deadline = None;
        }
    }
}

thread_local! {
    static ACTIVE_TOKEN: RefCell<Option<CancellationToken>> = const { RefCell::new(None) };
}

/// Installs `token` for the duration of a statement.
pub(crate) struct CancellationScope {
    previous: Option<CancellationToken>,
}

impl Drop for CancellationScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE_TOKEN.with(|active| {
            *active.borrow_mut() = previous;
        });
    }
}

pub(crate) fn enter_statement(token: CancellationToken) -> CancellationScope {
    let previous = ACTIVE_TOKEN.with(|active| active.borrow_mut().replace(token));
    CancellationScope { previous }
}

/// Cooperative cancellation checkpoint. Long-running operators call this
/// periodically; it is cheap when no token is installed.
pub(crate) fn check_statement_cancelled() -> Result<()> {
    let cancelled = ACTIVE_TOKEN.with(|active| {
        active
            .borrow()
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    });
    if cancelled {
        Err(DbError::canceled(
            "statement canceled by caller or deadline exceeded",
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_cancel_and_reset() {
        let token = CancellationToken::new();
        assert!(!token.is_cancelled());
        token.cancel();
        assert!(token.is_cancelled());
        token.reset();
        assert!(!token.is_cancelled());
    }

    #[test]
    fn deadline_expires() {
        let token = CancellationToken::with_deadline(Duration::from_millis(1));
        assert!(!token.is_cancelled());
        std::thread::sleep(Duration::from_millis(3));
        assert!(token.is_cancelled());
    }

    #[test]
    fn scope_checks_active_token() {
        let token = CancellationToken::new();
        token.cancel();
        let _scope = enter_statement(token);
        assert!(check_statement_cancelled().is_err());
    }
}
