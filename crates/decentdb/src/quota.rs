//! Thread-local quota snapshot used by the `sys.quota` compatibility view.

use std::cell::Cell;

use crate::db::QuotaUsage;

thread_local! {
    static CURRENT: Cell<Option<QuotaUsage>> = const { Cell::new(None) };
}

/// Scoped quota snapshot for one statement.
pub struct QuotaScope {
    previous: Option<QuotaUsage>,
}

impl QuotaScope {
    #[must_use]
    pub fn new(usage: Option<QuotaUsage>) -> Self {
        let previous = CURRENT.with(|slot| slot.replace(usage));
        Self { previous }
    }
}

impl Drop for QuotaScope {
    fn drop(&mut self) {
        CURRENT.with(|slot| {
            slot.set(self.previous);
        });
    }
}

/// Returns the current statement's quota snapshot, if one was installed.
#[must_use]
pub fn current_quota_usage() -> Option<QuotaUsage> {
    CURRENT.with(Cell::get)
}
