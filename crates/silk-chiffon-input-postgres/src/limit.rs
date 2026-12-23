//! The limit on the connections of a command.

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

/// How many connections a command should have, and how many are open.
///
/// Clones share the count, so one limit covers every table and server of the command.
#[derive(Clone, Debug)]
pub(crate) struct ConnectionLimit {
    max: NonZeroUsize,
    open: Arc<AtomicUsize>,
}

impl ConnectionLimit {
    pub(crate) fn new(max: NonZeroUsize) -> Self {
        Self {
            max,
            open: Arc::default(),
        }
    }

    pub(crate) fn max(&self) -> usize {
        self.max.get()
    }

    /// How many connections the command has open.
    pub(crate) fn open_connections(&self) -> usize {
        self.open.load(Ordering::Relaxed)
    }

    /// Counts a connection that a read needs, even if it exceeds the limit.
    pub(crate) fn add_needed(&self) -> CountedConnection {
        self.open.fetch_add(1, Ordering::Relaxed);
        CountedConnection(Arc::clone(&self.open))
    }

    /// Counts another connection, or returns `None` if the limit leaves no room for one.
    pub(crate) fn add_extra(&self) -> Option<CountedConnection> {
        let added = self
            .open
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |open| {
                (open < self.max.get()).then_some(open + 1)
            });
        added
            .is_ok()
            .then(|| CountedConnection(Arc::clone(&self.open)))
    }
}

/// A connection that counts until this is dropped.
pub(crate) struct CountedConnection(Arc<AtomicUsize>);

impl Drop for CountedConnection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
