//! Writer-driven maintenance. Each set has one consumer. The set carries
//! the work, Notify only wakes a parked consumer. No log data is cached here.
use crate::{CommitteeId, Event, Kind, meta};
use std::{
    collections::BTreeSet,
    sync::{Mutex, MutexGuard, PoisonError},
};
use tokio::sync::Notify;

pub(super) struct WorkSet<T = CommitteeId> {
    pending: Mutex<BTreeSet<T>>,
    notify: Notify,
}

impl<T> Default for WorkSet<T> {
    fn default() -> Self {
        Self {
            pending: Mutex::default(),
            notify: Notify::default(),
        }
    }
}

impl<T: Ord + Clone> WorkSet<T> {
    fn pending(&self) -> MutexGuard<'_, BTreeSet<T>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn mark(&self, id: &T) {
        let mut pending = self.pending();
        let wake = pending.is_empty();
        pending.insert(id.clone());
        drop(pending);
        if wake {
            self.notify.notify_one();
        }
    }

    // An active timer or failed check needs another turn at the existing
    // cadence. Its consumer is already awake.
    pub(super) fn retain(&self, id: &T) {
        self.pending().insert(id.clone());
    }

    pub(super) async fn ready(&self) {
        while self.pending().is_empty() {
            self.notify.notified().await;
        }
    }

    // Drain before reading the log so a concurrent commit cannot be cleared
    // when an earlier pass decides that the committee is now idle.
    pub(super) fn take(&self) -> BTreeSet<T> {
        std::mem::take(&mut *self.pending())
    }
}

#[derive(Default)]
pub(super) struct Maintenance {
    pub(super) orders: WorkSet,
    pub(super) watchdog: WorkSet,
    pub(super) watch_enabled: bool,
}
impl Maintenance {
    // Cold writer recovery and uncertain commits have no reliable delta.
    pub(super) fn reconcile(&self, id: &CommitteeId) {
        self.orders.mark(id);
        if self.watch_enabled {
            self.watchdog.mark(id);
        }
    }

    pub(super) fn committed(&self, event: &Event) {
        const ORDER_KEYS: &[&str] = &[
            meta::PROPOSAL,
            meta::PROPOSAL_VOTE,
            meta::STANDING_ORDER,
            meta::ORDER_RUN,
            meta::ACTION_DISPATCH,
            meta::ACTION_RECEIPT,
        ];
        if !event.meta.is_empty() && ORDER_KEYS.iter().any(|k| event.meta.contains_key(*k)) {
            self.orders.mark(&event.committee);
        }
        if self.watch_enabled
            && (event.thread.is_some()
                || matches!(event.kind, Kind::Request | Kind::Question)
                || crate::work::is_work_root(event)
                // It waits for the chair or the Speaker while the chain is on.
                || event.meta.contains_key(meta::PROPOSAL)
                || event.meta.contains_key(meta::COMMITTEE_ARCHIVE))
        {
            self.watchdog.mark(&event.committee);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    #[test]
    fn commit_signals_only_the_affected_schedulers() {
        use crate::{Address, NewEvent, Seq};
        let m = Maintenance {
            watch_enabled: true,
            ..Default::default()
        };
        let id: CommitteeId = "one".parse().unwrap();
        let note = || NewEvent::new(id.clone(), Kind::Note, Address::Committee, "");
        let commit = |event: NewEvent| m.committed(&event.into_event(Seq(1), chrono::Utc::now()));
        commit(note());
        assert!(m.orders.take().is_empty() && m.watchdog.take().is_empty());
        commit(note().with_meta(meta::STANDING_ORDER, true.into()));
        assert!(m.orders.take().contains(&id) && m.watchdog.take().is_empty());
        commit(note().with_meta(meta::PROPOSAL, true.into()));
        assert!(m.orders.take().contains(&id) && m.watchdog.take().contains(&id));
        commit(note().in_thread(Seq(1)));
        assert!(m.orders.take().is_empty() && m.watchdog.take().contains(&id));
        m.reconcile(&id);
        assert!(m.orders.take().contains(&id) && m.watchdog.take().contains(&id));
    }

    #[tokio::test]
    async fn invalidation_during_scan_survives_an_idle_result() {
        let id: CommitteeId = "one".parse().unwrap();
        let w: WorkSet = WorkSet::default();
        let mut parked = Box::pin(w.ready());
        assert!(parked.as_mut().now_or_never().is_none());
        w.mark(&id);
        parked.await;
        assert!(w.take().contains(&id));
        w.mark(&id);
        w.mark(&id);
        w.ready().await;
        assert_eq!(w.take().len(), 1);
        assert!(w.ready().now_or_never().is_none());
        w.retain(&id);
        w.ready().await;
        assert!(w.take().contains(&id));
    }
}
