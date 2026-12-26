//! What a stored event still owes when its call did not finish.
//!
//! Some events are followed by more writes. A root is triaged and, if its
//! child Senate is offline, noted as held. An unseat closes the questions to
//! that seat and releases its aliases. The call writes these itself once the
//! event is stored. But its caller may go away between two writes, the
//! writer may answer too late, or a write may fail. What is left is then done
//! as for closings (`super::closings`):
//!
//! - **Who.** Before it asks the writer, the call takes an [`Owed`] for the
//!   event. Dropped before [`Owed::settled`], it marks the event, and one
//!   server task does the rest. A call that finishes marks nothing.
//! - **Repeats.** The task goes by what is stored. It first asks the
//!   committee's writer something: a writer answers in order, so an event the
//!   call left in its queue is stored or refused by then. An event that is
//!   not there owes nothing now. Every note has an ID derived from its event, so
//!   the call, a retry and the task may all write it. A root that somebody
//!   dealt with is left alone, and an unseat releases aliases only while it
//!   is the current one.
//! - **Restart.** Marks end with the process. The start finds roots without
//!   triage and questions to gone seats in the logs
//!   ([`ServerHub::catch_up_deterministic_triage`]). No log says whether an
//!   unseat keeps the aliases, so one that does not is recorded in the
//!   registry before it is stored, until they are released. The task begins
//!   with these records. One whose unseat was never stored is dropped before
//!   anything is served, and only then: later a repeat of the call may rely on
//!   it. Nothing is known of a child Senate after a restart,
//!   so a missing note that it is offline stays missing.

use std::{sync::Arc, time::Duration};

use super::{ServerHub, log_error};
use crate::engine::{actors::committee::CommitteeMsg, maintenance::WorkSet, registry};
use crate::storage::LogError;
use crate::{
    CommitteeId, CommitteeSeatAction, CommitteeSeatChange, Event, EventId, HubError, SenatorName,
    TriagePayload,
};

/// How long an event whose follow-up failed waits for its next turn.
const TICK: Duration = Duration::from_secs(15);

type Item = (CommitteeId, EventId);

#[derive(Default)]
pub(super) struct FollowUps(WorkSet<Item>);

/// The event may owe something from here on.
#[must_use]
pub(super) struct Owed<'a> {
    set: &'a WorkSet<Item>,
    item: Option<Item>,
}

impl Owed<'_> {
    /// Nothing is owed: all of it is written, or the event was refused.
    pub(super) fn settled(mut self) {
        self.item = None;
    }
}

impl Drop for Owed<'_> {
    fn drop(&mut self) {
        if let Some(item) = &self.item {
            self.set.mark(item);
        }
    }
}

impl ServerHub {
    pub(super) fn owed(&self, committee: &CommitteeId, id: &EventId) -> Owed<'_> {
        Owed {
            set: &self.follow_ups.0,
            item: Some((committee.clone(), id.clone())),
        }
    }

    /// Triage a root just stored, then note that its child Senate is offline.
    /// In this order: a root with that note counts as dealt with.
    pub(super) async fn follow_root(&self, root: &Event) -> Result<(), HubError> {
        self.triage_for_office(root).await?;
        self.note_offline_child_hold(root).await.map(drop)
    }

    /// Triage a root that a repeated call found stored. It writes no note: the
    /// root may have reached the child Senate long ago.
    pub(super) async fn follow_root_again(&self, root: &Event) -> Result<(), HubError> {
        if self.is_untouched(root).await? {
            self.triage_for_office(root).await?;
        }
        Ok(())
    }

    async fn triage_for_office(&self, root: &Event) -> Result<(), HubError> {
        if self.office().is_some() {
            self.triage_deterministic_root(root).await?;
        }
        Ok(())
    }

    /// Whether the thread holds nothing but the root and its triage.
    async fn is_untouched(&self, root: &Event) -> Result<bool, HubError> {
        let park = crate::triage::owner_park_id(&root.committee, root.seq);
        let thread = self.thread(&root.committee, root.seq).await?;
        Ok(thread
            .iter()
            .all(|e| e.seq == root.seq || TriagePayload::of(e).is_some() || e.id == park))
    }

    /// Release the aliases an unseat did not keep, then forget its record.
    pub(super) async fn release_aliases(
        &self,
        committee: &CommitteeId,
        senator: &SenatorName,
        unseat: &EventId,
    ) -> Result<Vec<SenatorName>, HubError> {
        let released = self
            .remove_all_aliases_on_committee(committee, senator, unseat)
            .await?;
        registry::put_alias_release(self.store.as_ref(), committee, unseat, false)
            .await
            .map_err(log_error)?;
        Ok(released)
    }

    async fn follow_up(&self, (committee, id): &Item) -> Result<(), HubError> {
        let store = self.store.as_ref();
        // Whatever the call left in the writer's queue is handled first.
        self.ask_writer(committee, CommitteeMsg::IsArchived).await?;
        let Some(event) = self.get_by_id(committee, id).await? else {
            return Ok(());
        };
        let Some(change) = CommitteeSeatChange::of(&event)
            .filter(|change| change.action == CommitteeSeatAction::Unseat)
        else {
            if self.is_untouched(&event).await? {
                self.follow_root(&event).await?;
            }
            return Ok(());
        };
        let closed = self.close_gone_seat_questions(committee).await;
        if registry::owes_alias_release(store, committee, id)
            .await
            .map_err(log_error)?
        {
            self.release_aliases(committee, &change.senator, id).await?;
        }
        closed.map(drop)
    }

    /// Mark what the registry says is owed, before anything is served.
    pub(super) async fn resume_follow_ups(&self) -> Result<(), LogError> {
        let store = self.store.as_ref();
        for item in registry::alias_releases(store).await? {
            let (committee, id) = &item;
            if store.get_by_id(committee, id).await?.is_some() {
                self.follow_ups.0.mark(&item);
            } else {
                registry::put_alias_release(store, committee, id, false).await?;
            }
        }
        Ok(())
    }

    /// Follow up what is marked, in the background: whenever something is
    /// marked, and every [`TICK`] while a follow-up fails. With nothing owed
    /// the task is parked.
    pub(super) fn start_follow_ups(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        tokio::spawn(async move {
            let marked = &hub.follow_ups.0;
            loop {
                marked.ready().await;
                let mut again = Vec::new();
                // Each event of a committee whose writer does not answer would
                // wait for it as long as the first did.
                let mut stuck = None;
                for item in marked.take() {
                    if stuck.as_ref() == Some(&item.0) {
                        again.push(item);
                        continue;
                    }
                    match hub.follow_up(&item).await {
                        Ok(()) => {}
                        // The committee does not take it, now or later.
                        Err(HubError::Rejected(reason)) => {
                            tracing::warn!(committee = %item.0, event = %item.1, reason, "follow-up refused");
                        }
                        Err(error) => {
                            tracing::warn!(committee = %item.0, event = %item.1, %error, "follow-up failed");
                            if matches!(error, HubError::Unavailable(_)) {
                                stuck = Some(item.0.clone());
                            }
                            again.push(item);
                        }
                    }
                }
                if !again.is_empty() {
                    tokio::select! {
                        () = tokio::time::sleep(TICK) => {}
                        () = marked.ready() => {}
                    }
                    again.iter().for_each(|item| marked.mark(item));
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_unfinished_call_leaves_a_mark() {
        let set = WorkSet::default();
        let item: Item = ("open".parse().unwrap(), EventId::new());
        let owed = || Owed {
            set: &set,
            item: Some(item.clone()),
        };
        owed().settled();
        assert!(set.take().is_empty());
        drop(owed());
        assert!(set.take().contains(&item));
    }
}
