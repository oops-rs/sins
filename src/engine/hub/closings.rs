//! Records that a stored end still owes to committee logs.
//!
//! Adjourning a room and dissolving a mandate store the end in the registry
//! and then append records to several logs. The stored record says what is
//! still owed, and this is what writes it, for a call and for one task alike
//! (`docs/design/owed-closings.md`):
//!
//! 1. Take [`Closings::lock`]. One record is settled at a time.
//! 2. Under the record's gate, read what it owes. Let go of the gate.
//! 3. Append with no gate held, as the server ([`ServerHub::settle_owed`]).
//! 4. Under the gate, read the record again, drop what is written, set
//!    aside what was refused, and store it.
//!
//! Never wait for the lock while holding a gate.
//!
//! A record is marked before the save after which it owes something, and
//! that save keeps its gate until it is stored. So the task, which reads
//! under the gate, never reads a marked record too early, and a caller that
//! goes away or an answer that is lost needs no restart.
//!
//! The call that decided an end writes its records itself while it is
//! there: it takes the lock, if it is free, before it lets go of its gate
//! ([`Closings::take`]), and the task looks at a marked record under the gate
//! before it asks for the lock. Whoever comes second finds nothing owed.

use std::{sync::Arc, time::Duration};

use super::{ServerHub, log_error};
use crate::engine::{auth::consequence, maintenance::WorkSet};
use crate::{CommitteeId, Event, HubError, NewEvent, conference::ConferenceId, meta};

/// How long a record with an unknown result waits for its next turn.
const TICK: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(super) struct Closings {
    /// Held from reading what a record owes to storing what became of it.
    lock: tokio::sync::Mutex<()>,
    /// Rooms to look at, by the name of their log.
    rooms: WorkSet,
    mandates: WorkSet,
}

/// The right to settle a record.
pub(super) type Turn<'a> = tokio::sync::MutexGuard<'a, ()>;

impl Closings {
    /// The lock, if nobody holds it. This does not wait, so a call may ask
    /// while it still holds its gate.
    pub(super) fn take(&self) -> Option<Turn<'_>> {
        self.lock.try_lock().ok()
    }

    /// `held`, or else the lock once it is free. Hold no gate here.
    pub(super) async fn turn<'a>(&'a self, held: Option<Turn<'a>>) -> Turn<'a> {
        match held {
            Some(turn) => turn,
            None => self.lock.lock().await,
        }
    }
}

/// What became of an owed event.
pub(super) enum Outcome {
    /// The log holds it.
    Stored(Box<Event>),
    /// The log does not hold it and its committee will not take it.
    Refused(String),
    /// It may or may not be stored.
    Unknown(HubError),
}

impl ServerHub {
    /// The room may owe something once the save now starting is stored.
    pub(super) fn mark_room(&self, id: &ConferenceId) {
        self.closings.rooms.mark(&id.as_committee_id());
    }

    /// The mandate may owe a note once the save now starting is stored.
    pub(super) fn mark_mandate(&self, name: &CommitteeId) {
        self.closings.mandates.mark(name);
    }

    /// Append an event that a stored end owes, as the server: the end was
    /// admitted and stored before, whoever is calling now.
    pub(super) async fn settle_owed(&self, owed: &NewEvent) -> Outcome {
        consequence(async {
            let refusal = match self.commit(owed.clone()).await {
                Ok(appended) => return own(owed, appended.event),
                // The writer refuses before it looks for the id, so this
                // says nothing of an earlier attempt. Only the holder of the
                // lock appends this id, and the writer has by now handled
                // whatever an earlier holder left in its queue.
                Err(HubError::Rejected(reason)) => reason,
                Err(unknown) => return Outcome::Unknown(unknown),
            };
            match self.store.get_by_id(&owed.committee, &owed.id).await {
                Ok(Some(stored)) => own(owed, stored),
                Ok(None) => Outcome::Refused(refusal),
                Err(error) => Outcome::Unknown(log_error(error)),
            }
        })
        .await
    }

    /// Mark every stored record that owes something.
    async fn find_owed(&self) -> Result<(), HubError> {
        for room in self.rooms_owing().await? {
            self.mark_room(&room);
        }
        for mandate in self.mandates_owing().await? {
            self.mark_mandate(&mandate);
        }
        Ok(())
    }

    /// Look at each marked record. The ones to look at again: a result was
    /// unknown.
    async fn settle_marked(&self) -> Vec<(bool, CommitteeId)> {
        let mut again = Vec::new();
        for room in self.closings.rooms.take() {
            // Only rooms are marked here.
            if let Ok(id) = ConferenceId::new(room.as_str())
                && self.look_at_room(&id).await
            {
                again.push((true, room));
            }
        }
        for mandate in self.closings.mandates.take() {
            if self.look_at_mandate(&mandate).await {
                again.push((false, mandate));
            }
        }
        again
    }

    fn look_again(&self, records: Vec<(bool, CommitteeId)>) {
        for (room, id) in records {
            let set = if room {
                &self.closings.rooms
            } else {
                &self.closings.mandates
            };
            set.mark(&id);
        }
    }

    /// Read what every room and mandate owes and write it now, as the task
    /// does at start. For a host that cannot wait for the task's next turn,
    /// and for tests.
    pub(crate) async fn settle_closings(&self) {
        if let Err(error) = self.find_owed().await {
            tracing::warn!(%error, "closings: reading what is owed");
        }
        let again = self.settle_marked().await;
        self.look_again(again);
    }

    /// Finish what stored ends owe: once at start, then whenever a record
    /// is marked, and every [`TICK`] while a result is unknown. With
    /// nothing owed the task is parked: no timer, no read, no write.
    pub(crate) fn start_closings(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        tokio::spawn(async move {
            while let Err(error) = hub.find_owed().await {
                tracing::warn!(%error, "closings: reading what is owed");
                tokio::time::sleep(TICK).await;
            }
            let marked = || async {
                tokio::select! {
                    () = hub.closings.rooms.ready() => {}
                    () = hub.closings.mandates.ready() => {}
                }
            };
            loop {
                marked().await;
                let again = hub.settle_marked().await;
                if !again.is_empty() {
                    tokio::select! {
                        () = tokio::time::sleep(TICK) => {}
                        () = marked() => {}
                    }
                    hub.look_again(again);
                }
            }
        })
    }
}

/// The stored event under an owed event's id, if it is that event. Clients
/// choose their own ids, so another event may hold one the server derived.
fn own(owed: &NewEvent, stored: Event) -> Outcome {
    if stored.from == owed.from
        && stored.kind == owed.kind
        && stored.meta.get(meta::CONFERENCE_ID) == owed.meta.get(meta::CONFERENCE_ID)
    {
        Outcome::Stored(Box::new(stored))
    } else {
        Outcome::Refused(format!(
            "event id {} in {} belongs to another event",
            owed.id, owed.committee
        ))
    }
}
