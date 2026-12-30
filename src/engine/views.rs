//! What a committee's writer knows from its own log.
//!
//! The same [`CommitteeViews::observe`] runs over the log at start and over
//! each event as it is committed, so a restarted writer cannot disagree with
//! the one it replaces about which events count.

use std::collections::BTreeSet;

use crate::engine::actors::presence::Listing;
use crate::engine::chairs::ChairView;
use crate::engine::handoffs::Handoffs;
use crate::engine::hub::relay::Relays;
use crate::roster::People;
use crate::{
    ArchiveFold, CommitteeId, CommitteeSeatChange, CommitteeSeats, Event, ExternalBotSeatFold,
    SeatPolicyFold, Seq, VisibilityFold, meta,
};

pub(crate) struct CommitteeViews {
    pub seats: CommitteeSeats,
    pub chair: ChairView,
    pub handoffs: Handoffs,
    pub relays: Relays,
    /// Whether the committee is archived ([`crate::CommitteeArchive`]).
    pub archive: ArchiveFold,
    /// Whether the committee is private and who may access it
    /// ([`crate::CommitteeVisibility`]).
    pub visibility: VisibilityFold,
    /// Runtime seat admission and duplicate-duty policy override
    /// ([`crate::CommitteeSeatPolicyChange`]).
    pub seat_policy: SeatPolicyFold,
    /// External bot seats ([`crate::ExternalBotSeatChange`]).
    pub bot_seats: ExternalBotSeatFold,
    /// The threads in which a status asked an office or an agent to decide
    /// ([`crate::StatusPayload::waiting_on`]). Not all of them still wait.
    pub asked: BTreeSet<Seq>,
}

impl CommitteeViews {
    pub(crate) fn new(people: People) -> Self {
        Self {
            seats: CommitteeSeats::default(),
            chair: ChairView::new(people),
            handoffs: Handoffs::default(),
            relays: Relays::default(),
            archive: ArchiveFold::default(),
            visibility: VisibilityFold::default(),
            seat_policy: SeatPolicyFold::default(),
            bot_seats: ExternalBotSeatFold::default(),
            asked: BTreeSet::new(),
        }
    }

    /// Fold one event. Returns the seat change it made, if it made one, for
    /// the live writer to act on.
    pub(crate) fn observe(&mut self, event: &Event) -> Option<CommitteeSeatChange> {
        let seat =
            CommitteeSeatChange::of(event).filter(|change| self.seats.apply(change, event.seq));
        self.chair.observe(event);
        self.handoffs.observe(event, &self.chair);
        self.relays.observe(event);
        self.archive.observe(event);
        self.visibility.observe(event);
        self.seat_policy.observe(event);
        self.bot_seats.observe(event);
        let status = event.meta.get(meta::STATUS);
        if status.is_some_and(|status| status.get("waiting_on").is_some()) {
            self.asked.extend(event.thread);
        }
        seat
    }

    pub(crate) fn listing(&self, committee: &CommitteeId) -> Listing {
        Listing {
            visibility: self.visibility.info(committee.clone()),
            archived: self.archive.archived().is_some(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CommitteeSeatAction, EventId, PresenceBoard, SenatorName, Seq};

    /// The writer takes its seats from the views but its agents from the
    /// presence board, so both must read seat changes alike.
    #[test]
    fn seats_match_the_presence_board_and_only_real_changes_are_reported()
    -> Result<(), Box<dyn std::error::Error>> {
        let seat: SenatorName = "worker".parse()?;
        let committee = crate::CommitteeId::new("core")?;
        let mut views = CommitteeViews::new(People::default());
        let mut board = PresenceBoard::new();
        let steps = [
            CommitteeSeatAction::Join,
            CommitteeSeatAction::Unseat,
            CommitteeSeatAction::Join,
            CommitteeSeatAction::Unseat,
        ];
        for (seq, action) in (1..).zip(steps) {
            let change: CommitteeSeatChange = serde_json::from_value(
                serde_json::json!({"senator": seat, "action": action, "by": "alice"}),
            )?;
            let event = change
                .event(committee.clone(), EventId::new())
                .into_event(Seq(seq), chrono::Utc::now());
            board.observe(&event);
            assert_eq!(views.observe(&event), Some(change));
            assert_eq!(views.observe(&event), None, "an event folds once");
            assert_eq!(
                views.seats.is_unseated(&seat),
                action == CommitteeSeatAction::Unseat
            );
            assert_eq!(
                views.seats.is_unseated(&seat),
                board.seats().is_unseated(&seat)
            );
        }
        Ok(())
    }
}
