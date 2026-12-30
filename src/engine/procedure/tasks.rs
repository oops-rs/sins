//! Authenticated task board reads and thread commands.
use super::{AppendEvent, ops};
use crate::api::{
    AppendResponse, HandoffEntry, HandoffInfo, PendingPage, PendingQuery, ThreadOperation,
    ThreadsPage, ThreadsQuery,
};
use crate::{Address, CommitteeId, DelegationPermit, EventId, SenatorName, Seq};

/// Read the task board visible to the caller.
pub struct ReadThreads(pub CommitteeId, pub ThreadsQuery);
procedure!(ReadThreads => ThreadsPage, |input, ctx, p, caller|
    ops::threads(ctx, p, caller, input.0, Ok(input.1))
);

/// What waits on a committee, for whom and why ([`Pending`](crate::Pending)): the
/// tasks, what was put to the Speaker, to the chair or to a person, requests to
/// accept, and proposals.
///
/// [`PendingReason`](crate::PendingReason) tells what they have to do from what is
/// only news to them. [`ReadDocket`](super::ReadDocket) shows the part of one office
/// with the events themselves.
pub struct ReadPending(pub CommitteeId, pub PendingQuery);
procedure!(ReadPending => PendingPage, |input, ctx, p, caller|
    ops::common::read_pending(ctx, p, caller, input.0, input.1)
);

/// Whether the caller's agent may start now on the request at this sequence.
/// Ask before each start, and check the permit with
/// [`DelegationPermit::allows`].
///
/// A permit is given for work that starts without a person approving that
/// piece: under a chair's appointment, by a handoff the chair accepted, or by a
/// request of the Speaker while the command chain is on. Work that a person
/// approved directly never has one. That approval is on the task
/// ([`ThreadSummary::is_authorized`](crate::ThreadSummary::is_authorized)).
///
/// `None` means that the work may not start on a permit now. It gives no reason
/// and does not say whether to wait or to drop the work:
///
/// - Some reasons pass: the host switched appointed authority or the chain off,
///   the worker has not joined, the committee is archived, or the chair has not
///   accepted the handoff yet.
/// - Others do not: the task was closed, the appointment behind it ended, somebody
///   else is the Speaker, or it was authorized in a way that 0.10 removed.
///
/// [`ReadHandoff`] gives the reason for a handoff. For an assignment, compare
/// [`GetChair`](super::GetChair) and [`ReadThreads`].
pub struct ReadDelegation(pub CommitteeId, pub Seq);
procedure!(ReadDelegation => Option<DelegationPermit>, |input, ctx, p, caller|
    ops::common::delegation(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(ops::common::DelegationQuery { seq: input.1 }),
    )
);

/// Whether the request handed to a chair at this sequence waits, was accepted
/// or has lapsed, and why ([`HandoffInfo`]). Ask on the committee it was sent
/// from or on the chair's. `None` for any other event.
pub struct ReadHandoff(pub CommitteeId, pub Seq);
procedure!(ReadHandoff => Option<HandoffInfo>, |input, ctx, p, caller|
    ops::common::read_handoff(ctx, p, caller, input.0, input.1)
);

/// The requests handed to chairs that `committee` received or sent, by root.
/// [`ReadHandoff`] says the same about one.
///
/// Lists all that wait, delivered or not, and all settled after `since`
/// ([`HandoffEntry::settled`](crate::api::HandoffEntry::settled)). One that
/// lapsed for a reason that may pass, with no record of when, is always listed.
///
/// The work grows with what it lists and with the number of committees asked,
/// not with their history.
pub struct ReadHandoffs {
    pub committee: CommitteeId,
    pub since: chrono::DateTime<chrono::Utc>,
}
procedure!(ReadHandoffs => Vec<HandoffEntry>, |input, ctx, p, caller|
    ops::common::read_handoffs(ctx, p, caller, input.committee, input.since)
);

/// Take on, as `chair`, the request handed to it at `root`
/// ([`Handoff`](crate::Handoff)). Refused once it has lapsed ([`ReadHandoff`]
/// says why). Accepting twice is safe and returns the first acceptance.
///
/// [`ReadDelegation`] gives a permit for the request only after this.
pub struct AcceptHandoff {
    pub committee: CommitteeId,
    pub root: Seq,
    pub chair: SenatorName,
}
procedure!(AcceptHandoff => AppendResponse, |input, ctx, p, caller|
    ops::common::accept_handoff(ctx, p, caller, input.committee, input.root, input.chair)
);

/// Apply an existing thread operation, including authorization, delegation
/// or revocation. The same command id must be retained across retries.
#[derive(Clone)]
pub struct TaskCommand {
    pub id: EventId,
    pub committee: CommitteeId,
    pub from: Address,
    pub root: Seq,
    pub operation: ThreadOperation,
}
procedure!(TaskCommand => AppendResponse, |input, ctx, p, caller|
    AppendEvent(
        input
            .operation
            .append_command(input.committee, input.from, input.root, input.id),
    )
    .run(ctx, p, caller)
);
