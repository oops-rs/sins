//! Authenticated task board reads and thread commands.
use super::{AppendEvent, ops};
use crate::api::{AppendResponse, HandoffInfo, ThreadOperation, ThreadsPage, ThreadsQuery};
use crate::delegation::AuthorizationPreview;
use crate::{
    Address, BatchContext, BatchContextQuery, CommitteeId, DelegationPermit, EventId, SenatorName,
    Seq,
};

/// Read the task board visible to the caller.
pub struct ReadThreads(pub CommitteeId, pub ThreadsQuery);
procedure!(ReadThreads => ThreadsPage, |input, ctx, p, caller|
    ops::threads(ctx, p, caller, input.0, Ok(input.1))
);

/// Preview a grant's ceiling. Reading the preview never grants authority.
pub struct PreviewDelegation(pub CommitteeId, pub Seq);
procedure!(PreviewDelegation => AuthorizationPreview, |input, ctx, p, caller|
    ops::common::delegation_preview(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(ops::common::DelegationQuery { seq: input.1 }),
    )
);

/// Look up the calling principal's delegation permit for a thread.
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

/// Read both histories and current roster needed for a dispatch check.
pub struct ReadBatchContext(pub CommitteeId, pub BatchContextQuery);
procedure!(ReadBatchContext => BatchContext, |input, ctx, p, caller|
    ops::common::batch_context(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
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
