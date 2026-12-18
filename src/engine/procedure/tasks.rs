//! Authenticated task board reads and thread commands.
use super::{AppendEvent, ops};
use crate::api::{AppendResponse, ThreadOperation, ThreadsPage, ThreadsQuery};
use crate::delegation::AuthorizationPreview;
use crate::{
    Address, BatchContext, BatchContextQuery, CommitteeId, DelegationPermit, EventId, Seq,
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
