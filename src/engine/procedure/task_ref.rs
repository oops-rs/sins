//! Stable, authenticated handles for a task and its local thread.
use super::{ApiFailure, RequestTask, ops};
use crate::{CommitteeId, EventId, SenatorName, Seq, TaskBoard, ThreadSummary, meta};
use serde::{Deserialize, Serialize};

/// Profile for submitting, resolving and reading tasks.
pub const TASK_EXCHANGE_V1: &str = "task-exchange/1";

/// A locator, never a grant. Persist all four fields together.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct TaskRef {
    pub epoch: String,
    pub committee: CommitteeId,
    pub root: Seq,
    pub id: EventId,
}

/// The local task as folded from its own root and replies. No downstream
/// board is fetched. Use ReadThreads for cross-committee projections.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub reference: TaskRef,
    pub summary: ThreadSummary,
    pub mandate: Option<super::Mandate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation: Option<super::DelegationLink>,
    pub acted_by: Option<SenatorName>,
}

/// Issue a normal request and return its durable identity. Reuse the input
/// event id on retry. Only roots on the task board can be read with GetTask.
pub struct SubmitTask(pub RequestTask);
procedure!(SubmitTask => TaskRef,
    profile = TASK_EXCHANGE_V1, method = "task.submit", effect = Write,
    |input, ctx, p, caller| Box::pin(async move {
        p.check(ctx)?;
        let epoch = ctx.hub.epoch().await?;
        let event = super::Run::run(input.0, ctx, p, caller).await?.event;
        Ok(TaskRef { epoch, committee: event.committee, root: event.seq, id: event.id })
    })
);

/// Recover a lost submission receipt without retrying a write. The original
/// log epoch, destination committee and stable event ID must be known.
/// None means no event was found. A reserved slot alone cannot yield a task.
/// An unavailable task or non-root event follows GetTask's visibility rules.
#[derive(Clone, Debug)]
pub struct ResolveTask {
    pub epoch: String,
    pub committee: CommitteeId,
    pub id: EventId,
}
procedure!(ResolveTask => Option<TaskRef>,
    profile = TASK_EXCHANGE_V1, method = "task.resolve", effect = Read,
    |input, ctx, p, caller| Box::pin(async move {
        p.check(ctx)?;
        ctx.require_committee_access(p, &input.committee, caller).await?;
        if ctx.hub.epoch().await? != input.epoch {
            return Err(stale());
        }
        let Some(event) = ctx.hub.get_by_id(&input.committee, &input.id).await? else {
            p.check(ctx)?;
            ctx.require_committee_access(p, &input.committee, caller).await?;
            return Ok(None);
        };
        // The index provides only a candidate sequence. Apply the same
        // root, epoch, committee and service-owner checks as a normal read.
        let candidate = TaskRef { epoch: input.epoch, committee: input.committee,
            root: event.seq, id: input.id };
        Ok(Some(load(ctx, p, caller, &candidate).await?.reference))
    })
);

fn stale() -> ApiFailure {
    ApiFailure::conflict("task reference does not match this log")
}

/// Fetch one local task without listing the committee's task board.
pub struct GetTask(pub TaskRef);
procedure!(GetTask => Task,
    profile = TASK_EXCHANGE_V1, method = "task.read", effect = Read,
    |input, ctx, p, caller| Box::pin(async move {
        load(ctx, p, caller, &input.0).await
    })
);

pub(super) async fn load(
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
    r: &TaskRef,
) -> Result<Task, ApiFailure> {
    p.check(ctx)?;
    ctx.require_committee_access(p, &r.committee, caller)
        .await?;
    let missing = || ApiFailure::not_found("task unavailable");
    if ctx.hub.epoch().await? != r.epoch {
        return Err(stale());
    }
    if r.root == Seq::ZERO {
        return Err(missing());
    }
    let mut history = ctx.hub.thread(&r.committee, r.root).await?;
    for event in &mut history {
        ctx.hub.read_secretary_notice(&p.0, event).await?;
    }
    // A private committee may have changed membership during the store read.
    p.check(ctx)?;
    ctx.require_committee_access(p, &r.committee, caller)
        .await?;
    let root = history.first().ok_or_else(missing)?;
    if root.committee != r.committee || root.seq != r.root || root.id != r.id {
        return Err(stale());
    }
    if root.thread.is_some() {
        return Err(missing());
    }
    let acted_by = root
        .meta
        .get(meta::ACTED_BY)
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse().ok());
    let (mandate, delegation) = match super::execution::binding(ctx, root).await? {
        Some((m, link)) => (Some(m), link),
        None => (None, None),
    };
    if mandate.is_some() {
        if root.from != crate::Address::senior(&p.0)
            || !ctx
                .hub
                .roster_now()
                .principal(&p.0)
                .is_some_and(|principal| principal.kind == crate::PrincipalKind::Service)
        {
            return Err(missing());
        }
        p.check(ctx)?;
        ctx.require_committee_access(p, &r.committee, caller)
            .await?;
    }
    let mut board = TaskBoard::new(ctx.hub.roster_now().people());
    if mandate.is_some() {
        board.observe_bound_root(root);
    } else {
        board.observe(root);
    }
    for event in history.iter().skip(1) {
        board.observe(event);
    }
    let mut summary = board.get(r.root).cloned().ok_or_else(missing)?;
    // The origin may point into a committee with an independent read scope.
    if summary.origin.as_ref().is_some_and(|o| {
        o.locator.senate().is_some() || o.locator.committee() != Some(&r.committee)
    }) {
        summary.origin = None;
    }
    Ok(Task {
        reference: r.clone(),
        summary,
        mandate,
        delegation,
        acted_by,
    })
}

/// Diagnose a reserved policy slot using the application's original event ID.
/// No data is modified and no execution authority is restored.
pub struct InspectReservation {
    pub epoch: String,
    pub committee: CommitteeId,
    pub id: EventId,
    pub mandate: super::Mandate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReservationState {
    Missing,
    ReservedWithoutRoot,
    Registered(TaskRef),
}

procedure!(InspectReservation => ReservationState, |input, ctx, p, caller|
    Box::pin(inspect(input,ctx,p,caller))
);

async fn inspect(
    input: InspectReservation,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<ReservationState, ApiFailure> {
    p.check(ctx)?;
    let roster = ctx.hub.roster_now();
    let policy = ctx
        .mandates
        .executor(&input.mandate.policy_id)
        .ok_or_else(super::execution::denied)?;
    if !policy.task_bound()
        || policy.policy.committee != input.committee
        || input.mandate.slot >= policy.policy.max_runs
        || caller.is_some_and(|room| room != &input.committee)
        || !roster
            .named_speaker()
            .is_some_and(|s| s.name() == &p.0 && roster.kind_of(s) == crate::SenatorKind::Service)
    {
        return Err(super::execution::denied());
    }
    ctx.require_committee_access(p, &input.committee, caller)
        .await?;
    if ctx.hub.epoch().await? != input.epoch {
        return Err(stale());
    }
    let reserved = ctx
        .hub
        .inspect_reservation(&input.committee, &input.id, &input.mandate.key())
        .await?;
    let event = ctx.hub.get_by_id(&input.committee, &input.id).await?;
    p.check(ctx)?;
    ctx.require_committee_access(p, &input.committee, caller)
        .await?;
    if let Some(event) = event {
        let r = TaskRef {
            epoch: input.epoch,
            committee: input.committee,
            id: input.id,
            root: event.seq,
        };
        let task = load(ctx, p, caller, &r).await?;
        if task.mandate != Some(input.mandate) {
            return Err(ApiFailure::conflict(
                "task belongs to a different reservation",
            ));
        }
        Ok(ReservationState::Registered(r))
    } else if reserved {
        Ok(ReservationState::ReservedWithoutRoot)
    } else {
        Ok(ReservationState::Missing)
    }
}
