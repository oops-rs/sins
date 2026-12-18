//! One-hop delegation inside an explicitly authorized service-owned route.
//! Parent and child reserve different slots from the same policy. A child
//! can select neither another policy nor a caller-supplied prompt.
use super::{
    ApiFailure, Mandate, SubmitBoundTask, TaskRef,
    execution::{self, denied},
    ops,
};
use crate::engine::{auth, hub::AppendReceipt, service::ServiceExecutor};
use crate::{Address, CommitteeId, EventId, Kind, NewEvent, SenatorName, Seq, meta};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Permanent attribution for a worker task. The service principal acts for
/// the chair. The link is a reference, never a transferable credential.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationLink {
    pub parent: TaskRef,
    pub chair: SenatorName,
    pub worker: SenatorName,
}

/// Assign an available slot to a specific joined worker. Retain the ID and
/// slot on retries. ExecuteTask separately admits the worker callback.
#[derive(Clone, Debug)]
pub struct DelegateTask {
    pub parent: TaskRef,
    pub chair: SenatorName,
    pub worker: SenatorName,
    pub id: EventId,
    pub slot: u8,
}

/// Withdraw an entire delegable policy, including its queued child tasks.
/// A retry returns the existing log position. Already admitted effects remain.
pub struct RevokeMandate(pub EventId);

/// Read an installed delegable mandate without allocating a slot.
pub struct GetMandateStatus(pub EventId);

/// Informational only. Concurrent operations can consume a slot after a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MandateStatus {
    pub revoked_at: Option<Seq>,
    pub expired: bool,
    /// Slots with durable reservations, including pending and closed tasks.
    pub reserved_slots: Vec<u8>,
    pub max_runs: u8,
}

procedure!(DelegateTask => TaskRef, |input, ctx, p, caller|
    Box::pin(delegate(input, ctx, p, caller))
);
procedure!(RevokeMandate => Seq, |input, ctx, p, caller|
    Box::pin(revoke(input.0, ctx, p, caller))
);
procedure!(GetMandateStatus => MandateStatus, |input, ctx, p, caller|
    Box::pin(status(input.0, ctx, p, caller))
);

pub(in crate::engine) fn revocation_id(id: &EventId) -> EventId {
    EventId::derived(id.timestamp_ms(), &format!("service-revocation:v1:{id}"))
}

pub(super) fn check_link(
    executor: &ServiceExecutor,
    link: Option<&DelegationLink>,
) -> Result<(), ApiFailure> {
    if let Some(link) = link
        && (link.parent.committee != executor.policy.committee
            || link.chair != executor.policy.chair
            || !executor
                .workers()
                .is_some_and(|workers| workers.contains(&link.worker)))
    {
        return Err(denied());
    }
    Ok(())
}

pub(super) fn guarded_receipt(
    person: &crate::Name,
    event: &NewEvent,
    executor: &ServiceExecutor,
    link: Option<DelegationLink>,
) -> Result<AppendReceipt, ApiFailure> {
    let mut receipt = AppendReceipt::new(person, event)?;
    receipt.service_dispatch = Some((person.clone(), executor.policy.chair.clone()));
    receipt.service_expiry = Some(executor.policy.expires_at);
    receipt.delegation = link;
    receipt.window = executor.window.clone();
    receipt.revocation = executor
        .workers()
        .map(|_| revocation_id(executor.revocation_scope()));
    Ok(receipt)
}

async fn delegate(
    input: DelegateTask,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<TaskRef, ApiFailure> {
    let (parent, ancestor) = execution::bound(ctx, p, caller, &input.parent).await?;
    if ancestor.is_some() || parent.slot == input.slot || input.id == input.parent.id {
        return Err(denied());
    }
    let child = SubmitBoundTask {
        id: input.id,
        mandate: Mandate {
            policy_id: parent.policy_id,
            slot: input.slot,
        },
    };
    let link = DelegationLink {
        parent: input.parent,
        chair: input.chair,
        worker: input.worker,
    };
    execution::submit(child, Some(link), ctx, p, caller).await
}

// Only the service owner can govern a policy. It must be possible to revoke
// authority even while the chair or worker is absent.
async fn owner<'a>(
    id: &EventId,
    ctx: &'a ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<&'a ServiceExecutor, ApiFailure> {
    p.check(ctx)?;
    let executor = ctx.mandates.executor(id).ok_or_else(denied)?;
    let roster = ctx.hub.roster_now();
    let service = crate::engine::service::named_service(&roster, &p.0).ok_or_else(denied)?;
    if caller.is_some_and(|room| room != &executor.policy.committee)
        || executor.workers().is_none()
        || !auth::office(&roster, &p.0, service)
    {
        return Err(denied());
    }
    ctx.require_committee_access(p, &executor.policy.committee, caller)
        .await?;
    Ok(executor)
}

async fn revoke(
    id: EventId,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<Seq, ApiFailure> {
    if caller.is_some() {
        return Err(denied());
    }
    let executor = owner(ctx.mandates.governing_id(&id), ctx, p, caller).await?;
    let id = executor.revocation_scope();
    // This is a kernel control record, so the issuer can still revoke
    // while the committee is archived. Preserve the principal in acted_by.
    let note = NewEvent::new(
        executor.policy.committee.clone(),
        Kind::Note,
        Address::Committee,
        "Service mandate revoked",
    )
    .with_id(revocation_id(id))
    .with_meta(meta::ACTED_BY, json!(p.0))
    .with_meta("mandate_revoked", json!(id));
    let receipt = AppendReceipt::new(&p.0, &note)?;
    Ok(ctx.hub.service_note(note, receipt).await?.event.seq)
}

async fn status(
    id: EventId,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<MandateStatus, ApiFailure> {
    let executor = owner(&id, ctx, p, caller).await?;
    let policy = &executor.policy;
    let mut reserved_slots = Vec::new();
    for slot in 0..policy.max_runs {
        let m = Mandate {
            policy_id: id.clone(),
            slot,
        };
        if ctx.hub.slot_occupied(&m.key()).await? {
            reserved_slots.push(slot);
        }
    }
    let revoked_at = ctx
        .hub
        .get_by_id(
            &policy.committee,
            &revocation_id(executor.revocation_scope()),
        )
        .await?
        .map(|e| e.seq);
    p.check(ctx)?;
    ctx.require_committee_access(p, &policy.committee, caller)
        .await?;
    Ok(MandateStatus {
        reserved_slots,
        revoked_at,
        expired: crate::storage::now() >= policy.expires_at,
        max_runs: policy.max_runs,
    })
}
