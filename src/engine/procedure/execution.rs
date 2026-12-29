//! Task-bound and legacy fixed operations share the same serialized slot
//! admission. Neither a normal request nor its text confers an execution grant.
use super::{DelegationLink, TaskRef, autonomous, ops, task_ref};
use crate::engine::{ApiFailure, ServiceWork, auth, hub::AppendReceipt, service::ServiceExecutor};
use crate::{Address, CommitteeId, Event, EventId, Kind, Name, NewEvent, SenatorName, Seq, meta};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// A pointer to one slot of an owner-installed grant. It carries no authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mandate {
    pub policy_id: EventId,
    pub slot: u8,
}
impl Mandate {
    const SLOT_NAMESPACE: &'static str = "service-task:v1:";

    pub(super) fn slot_prefix(id: &EventId) -> String {
        format!("{}{id}:", Self::SLOT_NAMESPACE)
    }

    pub(in crate::engine) fn execution_id(&self) -> EventId {
        EventId::derived(
            self.policy_id.timestamp_ms(),
            &format!("service-run:v1:{}:{}", self.policy_id, self.slot),
        )
    }
    pub(super) fn key(&self) -> String {
        format!("{}{}:{}", Self::SLOT_NAMESPACE, self.policy_id, self.slot)
    }
}

/// A dedicated, inert task. The id is the application's stable case key.
/// A new submission reserves the slot but does not call the executor.
#[derive(Clone, Debug)]
pub struct SubmitBoundTask {
    pub id: EventId,
    pub mandate: Mandate,
}
pub struct ExecuteTask(pub TaskRef);
/// Read only. None means there is no execution claim for this task.
pub struct GetExecution(pub TaskRef);
/// A read-only lookup for a slot, including legacy fixed runs.
pub struct GetServiceRun {
    pub committee: CommitteeId,
    pub mandate: Mandate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Execution {
    pub id: EventId,
    pub task: TaskRef,
    pub mandate: Mandate,
    pub receipt: Receipt,
}

/// Durable log positions. The raw return value belongs to the application.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub claim: Seq,
    pub outcome: Option<Seq>,
    pub status: ServiceRunStatus,
}
/// The same policy and zero-based slot name the same run across restarts.
#[derive(Clone, Debug)]
pub struct RunServiceTask {
    pub policy_id: EventId,
    pub slot: u8,
}

/// A duplicate never retries side effects. The author of a run gets its status
/// for as long as the policy is installed, also after the deadline. An unfinished claim can mean
/// concurrent work or interruption. Only the winning caller gets output.
#[derive(Debug)]
pub struct ServiceRun {
    pub id: EventId,
    pub duplicate: bool,
    pub result: Option<Result<String, String>>,
    pub status: ServiceRunStatus,
}

impl ServiceRun {
    fn recorded(mandate: &Mandate, receipt: &Receipt) -> Self {
        Self {
            id: mandate.execution_id(),
            duplicate: true,
            result: None,
            status: receipt.status,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServiceRunStatus {
    Claimed,
    Succeeded,
    Failed,
}

procedure!(SubmitBoundTask => TaskRef, |input, ctx, p, caller| Box::pin(submit(input,None,ctx,p,caller)));
procedure!(ExecuteTask => ServiceRun, |input, ctx, p, caller| Box::pin(async move {
    let (mandate,link) = bound(ctx, p, caller, &input.0).await?;
    run(mandate, Some(input.0), link, ctx, p, caller).await
}));
procedure!(RunServiceTask => ServiceRun, |input, ctx, p, caller| Box::pin(run(
    Mandate{policy_id:input.policy_id,slot:input.slot},None,None,ctx,p,caller)));
procedure!(GetExecution => Option<Execution>, |input, ctx, p, caller| Box::pin(async move {
    let task = input.0;
    let (mandate,_) = bound(ctx, p, caller, &task).await?;
    let record = lookup(ctx, p, caller, &task.committee, &mandate).await?;
    match record {
        None => Ok(None),
        Some((receipt, Some(saved))) if saved == task => Ok(Some(Execution {
            id: mandate.execution_id(), task, mandate, receipt,
        })),
        _ => Err(mismatch()),
    }
}));
procedure!(GetServiceRun => Option<Receipt>, |input, ctx, p, caller| Box::pin(async move {
    Ok(lookup(ctx,p,caller,&input.committee,&input.mandate).await?.map(|(r,_)|r))
}));

pub(super) fn denied() -> ApiFailure {
    ApiFailure::forbidden("service execution is outside the current grant")
}
fn mismatch() -> ApiFailure {
    ApiFailure::conflict("execution receipt and task binding disagree")
}
pub(in crate::engine) fn outcome_id(id: &EventId) -> EventId {
    EventId::derived(id.timestamp_ms(), &format!("service-result:v1:{id}"))
}

fn check_window(executor: &ServiceExecutor) -> Result<(), ApiFailure> {
    if executor.in_window() {
        return Ok(());
    }
    let policy = &executor.policy;
    let when = match &executor.window {
        Some(window) if !executor.expired() => format!("opens at {}", window.starts_at),
        _ => format!("expired at {}", policy.expires_at),
    };
    Err(ApiFailure::forbidden(format!(
        "service policy {} {when}",
        policy.id
    )))
}

async fn authorize<'a>(
    ctx: &'a ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
    mandate: &Mandate,
    bound: bool,
) -> Result<&'a ServiceExecutor, ApiFailure> {
    p.check(ctx)?;
    let id = &mandate.policy_id;
    // One answer for every caller who does not hold the policy, whether or not
    // it exists. The reasons below are for its holder.
    let unheld = || {
        ApiFailure::forbidden(format!(
            "no service policy {id} is installed for this caller"
        ))
    };
    let executor = ctx.mandates.executor(id).ok_or_else(unheld)?;
    let policy = &executor.policy;
    let room = &policy.committee;
    let roster = ctx.hub.roster_now();
    let service = crate::engine::service::named_service(&roster, &p.0).ok_or_else(unheld)?;
    if roster.owner_of(&policy.chair) != Some(&p.0)
        || !ctx.permits_dispatch(&p.0, caller, room, &policy.chair)
        || !crate::engine::authority::office(&roster, &p.0, service)
    {
        return Err(unheld());
    }
    if executor.task_bound() != bound {
        return Err(ApiFailure::forbidden(if bound {
            format!("service policy {id} runs a fixed operation, not submitted tasks")
        } else {
            format!("service policy {id} runs submitted tasks, not a fixed operation")
        }));
    }
    if mandate.slot >= policy.max_runs {
        return Err(ApiFailure::forbidden(format!(
            "service policy {id} has {} slots, counted from zero; there is no slot {}",
            policy.max_runs, mandate.slot
        )));
    }
    check_window(executor)?;
    ctx.require_committee_access(p, room, caller).await?;
    Ok(executor)
}

fn root_event(
    service: &Name,
    chair: &SenatorName,
    room: &CommitteeId,
    id: EventId,
    m: &Mandate,
    link: Option<&DelegationLink>,
) -> NewEvent {
    let mut marker = json!({"policy":m.policy_id,"slot":m.slot,"chair":chair});
    if let Some(link) = link {
        marker["delegation"] = json!(link);
    }
    NewEvent::new(
        room.clone(),
        Kind::Note,
        Address::senior(service),
        "Service task registered",
    )
    .with_id(id)
    .with_meta(meta::ACTED_BY, json!(service))
    .with_meta(meta::SERVICE_TASK, marker)
}

// Never take execution authority from the shape of historical metadata.
pub(super) async fn binding(
    ctx: &ops::Context,
    root: &Event,
) -> Result<Option<(Mandate, Option<DelegationLink>)>, ApiFailure> {
    let Some(marker) = root
        .meta
        .get(meta::SERVICE_TASK)
        .filter(|_| root.kind == Kind::Note)
    else {
        return Ok(None);
    };
    let Some(actor) = root.from.as_senator() else {
        return Ok(None);
    };
    let Ok((policy_id, slot, chair)) =
        serde_json::from_value::<(EventId, u8, SenatorName)>(json!([
            marker["policy"],
            marker["slot"],
            marker["chair"]
        ]))
    else {
        return Ok(None);
    };
    let m = Mandate { policy_id, slot };
    let link = marker
        .get("delegation")
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .map_err(|_| mismatch())?;
    let event = root_event(
        actor.name(),
        &chair,
        &root.committee,
        root.id.clone(),
        &m,
        link.as_ref(),
    );
    let mut receipt = AppendReceipt::new(actor.name(), &event)?;
    receipt.slot_key = Some(m.key());
    if !AppendReceipt::matches(event, root) || !receipt.slot_reserved(&ctx.hub).await? {
        return Ok(None);
    }
    Ok(Some((m, link)))
}

pub(super) async fn submit(
    input: SubmitBoundTask,
    link: Option<DelegationLink>,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<TaskRef, ApiFailure> {
    let executor = authorize(ctx, p, caller, &input.mandate, true).await?;
    let policy = &executor.policy;
    autonomous::check_link(executor, link.as_ref())?;
    // A caller-chosen case key must not occupy a claim or completion id.
    if ctx.mandates.reserved(&policy.committee, &input.id) {
        return Err(mismatch());
    }
    let epoch = ctx.hub.epoch().await?;
    let root = root_event(
        &p.0,
        &policy.chair,
        &policy.committee,
        input.id,
        &input.mandate,
        link.as_ref(),
    );
    let mut receipt = autonomous::guarded_receipt(&p.0, &root, executor, link)?;
    receipt.slot_key = Some(input.mandate.key());
    let event = ctx.hub.service_note(root, receipt).await?.event;
    Ok(TaskRef {
        epoch,
        committee: event.committee,
        root: event.seq,
        id: event.id,
    })
}

pub(super) async fn bound(
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
    task: &TaskRef,
) -> Result<(Mandate, Option<DelegationLink>), ApiFailure> {
    let root = task_ref::load(ctx, p, caller, task).await?;
    if root.summary.from != Address::senior(&p.0) {
        return Err(denied());
    }
    Ok((root.mandate.ok_or_else(denied)?, root.delegation))
}

// No live executor is needed to read one's own history. Never allocate a slot.
async fn lookup(
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
    room: &CommitteeId,
    m: &Mandate,
) -> Result<Option<(Receipt, Option<TaskRef>)>, ApiFailure> {
    p.check(ctx)?;
    ctx.require_committee_access(p, room, caller).await?;
    let id = m.execution_id();
    let Some(claim) = ctx.hub.get_by_id(room, &id).await? else {
        p.check(ctx)?;
        ctx.require_committee_access(p, room, caller).await?;
        return Ok(None);
    };
    if claim.from != Address::senior(&p.0)
        || !ctx
            .hub
            .roster_now()
            .principal(&p.0)
            .is_some_and(|principal| principal.kind == crate::PrincipalKind::Service)
    {
        return Err(denied());
    }
    let run = claim.meta.get(meta::SERVICE_RUN).ok_or_else(mismatch)?;
    if claim.thread.is_some()
        || claim.kind != Kind::Note
        || run["policy"] != json!(m.policy_id)
        || run["slot"] != json!(m.slot)
    {
        return Err(mismatch());
    }
    let task = run
        .get("task")
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .map_err(|_| mismatch())?;
    let terminal = ctx.hub.get_by_id(room, &outcome_id(&id)).await?;
    p.check(ctx)?;
    ctx.require_committee_access(p, room, caller).await?;
    let (status, outcome) = match terminal {
        None => (ServiceRunStatus::Claimed, None),
        Some(e) if e.thread == Some(claim.seq) && e.from == claim.from && e.kind == Kind::Note => {
            let ok = e
                .meta
                .get(meta::SERVICE_RESULT)
                .and_then(|x| x.as_bool())
                .ok_or_else(mismatch)?;
            (
                if ok {
                    ServiceRunStatus::Succeeded
                } else {
                    ServiceRunStatus::Failed
                },
                Some(e.seq),
            )
        }
        _ => return Err(mismatch()),
    };
    Ok(Some((
        Receipt {
            claim: claim.seq,
            outcome,
            status,
        },
        task,
    )))
}

async fn run(
    m: Mandate,
    task: Option<TaskRef>,
    link: Option<DelegationLink>,
    ctx: &ops::Context,
    p: &ops::Person,
    caller: Option<&CommitteeId>,
) -> Result<ServiceRun, ApiFailure> {
    p.check(ctx)?;
    // A run on record is history, not a new use of the grant: its author may
    // read it after the deadline or with no chair in place. Anybody else goes
    // on to the same refusal as for an unknown policy.
    if let Some(executor) = ctx.mandates.executor(&m.policy_id)
        && ctx.hub.roster_now().owner_of(&executor.policy.chair) == Some(&p.0)
        && let Some((receipt, saved)) =
            lookup(ctx, p, caller, &executor.policy.committee, &m).await?
        && saved == task
    {
        return Ok(ServiceRun::recorded(&m, &receipt));
    }
    let executor = authorize(ctx, p, caller, &m, task.is_some()).await?;
    let policy = &executor.policy;
    let room = &policy.committee;
    autonomous::check_link(executor, link.as_ref())?;
    let slot = m.slot;
    let id = m.execution_id();
    let outcome_id = outcome_id(&id);
    let mut marker = json!({"policy":policy.id,"slot":slot,"chair":policy.chair});
    if let Some(r) = &task {
        marker["task"] = json!(r);
    }
    if let Some(link) = &link {
        marker["delegation"] = json!(link);
    }
    let claim = NewEvent::new(
        room.clone(),
        Kind::Note,
        Address::senior(&p.0),
        "Service task claimed",
    )
    .with_id(id.clone())
    .with_meta(meta::ACTED_BY, json!(p.0))
    .with_meta(meta::SERVICE_RUN, marker);
    let mut receipt = autonomous::guarded_receipt(&p.0, &claim, executor, link.clone())?;
    receipt.service_task = task.clone();
    if ctx.hub.get_by_id(room, &outcome_id).await?.is_some()
        && ctx.hub.get_by_id(room, &id).await?.is_none()
    {
        return Err(mismatch());
    }
    let accepted = ctx.hub.service_note(claim, receipt).await?;
    if accepted.duplicate {
        let (receipt, saved) = lookup(ctx, p, caller, room, &m)
            .await?
            .ok_or_else(mismatch)?;
        if saved != task {
            return Err(mismatch());
        }
        return Ok(ServiceRun::recorded(&m, &receipt));
    }
    // The claim is durable. Never hand it out again, including after a crash.
    p.check(ctx)?;
    check_window(executor)?;
    let work = ServiceWork {
        id: id.clone(),
        slot,
        service: p.0.clone(),
        policy: policy.clone(),
    };
    let result = auth::consequence(async { executor.run(work, task, link).await }).await;
    let ok = result.is_ok();
    let note = NewEvent::new(
        room.clone(),
        Kind::Note,
        Address::senior(&p.0),
        if ok {
            "Service task succeeded"
        } else {
            "Service task failed"
        },
    )
    .with_id(outcome_id)
    .in_thread(accepted.event.seq)
    .with_meta(meta::SERVICE_RESULT, json!(ok));
    let receipt = AppendReceipt::new(&p.0, &note)?;
    auth::consequence(ctx.hub.service_note(note, receipt)).await?;
    Ok(ServiceRun {
        id,
        duplicate: false,
        status: if ok {
            ServiceRunStatus::Succeeded
        } else {
            ServiceRunStatus::Failed
        },
        result: Some(result),
    })
}
