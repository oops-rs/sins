//! Person-scoped batch authorization: a human-confirmed [`BatchPlan`] and the
//! one deterministic scope check that may release an agent's batch
//! `request` without a person looking at it again.
//!
//! # The contract
//!
//! - A **plan** is a `note` a person writes in the thread of the work it is
//!   for (its `parent_root`), carrying [`meta::BATCH_PLAN`]. The note's own
//!   id is the plan's id. Only a person writes one, as themselves, and
//!   `authorized_by` must name them: never a model, an agent, a secretary or
//!   the Speaker. They must own the execution seat, because the plan stands in
//!   for their consent to each run. The calling seat may be anybody's. Its scope is exact: one committee, one repo at one base
//!   commit, one calling seat, one execution seat (both primary
//!   [`SenatorName`]s, never an alias), an allowlist of batch ids, an
//!   allowlist of typed [`BatchAction`]s, and a hard expiry.
//! - A **revocation** is a person's `note` in the same thread carrying
//!   [`meta::BATCH_PLAN_REVOKE`]. It ends the plan at once, for every
//!   dispatch not yet judged, and for good: also when that person leaves.
//! - A **dispatch** is a root `request` from the calling seat to the
//!   execution seat carrying [`meta::BATCH_DISPATCH`]: which plan, which
//!   batch, which action, against which repo and base commit. Its id is
//!   derived from (plan, batch, action) ([`BatchDispatch::event_id`]), so a
//!   retry or a restart appends the same event, which the log stores once.
//!   A dispatch with another caller, recipient, repo or base commit than the
//!   plan's is therefore refused before it is stored. The recipients that
//!   count are those it would be stored with, after [`meta::INTENDED`] and
//!   aliases are resolved. Somebody on the committee who means to block a
//!   batch can still give its id to another event. That batch then needs a new
//!   plan.
//!
//! [`authorize_dispatch`] is the only thing that turns a dispatch into a
//! grant. Free text (the body, a goal), thread membership and aliases never
//! count. Anything out of scope fails closed with a [`BatchRefusal`] whose
//! reason a person can read, and the Speaker parks the request on a person
//! as it does any other request.
//!
//! A bridge runs the same check again, against the plan's thread and the
//! roster as the server has them then ([`BatchContext`],
//! [`delivery_check`]), just before it hands a granted dispatch to the
//! execution seat: a plan that expired, was revoked, lost a seat or whose
//! execution seat has another owner since the Speaker judged it releases
//! nothing, whatever the bridge cached.
//!
//! # Granted is not done
//!
//! [`BatchStage`] keeps the steps apart: *granted* (the scope check passed),
//! *delivered* (pushed to the execution seat's session), *started*,
//! *completed* or *failed* (only by the execution seat's typed
//! [`BatchReceipt`] for exactly that dispatch, never by a generic status or
//! answer), and *reconcile needed* when the log, the evidence and the
//! delivery disagree ([`ReconcileReason`]).
//!
//! # The runner's contract
//!
//! The dispatch's id ([`BatchDispatch::event_id`], the root's `id`) is the
//! one idempotency key: a runner locks on it before it starts a process,
//! and reports with a [`BatchReceipt`] in the dispatch's thread, as the
//! execution seat itself, naming that id, the plan, the batch and the
//! action. A bridge pushes a dispatch at most once: one it may have pushed
//! before (a crash or a failed hand-over) is not pushed again but left for
//! a person to reconcile.

mod progress;
pub use progress::*;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::event::{Event, Kind, StatusState, is_provisional, meta};
use crate::ids::{CommitteeId, EventId, Name, Seq};
use crate::locale::Locale;
use crate::roster::People;
use crate::senator::SenatorName;
use crate::task::{StatusPayload, TriagePayload, TriageVerdict};

/// The triage rule on a dispatch the scope check granted.
pub const RULE_BATCH_PLAN: &str = "batch_plan";
/// The triage rule on a dispatch the scope check refused.
pub const RULE_BATCH_REFUSED: &str = "batch_plan_refused";
/// Most batch ids one plan allows.
pub const MAX_BATCHES: usize = 256;
/// Longest batch id, evaluation id or repo, in characters.
pub const MAX_ID_CHARS: usize = 200;

/// What an execution seat may do with a batch under a plan: explicit test
/// and diagnostic actions, never free text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchAction {
    /// Run the batch's tests.
    Test,
    /// Collect diagnostics for the batch.
    Diagnose,
    /// Verify the batch's results against its evidence.
    Verify,
}

impl BatchAction {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Test => "test",
            Self::Diagnose => "diagnose",
            Self::Verify => "verify",
        }
    }
}

/// `meta["batch_plan"]`: a person's typed, scoped grant ([module docs](self)).
///
/// One with a field this version does not know does not parse and grants
/// nothing: the field may limit the plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchPlan {
    /// The id of the `note` that carries the plan.
    pub plan_id: EventId,
    pub committee: CommitteeId,
    /// The thread the plan is granted in: the evaluation it serves.
    pub parent_root: Seq,
    /// The evaluation the plan serves, as the people running it name it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluation_id: Option<String>,
    /// The repository, exactly as dispatches name it.
    pub repo: String,
    /// The base commit every dispatch runs against: a full Git object id,
    /// 40 (SHA-1) or 64 (SHA-256) hex digits.
    pub base_sha: String,
    /// The person who grants it: the note's author.
    pub authorized_by: Name,
    /// The one seat that may dispatch, by primary name.
    pub authorized_caller: SenatorName,
    /// The one seat that executes, by primary name.
    pub execution_seat: SenatorName,
    pub allowed_batches: Vec<String>,
    pub allowed_actions: Vec<BatchAction>,
    pub expires_at: DateTime<Utc>,
}

/// `meta["batch_plan_revoke"]`: a person ends a plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchPlanRevocation {
    pub plan_id: EventId,
    pub revoked_by: Name,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `meta["batch_dispatch"]`: what a batch `request` asks for under a plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchDispatch {
    pub plan_id: EventId,
    /// The plan's thread, where its grant and revocations are.
    pub parent_root: Seq,
    pub batch_id: String,
    pub action: BatchAction,
    pub repo: String,
    pub base_sha: String,
}

fn single_line_id(what: &str, s: &str) -> Result<(), String> {
    if s.trim().is_empty() {
        return Err(format!("{what} is empty"));
    }
    if s.contains(['\n', '\r']) || s.trim() != s {
        return Err(format!(
            "{what} must be one line without surrounding spaces"
        ));
    }
    if s.chars().count() > MAX_ID_CHARS {
        return Err(format!("{what} is over {MAX_ID_CHARS} characters"));
    }
    Ok(())
}

/// A full Git object id only: 40 (SHA-1) or 64 (SHA-256) hex digits. An
/// abbreviated id can come to name another commit as the repo grows.
pub fn check_sha(sha: &str) -> Result<(), String> {
    if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(
            "base_sha must be a full Git commit id: 40 (SHA-1) or 64 (SHA-256) hex digits".into(),
        );
    }
    Ok(())
}

fn same_sha(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

impl BatchPlan {
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// The payload on `event`, whoever wrote it, when it parses.
    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_PLAN)?.clone()).ok()
    }

    /// What is wrong with the plan's own shape, if anything.
    pub fn check(&self) -> Result<(), String> {
        single_line_id("repo", &self.repo)?;
        check_sha(&self.base_sha)?;
        if let Some(evaluation) = &self.evaluation_id {
            single_line_id("evaluation_id", evaluation)?;
        }
        if self.allowed_batches.is_empty() {
            return Err("allowed_batches is empty: a plan names its batches".into());
        }
        if self.allowed_batches.len() > MAX_BATCHES {
            return Err(format!("more than {MAX_BATCHES} batches"));
        }
        for batch in &self.allowed_batches {
            single_line_id("a batch id", batch)?;
        }
        if self.allowed_actions.is_empty() {
            return Err("allowed_actions is empty: a plan names its actions".into());
        }
        Ok(())
    }

    /// The plan `event` grants, when it is a sound grant: a `note` in the
    /// plan's own thread, written by a person as themselves (no one on
    /// their behalf), naming them as `authorized_by`, whose id is the
    /// plan's. The server checks the same before storing it; this holds a
    /// reader to it too.
    pub fn grant_of(event: &Event, people: &People) -> Option<Self> {
        let plan = Self::of(event)?;
        let author = event.from.as_senator().filter(|s| people.is_person(s))?;
        (event.kind == Kind::Note
            && event.on_behalf_of.is_none()
            && event.thread == Some(plan.parent_root)
            && event.id == plan.plan_id
            && event.committee == plan.committee
            && author.name() == &plan.authorized_by
            && plan.check().is_ok())
        .then_some(plan)
    }
}

impl BatchPlanRevocation {
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_PLAN_REVOKE)?.clone()).ok()
    }

    /// The revocation `event` makes, when its author wrote it as themselves.
    /// The server stores one only from a person. They need not be among the
    /// people listed now: a plan stays revoked when they leave.
    pub fn verified(event: &Event, _people: &People) -> Option<Self> {
        let revoke = Self::of(event)?;
        let author = event.from.as_senator()?;
        (event.kind == Kind::Note
            && event.thread.is_some()
            && event.on_behalf_of.is_none()
            && author.name() == &revoke.revoked_by)
            .then_some(revoke)
    }
}

impl BatchDispatch {
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_DISPATCH)?.clone()).ok()
    }

    pub fn of_new(event: &crate::NewEvent) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_DISPATCH)?.clone()).ok()
    }

    /// The one id a dispatch of (plan, batch, action) is written with: a
    /// retry, a restart or a second writer finds the first and adds
    /// nothing, so a batch never runs twice for one grant.
    pub fn event_id(&self) -> EventId {
        EventId::derived(
            self.plan_id.timestamp_ms(),
            &format!(
                "batch-dispatch:{}:{}:{}",
                self.plan_id,
                self.batch_id,
                self.action.wire()
            ),
        )
    }

    /// What is wrong with the dispatch's own shape, if anything.
    pub fn check(&self) -> Result<(), String> {
        single_line_id("batch_id", &self.batch_id)?;
        single_line_id("repo", &self.repo)?;
        check_sha(&self.base_sha)
    }
}

/// Whether `event` is a dispatch: a `request` carrying [`meta::BATCH_DISPATCH`].
pub fn is_dispatch(event: &Event) -> bool {
    event.kind == Kind::Request && event.meta.contains_key(meta::BATCH_DISPATCH)
}

/// What the scope check grants: the confirmation reason names all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGrant {
    pub plan_id: EventId,
    pub evaluation_id: Option<String>,
    pub authorized_by: Name,
    pub batch_id: String,
    pub action: BatchAction,
    pub repo: String,
    pub base_sha: String,
    pub execution_seat: SenatorName,
}

impl BatchGrant {
    /// One line for the triage note: what was granted, under whose plan,
    /// and that granted is not yet delivered, started or completed.
    pub fn reason(&self, l: Locale) -> String {
        let short = &self.base_sha[..self.base_sha.len().min(12)];
        let evaluation = self
            .evaluation_id
            .as_deref()
            .map(|e| l.pick(format!("，评估 {e}"), format!(", evaluation {e}")))
            .unwrap_or_default();
        match l {
            Locale::Zh => format!(
                "已按批次计划 {}（{} 本人授权{evaluation}）核准：批次 {}，动作 {}，{}@{short}，执行席位 [senator::{}]。仅为已授权，尚未送达、开始或完成",
                self.plan_id,
                self.authorized_by,
                self.batch_id,
                self.action.wire(),
                self.repo,
                self.execution_seat
            ),
            Locale::En => format!(
                "Granted under batch plan {} (authorized by {}{evaluation}): batch {}, action {}, {}@{short}, execution seat [senator::{}]. Granted only: not yet delivered, started or completed",
                self.plan_id,
                self.authorized_by,
                self.batch_id,
                self.action.wire(),
                self.repo,
                self.execution_seat
            ),
        }
    }

    pub fn triage(&self, l: Locale) -> TriagePayload {
        TriagePayload {
            seat_grants: None,
            verdict: TriageVerdict::Agent,
            p_needs_human: 0.0,
            p_agent: 0.0,
            p_unsure: 0.0,
            rule: Some(RULE_BATCH_PLAN.to_owned()),
            reason: Some(self.reason(l)),
        }
    }
}

/// Why a dispatch was not granted. Each fails closed: the request goes to a
/// person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchRefusal {
    /// It is no root `request`, or its payload does not parse.
    Malformed(String),
    /// Its id is not the one derived from (plan, batch, action).
    IdMismatch,
    /// No person's grant with this id is in the plan's thread.
    PlanNotFound {
        plan_id: EventId,
    },
    Revoked {
        plan_id: EventId,
        by: Name,
    },
    Expired {
        plan_id: EventId,
        at: DateTime<Utc>,
    },
    WrongCommittee,
    /// Someone other than the plan's calling seat sent it, or sent it on
    /// someone's behalf.
    WrongCaller {
        expected: SenatorName,
        got: Address,
    },
    /// It is addressed to anything but exactly the plan's execution seat.
    WrongSeat {
        expected: SenatorName,
        got: Vec<Address>,
    },
    /// The plan's execution seat is no longer seated: replaced or removed.
    /// The plan does not move to a new seat.
    SeatGone {
        seat: SenatorName,
    },
    /// The calling seat is no longer seated.
    CallerGone {
        caller: SenatorName,
    },
    WrongRepo {
        expected: String,
        got: String,
    },
    StaleBase {
        expected: String,
        got: String,
    },
    BatchNotAllowed {
        batch_id: String,
    },
    ActionNotAllowed {
        action: BatchAction,
    },
}

impl BatchRefusal {
    /// One line for the triage note and the person it is parked on.
    pub fn reason(&self, l: Locale) -> String {
        let why = self.mismatch(l);
        match l {
            Locale::Zh => format!("批次请求未获自动授权，需要本人：{why}"),
            Locale::En => format!("Batch dispatch not authorized, needs a person: {why}"),
        }
    }

    /// Only what is wrong, for a sender whose dispatch was not stored.
    pub(crate) fn mismatch(&self, l: Locale) -> String {
        match (self, l) {
            (Self::Malformed(e), Locale::Zh) => format!("批次请求格式不对：{e}"),
            (Self::Malformed(e), Locale::En) => format!("the batch request is malformed: {e}"),
            (Self::IdMismatch, _) => l
                .pick(
                    "批次请求的 id 不是按（计划、批次、动作）推导出的那个",
                    "the batch request's id is not the one derived from (plan, batch, action)",
                )
                .to_owned(),
            (Self::PlanNotFound { plan_id }, Locale::Zh) => {
                format!("找不到本人授予的批次计划 {plan_id}")
            }
            (Self::PlanNotFound { plan_id }, Locale::En) => {
                format!("no batch plan {plan_id} granted by a person was found")
            }
            (Self::Revoked { plan_id, by }, Locale::Zh) => {
                format!("批次计划 {plan_id} 已被 {by} 撤销")
            }
            (Self::Revoked { plan_id, by }, Locale::En) => {
                format!("batch plan {plan_id} was revoked by {by}")
            }
            (Self::Expired { plan_id, at }, Locale::Zh) => {
                format!("批次计划 {plan_id} 已于 {at} 过期")
            }
            (Self::Expired { plan_id, at }, Locale::En) => {
                format!("batch plan {plan_id} expired at {at}")
            }
            (Self::WrongCommittee, _) => l
                .pick(
                    "批次计划属于另一个委员会",
                    "the batch plan belongs to another committee",
                )
                .to_owned(),
            (Self::WrongCaller { expected, got }, Locale::Zh) => {
                format!("发起方是 [{got}]，计划只允许 [senator::{expected}] 本席位发起")
            }
            (Self::WrongCaller { expected, got }, Locale::En) => format!(
                "sent by [{got}]; the plan allows only the seat [senator::{expected}] to dispatch"
            ),
            (Self::WrongSeat { expected, got }, Locale::Zh) => format!(
                "发给了 {}，计划只允许执行席位 [senator::{expected}]",
                list(got)
            ),
            (Self::WrongSeat { expected, got }, Locale::En) => format!(
                "addressed to {}; the plan allows only the execution seat [senator::{expected}]",
                list(got)
            ),
            (Self::SeatGone { seat }, Locale::Zh) => {
                format!("执行席位 [senator::{seat}] 已不在席（被替换或移除）；授权不会转给新席位")
            }
            (Self::SeatGone { seat }, Locale::En) => format!(
                "the execution seat [senator::{seat}] is no longer seated (replaced or removed); the grant does not move to a new seat"
            ),
            (Self::CallerGone { caller }, Locale::Zh) => {
                format!("发起席位 [senator::{caller}] 已不在席（被替换或移除）")
            }
            (Self::CallerGone { caller }, Locale::En) => format!(
                "the calling seat [senator::{caller}] is no longer seated (replaced or removed)"
            ),
            (Self::WrongRepo { expected, got }, Locale::Zh) => {
                format!("仓库是 {got}，计划只允许 {expected}")
            }
            (Self::WrongRepo { expected, got }, Locale::En) => {
                format!("repo {got}; the plan allows only {expected}")
            }
            (Self::StaleBase { expected, got }, Locale::Zh) => {
                format!("基准提交 {got} 与计划的 {expected} 不符（过期或不一致）")
            }
            (Self::StaleBase { expected, got }, Locale::En) => {
                format!(
                    "base commit {got} does not match the plan's {expected} (stale or mismatched)"
                )
            }
            (Self::BatchNotAllowed { batch_id }, Locale::Zh) => {
                format!("批次 {batch_id} 不在计划的允许列表里")
            }
            (Self::BatchNotAllowed { batch_id }, Locale::En) => {
                format!("batch {batch_id} is not on the plan's allowlist")
            }
            (Self::ActionNotAllowed { action }, Locale::Zh) => {
                format!("动作 {} 不在计划允许的动作里", action.wire())
            }
            (Self::ActionNotAllowed { action }, Locale::En) => {
                format!(
                    "action {} is not among the plan's allowed actions",
                    action.wire()
                )
            }
        }
    }

    pub fn triage(&self, l: Locale) -> TriagePayload {
        TriagePayload {
            seat_grants: None,
            verdict: TriageVerdict::NeedsHuman,
            p_needs_human: 0.0,
            p_agent: 0.0,
            p_unsure: 0.0,
            rule: Some(RULE_BATCH_REFUSED.to_owned()),
            reason: Some(self.reason(l)),
        }
    }
}

fn list(addresses: &[Address]) -> String {
    if addresses.is_empty() {
        return "-".into();
    }
    addresses
        .iter()
        .map(|a| format!("[{a}]"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The deterministic scope check: whether `request` is a dispatch within an
/// active, person-granted, unrevoked, unexpired plan.
///
/// - `plan_thread`: the events of the plan's thread (its root and replies);
///   only a person's grant ([`BatchPlan::grant_of`]) and a person's
///   revocation ([`BatchPlanRevocation::verified`]) in it count.
/// - `is_seated`: whether a primary seat is seated on the committee now; a
///   replaced or removed seat is not, and a replacement has another name.
/// - `now`: when it is judged. A dispatch written after expiry is refused
///   whenever it is judged.
pub fn authorize_dispatch<'a>(
    request: &Event,
    plan_thread: impl IntoIterator<Item = &'a Event>,
    people: &People,
    is_seated: impl Fn(&SenatorName) -> bool,
    now: DateTime<Utc>,
) -> Result<BatchGrant, BatchRefusal> {
    if request.kind != Kind::Request || request.thread.is_some() {
        return Err(BatchRefusal::Malformed(
            "a batch dispatch is a root request".into(),
        ));
    }
    let dispatch = serde_json::from_value::<BatchDispatch>(
        request
            .meta
            .get(meta::BATCH_DISPATCH)
            .cloned()
            .ok_or_else(|| BatchRefusal::Malformed("no batch_dispatch payload".into()))?,
    )
    .map_err(|e| BatchRefusal::Malformed(e.to_string()))?;
    dispatch.check().map_err(BatchRefusal::Malformed)?;
    if request.id != dispatch.event_id() {
        return Err(BatchRefusal::IdMismatch);
    }
    let thread: Vec<&Event> = plan_thread.into_iter().collect();
    let plan = thread
        .iter()
        .filter_map(|e| BatchPlan::grant_of(e, people))
        .find(|p| p.plan_id == dispatch.plan_id && p.parent_root == dispatch.parent_root)
        .ok_or_else(|| BatchRefusal::PlanNotFound {
            plan_id: dispatch.plan_id.clone(),
        })?;
    if let Some(revoke) = thread
        .iter()
        .filter(|e| e.thread == Some(plan.parent_root))
        .filter_map(|e| BatchPlanRevocation::verified(e, people))
        .find(|r| r.plan_id == plan.plan_id)
    {
        return Err(BatchRefusal::Revoked {
            plan_id: plan.plan_id,
            by: revoke.revoked_by,
        });
    }
    if now >= plan.expires_at || request.ts >= plan.expires_at {
        return Err(BatchRefusal::Expired {
            plan_id: plan.plan_id,
            at: plan.expires_at,
        });
    }
    if request.committee != plan.committee {
        return Err(BatchRefusal::WrongCommittee);
    }
    let caller = Address::Senator(plan.authorized_caller.clone());
    if request.from != caller || request.on_behalf_of.is_some() {
        return Err(BatchRefusal::WrongCaller {
            expected: plan.authorized_caller,
            got: request
                .on_behalf_of
                .clone()
                .unwrap_or_else(|| request.from.clone()),
        });
    }
    if !is_seated(&plan.authorized_caller) {
        return Err(BatchRefusal::CallerGone {
            caller: plan.authorized_caller,
        });
    }
    if request.to != [Address::Senator(plan.execution_seat.clone())] {
        return Err(BatchRefusal::WrongSeat {
            expected: plan.execution_seat,
            got: request.to.clone(),
        });
    }
    if !is_seated(&plan.execution_seat) {
        return Err(BatchRefusal::SeatGone {
            seat: plan.execution_seat,
        });
    }
    if dispatch.repo != plan.repo {
        return Err(BatchRefusal::WrongRepo {
            expected: plan.repo,
            got: dispatch.repo,
        });
    }
    if !same_sha(&dispatch.base_sha, &plan.base_sha) {
        return Err(BatchRefusal::StaleBase {
            expected: plan.base_sha,
            got: dispatch.base_sha,
        });
    }
    if !plan.allowed_batches.contains(&dispatch.batch_id) {
        return Err(BatchRefusal::BatchNotAllowed {
            batch_id: dispatch.batch_id,
        });
    }
    if !plan.allowed_actions.contains(&dispatch.action) {
        return Err(BatchRefusal::ActionNotAllowed {
            action: dispatch.action,
        });
    }
    Ok(BatchGrant {
        plan_id: plan.plan_id,
        evaluation_id: plan.evaluation_id,
        authorized_by: plan.authorized_by,
        batch_id: dispatch.batch_id,
        action: dispatch.action,
        repo: plan.repo,
        base_sha: plan.base_sha,
        execution_seat: plan.execution_seat,
    })
}

/// Whether `event` is an agent's `request` posted inside an existing
/// thread. Thread membership is no grant: such a request carries no
/// execution authority of its own, whatever its root was authorized for.
pub fn is_agent_request_in_thread(event: &Event, people: &People) -> bool {
    event.kind == Kind::Request
        && event.thread.is_some()
        && people.is_agent_address(&event.from)
        && !crate::access::authority::authorizes(event)
}

#[cfg(test)]
mod tests;
