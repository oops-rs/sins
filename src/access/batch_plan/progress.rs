//! Batch receipts, progress and delivery reconciliation.

use super::*;

/// What a runner reports in a [`BatchReceipt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchReceiptPhase {
    /// The runner locked the dispatch id and started its process.
    Started,
    /// The run finished and its evidence is where `evidence_ref` says.
    Completed,
    /// The run finished without a result.
    Failed,
}

impl BatchReceiptPhase {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    /// Completed or failed: the run is over.
    pub fn is_terminal(self) -> bool {
        self != Self::Started
    }
}

/// The verification rule a receipt shares (batch and action): `from`
/// wrote it as itself (no one on its behalf) and is the one senator the
/// root `root` is addressed to.
pub(crate) fn is_sole_addressee(from: &Address, on_behalf_of: bool, root: &Event) -> bool {
    root.thread.is_none()
        && !on_behalf_of
        && root.to.len() == 1
        && &root.to[0] == from
        && matches!(from, Address::Senator(_))
}

/// `meta["batch_receipt"]`: the execution seat's typed report on one
/// dispatch ([module docs](crate::batch_plan)). It counts only when
/// [`BatchReceipt::verified`] holds against the dispatch's root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchReceipt {
    /// The dispatch's id: its root's `id`, [`BatchDispatch::event_id`].
    pub dispatch_id: EventId,
    pub plan_id: EventId,
    pub batch_id: String,
    pub action: BatchAction,
    pub phase: BatchReceiptPhase,
    /// The runner's own id for the run (a process, a job).
    pub run_id: String,
    /// Where the run's evidence is (a path, a URL, an artifact id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_ref: Option<String>,
}

impl BatchReceipt {
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_RECEIPT)?.clone()).ok()
    }

    pub fn of_new(event: &crate::NewEvent) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::BATCH_RECEIPT)?.clone()).ok()
    }

    /// The receipt for the dispatch `root` (by its id, plan, batch and
    /// action), with no runner's fields filled in yet.
    pub fn for_dispatch(
        root: &Event,
        phase: BatchReceiptPhase,
        run_id: String,
        evidence_ref: Option<String>,
    ) -> Option<Self> {
        let dispatch = BatchDispatch::of(root).filter(|_| is_dispatch(root))?;
        Some(Self {
            dispatch_id: root.id.clone(),
            plan_id: dispatch.plan_id,
            batch_id: dispatch.batch_id,
            action: dispatch.action,
            phase,
            run_id,
            evidence_ref,
        })
    }

    /// What is wrong with the receipt's own shape, if anything.
    pub fn check(&self) -> Result<(), String> {
        single_line_id("run_id", &self.run_id)?;
        single_line_id("batch_id", &self.batch_id)?;
        if let Some(evidence) = &self.evidence_ref {
            single_line_id("evidence_ref", evidence)?;
        }
        Ok(())
    }

    /// Whether the receipt is about exactly the dispatch `root` and its
    /// execution seat wrote it there: written as itself (no one on its
    /// behalf) by the root's one addressee, in the root's thread, naming the
    /// root's id, plan, batch and action.
    pub fn matches(&self, from: &Address, on_behalf_of: bool, root: &Event) -> bool {
        let Some(dispatch) = BatchDispatch::of(root) else {
            return false;
        };
        is_dispatch(root)
            && is_sole_addressee(from, on_behalf_of, root)
            && self.dispatch_id == root.id
            && self.plan_id == dispatch.plan_id
            && self.batch_id == dispatch.batch_id
            && self.action == dispatch.action
            && self.check().is_ok()
    }

    /// The receipt `event` carries, when it is a sound one for `root`.
    pub fn verified(event: &Event, root: &Event) -> Option<Self> {
        let receipt = Self::of(event)?;
        (event.thread == Some(root.seq)
            && event.committee == root.committee
            && receipt.matches(&event.from, event.on_behalf_of.is_some(), root))
        .then_some(receipt)
    }
}

/// Where a batch dispatch stands ([module docs](crate::batch_plan)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchStage {
    /// No verdict yet: not dispatched.
    AwaitingVerification,
    /// The scope check refused it; it waits on a person.
    Refused,
    /// The scope check granted it.
    Granted,
    /// Pushed to the execution seat's session.
    Delivered,
    /// The execution seat's receipt says the run started.
    Started,
    /// The execution seat's receipt says the run completed.
    Completed,
    /// The execution seat's receipt says the run failed.
    Failed,
    /// The log, the evidence and the delivery disagree
    /// ([`ReconcileReason`]).
    ReconcileNeeded,
}

impl BatchStage {
    pub fn wire(self) -> &'static str {
        match self {
            Self::AwaitingVerification => "awaiting_verification",
            Self::Refused => "refused",
            Self::Granted => "granted",
            Self::Delivered => "delivered",
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::ReconcileNeeded => "reconcile_needed",
        }
    }

    /// The stage in words for people.
    pub fn label(self, l: Locale) -> &'static str {
        match self {
            Self::AwaitingVerification => l.pick("等待范围核验", "awaiting scope check"),
            Self::Refused => l.pick("已拒绝，等本人", "refused, waiting on a person"),
            Self::Granted => l.pick("已授权（尚未送达）", "granted (not yet delivered)"),
            Self::Delivered => l.pick("已送达（尚未开始）", "delivered (not yet started)"),
            Self::Started => l.pick("已开始（尚未完成）", "started (not yet completed)"),
            Self::Completed => l.pick("已完成", "completed"),
            Self::Failed => l.pick("运行失败", "failed"),
            Self::ReconcileNeeded => l.pick(
                "需要对账：记录与证据不一致",
                "reconcile needed: the log and the evidence disagree",
            ),
        }
    }
}

/// What the reader knows of a dispatch's delivery to its execution seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchDelivery {
    /// Nothing: the reader keeps no delivery state (the server).
    Unknown,
    /// Not handed over.
    NotDelivered,
    /// Handed over once, and recorded so.
    Delivered,
    /// A hand-over began and its outcome is not known (a crash or a timeout
    /// mid-push): it may or may not have reached the seat.
    Uncertain,
}

/// Why a dispatch needs reconciling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileReason {
    /// Receipts or the seat's activity on a dispatch never granted.
    ActivityWithoutGrant,
    /// The seat's generic status or answer, with no verified receipt: it
    /// may have run, but nothing says what.
    UnverifiedActivity,
    /// A receipt that does not verify against the dispatch.
    UnverifiedReceipt,
    /// A hand-over began and did not finish recorded.
    DeliveryUncertain,
    /// A receipt for a dispatch the reader never handed over.
    ReceiptWithoutDelivery,
    /// The thread was closed with no verified completion.
    ArchivedWithoutCompletion,
}

impl ReconcileReason {
    pub fn wire(self) -> &'static str {
        match self {
            Self::ActivityWithoutGrant => "activity_without_grant",
            Self::UnverifiedActivity => "unverified_activity",
            Self::UnverifiedReceipt => "unverified_receipt",
            Self::DeliveryUncertain => "delivery_uncertain",
            Self::ReceiptWithoutDelivery => "receipt_without_delivery",
            Self::ArchivedWithoutCompletion => "archived_without_completion",
        }
    }

    pub fn label(self, l: Locale) -> &'static str {
        match self {
            Self::ActivityWithoutGrant => l.pick(
                "批次请求未获授权，却已有执行回执或执行席位的活动",
                "receipts or the execution seat's activity on a dispatch that was never granted",
            ),
            Self::UnverifiedActivity => l.pick(
                "执行席位有一般的进度或回答，但没有对应此请求的回执",
                "the execution seat reported progress or answered with no receipt for this dispatch",
            ),
            Self::UnverifiedReceipt => l.pick(
                "回执与此批次请求不符（id、计划、批次、动作或作者）",
                "a receipt that does not match this dispatch (id, plan, batch, action or author)",
            ),
            Self::DeliveryUncertain => l.pick(
                "送达中断，不确定执行席位是否收到",
                "a hand-over was interrupted: the execution seat may or may not have it",
            ),
            Self::ReceiptWithoutDelivery => l.pick(
                "有回执，但本机没有送达记录",
                "a receipt for a dispatch this bridge never handed over",
            ),
            Self::ArchivedWithoutCompletion => l.pick(
                "thread 已关闭，却没有核实的完成回执",
                "the thread was closed with no verified completion",
            ),
        }
    }
}

/// A dispatch's stage, and why it needs reconciling when it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BatchProgress {
    pub stage: BatchStage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile: Option<ReconcileReason>,
}

impl BatchProgress {
    fn at(stage: BatchStage) -> Self {
        Self {
            stage,
            reconcile: None,
        }
    }

    fn reconcile(why: ReconcileReason) -> Self {
        Self {
            stage: BatchStage::ReconcileNeeded,
            reconcile: Some(why),
        }
    }
}

/// The stage of the dispatch `root`, from its thread (`replies`: events
/// whose `thread` is the root's seq) and what the reader knows of its
/// delivery. `None` when `root` is no dispatch.
///
/// Only a verified [`BatchReceipt`] from the execution seat moves a
/// dispatch to started, completed or failed. The seat's generic status
/// (`processing`, artifacts) or answer never does: with no verified receipt
/// it means reconcile needed.
pub fn batch_progress<'a>(
    root: &Event,
    replies: impl IntoIterator<Item = &'a Event>,
    delivery: BatchDelivery,
) -> Option<BatchProgress> {
    if !is_dispatch(root) || root.thread.is_some() {
        return None;
    }
    receipt_progress(root, replies, delivery, meta::BATCH_RECEIPT, false, |e| {
        BatchReceipt::verified(e, root).map(|r| r.phase)
    })
}

/// The progress fold batch and action dispatches share. `receipt_key` is
/// the meta key their receipts ride on, `verify` the phase of a receipt
/// that verifies against `root` (`None` for one that does not);
/// `granted_by_root`: the root carries its own grant (an action dispatch
/// the server wrote on a person's approval) rather than waiting for the
/// Speaker's scope check.
pub(crate) fn receipt_progress<'a>(
    root: &Event,
    replies: impl IntoIterator<Item = &'a Event>,
    delivery: BatchDelivery,
    receipt_key: &str,
    granted_by_root: bool,
    verify: impl Fn(&Event) -> Option<BatchReceiptPhase>,
) -> Option<BatchProgress> {
    if root.thread.is_some() {
        return None;
    }
    let seat = root.to.first()?;
    let mut granted = granted_by_root;
    let mut refused = false;
    let (mut started, mut completed, mut failed) = (false, false, false);
    let mut bad_receipt = false;
    let mut generic = false;
    let mut archived = false;
    for e in replies.into_iter().filter(|e| e.thread == Some(root.seq)) {
        if e.from == Address::Speaker
            && let Some(triage) = TriagePayload::of(e)
        {
            match triage.rule.as_deref() {
                Some(RULE_BATCH_PLAN) if triage.verdict == TriageVerdict::Agent => granted = true,
                Some(RULE_BATCH_REFUSED) => refused = true,
                _ => {}
            }
        }
        if e.meta.contains_key(receipt_key) {
            match verify(e) {
                Some(BatchReceiptPhase::Started) => started = true,
                Some(BatchReceiptPhase::Completed) => completed = true,
                Some(BatchReceiptPhase::Failed) => failed = true,
                None => bad_receipt = true,
            }
            continue;
        }
        if let Some(status) = StatusPayload::of(e) {
            if status.state == StatusState::Archived {
                archived = true;
            } else if &e.from == seat {
                generic = true;
            }
        } else if &e.from == seat && e.kind == Kind::Answer && !is_provisional(e) {
            generic = true;
        }
    }
    let receipt = started || completed || failed;
    Some(if !granted {
        if receipt || bad_receipt || generic {
            BatchProgress::reconcile(ReconcileReason::ActivityWithoutGrant)
        } else if refused {
            BatchProgress::at(BatchStage::Refused)
        } else {
            BatchProgress::at(BatchStage::AwaitingVerification)
        }
    } else if bad_receipt {
        BatchProgress::reconcile(ReconcileReason::UnverifiedReceipt)
    } else if delivery == BatchDelivery::Uncertain {
        BatchProgress::reconcile(ReconcileReason::DeliveryUncertain)
    } else if receipt && delivery == BatchDelivery::NotDelivered {
        BatchProgress::reconcile(ReconcileReason::ReceiptWithoutDelivery)
    } else if completed {
        BatchProgress::at(BatchStage::Completed)
    } else if failed {
        BatchProgress::at(BatchStage::Failed)
    } else if archived {
        BatchProgress::reconcile(ReconcileReason::ArchivedWithoutCompletion)
    } else if started {
        BatchProgress::at(BatchStage::Started)
    } else if generic {
        BatchProgress::reconcile(ReconcileReason::UnverifiedActivity)
    } else if delivery == BatchDelivery::Delivered {
        BatchProgress::at(BatchStage::Delivered)
    } else {
        BatchProgress::at(BatchStage::Granted)
    })
}

/// [`batch_progress`]'s stage alone.
pub fn batch_stage<'a>(
    root: &Event,
    replies: impl IntoIterator<Item = &'a Event>,
    delivery: BatchDelivery,
) -> Option<BatchStage> {
    batch_progress(root, replies, delivery).map(|p| p.stage)
}

/// `GET .../batch-context?plan_root=&dispatch=`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchContextQuery {
    /// The plan's thread: the dispatch's `parent_root`.
    pub plan_root: Seq,
    /// The dispatch's own root.
    pub dispatch: Seq,
}

/// What the server holds now for a dispatch's delivery-time check
/// ([`delivery_check`]): the plan's thread, the dispatch's own thread, the
/// Senate's people and its agents that are not removed from the committee. The
/// plan's execution seat is left out when it no longer belongs to the plan's
/// author.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchContext {
    pub plan_thread: Vec<Event>,
    pub dispatch_thread: Vec<Event>,
    pub people: People,
    pub agents: Vec<SenatorName>,
}

/// What a bridge does with a granted dispatch it is about to hand over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryCheck {
    /// Still in scope, and nothing has run: hand it over.
    Deliver(BatchGrant),
    /// No longer in scope (expired, revoked, a seat gone, ...): never.
    Refused(BatchRefusal),
    /// Something already ran or reported on it: never again, a person
    /// reconciles.
    Reconcile(ReconcileReason),
}

/// The delivery-time re-check of the dispatch `request`: the same scope
/// check the Speaker ran ([`authorize_dispatch`]) against `context` as the
/// server has it now, at `now`, and no receipt on it yet.
pub fn delivery_check(
    request: &Event,
    context: &BatchContext,
    now: DateTime<Utc>,
) -> DeliveryCheck {
    let agents = &context.agents;
    match authorize_dispatch(
        request,
        &context.plan_thread,
        &context.people,
        |seat| agents.contains(seat),
        now,
    ) {
        Err(refusal) => DeliveryCheck::Refused(refusal),
        Ok(grant) => {
            let mut replies = context
                .dispatch_thread
                .iter()
                .filter(|e| e.thread == Some(request.seq));
            if let Some(e) = replies
                .clone()
                .find(|e| e.meta.contains_key(meta::BATCH_RECEIPT))
            {
                DeliveryCheck::Reconcile(if BatchReceipt::verified(e, request).is_some() {
                    ReconcileReason::ReceiptWithoutDelivery
                } else {
                    ReconcileReason::UnverifiedReceipt
                })
            } else if replies.any(|e| {
                request.to.contains(&e.from)
                    && (StatusPayload::of(e).is_some_and(|s| s.state != StatusState::Archived)
                        || (e.kind == Kind::Answer && !is_provisional(e)))
            }) {
                DeliveryCheck::Reconcile(ReconcileReason::UnverifiedActivity)
            } else {
                DeliveryCheck::Deliver(grant)
            }
        }
    }
}
