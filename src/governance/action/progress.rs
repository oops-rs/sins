//! Where an action dispatch stands, read from its thread.

use serde::{Deserialize, Serialize};

use super::{ActionReceipt, is_action_dispatch};
use crate::event::{Event, Kind, StatusState, is_provisional, meta};
use crate::locale::Locale;
use crate::task::StatusPayload;

/// What a seat reports in an [`ActionReceipt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionReceiptPhase {
    /// The seat locked the dispatch id and began.
    Started,
    /// The run finished and its evidence is where `evidence_ref` says.
    Completed,
    /// The run finished without a result.
    Failed,
}

impl ActionReceiptPhase {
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

/// Where an action dispatch stands. Granted is not done: only the seat's own
/// receipts say that it started, completed or failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionStage {
    /// A person approved it, and the reader knows of no delivery.
    Granted,
    /// Pushed to the seat's session.
    Delivered,
    /// The seat's receipt says the run started.
    Started,
    /// The seat's receipt says the run completed.
    Completed,
    /// The seat's receipt says the run failed.
    Failed,
    /// The log, the evidence and the delivery disagree
    /// ([`ReconcileReason`]).
    ReconcileNeeded,
}

impl ActionStage {
    pub fn wire(self) -> &'static str {
        match self {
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

/// What the reader knows of a dispatch's delivery to its seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionDelivery {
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
            Self::UnverifiedActivity => "unverified_activity",
            Self::UnverifiedReceipt => "unverified_receipt",
            Self::DeliveryUncertain => "delivery_uncertain",
            Self::ReceiptWithoutDelivery => "receipt_without_delivery",
            Self::ArchivedWithoutCompletion => "archived_without_completion",
        }
    }

    pub fn label(self, l: Locale) -> &'static str {
        match self {
            Self::UnverifiedActivity => l.pick(
                "执行席位有一般的进度或回答，但没有对应此请求的回执",
                "the execution seat reported progress or answered with no receipt for this dispatch",
            ),
            Self::UnverifiedReceipt => l.pick(
                "回执与此请求不符（id、动作或作者）",
                "a receipt that does not match this dispatch (id, action or author)",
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
pub struct ActionProgress {
    pub stage: ActionStage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile: Option<ReconcileReason>,
}

impl ActionProgress {
    fn at(stage: ActionStage) -> Self {
        Self {
            stage,
            reconcile: None,
        }
    }

    fn reconcile(why: ReconcileReason) -> Self {
        Self {
            stage: ActionStage::ReconcileNeeded,
            reconcile: Some(why),
        }
    }
}

/// The stage of the action dispatch `root`, from its thread (`replies`: events
/// whose `thread` is the root's seq) and what the reader knows of its delivery.
/// `None` when `root` is no action dispatch.
///
/// The server wrote the dispatch on a person's approval, so it starts out
/// granted. Only a verified [`ActionReceipt`] moves it to started, completed or
/// failed. The seat's generic status (`processing`, artifacts) or answer never
/// does: with no verified receipt it means reconcile needed.
pub fn action_progress<'a>(
    root: &Event,
    replies: impl IntoIterator<Item = &'a Event>,
    delivery: ActionDelivery,
) -> Option<ActionProgress> {
    if !is_action_dispatch(root) {
        return None;
    }
    let seat = root.to.first()?;
    let (mut started, mut completed, mut failed) = (false, false, false);
    let mut bad_receipt = false;
    let mut generic = false;
    let mut archived = false;
    for e in replies.into_iter().filter(|e| e.thread == Some(root.seq)) {
        if e.meta.contains_key(meta::ACTION_RECEIPT) {
            match ActionReceipt::verified(e, root).map(|receipt| receipt.phase) {
                Some(ActionReceiptPhase::Started) => started = true,
                Some(ActionReceiptPhase::Completed) => completed = true,
                Some(ActionReceiptPhase::Failed) => failed = true,
                None => bad_receipt = true,
            }
        } else if let Some(status) = StatusPayload::of(e) {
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
    Some(if bad_receipt {
        ActionProgress::reconcile(ReconcileReason::UnverifiedReceipt)
    } else if delivery == ActionDelivery::Uncertain {
        ActionProgress::reconcile(ReconcileReason::DeliveryUncertain)
    } else if receipt && delivery == ActionDelivery::NotDelivered {
        ActionProgress::reconcile(ReconcileReason::ReceiptWithoutDelivery)
    } else if completed {
        ActionProgress::at(ActionStage::Completed)
    } else if failed {
        ActionProgress::at(ActionStage::Failed)
    } else if archived {
        ActionProgress::reconcile(ReconcileReason::ArchivedWithoutCompletion)
    } else if started {
        ActionProgress::at(ActionStage::Started)
    } else if generic {
        ActionProgress::reconcile(ReconcileReason::UnverifiedActivity)
    } else if delivery == ActionDelivery::Delivered {
        ActionProgress::at(ActionStage::Delivered)
    } else {
        ActionProgress::at(ActionStage::Granted)
    })
}
