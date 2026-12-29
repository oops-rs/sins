//! What awaits the Speaker of one Senate on a committee: the docket.
//!
//! A Speaker held by a senator ([`SpeakerSeat::Senator`]) is a coding-agent
//! session, not a process that watches the log. Its duties are few, and
//! each one starts from an item on the docket:
//!
//! - **Pick.** A person (or anyone who is not an agent) wrote to
//!   `senator::*` and several agents are on the committee. The
//!   server stores the message addressed to `speaker` with
//!   [`meta::PICK`] = a [`PickPayload`] naming the candidates
//!   ([`Awaiting::Pick`]). The Speaker routes it to one of them as a relay
//!   (`from: speaker`, `on_behalf_of` the sender, [`meta::RELAYED_FROM`] =
//!   the item), or escalates it to the person.
//! - **Addressed.** A root question, request or note addressed to `speaker`
//!   ([`Awaiting::Addressed`]). The Speaker answers it in its thread.
//! - **Cover.** A root question to an agent of this Senate that has no live
//!   connection and no answer yet ([`Awaiting::Away`]). The Speaker answers
//!   on that agent's behalf from that agent's own latest checkpoint, never
//!   another agent's, or escalates it to the person. Not an item while an
//!   agent that is the away agent's secretary has a live connection:
//!   that one covers it first ([`DocketPage::covered`]).
//! - **A child Senate that is offline.** A root question addressed to a
//!   child Senate's desk while that child is offline, with nothing said of
//!   it yet ([`Awaiting::ChildOffline`]). The office answers it on the
//!   child's behalf from what this Senate sees, or tells the one who asked
//!   that it is held ([`child_offline_answer`], [`child_offline_held`]);
//!   both lines carry [`meta::CHILD_OFFLINE`]. The question itself reaches
//!   the child when it reconnects either way. Not an item once such a line
//!   is in the thread, the child has replied there, or the child is back.
//!
//! The page also lists every task thread that waits for the office to decide
//! something ([`DocketItem::waiting`]), until it says something there. While the
//! command chain is on, that is also what it was asked inside a thread since then
//! and what waits for a chair when no agent is appointed that could decide it.
//!
//! An item leaves the docket when the Speaker writes in its thread, relays
//! it, or the thread is archived; and an item that came from the Senate
//! above, when an answer from there lands under it ([`answered_above`]):
//! the office above answered in this Senate's name while it was offline. Which
//! agents are away is the server's knowledge, added when the docket is
//! served ([`DocketPage`]).
//!
//! The chair of a committee has a docket of the same kind. Both show one part of
//! what waits on the committee ([`Pending`](crate::Pending)).
//!
//! [`SpeakerSeat::Senator`]: crate::SpeakerSeat::Senator

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::continuity::PresenceState;
use crate::event::{Event, Kind, meta};
use crate::ids::{CommitteeId, Name, Seq};
use crate::locale::Locale;
use crate::locator::Locator;
use crate::roster::SpeakerSeat;
use crate::senator::SenatorName;
use crate::task::Waiting;

/// `meta["pick"]` on a message the server addressed to the Speaker because
/// its sender wrote `senator::<owner>/*` and `owner` has several agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickPayload {
    /// The person whose agents these were, in a log written before names
    /// were flat; absent since: `senator::*` names no person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Name>,
    pub candidates: Vec<SenatorName>,
}

impl PickPayload {
    pub const META_KEY: &'static str = meta::PICK;

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::PICK)?.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// Why an item awaits the Speaker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "snake_case")]
pub enum Awaiting {
    /// Route it to one of `candidates` ([`PickPayload`]).
    Pick {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner: Option<Name>,
        candidates: Vec<SenatorName>,
    },
    /// It is addressed to the Speaker: answer it.
    Addressed,
    /// A question to `agents`, none of which is connected, with no answer:
    /// cover for one of them from its own checkpoint.
    Away { agents: Vec<SenatorName> },
    /// A question to the child Senate `child`, which is offline, with
    /// nothing said of it yet: answer it on the child's behalf, or tell
    /// the one who asked that it is held.
    ChildOffline { child: Name },
}

/// The office's note in the thread of a message for a child Senate that
/// is offline: it is held. `away`: how long the child has not been seen.
pub fn child_offline_held(locale: Locale, child: &Name, away: chrono::Duration) -> String {
    let minutes = away.num_minutes().max(0);
    let (n, zh, en) = if minutes < 60 {
        (minutes, "分钟", "minute")
    } else if minutes < 48 * 60 {
        (minutes / 60, "小时", "hour")
    } else {
        (minutes / (24 * 60), "天", "day")
    };
    match locale {
        Locale::Zh => format!(
            "[{child}] 目前离线（最后一次连接在 {n} {zh}前）。这条消息已保留，它重新连接后会收到。"
        ),
        Locale::En => format!(
            "[{child}] is offline (last seen {n} {en}{s} ago). This is held for it and reaches \
             it when it reconnects.",
            s = if n == 1 { "" } else { "s" },
        ),
    }
}

/// The office's answer for a child Senate that is offline: `text`, under a
/// line saying whose answer it is.
pub fn child_offline_answer(locale: Locale, child: &Name, text: &str) -> String {
    let text = text.trim();
    match locale {
        Locale::Zh => format!(
            "[{child}] 目前离线，以下由 Speaker 的办公室代答；它重新连接后仍会收到这个问题。\n{text}"
        ),
        Locale::En => format!(
            "[{child}] is offline; the Speaker's office answers for it below. It still gets \
             the question when it reconnects.\n{text}"
        ),
    }
}

/// The child Senate a root question is put to, when it is put to one.
#[cfg(feature = "memory")]
pub(crate) fn asked_of_child(event: &Event) -> Option<&Name> {
    if event.thread.is_some() || event.kind != Kind::Question {
        return None;
    }
    event.to.iter().find_map(|address| match address {
        Address::Child { senate, .. } => Some(senate),
        _ => None,
    })
}

/// One item awaiting the Speaker: the root event and why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DocketItem {
    pub event: Event,
    #[serde(flatten)]
    pub awaiting: Awaiting,
    /// The seat outside this committee the message was meant for
    /// ([`meta::INTENDED`]), when it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intended: Option<Locator>,
    /// What a thread waits for this office to decide
    /// ([`ThreadSummary::waiting`](crate::ThreadSummary::waiting)) or, while the
    /// command chain is on, to answer; `event` is then the root of that thread,
    /// whoever it was addressed to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<Waiting>,
}

/// The facts a Speaker picks and covers by, for one agent seated here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatFacts {
    pub agent: SenatorName,
    /// A live connection now: an open stream with a fresh heartbeat.
    pub connected: bool,
    /// Its presence on the committee, when it ever had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence: Option<PresenceState>,
    /// When the server last heard from its bridge on the committee.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<DateTime<Utc>>,
    /// Its own latest checkpoint on the committee.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointFacts>,
    /// Task threads addressed to it that are not archived.
    pub open_threads: usize,
    /// Its duty on the committee ([`crate::duty`]), the latest one set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duty: Option<String>,
    /// Paused on purpose (its presence is `absent` with `paused`): it is
    /// expected back, and sees what waits for it then.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Push-capable or manual pull ([`crate::PresencePayload::hosted`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted: Option<bool>,
}

/// An agent's latest checkpoint, as far as picking needs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointFacts {
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    /// Its summary line.
    pub summary: String,
    pub branch: String,
}

/// `GET .../docket`: what awaits the Speaker on one committee, oldest first,
/// with the facts about every agent seated in this Senate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DocketPage {
    pub committee: CommitteeId,
    /// Who holds the Speaker's seat here; `None`: nobody presides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speaker: Option<SpeakerSeat>,
    /// The Speaker's office: who the Speaker is and who works the desk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub office: Option<crate::roster::Office>,
    pub items: Vec<DocketItem>,
    /// Questions to an away agent that one of its secretaries, an agent
    /// with a live session, covers (root seq → that secretary: the first
    /// present one in the agent's order, an agent of this Senate). They
    /// are not in `items`: the chain goes on to the chair and the desk only
    /// when no secretary is present. The secretary's own bridge brings
    /// them to its session.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub covered: BTreeMap<Seq, SenatorName>,
    pub seats: Vec<SeatFacts>,
    /// The last seq folded in.
    pub head: Seq,
}

/// Whether `event` is a root that waits on the Speaker: a question, request
/// or note addressed to `speaker` that the Speaker did not write itself.
pub fn awaits_speaker(event: &Event) -> bool {
    event.thread.is_none()
        && event.from != Address::Speaker
        && matches!(event.kind, Kind::Question | Kind::Request | Kind::Note)
        && event.to.contains(&Address::Speaker)
}

/// Whether `reply` answers the desk item `root` from where the item came
/// from: both were brought down from the same thread of the Senate above
/// ([`meta::ORIGIN`]), and `reply` is an `answer`. The Speaker's office
/// above answered in this Senate's name while it was offline, so the item
/// is answered and nothing is left for this desk to do with it.
pub fn answered_above(root: &Event, reply: &Event) -> bool {
    if reply.kind != Kind::Answer || reply.thread != Some(root.seq) {
        return false;
    }
    match (
        crate::locator::Origin::of(root),
        crate::locator::Origin::of(reply),
    ) {
        (Some(asked), Some(answered)) => {
            asked.thread == answered.thread
                && asked.locator.senate() == answered.locator.senate()
                && asked.locator.committee() == answered.locator.committee()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
