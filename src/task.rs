//! Task threads: state, triage, and the view derived from them.
//!
//! A **task thread** is the thread rooted at a `question` or `request`
//! addressed to an agent or to a child Senate's office
//! (`<child>::<committee>::speaker`), or at a Speaker `note` carrying
//! [`meta::WORK`] (a work run, [`crate::work`]). Its
//! state is never stored: [`TaskBoard`] folds it from the log, the same way
//! [`BriefBuilder`](crate::BriefBuilder) folds the brief, so a restarted
//! Speaker, the server's `threads` route and the bridge's inbox all agree
//! and nothing is lost on restart.
//!
//! # Whose task
//!
//! A task is addressed to agents by path, and a person may have several. So
//! a task belongs to the agents its root names ([`ThreadSummary::is_for`]),
//! never to "the agent of" a person, and the session that picks it up is
//! recorded together with the agent it belongs to ([`TaskOwner`]): a session
//! id means nothing without the agent whose bridge issued it. People appear
//! only where a person is meant, and are typed as one: who a thread waits on
//! ([`StatusPayload::escalated_to`]) and who took it over
//! ([`StatusPayload::takeover`]).
//!
//! # State
//!
//! The four states of [`StatusState`] move like this:
//!
//! - the root arrives → `processing`;
//! - an `answer` in the thread → `active` (unless it is `archived`);
//! - a `status` event in the thread sets the state, and whatever else its
//!   [`StatusPayload`] carries, explicitly. That is how an agent reports
//!   progress (`processing` with steps), how the Speaker parks a thread on a
//!   person (`suspended`), how an escalation and a person's takeover are
//!   recorded, and how a thread is closed (`archived`).
//!
//! # What waits
//!
//! An inbox shows what waits on someone, not everything not archived:
//! [`ThreadSummary::waits`] is the one rule. A thread whose last word is an
//! answer is settled ([`ThreadSummary::is_settled`]) and left out of the
//! default listing; a follow-up after the answer, an escalation or an
//! explicit in-progress status brings it back. Nothing is stored for it.
//!
//! That rule is an *agent's*: "the last word is an answer, so nobody waits"
//! is true of its inbox. A person's is [`ThreadSummary::waits_on_person`]:
//! what was said to them that they have not seen, and what was escalated to
//! them and not yet acted on.
//!
//! # An escalation lasts until the person acts
//!
//! A `status` with `escalated_to` is a hand-off to a person
//! ([`Escalation`]). It stays in force, whatever state later statuses name,
//! until
//!
//! - that person says anything in the thread (a reply, a correction, an
//!   answer, a decision) having seen it, or takes it over. A message from a
//!   developer-machine tool carries [`meta::SEEN`], the highest seq of the
//!   thread shown to them; it ends the escalation only when `seen` is at
//!   least the escalation's seq. A reply written before the escalation was
//!   shown (they crossed) leaves it in force, and the thread keeps waiting on
//!   the person. A message without `seen` (a chat platform's, an older
//!   writer) ends it as it always did;
//! - or whoever made it withdraws it with a `status` carrying
//!   [`StatusPayload::withdraw`] (the `status` tool's `withdraw_escalation`).
//!   In a child Senate, the uplink withdraws one too (`from: committee`,
//!   which no senator can write) once the person it was passed to has
//!   answered in the Senate above;
//! - or the thread is archived.
//!
//! Meanwhile the agent's own progress updates still change the title, steps
//! and links, but not the state, and do not replace the reason.
//!
//! # Waiting on somebody who is no person
//!
//! A `status` with [`StatusPayload::waiting_on`] hands a decision to the
//! committee's chair, to the Speaker or to another agent ([`Waiting`]). It
//! lasts by the same rules as an escalation: until that one says anything in
//! the thread, its author withdraws it, or the thread is archived or taken
//! over. Only a request to somebody else says nothing to whoever asked. A wait
//! on `chair` or `speaker` belongs to the office. Whoever chairs by then ends
//! it, and so does the Speaker's office. Its answer is one to the wait and not
//! to the thread, which goes back to `processing`: the agent that asked goes
//! on. A thread that is assigned to another agent waits no longer.
//!
//! # Triage gating
//!
//! A root for which [`needs_triage`] is true is not pushed to the target
//! agent's session until the Speaker has judged it. The verdict is a `note`
//! from the Speaker with `thread` = the root's seq and
//! [`meta::TRIAGE`] = a [`TriagePayload`]. A relay the
//! Speaker itself writes carries its verdict inline in `meta.triage`, and is
//! pushed at once. The bridge acts on the verdict:
//!
//! - [`TriageVerdict::Agent`]: push it.
//! - [`TriageVerdict::Unsure`]: push it, flagged as possibly needing the
//!   person, so the agent asks its developer in the terminal before
//!   answering.
//! - [`TriageVerdict::NeedsHuman`]: do not push it. It still shows up on
//!   catch-up, marked as waiting on the person.
//!
//! When no verdict arrives within [`TRIAGE_WAIT_SECS`] (an older server, or
//! a Speaker with neither model nor rules for it), the bridge pushes as
//! `unsure`.

pub mod lifecycle;
pub mod triage;
pub mod work;

mod board;
mod commission;
mod obligations;
mod pending;
mod status;

pub use commission::*;
pub use obligations::*;
pub use pending::*;
pub use status::*;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::address::Address;
use crate::event::{Event, Kind, StatusState, is_provisional, meta};
use crate::ids::{Name, Seq};
use crate::roster::People;
use crate::senator::SenatorName;

/// How long a bridge holds a root that [`needs_triage`] for a verdict.
pub const TRIAGE_WAIT_SECS: u64 = 10;
/// The Speaker's judgement of an incoming root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriageVerdict {
    /// A person must judge it: the Speaker mentions them, the agent is not
    /// pushed it.
    NeedsHuman,
    /// The agent can answer it from code or the log.
    Agent,
    /// Pushed to the agent flagged, so it asks its developer first.
    Unsure,
}

/// `meta["triage"]`: on a Speaker `note` in the root's thread, or inline on a
/// relay the Speaker writes. Written by the Speaker only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TriagePayload {
    pub verdict: TriageVerdict,
    /// The classifier's probabilities; all zero when a hard rule decided.
    #[serde(default)]
    pub p_needs_human: f32,
    #[serde(default)]
    pub p_agent: f32,
    #[serde(default)]
    pub p_unsure: f32,
    /// The hard rule that matched (`request`, `other_committee`,
    /// `sensitive`, `checkpoint`, ...), if one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// One line, shown to people in the thread, in the committee's language
    /// as the Speaker wrote it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl TriagePayload {
    pub const META_KEY: &'static str = meta::TRIAGE;

    /// The verdict carried by `event`'s `meta.triage`, if any.
    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::TRIAGE)?.clone()).ok()
    }

    /// The payload as a `meta` value.
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// Whether `event` is a root the bridge must hold for a triage verdict: a
/// `question` or `request` that starts a thread, is addressed to at least one
/// agent (a senator not among `people`), was not written by the Speaker,
/// belongs to no direct chair discussion, was not handed to a chair by its
/// secretary ([`crate::Handoff`]), and carries no verdict of its own.
///
/// Versions before 0.10 ran configured triggers. A `request` that one wrote
/// (`from` = `trigger::<name>`, see [`is_trigger_address`]) to the committee's
/// `chair` is held too: a trigger is never a person, so its request carries no
/// human authority and must not reach the chair as an order without a verdict.
/// A trigger's `question` or `note` to the chair is not held, and neither is a
/// standing order's run ([`meta::ORDER_RUN`], written only by the server): a
/// person approved the order it runs.
pub fn needs_triage(event: &Event, people: &People) -> bool {
    matches!(event.kind, Kind::Question | Kind::Request)
        && event.thread.is_none()
        && event.from != Address::Speaker
        && !crate::access::authority::authorizes(event)
        // A standing order's run carries the person's approval that
        // enacted the order: it is not judged again.
        && crate::standing_order::OrderRunPayload::of(event).is_none()
        // Neither is an action a person approved: the server wrote its
        // dispatch on that approval.
        && crate::action::ActionDispatchPayload::of(event).is_none()
        && !event.is_chair_discussion()
        // It waits for the chair it was put to, which decides.
        && crate::Handoff::of(event).is_none()
        && (event.to.iter().any(|a| people.is_agent_address(a))
            || is_trigger_request_to_chair(event))
        && !event.meta.contains_key(meta::TRIAGE)
}

/// The sender of a standing order's runs, and of what the triggers of versions
/// before 0.10 wrote: `trigger::<name>`, kept as [`Address::Other`]. It is
/// never a person and never an agent.
pub fn is_trigger_address(address: &Address) -> bool {
    matches!(address, Address::Other(raw) if raw.strip_prefix(TRIGGER_ADDRESS_PREFIX).is_some_and(|name| !name.is_empty()))
}

/// The prefix of [`is_trigger_address`].
pub const TRIGGER_ADDRESS_PREFIX: &str = "trigger::";

fn is_trigger_request_to_chair(event: &Event) -> bool {
    event.kind == Kind::Request
        && is_trigger_address(&event.from)
        && event.to.contains(&Address::Chair)
}

/// How much agent traffic the committee's agent group gets. Set by a Speaker
/// `note` carrying [`meta::OUTPUT_LEVEL`]; the
/// latest one wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputLevel {
    /// Answers only. Cards are posted but not updated until they finish.
    Answers,
    /// Answers plus card updates and triage notes.
    #[default]
    Status,
    /// Everything: also every step and every agent ↔ agent message as thread
    /// replies.
    All,
}

impl OutputLevel {
    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Speaker {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::OUTPUT_LEVEL)?.clone()).ok()
    }
}

/// Who is in charge of a task thread: one session of one agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskOwner {
    /// The agent whose status claimed the thread.
    pub agent: SenatorName,
    /// That agent's bridge's id for the session.
    pub session: String,
}

/// One task thread as [`TaskBoard`] sees it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadSummary {
    /// The root's seq, which is the thread's id.
    pub root: Seq,
    /// `question` or `request`; `note` for a work run.
    pub kind: Kind,
    pub from: Address,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<Address>,
    pub to: Vec<Address>,
    /// The agents among `to`: the senators that are not people.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<SenatorName>,
    /// The status title, else the start of the root's body.
    pub title: String,
    pub state: StatusState,
    /// The seq at which the thread entered `state`.
    pub since: Seq,
    pub since_ts: DateTime<Utc>,
    /// The last seq in the thread.
    pub updated: Seq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<ThreadActivity>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<Step>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<Link>,
    /// The first agent session to claim the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<TaskOwner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub triage: Option<TriageVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalated_to: Option<Name>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover: Option<Name>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Whether any `answer` has been posted in the thread.
    pub answered: bool,
    /// Who wrote the latest (non-provisional) answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<Address>,
    /// Something was said in the thread after the latest answer by someone
    /// other than its author (a follow-up, a correction): the answer does
    /// not settle it any more. A new answer clears it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reopened: bool,
    /// The escalation in force: a hand-off to a person that nobody has
    /// withdrawn and the person has not acted on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation: Option<Escalation>,
    /// The decision the thread waits for from somebody who is no person.
    /// Absent from a server older than the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<Waiting>,
    /// For each person, the latest event in the thread addressed to them
    /// (their `to`) and the latest escalation to them, that they have not
    /// answered by speaking in the thread themselves.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directed: Vec<Directed>,
    /// Person who authorized/approved the root on the Speaker's desk (`meta::DESK_PERSON`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desk_person: Option<Name>,
    /// Execution authorization attached to the root (`meta::EXECUTION_AUTH`),
    /// even one this version does not accept. It records what was written; see
    /// [`ThreadSummary::is_authorized`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_auth: Option<crate::ExecutionAuthPayload>,
    /// Cross-committee origin carried on a forwarded root (`meta::ORIGIN`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<crate::Origin>,
    /// The root was put to a chair ([`Handoff`](crate::Handoff)), who can take it
    /// on without a person's authorization.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub handoff: bool,
    /// Seq of the latest non-provisional `Answer` in the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_seq: Option<Seq>,
    /// First non-empty line of the latest non-provisional `Answer`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_line: Option<String>,
    /// Latest engineering phase badge (`StatusPayload::phase`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Latest delivery artifacts (`StatusPayload::artifacts`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<ArtifactRef>,
    /// Next handoff/verification owner (`StatusPayload::next_owner`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_owner: Option<Address>,
    /// True while awaiting explicit acceptance/archive after delivery.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_acceptance: bool,
    /// Server-projected read-only mirror of a cross-committee downstream thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_downstream: Option<LinkedTaskSummary>,
}

/// Log metadata used by committee-wide readers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadActivity {
    pub last_at: DateTime<Utc>,
    pub last_author: String,
    pub opener: Option<String>,
    pub addressee: Option<String>,
    pub message_count: u64,
    pub other_committee: Option<crate::CommitteeId>,
}

fn other_committee(event: &Event) -> Option<crate::CommitteeId> {
    crate::Origin::of(event)
        .map(|origin| origin.locator)
        .into_iter()
        .chain(crate::locator::intended(event))
        .filter_map(|locator| locator.committee().cloned())
        .find(|committee| committee != &event.committee)
}

fn activity_author(event: &Event) -> String {
    if event.is_chair_discussion()
        && let Some(origin) = crate::Origin::of(event)
    {
        return origin.locator.to_string();
    }
    event
        .on_behalf_of
        .as_ref()
        .unwrap_or(&event.from)
        .to_string()
}

fn is_message(event: &Event) -> bool {
    matches!(
        event.kind,
        Kind::Question | Kind::Request | Kind::Answer | Kind::Note | Kind::Chat
    )
}

/// Longest first line kept for [`Directed::line`], in characters.
pub const DIRECTED_LINE_CHARS: usize = 200;

/// A hand-off to a person that is still in force.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Escalation {
    pub to: Name,
    /// Who made it: the agent (or the Speaker) whose status it was.
    pub by: Address,
    /// The status event that made it.
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    /// Why, as its author wrote it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What `by` was asked itself, if it put that to the person. It is asked again
    /// when it takes this back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed_on: Option<Box<Waiting>>,
}

/// A decision that the chair, the Speaker or an agent still owes a thread. The
/// counterpart of an [`Escalation`] to a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Waiting {
    /// Whom it waits on. An office stays one: whoever holds it decides.
    pub on: Address,
    /// Who asked. It stays the same when the question is passed on.
    pub by: Address,
    /// The status that says so: the latest one, when it was passed on.
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// An event in a task thread addressed to a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Directed {
    pub person: Name,
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    pub from: Address,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<Address>,
    pub kind: Kind,
    /// The event is an escalation to the person (a `status`); `line` is
    /// then its reason.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub escalated: bool,
    /// The first line of the body (the reason, for an escalation).
    pub line: String,
}

/// Why a thread waits on a person ([`ThreadSummary::waits_on_person`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersonWait<'a> {
    /// An escalation to them is in force.
    pub escalation: Option<&'a Escalation>,
    /// The latest event addressed to them that they have not seen.
    pub unread: Option<&'a Directed>,
}

/// Who a thread that [waits](ThreadSummary::waits) waits on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitsOn {
    /// The agents it was addressed to.
    Agents,
    /// A person: it was escalated or parked on them, or they took it over.
    Person,
    /// The chair, the Speaker or an agent, who has something to decide first
    /// ([`ThreadSummary::waiting`]).
    Decision { owner: Address },
    /// Delivered and explicitly marked `awaiting_acceptance`; awaits verification or archive.
    Acceptance { owner: Address },
}

impl ThreadSummary {
    /// The assigned agent, or the root’s addressees before an assignment.
    pub fn agents(&self) -> impl Iterator<Item = &SenatorName> {
        self.agents.iter()
    }

    /// Whether the task was addressed to exactly this agent. Another agent
    /// of the same person does not count.
    pub fn is_for(&self, agent: &SenatorName) -> bool {
        self.agents().any(|a| a == agent)
    }

    /// The person an escalation in force hands the thread to: what every
    /// listing shows as "escalated to". It is the field [`waits`](Self::waits)
    /// reads, so it is gone as soon as the escalation ends (the person acted,
    /// it was withdrawn, the thread was taken over or archived), unlike
    /// [`ThreadSummary::escalated_to`], which only remembers the latest one.
    pub fn escalated_now(&self) -> Option<&Name> {
        self.escalation.as_ref().map(|e| &e.to)
    }

    /// Resolved owner for a pending acceptance handoff: explicit `next_owner`,
    /// else sponsor (`execution_auth`, `desk_person`, `on_behalf_of`, `from`).
    pub fn acceptance_owner(&self) -> Address {
        if let Some(owner) = &self.next_owner {
            return owner.clone();
        }
        if let Some(approver) = self
            .execution_auth
            .as_ref()
            .and_then(crate::access::authority::approver)
        {
            return Address::senior(approver);
        }
        if let Some(person) = &self.desk_person {
            return Address::senior(person);
        }
        self.on_behalf_of
            .clone()
            .unwrap_or_else(|| self.from.clone())
    }

    /// Whether the thread waits on someone, and on whom. This is the one
    /// rule every inbox uses (the `senate inbox` command, the `inbox` tool,
    /// the Speaker's per-agent count, the app's inbox); it is derived and
    /// stores nothing.
    pub fn waits(&self) -> Option<WaitsOn> {
        match self.state {
            StatusState::Archived => None,
            _ if self.escalation.is_some() => Some(WaitsOn::Person),
            _ if let Some(waiting) = &self.waiting => Some(WaitsOn::Decision {
                owner: waiting.on.clone(),
            }),
            StatusState::Suspended => Some(WaitsOn::Person),
            _ if self.awaiting_acceptance => Some(WaitsOn::Acceptance {
                owner: self.acceptance_owner(),
            }),
            StatusState::Processing => Some(WaitsOn::Agents),
            StatusState::Active => (!self.answered || self.reopened).then_some(WaitsOn::Agents),
        }
    }

    /// Whether the thread waits on `person`, and why: this is the person's
    /// rule where [`ThreadSummary::waits`] is an agent's, and it is the one
    /// every reader of a person's inbox uses (`senate inbox`, the app).
    ///
    /// It waits on them when it is not archived and
    ///
    /// - an [escalation](Escalation) to them is in force, whatever they have
    ///   seen: it lasts until they act; or
    /// - the thread holds an event addressed to them (`to` contains them, or
    ///   an escalation to them) with a seq above `seen`, the highest seq of
    ///   it they have seen. An answer or a note the person has not read is
    ///   what their inbox is for, though the thread is settled for agents.
    ///
    /// Something the person said in the thread themselves answers
    /// everything before it ([`ThreadSummary::directed`]).
    pub fn waits_on_person(&self, person: &Name, seen: Seq) -> Option<PersonWait<'_>> {
        if self.state == StatusState::Archived {
            return None;
        }
        let escalation = self.escalation.as_ref().filter(|e| &e.to == person);
        let unread = self
            .directed
            .iter()
            .filter(|d| &d.person == person && d.seq > seen)
            .max_by_key(|d| d.seq);
        (escalation.is_some() || unread.is_some()).then_some(PersonWait { escalation, unread })
    }

    /// What was addressed to `person` in the thread above `seen`, oldest
    /// first.
    pub fn unread_for(&self, person: &Name, seen: Seq) -> Vec<&Directed> {
        let mut out: Vec<&Directed> = self
            .directed
            .iter()
            .filter(|d| &d.person == person && d.seq > seen)
            .collect();
        out.sort_by_key(|d| d.seq);
        out
    }

    /// The latest event in the thread addressed to `person` that they have
    /// not answered by speaking.
    pub fn directed_to(&self, person: &Name) -> Option<&Directed> {
        self.directed
            .iter()
            .filter(|d| &d.person == person)
            .max_by_key(|d| d.seq)
    }

    /// Open (not archived) and waiting on no one: its last word is an
    /// answer.
    pub fn is_settled(&self) -> bool {
        self.state != StatusState::Archived && self.waits().is_none()
    }

    /// Whether an execution authorization this version accepts is attached to
    /// the thread. Prefer this to testing `execution_auth` for presence: a
    /// mode from a later version must not count as authorization.
    ///
    /// This is what was recorded, not whether work may start now. It stays
    /// true after the appointment behind it has ended. For work under an
    /// appointment, ask the engine's `ReadDelegation` before starting. That
    /// gives no permit for work a person approved directly.
    pub fn is_authorized(&self) -> bool {
        self.execution_auth
            .as_ref()
            .is_some_and(crate::access::authority::accepts)
    }

    /// Authorization is separate from reported progress. Completion uses the
    /// usual settled-thread check, including pending acceptance and reopen.
    /// Until then `None` for what a chair decides on: it waits for no person.
    pub fn forwarded_request_state(&self) -> Option<ForwardedRequestState> {
        let authorized_forward =
            self.is_authorized() && matches!(self.kind, Kind::Request | Kind::Question);
        if self.origin.is_none()
            || !((self.from == Address::Speaker && self.kind == Kind::Request)
                || authorized_forward)
        {
            return None;
        }
        if self.is_settled() && self.answered {
            return Some(ForwardedRequestState::Completed);
        }
        if self.state == StatusState::Archived {
            return None;
        }
        if self.is_authorized() {
            return Some(ForwardedRequestState::Authorized);
        }
        (!self.handoff).then_some(ForwardedRequestState::AwaitingAuthorization)
    }

    /// Whether `person` sponsored this task: initiated directly as themselves,
    /// approved it in person on the Speaker's desk (`meta::DESK_PERSON`), or
    /// authorized execution (`meta::EXECUTION_AUTH`, directly or via proxy).
    pub fn is_sponsored_by(&self, person: &Name) -> bool {
        is_root_sponsored_by(
            &self.from,
            self.desk_person.as_ref(),
            self.execution_auth.as_ref(),
            person,
        )
    }

    /// Sort bucket for "My Commissions" / 「委派追踪」 given how far `person`
    /// has seen this thread.
    pub fn commission_bucket(&self, seen: Seq) -> CommissionBucket {
        if self.state == StatusState::Suspended
            || self.escalation.is_some()
            || self.waiting.is_some()
        {
            CommissionBucket::Blocked
        } else if self.awaiting_acceptance && self.state != StatusState::Archived {
            CommissionBucket::PendingAcceptance
        } else if self.answered && !self.reopened && self.state != StatusState::Processing {
            let unread = self
                .answer_seq
                .map_or(self.updated > seen, |seq| seq > seen);
            if unread {
                CommissionBucket::CompletedUnread
            } else {
                CommissionBucket::CompletedRead
            }
        } else {
            CommissionBucket::InProgress
        }
    }
}

fn is_root_sponsored_by(
    from: &Address,
    desk_person: Option<&Name>,
    execution_auth: Option<&crate::ExecutionAuthPayload>,
    person: &Name,
) -> bool {
    person_of(from).as_ref() == Some(person)
        || desk_person == Some(person)
        || execution_auth.and_then(crate::access::authority::approver) == Some(person)
}

/// The person who chose to send `event` from the Speaker's desk.
pub(crate) fn desk_person(event: &Event) -> Option<Name> {
    event
        .meta
        .get(meta::DESK_PERSON)
        .and_then(Value::as_str)
        .and_then(|raw| Name::new(raw).ok())
}

/// Characters of the root's body used as a title when the task has none.
pub const UNTITLED_CHARS: usize = 40;

/// Folds the log into the committee's task threads. Like the brief builder,
/// [`TaskBoard::observe`] ignores an event at or below the last one it saw.
#[derive(Debug, Clone, Default)]
pub struct TaskBoard {
    head: Seq,
    // Boxed: a map leaves up to half of its slots empty.
    threads: BTreeMap<Seq, Box<ThreadSummary>>,
    discussions: BTreeMap<Seq, Box<ThreadSummary>>,
    delivered_targets: BTreeMap<Seq, (crate::CommitteeId, Seq)>,
    include_discussions: bool,
    output_level: OutputLevel,
    /// Who the Senate's people are: a `senator::` address that is not one
    /// of them is an agent's.
    people: People,
    /// Per-recipient obligations of each task thread, by root.
    obligations: BTreeMap<Seq, ThreadObligations>,
    /// The latest explicit seat change of each agent on the committee.
    seat_changes: BTreeMap<SenatorName, (Seq, DateTime<Utc>, crate::CommitteeSeatAction)>,
    /// Whose word ends a wait on `chair`, and who has what is `offered`.
    chair: crate::ChairFold,
    /// Requests that the command chain put to the chair, until one deals with
    /// them. Whoever is appointed has them, whom the root names or not.
    offered: BTreeSet<Seq>,
}

/// Something an event says to a person: what `senate inbox --follow` prints and the
/// desktop notification announces. The same rule as
/// [`ThreadSummary::directed`] uses, for one event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attention {
    /// An escalation to the person (a `status`): `text` is its reason.
    pub escalated: bool,
    /// The event's body, or an escalation's reason.
    pub text: String,
}

/// Whether `event` is addressed to `person` in a way that is news for them:
/// not written by them, not a provisional answer, and either an escalation
/// to them or a message naming them in `to`, including a notice on a
/// committee seat change. What is put to the Speaker is an agent's docket.
pub fn attention(event: &Event, person: &Name) -> Option<Attention> {
    if person_of(&event.from).as_ref() == Some(person) || is_provisional(event) {
        return None;
    }
    if event.kind == Kind::Status {
        let status = StatusPayload::of(event)?;
        return (status.escalated_to.as_ref() == Some(person)
            && status.takeover.is_none()
            && status.state != StatusState::Archived)
            .then(|| Attention {
                escalated: true,
                text: status.reason.unwrap_or_default(),
            });
    }
    let kinds = matches!(
        event.kind,
        Kind::Answer | Kind::Question | Kind::Request | Kind::Note | Kind::Chat | Kind::Decision
    ) || (event.kind == Kind::Presence
        && !event.body.is_empty()
        && crate::CommitteeSeatChange::of(event).is_some());
    (kinds
        && event
            .to
            .iter()
            .any(|a| person_of(a).as_ref() == Some(person)))
    .then(|| Attention {
        escalated: false,
        text: event.body.clone(),
    })
}

/// Whether its author says something by `event`, so that a question put to them
/// before is dealt with: no chat, no guess, no record of the office's, and not how
/// far an agent is with the work.
pub(crate) fn speaks(event: &Event, people: &People) -> bool {
    let reports = |status: StatusPayload| {
        status.state != StatusState::Archived
            && status.escalated_to.is_none()
            && status.waiting_on.is_none()
    };
    event.kind != Kind::Chat
        && !(people.is_agent_address(&event.from) && StatusPayload::of(event).is_some_and(reports))
        && !is_provisional(event)
        && TriagePayload::of(event).is_none()
        && !event.meta.contains_key(meta::DESK_OUTCOME)
}

/// Whether whoever asked what `event` ends has to be told by it, because the work
/// goes on. A request names whom it puts to work, and a status that does more than
/// report leaves nothing to go on with, or the question to somebody else.
#[cfg(feature = "memory")]
pub(crate) fn tells(event: &crate::NewEvent) -> bool {
    let reports = |status: StatusPayload| {
        status.state != StatusState::Archived
            && status.takeover.is_none()
            && !status.withdraw
            && status.escalated_to.is_none()
            && status.waiting_on.is_none()
    };
    match event.kind {
        Kind::Request => false,
        Kind::Status => {
            !event.meta.contains_key(meta::THREAD_ASSIGNEE)
                && StatusPayload::of_new(event).is_some_and(reports)
        }
        _ => true,
    }
}

/// Whether it is the word of the Speaker's office: written as the office or, as the
/// server noted, by its holder ([`meta::FOR_OFFICE`]).
pub(crate) fn by_speaker(event: &Event) -> bool {
    let noted = event.meta.get(meta::FOR_OFFICE);
    event.from == Address::Speaker || noted.is_some_and(|office| office == "speaker")
}

/// The handle an address names, when it names a senator: compared with a
/// person's handle, it says whether the address is that person.
fn person_of(address: &Address) -> Option<Name> {
    address.as_senator().map(|p| p.name().clone())
}

/// What the author of `event` had seen of its thread when they wrote it
/// ([`meta::SEEN`]), or `None` when it carries no such number. Clamped to
/// the event's own seq: nobody has seen beyond their own words.
pub fn seen_by_author(event: &Event) -> Option<Seq> {
    let seen = event.meta.get(meta::SEEN)?.as_u64()?;
    Some(Seq(seen.min(event.seq.0)))
}

/// Record `event` as the latest one addressed to `person`.
/// An explicit mailbox assignment. The server owns the metadata key.
pub fn mailbox_assignee(event: &Event) -> Option<Address> {
    if event.kind != Kind::Status || event.thread.is_none() {
        return None;
    }
    serde_json::from_value(event.meta.get(meta::THREAD_ASSIGNEE)?.clone()).ok()
}

/// A bounded, single-line summary of a message body.
pub fn summarize_line(text: &str) -> String {
    let first = text.lines().map(str::trim).find(|l| !l.is_empty());
    let mut line: String = first
        .unwrap_or_default()
        .chars()
        .take(DIRECTED_LINE_CHARS)
        .collect();
    if first.is_some_and(|l| l.chars().count() > DIRECTED_LINE_CHARS) {
        line.push('…');
    }
    line
}

fn note_directed(
    thread: &mut ThreadSummary,
    event: &Event,
    person: &Name,
    escalated: bool,
    text: &str,
) {
    let line = summarize_line(text);
    thread
        .directed
        .retain(|d| !(&d.person == person && d.escalated == escalated));
    // Most threads have one or two, and a grown Vec has room for four.
    thread.directed.reserve_exact(1);
    thread.directed.push(Directed {
        person: person.clone(),
        seq: event.seq,
        ts: event.ts,
        from: event.from.clone(),
        on_behalf_of: event.on_behalf_of.clone(),
        kind: event.kind.clone(),
        escalated,
        line,
    });
}

pub(crate) fn untitled(body: &str) -> String {
    let line = body.lines().next().unwrap_or_default().trim();
    let mut out: String = line.chars().take(UNTITLED_CHARS).collect();
    if line.chars().count() > UNTITLED_CHARS {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests;
