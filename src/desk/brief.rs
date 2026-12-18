//! The committee brief: a short page of the committee's stable facts, given
//! to a session when it starts and readable at any time.
//!
//! Everything here is derived from the log by [`BriefBuilder`], so the brief
//! is rebuilt from any prefix of the log and never stored. The one part a
//! model writes, the "top three things" header, is itself a log event: the
//! latest `note` from the Speaker carrying [`meta::BRIEF_TOP`].
//!
//! A builder folds events in `seq` order; [`BriefBuilder::observe`] ignores
//! an event at or below the last one it saw, so a holder can feed it a page
//! that overlaps what it already read.
//!
//! A [`Brief`] holds structured facts. Consumers choose their presentation.

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::address::Address;
use crate::agenda::MAX_BRIEF_AGENDAS;
use crate::continuity::{
    AgentPresence, CheckpointPayload, CheckpointTrigger, PresenceBoard, PresenceState,
};
use crate::duty::DutyFold;
use crate::event::{BindingAction, Event, Kind, Refs, StatusState, meta};
use crate::governance::GovernanceFold;
use crate::ids::{CommitteeId, EventId, Seq};
use crate::locator::{Locator, intended};
use crate::memory::{Digest, MAX_BRIEF_POINTS, MemoryFold, MemoryPoint};
use crate::senator::SenatorName;
use crate::standing_order::OrderScope;
use crate::task::StatusPayload;

/// Most recent decisions kept (in seq order).
pub const MAX_DECISIONS: usize = 30;
/// Most recent open questions kept (in seq order).
pub const MAX_OPEN_QUESTIONS: usize = 10;
/// The Speaker's note that a question's seat is gone ([`meta::SEAT_REMOVED`]):
/// it closes the question.
pub fn is_seat_removed(event: &Event) -> bool {
    event.kind == Kind::Note
        && event.from == Address::Speaker
        && event.meta.contains_key(meta::SEAT_REMOVED)
}

/// The seat an in-thread message hands its thread to ([`meta::HANDED_TO`]).
pub fn handed_to(event: &Event) -> Option<SenatorName> {
    event
        .meta
        .get(meta::HANDED_TO)
        .and_then(serde_json::Value::as_str)
        .and_then(|s| s.strip_prefix("senator::").unwrap_or(s).parse().ok())
}

/// Characters of an open question's body kept in the brief.
pub const QUESTION_CHARS: usize = 200;
/// Maximum number of distinct DECISIONS excerpts shown before a decision
/// is recorded.
pub const MAX_DECISION_NOTES: usize = 3;
/// Characters of each agent's DECISIONS notes kept in the brief.
pub const DECISION_NOTE_CHARS: usize = 800;
/// Open v1 proposals the brief lists by title.
pub const MAX_BRIEF_PROPOSALS: usize = 10;
/// Characters of an agenda's first body line kept in the brief.
pub const AGENDA_SUMMARY_CHARS: usize = 200;

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Brief {
    pub committee: CommitteeId,
    /// The last seq folded in. `Seq::ZERO` for an empty log.
    pub head: Seq,
    /// The Speaker's "top three things right now", if it has written one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top: Option<BriefTop>,
    /// Decisions in force (not superseded), oldest first, the latest
    /// [`MAX_DECISIONS`].
    #[serde(default)]
    pub decisions: Vec<BriefDecision>,
    /// While no decision is recorded: what agents wrote down as decided in
    /// their latest checkpoints (their `DECISIONS.md`), newest first, with
    /// repeated text omitted. At most [`MAX_DECISION_NOTES`]. An agent's own
    /// record, confirmed by no one; empty once the log holds a decision.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_notes: Vec<BriefDecisionNotes>,
    /// Question roots with no answer yet, oldest first, the latest
    /// [`MAX_OPEN_QUESTIONS`]; bodies cut to [`QUESTION_CHARS`].
    #[serde(default)]
    pub open_questions: Vec<BriefQuestion>,
    /// Groups bound to the committee, in the order they were bound.
    #[serde(default)]
    pub groups: Vec<BriefGroup>,
    /// The latest checkpoint of each agent still seated, oldest first.
    /// One person's agents each have their own.
    #[serde(default)]
    pub checkpoints: Vec<BriefCheckpoint>,
    /// Each agent's presence, by path. Folded from the server's `presence`
    /// events; the server's own brief replaces `lag` with how far behind
    /// each bridge is now.
    #[serde(default)]
    pub presence: Vec<AgentPresence>,
    /// Senators and guests who have written to the log, most recent first.
    #[serde(default)]
    pub participants: Vec<BriefParticipant>,
    /// What the committee knows: the latest [`MAX_BRIEF_POINTS`] memory
    /// points in force, oldest first ([`crate::memory`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<MemoryPoint>,
    /// The Speaker's latest digest of the discussion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<Digest>,
    /// Active agendas, most recently set first, at most
    /// [`MAX_BRIEF_AGENDAS`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agendas: Vec<BriefAgenda>,
    /// Open v1 proposals, newest first, at most [`MAX_BRIEF_PROPOSALS`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proposals: Vec<BriefProposal>,
    /// How many v1 proposals are open ([`Brief::proposals`] may list fewer).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub open_proposals: usize,
    /// Active standing orders, by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub orders: Vec<BriefOrder>,
}

/// An active agenda in the brief.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefAgenda {
    pub name: crate::ids::Name,
    pub title: String,
    pub seq: Seq,
    pub updated_at: DateTime<Utc>,
    /// The body's first line, cut to [`AGENDA_SUMMARY_CHARS`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

/// An open proposal in the brief.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefProposal {
    pub seq: Seq,
    pub title: String,
    /// `decision`, `agenda` or `standing_order`.
    pub effect: String,
    pub author: Address,
    pub revision_count: u32,
}

/// An active standing order in the brief.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefOrder {
    pub name: crate::ids::Name,
    pub title: String,
    pub revision: u64,
    pub scope: OrderScope,
    /// `cron` and time zone, when it runs on a schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Whether outside systems deliver it items.
    #[serde(default)]
    pub intake: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefTop {
    pub seq: Seq,
    /// The event's id, which names it across logs and epochs. Absent from
    /// a server from before it was given (0.14.1 and older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<EventId>,
    pub ts: DateTime<Utc>,
    /// The log `seq` covered when this summary was drafted, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<Seq>,
    /// True when newer committee decisions exist past this summary's coverage.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefDecision {
    pub seq: Seq,
    /// The event's id, which names it across logs and epochs. Absent from
    /// a server from before it was given (0.14.1 and older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<EventId>,
    pub ts: DateTime<Utc>,
    /// Who decided: `on_behalf_of` when the Speaker recorded it for someone,
    /// else `from`.
    pub by: Address,
    pub body: String,
}

/// An agent's `DECISIONS.md` as its latest checkpoint carried it, cut to
/// [`DECISION_NOTE_CHARS`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefDecisionNotes {
    /// The checkpoint it is from.
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    pub agent: SenatorName,
    pub notes: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefQuestion {
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    /// The asker: `on_behalf_of` when relayed, else `from`.
    pub from: Address,
    #[serde(default)]
    pub to: Vec<Address>,
    /// The seat it was meant for when that is outside this committee's own
    /// agents ([`meta::INTENDED`]): a seat a child Senate declares.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intended: Option<Locator>,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BriefGroup {
    pub platform: String,
    pub group_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefCheckpoint {
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    /// The agent whose checkpoint it is.
    pub agent: SenatorName,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs: Option<Refs>,
    /// From the [`CheckpointPayload`], when the event carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pushed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<CheckpointTrigger>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BriefParticipant {
    pub address: Address,
    pub last_seq: Seq,
    pub last_ts: DateTime<Utc>,
}

/// Folds a committee's log, in seq order, into a [`Brief`].
#[derive(Debug, Clone)]
pub struct BriefBuilder {
    committee: CommitteeId,
    head: Seq,
    /// Every decision seen, by seq; superseded ones are removed.
    decisions: BTreeMap<Seq, BriefDecision>,
    /// Supersessions that named a decision not yet seen (or never stored).
    superseded: Vec<Seq>,
    /// Question roots not yet answered, by seq.
    open: BTreeMap<Seq, BriefQuestion>,
    /// Question roots whose thread was archived unanswered, by seq.
    archived: BTreeMap<Seq, BriefQuestion>,
    groups: Vec<BriefGroup>,
    checkpoints: HashMap<SenatorName, BriefCheckpoint>,
    /// Uncut DECISIONS notes of each agent's latest checkpoint, so a copy
    /// of an earlier note cannot crowd out new text before deduplication.
    decision_notes: HashMap<SenatorName, BriefDecisionNotes>,
    presence: PresenceBoard,
    duties: DutyFold,
    participants: HashMap<Address, (Seq, DateTime<Utc>)>,
    memory: MemoryFold,
    governance: GovernanceFold,
}

impl BriefBuilder {
    pub fn new(committee: CommitteeId) -> Self {
        Self {
            committee,
            head: Seq::ZERO,
            decisions: BTreeMap::new(),
            superseded: Vec::new(),
            open: BTreeMap::new(),
            archived: BTreeMap::new(),
            groups: Vec::new(),
            checkpoints: HashMap::new(),
            decision_notes: HashMap::new(),
            presence: PresenceBoard::new(),
            duties: DutyFold::new(),
            participants: HashMap::new(),
            memory: MemoryFold::new(),
            governance: GovernanceFold::new(),
        }
    }

    /// Proposals, agendas and standing orders folded so far.
    pub fn governance(&self) -> &GovernanceFold {
        &self.governance
    }

    pub fn committee(&self) -> &CommitteeId {
        &self.committee
    }

    /// The last seq folded in.
    pub fn head(&self) -> Seq {
        self.head
    }

    /// Fold one event. Events of another committee, and events at or below
    /// [`Self::head`], are ignored.
    pub fn observe(&mut self, event: &Event) {
        if event.committee != self.committee || event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        self.presence.observe(event);
        self.duties.observe(event);
        self.governance.observe(event);
        // Simulated traffic (`senate chat send`) is a test of the Speaker,
        // never work: no decision, question or participant of it is kept.
        // A group it bound is bound all the same.
        if event.is_simulated() && event.kind != Kind::Binding {
            return;
        }
        self.memory.observe(event);

        if matches!(event.from, Address::Senator(_) | Address::Guest(_)) {
            self.participants
                .insert(event.from.clone(), (event.seq, event.ts));
        }
        if let Some(root) = event.thread
            && (event.kind == Kind::Answer || is_seat_removed(event))
        {
            self.open.remove(&root);
            self.archived.remove(&root);
        }
        // An archived thread waits on no one, as on the task board: a
        // notice whose prompt was settled, a question its asker closed. A
        // later status that is not archived opens it again.
        if let Some(root) = event.thread
            && event.kind == Kind::Status
            && let Some(status) = StatusPayload::of(event)
        {
            if status.state == StatusState::Archived {
                if let Some(question) = self.open.remove(&root) {
                    self.archived.insert(root, question);
                }
            } else if let Some(question) = self.archived.remove(&root) {
                self.open.insert(root, question);
            }
        }
        // Handed to the seat that replaced the one it was put to: that seat
        // answers it now.
        if let Some(root) = event.thread
            && let Some(seat) = handed_to(event)
            && let Some(question) = self.open.get_mut(&root)
        {
            let seat = Address::senator(&seat);
            if !question.to.contains(&seat) {
                question.to.push(seat);
            }
        }

        match &event.kind {
            Kind::Decision => {
                for old in supersedes(event) {
                    if self.decisions.remove(&old).is_none() {
                        self.superseded.push(old);
                    }
                }
                if !self.superseded.contains(&event.seq) {
                    self.decisions.insert(
                        event.seq,
                        BriefDecision {
                            seq: event.seq,
                            id: Some(event.id.clone()),
                            ts: event.ts,
                            by: principal(event),
                            body: event.body.clone(),
                        },
                    );
                }
            }
            Kind::Question if event.thread.is_none() => {
                self.open.insert(
                    event.seq,
                    BriefQuestion {
                        seq: event.seq,
                        ts: event.ts,
                        from: principal(event),
                        to: event.to.clone(),
                        intended: intended(event),
                        body: cut(&event.body, QUESTION_CHARS),
                    },
                );
            }
            // A checkpoint is an agent's (the server takes it from no one
            // else); one that is not from a senator is not kept.
            Kind::Checkpoint => {
                if let Some(agent) = event.from.as_senator() {
                    let payload = CheckpointPayload::of(event);
                    // Its latest checkpoint is what counts: one without
                    // the notes takes the earlier ones away.
                    let notes = payload
                        .as_ref()
                        .and_then(|p| p.files.decisions.as_deref())
                        .map(str::trim)
                        .filter(|notes| !notes.is_empty());
                    match notes {
                        // The same text again (a commit-triggered
                        // checkpoint repeating it) keeps the seq and time
                        // it was written at: notes are dated by when they
                        // last changed, not by the latest checkpoint.
                        Some(notes)
                            if self
                                .decision_notes
                                .get(agent)
                                .is_some_and(|n| n.notes == notes) => {}
                        Some(notes) => {
                            self.decision_notes.insert(
                                agent.clone(),
                                BriefDecisionNotes {
                                    seq: event.seq,
                                    ts: event.ts,
                                    agent: agent.clone(),
                                    notes: notes.to_owned(),
                                },
                            );
                        }
                        None => {
                            self.decision_notes.remove(agent);
                        }
                    }
                    self.checkpoints.insert(
                        agent.clone(),
                        BriefCheckpoint {
                            seq: event.seq,
                            ts: event.ts,
                            agent: agent.clone(),
                            body: event.body.clone(),
                            refs: event.refs.clone(),
                            branch: payload.as_ref().map(|p| p.branch.clone()),
                            commit: payload.as_ref().map(|p| p.commit.clone()),
                            pushed: payload.as_ref().map(|p| p.pushed),
                            trigger: payload.as_ref().map(|p| p.trigger),
                        },
                    );
                }
            }
            Kind::Binding if event.from == Address::Speaker => {
                if let Some(b) = event.binding() {
                    self.groups
                        .retain(|g| !(g.platform == b.platform && g.group_id == b.group_id));
                    if b.action == BindingAction::Bind {
                        self.groups.push(BriefGroup {
                            platform: b.platform,
                            group_id: b.group_id,
                            group_name: b.group_name,
                        });
                    }
                }
            }
            _ => {}
        }
    }

    /// Every question root still open, oldest first (the brief keeps only
    /// the latest [`MAX_OPEN_QUESTIONS`]).
    pub fn open_questions(&self) -> impl Iterator<Item = &BriefQuestion> {
        self.open.values()
    }

    /// Whether the log unseated `agent` from this committee (and has not
    /// seated it again since).
    pub fn is_unseated(&self, agent: &SenatorName) -> bool {
        self.presence.seats().is_unseated(agent)
    }

    /// The committee's memory, folded with the rest.
    pub fn memory(&self) -> &MemoryFold {
        &self.memory
    }

    /// The last checkpoint of each agent, including those since unseated.
    pub fn latest_checkpoints(&self) -> impl Iterator<Item = &BriefCheckpoint> {
        self.checkpoints.values()
    }

    fn decision_excerpts(&self) -> Vec<BriefDecisionNotes> {
        let mut candidates: Vec<_> = self
            .decision_notes
            .values()
            .filter(|n| !self.is_unseated(&n.agent))
            .collect();
        // Once an explicitly active (Online / Idle / Disconnected) seat has
        // decision notes, drop stale notes left behind by absent historical
        // workers. A sleeping committee (or one with no live presence yet)
        // keeps its latest notes for cold return.
        let is_live = |agent: &SenatorName| {
            self.presence
                .get(agent)
                .is_some_and(|p| p.state != PresenceState::Absent)
        };
        let is_absent = |agent: &SenatorName| {
            self.presence
                .get(agent)
                .is_some_and(|p| p.state == PresenceState::Absent)
        };
        if candidates.iter().any(|n| is_live(&n.agent)) {
            candidates.retain(|n| !is_absent(&n.agent));
        }
        candidates.sort_by_key(|n| std::cmp::Reverse(n.seq));

        let mut excerpts = Vec::new();
        let mut seen = HashSet::new();
        for candidate in candidates {
            let lines: Vec<_> = candidate
                .notes
                .lines()
                .filter(|line| !line.trim().is_empty())
                .collect();
            let mut excerpt = String::new();
            let mut shown = Vec::new();
            let mut has_content = false;
            let mut skipped_content = false;
            // Compare each line with its indented continuation. Two list
            // items may share a sub-bullet and still describe different decisions.
            for block in lines.chunk_by(|_, next| next.starts_with([' ', '\t'])) {
                let text = block.join("\n");
                let key = one_line(&text);
                let heading =
                    block[0].starts_with('#') && block[0].trim_start_matches('#').starts_with(' ');
                let content = !heading || block.len() > 1;
                if seen.contains(&key) {
                    skipped_content |= content;
                    continue;
                }
                if !excerpt.is_empty() {
                    excerpt.push('\n');
                }
                excerpt.push_str(&text);
                shown.push(key);
                has_content |= content;
                if excerpt.chars().count() >= DECISION_NOTE_CHARS {
                    break;
                }
            }
            // A differently titled copy should not use a slot for its title
            // alone. A note originally written as a heading can still count.
            if !excerpt.is_empty() && (has_content || !skipped_content) {
                seen.extend(shown);
                excerpts.push(BriefDecisionNotes {
                    seq: candidate.seq,
                    ts: candidate.ts,
                    agent: candidate.agent.clone(),
                    notes: cut(&excerpt, DECISION_NOTE_CHARS),
                });
                if excerpts.len() == MAX_DECISION_NOTES {
                    break;
                }
            }
        }
        excerpts
    }

    pub fn brief(&self) -> Brief {
        let decisions = last_n(self.decisions.values(), MAX_DECISIONS);
        let open_questions = last_n(self.open.values(), MAX_OPEN_QUESTIONS);
        let mut checkpoints: Vec<_> = self
            .latest_checkpoints()
            .filter(|c| !self.is_unseated(&c.agent))
            .cloned()
            .collect();
        checkpoints.sort_by_key(|c| c.seq);
        let mut participants: Vec<BriefParticipant> = self
            .participants
            .iter()
            .map(|(address, (seq, ts))| BriefParticipant {
                address: address.clone(),
                last_seq: *seq,
                last_ts: *ts,
            })
            .collect();
        participants.sort_by_key(|p| std::cmp::Reverse(p.last_seq));
        // A recorded decision is the committee's; until there is one, what
        // its agents noted as decided is the nearest thing to read.
        let decision_notes = if decisions.is_empty() {
            self.decision_excerpts()
        } else {
            Vec::new()
        };
        let latest_decision_seq = decisions.last().map_or(Seq::ZERO, |d| d.seq);
        Brief {
            committee: self.committee.clone(),
            head: self.head,
            decision_notes,
            top: self.memory.focus().map(|p| {
                let covered = p.through.unwrap_or(p.seq);
                BriefTop {
                    seq: p.seq,
                    id: p.id.clone(),
                    ts: p.ts,
                    through: p.through,
                    stale: !p.by_person() && latest_decision_seq > covered,
                    body: p.text.clone(),
                }
            }),
            decisions,
            open_questions,
            groups: self.groups.clone(),
            checkpoints,
            presence: self
                .presence
                .agents()
                .into_iter()
                .map(|mut p| {
                    p.duty = self.duties.duty(&p.agent).map(str::to_owned);
                    p
                })
                .collect(),
            participants,
            memory: last_n(self.memory.facts(), MAX_BRIEF_POINTS),
            digest: self.memory.latest_digest().cloned(),
            agendas: self
                .governance
                .agendas()
                .active()
                .into_iter()
                .take(MAX_BRIEF_AGENDAS)
                .map(|a| BriefAgenda {
                    name: a.name.clone(),
                    title: a.title.clone(),
                    seq: a.seq,
                    updated_at: a.updated_at,
                    summary: a
                        .body
                        .lines()
                        .map(str::trim)
                        .find(|l| !l.is_empty())
                        .map(|l| cut(l, AGENDA_SUMMARY_CHARS))
                        .unwrap_or_default(),
                })
                .collect(),
            proposals: self
                .governance
                .proposals()
                .open()
                .rev()
                .filter(|p| !p.legacy)
                .take(MAX_BRIEF_PROPOSALS)
                .map(|p| BriefProposal {
                    seq: p.root_seq,
                    title: p.title.clone(),
                    effect: p.effect.kind().to_owned(),
                    author: p.author.clone(),
                    revision_count: p.revision_count,
                })
                .collect(),
            open_proposals: self
                .governance
                .proposals()
                .open()
                .filter(|p| !p.legacy)
                .count(),
            orders: self
                .governance
                .orders()
                .active()
                .map(|o| BriefOrder {
                    name: o.spec.name.clone(),
                    title: o.spec.title.clone(),
                    revision: o.revision,
                    scope: o.spec.scope.clone(),
                    schedule: o.spec.schedule.as_ref().map(|s| match &s.tz {
                        Some(tz) => format!("{} {tz}", s.cron),
                        None => format!("{} UTC", s.cron),
                    }),
                    intake: o.spec.intake.is_some(),
                })
                .collect(),
        }
    }
}

impl Brief {
    /// Build from a whole log (or any prefix of it) in one go.
    pub fn from_events<'a>(
        committee: CommitteeId,
        events: impl IntoIterator<Item = &'a Event>,
    ) -> Self {
        let mut builder = BriefBuilder::new(committee);
        for event in events {
            builder.observe(event);
        }
        builder.brief()
    }
}

/// Whose event it is: the `on_behalf_of` when set, else `from`.
fn principal(event: &Event) -> Address {
    event
        .on_behalf_of
        .clone()
        .unwrap_or_else(|| event.from.clone())
}

/// `meta.supersedes` of a decision: one seq or a list of seqs.
fn supersedes(event: &Event) -> Vec<Seq> {
    match event.meta.get(meta::SUPERSEDES) {
        Some(serde_json::Value::Number(n)) => n.as_u64().map(Seq).into_iter().collect(),
        Some(serde_json::Value::Array(items)) => {
            items.iter().filter_map(|v| v.as_u64().map(Seq)).collect()
        }
        _ => Vec::new(),
    }
}

fn last_n<'a, T: Clone + 'a>(items: impl DoubleEndedIterator<Item = &'a T>, n: usize) -> Vec<T> {
    let mut out: Vec<T> = items.rev().take(n).cloned().collect();
    out.reverse();
    out
}

fn cut(s: &str, max_chars: usize) -> String {
    match s.char_indices().nth(max_chars) {
        None => s.to_string(),
        Some((i, _)) => format!("{}…", &s[..i]),
    }
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests;
