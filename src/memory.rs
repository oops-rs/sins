//! A committee's memory: what its discussion established, distilled into
//! short points, and the digests that summarise it.
//!
//! Everything here is a fold over the log. The log is the one source of
//! truth; [`MemoryFold`] (with its search index) is rebuilt from any prefix
//! of it and never stored.
//!
//! # Events
//!
//! All of them are `note`s, never pushed (`to` is empty):
//!
//! - **A digest** ([`meta::DIGEST`], a [`DigestPayload`]): the Speaker's
//!   summary of the discussion in a window of the log, at most
//!   [`MAX_DIGEST_POINTS`] one-line points, each citing the seqs it came
//!   from. The body is the points written out for people.
//! - **A memory point** ([`meta::MEMORY`], [`MemoryPayload::Point`]): one
//!   fact worth keeping, from the Speaker. Its identity is its own seq. It
//!   cites the seqs it came from (`refs`) and names the points it replaces
//!   (`supersedes`). The body is the point.
//! - **Current focus** ([`meta::BRIEF_TOP`]): the Speaker's multiline focus
//!   note. Like a discussion digest, it is searchable and editable by seq.
//!   Each new summary supersedes the preceding summary of its own kind.
//! - **A correction** ([`MemoryPayload::Correct`]): a person's new wording of
//!   a point. It is a point itself, and it supersedes its target.
//! - **A deletion** ([`MemoryPayload::Delete`]): a person retracts points.
//!
//! Who may write which is the server's rule (the Speaker writes points; a
//! person, or the Speaker on a person's behalf, corrects and deletes); the
//! fold also ignores a point that is not from the Speaker, and a correction
//! or deletion from a guest.
//!
//! # Search
//!
//! The index is terms to points: lowercase words of letters and digits, and
//! character bigrams of CJK text, so Chinese needs no spaces. A query is
//! split the same way; a point matches by how many of the query's terms it
//! has, ties going to the newer point. Points are few (distilled), so an
//! in-memory index is the whole of it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::event::{Event, Kind, meta};
use crate::ids::{EventId, Seq};

/// At most this many discussion/activity events one digest batch covers.
pub const DIGEST_WINDOW: usize = 200;
/// At most this many points in a digest.
pub const MAX_DIGEST_POINTS: usize = 7;
/// At most this many new memory points distilled from one digest batch.
pub const MAX_NEW_POINTS: usize = 7;
/// Characters of one digest or memory point kept.
pub const POINT_CHARS: usize = 200;
/// Memory points in force shown in the brief ("What we know").
pub const MAX_BRIEF_POINTS: usize = 15;

/// Why a digest was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DigestTrigger {
    /// The committee's daily time came.
    Daily,
    /// A busy stretch of discussion went quiet.
    Quiet,
}

impl DigestTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Daily => "daily",
            Self::Quiet => "quiet",
        }
    }
}

/// One line of a digest, with the seqs it came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestPoint {
    pub text: String,
    #[serde(default)]
    pub refs: Vec<Seq>,
}

/// `meta.digest` on the Speaker's digest `note`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestPayload {
    pub trigger: DigestTrigger,
    /// The first seq of the window it covers.
    pub from: Seq,
    /// The last seq of discussion it covers. The next digest covers only
    /// what came after.
    pub through: Seq,
    pub points: Vec<DigestPoint>,
}

impl DigestPayload {
    /// The payload of a digest note: from the Speaker, carrying
    /// [`meta::DIGEST`].
    pub fn of(event: &Event) -> Option<Self> {
        if event.kind != Kind::Note || event.from != Address::Speaker {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::DIGEST)?.clone()).ok()
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// A digest as the log holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest {
    pub seq: Seq,
    /// The event's id, which names it across logs and epochs. Absent from
    /// a server from before it was given (0.14.1 and older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<EventId>,
    pub ts: DateTime<Utc>,
    #[serde(flatten)]
    pub payload: DigestPayload,
}

/// `meta.memory` on a memory `note`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum MemoryPayload {
    /// A point distilled by the Speaker; the body is its text.
    Point {
        #[serde(default)]
        refs: Vec<Seq>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        supersedes: Vec<Seq>,
        /// The digest it was distilled with.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<Seq>,
    },
    /// A person's correction of `target`; the body is the corrected text.
    Correct {
        target: Seq,
        #[serde(default)]
        refs: Vec<Seq>,
    },
    /// A person's deletion of points.
    Delete { targets: Vec<Seq> },
}

impl MemoryPayload {
    pub fn of(event: &Event) -> Option<Self> {
        if event.kind != Kind::Note {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::MEMORY)?.clone()).ok()
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Who may write this: a point is the Speaker's alone; a correction or
    /// deletion is a person's (written by them, or by the Speaker on their
    /// behalf). Whether a senator is a person is the roster's to say, so
    /// this answers for the shape only; the server checks the person.
    pub fn by_person(&self) -> bool {
        !matches!(self, Self::Point { .. })
    }
}

/// One memory point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryPoint {
    pub seq: Seq,
    /// The event's id, which names it across logs and epochs. Absent from
    /// a server from before it was given (0.14.1 and older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<EventId>,
    pub ts: DateTime<Utc>,
    pub text: String,
    /// The seqs it came from.
    #[serde(default)]
    pub refs: Vec<Seq>,
    /// The points it replaced.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<Seq>,
    /// Who wrote it: the Speaker, or the person who corrected it.
    pub by: Address,
    /// What it is: a fact, the current focus, or a digest. Absent from a
    /// server from before it was given (0.14.1 and older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<PointKind>,
    /// For [`PointKind::Focus`]: the log `seq` covered when it was drafted,
    /// when recorded (`meta.brief_top_through`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<Seq>,
}

/// What a [`MemoryPoint`] is. A correction is of the kind it corrects
/// while that is in force; otherwise a fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointKind {
    /// A fact the committee knows ([`MemoryPayload::Point`]).
    Fact,
    /// The Speaker's current focus ([`meta::BRIEF_TOP`]).
    Focus,
    /// A digest of the discussion ([`meta::DIGEST`]).
    Digest,
}

impl MemoryPoint {
    /// A person wrote this point (a correction). Only a person may replace
    /// it.
    pub fn by_person(&self) -> bool {
        self.by != Address::Speaker
    }
}

/// How a point stopped being in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Retired {
    /// Replaced by the point at this seq.
    Superseded(Seq),
    /// Deleted by a person, by the event at this seq.
    Deleted(Seq),
}

/// A search result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryHit {
    #[serde(flatten)]
    pub point: MemoryPoint,
    /// Set when the point is no longer in force.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired: Option<Retired>,
}

/// Folds a committee's memory events, in seq order, into its points in force,
/// their history, the latest digest, and a search index.
#[derive(Debug, Clone, Default)]
pub struct MemoryFold {
    head: Seq,
    points: BTreeMap<Seq, MemoryPoint>,
    retired: BTreeMap<Seq, Retired>,
    last_human_edit: Seq,
    /// Every ref of a point a person deleted: a new point citing one of
    /// these would bring the deleted point back.
    deleted_refs: BTreeSet<Seq>,
    /// Current focus note or its correction. Retirement lives in `retired`.
    focus: Option<Seq>,
    digest: Option<Digest>,
    /// The `through` of every digest, highest last.
    through: Seq,
    checkpoint: Option<(Seq, DigestTrigger)>,
    index: HashMap<String, Vec<Seq>>,
}

impl MemoryFold {
    pub fn new() -> Self {
        Self::default()
    }

    /// The last seq folded in.
    pub fn head(&self) -> Seq {
        self.head
    }

    /// Fold one event; events at or below [`Self::head`] are ignored.
    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        // A test of the Speaker (`senate chat send`) changes nothing it
        // knows.
        if event.is_simulated() {
            return;
        }
        if event.kind == Kind::Note
            && event.from == Address::Speaker
            && event.meta.get(meta::BRIEF_TOP).and_then(Value::as_bool) == Some(true)
        {
            if event.body.trim().is_empty() {
                return;
            }
            if event
                .meta
                .get(meta::BRIEF_TOP_REVISION)
                .and_then(Value::as_u64)
                .is_some_and(|rev| Seq(rev) < self.last_human_edit)
            {
                return;
            }
            let retired = retired_lines(self);
            if event
                .body
                .lines()
                .any(|line| !line.trim().is_empty() && retired.contains(line.trim()))
            {
                return;
            }
            let through = event
                .meta
                .get(meta::BRIEF_TOP_THROUGH)
                .and_then(Value::as_u64)
                .map(Seq);
            let previous = self.focus.into_iter().collect();
            self.add_with_through(
                event,
                event.body.clone(),
                Vec::new(),
                previous,
                Address::Speaker,
                PointKind::Focus,
                through,
            );
            self.focus = Some(event.seq);
            return;
        }
        if let Some(digest) = DigestPayload::of(event) {
            let previous = self.digest.iter().map(|d| d.seq).collect();
            let refs = digest
                .points
                .iter()
                .flat_map(|p| p.refs.iter().copied())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let text = digest
                .points
                .iter()
                .map(|p| p.text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            if digest.through > self.through {
                self.through = digest.through;
                self.checkpoint = Some((event.seq, digest.trigger));
            }
            if text.trim().is_empty() {
                return;
            }
            self.add(
                event,
                text,
                refs,
                previous,
                Address::Speaker,
                PointKind::Digest,
            );
            self.digest = Some(Digest {
                seq: event.seq,
                id: Some(event.id.clone()),
                ts: event.ts,
                payload: digest,
            });
            return;
        }
        let Some(payload) = MemoryPayload::of(event) else {
            return;
        };
        if matches!(event.from, Address::Guest(_)) {
            return;
        }
        let by = event
            .on_behalf_of
            .clone()
            .unwrap_or_else(|| event.from.clone());
        match payload {
            MemoryPayload::Point {
                refs, supersedes, ..
            } => {
                if event.from != Address::Speaker || event.on_behalf_of.is_some() {
                    return;
                }
                let text = one_line(&event.body);
                if text.is_empty()
                    || refs.iter().any(|r| self.is_deleted_ref(*r))
                    || supersedes.iter().any(|seq| {
                        self.is_in_force(*seq)
                            && self.points.get(seq).is_some_and(MemoryPoint::by_person)
                    })
                    || retired_lines(self).contains(text.as_str())
                {
                    return;
                }
                self.add(event, text, refs, supersedes, by, PointKind::Fact);
            }
            MemoryPayload::Correct { target, refs } => {
                if by == Address::Speaker {
                    return;
                }
                // Written without sources (a person typing it): the point it
                // corrects came from the same discussion.
                let refs = if refs.is_empty() {
                    self.points
                        .get(&target)
                        .map(|p| p.refs.clone())
                        .unwrap_or_default()
                } else {
                    refs
                };
                let is_focus = self.focus == Some(target) && self.is_in_force(target);
                let is_digest = self.latest_digest().is_some_and(|d| d.seq == target);
                let text = if is_focus || is_digest {
                    event.body.trim().to_owned()
                } else {
                    one_line(&event.body)
                };
                if text.is_empty() {
                    return;
                }
                if is_focus {
                    self.focus = Some(event.seq);
                }
                if is_digest && let Some(digest) = &mut self.digest {
                    digest.seq = event.seq;
                    digest.id = Some(event.id.clone());
                    digest.ts = event.ts;
                    digest.payload.points = vec![DigestPoint {
                        text: text.clone(),
                        refs: refs.clone(),
                    }];
                }
                self.last_human_edit = event.seq;
                let kind = if is_focus {
                    PointKind::Focus
                } else if is_digest {
                    PointKind::Digest
                } else {
                    PointKind::Fact
                };
                self.add(event, text, refs, vec![target], by, kind);
            }
            MemoryPayload::Delete { targets } => {
                if by == Address::Speaker {
                    return;
                }
                for target in targets {
                    if let Some(point) = self.points.get(&target) {
                        self.last_human_edit = event.seq;
                        self.deleted_refs.extend(point.refs.iter().copied());
                    }
                    self.retired.insert(target, Retired::Deleted(event.seq));
                }
            }
        }
    }

    fn add(
        &mut self,
        event: &Event,
        text: String,
        refs: Vec<Seq>,
        supersedes: Vec<Seq>,
        by: Address,
        kind: PointKind,
    ) {
        self.add_with_through(event, text, refs, supersedes, by, kind, None);
    }

    #[allow(clippy::too_many_arguments)]
    fn add_with_through(
        &mut self,
        event: &Event,
        text: String,
        refs: Vec<Seq>,
        supersedes: Vec<Seq>,
        by: Address,
        kind: PointKind,
        through: Option<Seq>,
    ) {
        if text.is_empty() {
            return;
        }
        for old in &supersedes {
            // A deletion stands: superseding a deleted point does not
            // un-delete it, and the newer point is simply in force.
            self.retired
                .entry(*old)
                .or_insert(Retired::Superseded(event.seq));
        }
        for term in terms(&text) {
            self.index.entry(term).or_default().push(event.seq);
        }
        self.points.insert(
            event.seq,
            MemoryPoint {
                seq: event.seq,
                id: Some(event.id.clone()),
                ts: event.ts,
                text,
                refs,
                supersedes,
                by,
                kind: Some(kind),
                through,
            },
        );
    }

    /// The points in force, oldest first.
    pub fn in_force(&self) -> impl DoubleEndedIterator<Item = &MemoryPoint> {
        self.points
            .values()
            .filter(|p| !self.retired.contains_key(&p.seq))
    }

    /// Facts for the "What we know" section; summaries have their own sections.
    pub fn facts(&self) -> impl DoubleEndedIterator<Item = &MemoryPoint> {
        self.in_force().filter(|p| {
            Some(p.seq) != self.focus && !self.digest.as_ref().is_some_and(|d| d.seq == p.seq)
        })
    }

    /// Most recent correction or deletion of a known point.
    pub fn last_human_edit(&self) -> Seq {
        self.last_human_edit
    }

    /// Human edits in log order, including edits to automatically refreshed summaries.
    /// Each entry pairs the retired wording and its sources with the replacement
    /// (or no replacement for a deletion). Automatic rewrites carry no authority
    /// to undo these edits.
    pub fn human_edits(&self) -> Vec<(Seq, &MemoryPoint, Option<&MemoryPoint>)> {
        let mut edits = Vec::new();
        for (target, reason) in &self.retired {
            let Some(old) = self.points.get(target) else {
                continue;
            };
            match reason {
                Retired::Deleted(seq) => edits.push((*seq, old, None)),
                Retired::Superseded(seq) => {
                    if let Some(new) = self.points.get(seq).filter(|p| p.by_person()) {
                        edits.push((*seq, old, Some(new)));
                    }
                }
            }
        }
        edits.sort_by_key(|(seq, _, _)| *seq);
        edits
    }

    /// The current focus as edited through the memory log.
    pub(crate) fn focus(&self) -> Option<&MemoryPoint> {
        self.focus
            .filter(|seq| self.is_in_force(*seq))
            .and_then(|seq| self.points.get(&seq))
    }

    /// Every point ever written, oldest first, with how it was retired.
    pub fn history(&self) -> impl DoubleEndedIterator<Item = MemoryHit> + '_ {
        self.points.values().map(|p| self.hit(p))
    }

    pub fn get(&self, seq: Seq) -> Option<MemoryHit> {
        self.points.get(&seq).map(|p| self.hit(p))
    }

    fn hit(&self, point: &MemoryPoint) -> MemoryHit {
        MemoryHit {
            point: point.clone(),
            retired: self.retired.get(&point.seq).copied(),
        }
    }

    pub fn is_in_force(&self, seq: Seq) -> bool {
        self.points.contains_key(&seq) && !self.retired.contains_key(&seq)
    }

    /// Whether `seq` is cited by a point a person deleted.
    pub fn is_deleted_ref(&self, seq: Seq) -> bool {
        self.deleted_refs.contains(&seq)
    }

    /// The latest digest.
    pub fn latest_digest(&self) -> Option<&Digest> {
        self.digest.as_ref().filter(|d| self.is_in_force(d.seq))
    }

    /// Log position and trigger of the note that advanced the watermark.
    /// Empty or later retired summaries still count for backlog recovery.
    pub fn digest_checkpoint(&self) -> Option<(Seq, DigestTrigger)> {
        self.checkpoint
    }

    /// The highest seq any digest covered: discussion after it is new.
    pub fn digested_through(&self) -> Seq {
        self.through
    }

    /// Up to `limit` points matching `query`, best first. An empty query
    /// lists the newest. Retired points only with `all`.
    pub fn search(&self, query: &str, limit: usize, all: bool) -> Vec<MemoryHit> {
        let query_terms: BTreeSet<_> = terms(query).into_iter().collect();
        if query_terms.is_empty() {
            return self
                .points
                .values()
                .rev()
                .filter(|p| all || !self.retired.contains_key(&p.seq))
                .take(limit)
                .map(|p| self.hit(p))
                .collect();
        }
        self.ranked(&query_terms, limit, all, |p| p.seq)
            .into_iter()
            .map(|(_, hit)| hit)
            .collect()
    }

    /// Rank by matching terms and a caller's tie breaker. The federation
    /// uses wall time because sequences from different logs are incomparable.
    pub fn ranked<K: Ord>(
        &self,
        terms: &BTreeSet<String>,
        limit: usize,
        all: bool,
        tie_breaker: impl Fn(&MemoryPoint) -> K,
    ) -> Vec<(usize, MemoryHit)> {
        let mut scores = HashMap::<Seq, usize>::new();
        if terms.is_empty() {
            scores.extend(self.points.keys().map(|seq| (*seq, 0)));
        } else {
            for term in terms {
                for seq in self.index.get(term).into_iter().flatten() {
                    *scores.entry(*seq).or_default() += 1;
                }
            }
        }
        let mut ranked: Vec<_> = scores
            .into_iter()
            .filter(|(seq, _)| all || !self.retired.contains_key(seq))
            .filter_map(|(seq, score)| self.points.get(&seq).map(|p| (score, tie_breaker(p), seq)))
            .collect();
        ranked.sort_unstable_by(|a, b| b.cmp(a));
        ranked
            .into_iter()
            .take(limit)
            .filter_map(|(score, _, seq)| self.get(seq).map(|hit| (score, hit)))
            .collect()
    }
}

/// A search term list: lowercase runs of ASCII letters and digits, and for
/// every other alphabetic run (CJK) its character bigrams, or the character
/// itself when it stands alone.
pub fn terms(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    let mut run: Vec<char> = Vec::new();
    let flush_word = |word: &mut String, out: &mut Vec<String>| {
        if !word.is_empty() {
            out.push(std::mem::take(word));
        }
    };
    let flush_run = |run: &mut Vec<char>, out: &mut Vec<String>| {
        match run.len() {
            0 => {}
            1 => out.push(run[0].to_string()),
            _ => out.extend(run.windows(2).map(|w| w.iter().collect())),
        }
        run.clear();
    };
    for c in text.chars().flat_map(char::to_lowercase) {
        if c.is_ascii_alphanumeric() {
            flush_run(&mut run, &mut out);
            word.push(c);
        } else if c.is_alphabetic() {
            flush_word(&mut word, &mut out);
            run.push(c);
        } else {
            flush_word(&mut word, &mut out);
            flush_run(&mut run, &mut out);
        }
    }
    flush_word(&mut word, &mut out);
    flush_run(&mut run, &mut out);
    out
}

/// `text` on one line, cut to [`POINT_CHARS`].
pub fn one_line(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(POINT_CHARS) {
        None => line,
        Some((i, _)) => format!("{}…", &line[..i]),
    }
}

/// Human changes rendered as explicit instructions for subsequent summaries,
/// overriding conflicting claims in older discussion or decisions.
pub fn summary_edits(memory: &MemoryFold) -> String {
    use std::fmt::Write as _;
    let mut edits = String::new();
    for (seq, old, replacement) in memory.human_edits() {
        if edits.is_empty() {
            edits.push_str("Human edits in order. These override conflicting claims anywhere above, including their source decisions. Never repeat a retired claim. Preserve unrelated facts.\n");
        }
        let refs: Vec<_> = old.refs.iter().map(ToString::to_string).collect();
        let _ = writeln!(
            edits,
            "Edit seq {seq}: retired wording of seq {} (source seqs: {}): {}",
            old.seq,
            refs.join(", "),
            old.text
        );
        if let Some(new) = replacement {
            let _ = writeln!(edits, "Corrected wording: {}", new.text);
        }
    }
    edits
}

/// Exact lines a person removed, excluding wording preserved or restored in a
/// subsequent correction.
pub fn retired_lines(memory: &MemoryFold) -> BTreeSet<&str> {
    let mut lines = BTreeSet::new();
    for (_, old, replacement) in memory.human_edits() {
        lines.extend(old.text.lines().map(str::trim));
        if let Some(new) = replacement {
            for line in new.text.lines() {
                lines.remove(line.trim());
            }
        }
    }
    lines
}

/// Whether `event` counts as substantive committee activity eligible for
/// digesting into committee memory:
/// - platform-sourced human/group `chat` (never simulated or external bot),
/// - events crossing in from another committee, parent, or child Senate,
/// - local committee `decision`s, non-provisional non-Speaker `answer`
///   deliveries, and structured `checkpoint`s.
pub fn is_digest_activity(event: &Event) -> bool {
    if event.is_simulated() {
        return false;
    }
    match event.kind {
        Kind::Chat => event.source.is_some() && !event.is_bot_chat(),
        Kind::Decision => !event.body.trim().is_empty(),
        Kind::Checkpoint => {
            !event.body.trim().is_empty() || crate::CheckpointPayload::of(event).is_some()
        }
        Kind::Answer => {
            event.meta.contains_key(meta::ORIGIN)
                || matches!(event.from, Address::Child { .. })
                || (!crate::is_provisional(event)
                    && event.from != Address::Speaker
                    && !event.body.trim().is_empty())
        }
        Kind::Question | Kind::Note | Kind::Request => {
            event.meta.contains_key(meta::ORIGIN) || matches!(event.from, Address::Child { .. })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
