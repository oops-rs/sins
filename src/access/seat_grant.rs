//! Seat owner collaborator grants: a human seat owner's typed [`SeatGrant`]
//! allowing a collaborator (and optionally their agents) to send
//! [`Kind::Request`] directly to one primary agent seat without pausing for
//! the seat owner's per-request approval.
//!
//! # The contract
//!
//! - A **grant** is a root `note` (`thread: None`, `on_behalf_of: None`,
//!   `source: None`) written by an authenticated person as themselves,
//!   carrying [`meta::SEAT_GRANT`]. The note's own [`Event::id`] is the
//!   grant's `grant_id`. Its scope is exact: one committee, one primary
//!   agent [`SenatorName`] (never an alias or a person — it does not transfer
//!   on seat replace or alias rebind), one collaborator [`Name`] (`grantee`),
//!   an opt-in `include_their_agents` flag (default `false`), and an optional
//!   hard expiry (`None` for a permanent non-expiring grant; `Some(ts)`
//!   defaults to 30 days on CLI creation, hard maximum 90 days from issuance,
//!   fail-closed once expired).
//! - A **revocation** is a root `note` (`thread: None`, `on_behalf_of: None`,
//!   `source: None`) written by an authenticated person carrying
//!   [`meta::SEAT_GRANT_REVOKE`]. The server takes one only from the grantor
//!   (`granted_by`), the collaborator (`grantee`, self-renounce) or the owner
//!   of `target_seat` at that time. One it took ends the grant for good,
//!   whoever owns the seat or leaves the roster later.
//! - **Deterministic authorization ([`authorize_request`])**: pure,
//!   deterministic, never asks a model. For a `Kind::Request` with non-empty
//!   `to`, EVERY recipient must be a local [`Address::Senator`] (v1 never
//!   crosses [`Address::Child`]) covered by either `own_agent` (for a human
//!   caller) or an active, dynamically verified [`SeatGrant`] whose
//!   `target_seat` is still owned by `granted_by` and still seated on the
//!   committee. No transitive delegation: B's grant for A's seat never lets
//!   B grant to C, nor lets that seat send unapproved requests to A's or B's
//!   other agents.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::event::{Event, Kind, NewEvent, Source, meta};
use crate::ids::{CommitteeId, EventId, Name, Seq};
use crate::locale::Locale;
use crate::roster::{People, Roster};
use crate::senator::SenatorName;
use crate::task::{TriagePayload, TriageVerdict};

/// The triage rule on a `Kind::Request` released under an active [`SeatGrant`].
pub const RULE_SEAT_GRANT: &str = "seat_grant";
/// Default grant lifetime on CLI creation, in days.
pub const DEFAULT_GRANT_DAYS: i64 = 30;
/// Hard maximum grant lifetime from issuance, in days.
pub const MAX_GRANT_DAYS: i64 = 90;
/// Longest optional note or revocation reason, in characters.
pub const MAX_NOTE_CHARS: usize = 300;

/// Default grant lifetime (`30` days).
pub fn default_grant_ttl() -> Duration {
    Duration::days(DEFAULT_GRANT_DAYS)
}

/// Hard maximum grant lifetime (`90` days).
pub fn max_grant_ttl() -> Duration {
    Duration::days(MAX_GRANT_DAYS)
}

fn check_optional_line(what: &str, text: Option<&str>) -> Result<(), String> {
    let Some(text) = text else {
        return Ok(());
    };
    if text.contains(['\n', '\r']) {
        return Err(format!("{what} must be a single line"));
    }
    let chars = text.chars().count();
    if chars > MAX_NOTE_CHARS {
        return Err(format!("{what} is over {MAX_NOTE_CHARS} characters"));
    }
    Ok(())
}

/// `meta["seat_grant"]`: a seat owner's collaborator grant for `Kind::Request`
/// ([module docs](self)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatGrant {
    pub committee: CommitteeId,
    /// Primary [`SenatorName`] of the agent seat (never an alias or a person).
    pub target_seat: SenatorName,
    /// Handle of the seat owner who granted this.
    pub granted_by: Name,
    /// Handle of the collaborator person receiving this grant.
    pub grantee: Name,
    /// Whether `grantee`'s own agents may also use this grant.
    #[serde(default)]
    pub include_their_agents: bool,
    /// Optional hard UTC expiry; `None` means a permanent (non-expiring) grant.
    /// When `Some(ts)`, fail-closed once `now >= ts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// `meta["seat_grant_revoke"]`: revokes a [`SeatGrant`] by its exact note id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatGrantRevocation {
    /// Exact [`Event::id`] of the grant note.
    pub grant_id: EventId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A verified [`SeatGrantRevocation`] paired with its authenticated author and
/// log position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedSeatGrantRevocation {
    pub grant_id: EventId,
    pub committee: CommitteeId,
    pub revoked_by: Name,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub seq: Seq,
    pub ts: DateTime<Utc>,
}

impl SeatGrant {
    pub const META_KEY: &'static str = meta::SEAT_GRANT;

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// The payload on `event`, whoever wrote it, when it parses.
    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::SEAT_GRANT)?.clone()).ok()
    }

    /// The payload on a pending `NewEvent`, when it parses.
    pub fn of_new(event: &NewEvent) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::SEAT_GRANT)?.clone()).ok()
    }

    /// Validate expiry bounds relative to `issued_at` and optional note shape.
    pub fn check_bounds(&self, issued_at: DateTime<Utc>) -> Result<(), String> {
        if let Some(expires_at) = self.expires_at {
            if expires_at <= issued_at {
                return Err("expires_at must be in the future".into());
            }
            if expires_at - issued_at > max_grant_ttl() {
                return Err(format!(
                    "expires_at exceeds the maximum lifetime of {MAX_GRANT_DAYS} days"
                ));
            }
        }
        check_optional_line("note", self.note.as_deref())
    }

    /// The grant `event` makes when it is a sound, person-authored root note:
    /// `Kind::Note`, `thread.is_none()`, `on_behalf_of.is_none()`,
    /// `source.is_none()`, author is a person matching `granted_by`,
    /// `event.committee == grant.committee`, expiry within `(0, 90d]` from
    /// `event.ts`, `grantee` is a person, and `target_seat` is not a person.
    pub fn grant_of(event: &Event, people: &People) -> Option<Self> {
        Self::grant_of_with_humans(event, people, people)
    }

    /// Like [`SeatGrant::grant_of`], distinguishing all listed principals
    /// (`people`, none of whom may be `target_seat`) from strictly human
    /// principals (`human_people`, required for both `granted_by` and `grantee`).
    pub fn grant_of_with_humans(
        event: &Event,
        people: &People,
        human_people: &People,
    ) -> Option<Self> {
        if event.kind != Kind::Note
            || event.thread.is_some()
            || event.on_behalf_of.is_some()
            || event.source.is_some()
        {
            return None;
        }
        let grant = Self::of(event)?;
        let author = event
            .from
            .as_senator()
            .filter(|s| human_people.is_person(s))?;
        (author.name() == &grant.granted_by
            && event.committee == grant.committee
            && grant.check_bounds(event.ts).is_ok()
            && human_people.contains(&grant.grantee)
            && !people.is_person(&grant.target_seat))
        .then_some(grant)
    }
}

impl SeatGrantRevocation {
    pub const META_KEY: &'static str = meta::SEAT_GRANT_REVOKE;

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    pub fn of(event: &Event) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::SEAT_GRANT_REVOKE)?.clone()).ok()
    }

    pub fn of_new(event: &NewEvent) -> Option<Self> {
        serde_json::from_value(event.meta.get(meta::SEAT_GRANT_REVOKE)?.clone()).ok()
    }

    pub fn check(&self) -> Result<(), String> {
        check_optional_line("reason", self.reason.as_deref())
    }

    /// The revocation `event` makes when its author wrote it as themselves on a
    /// root note (`thread.is_none()`, `on_behalf_of.is_none()`,
    /// `source.is_none()`). The server stores one only from a person who may
    /// revoke that grant. They need not be among the people listed now.
    pub fn verified(event: &Event, _people: &People) -> Option<VerifiedSeatGrantRevocation> {
        if event.kind != Kind::Note
            || event.thread.is_some()
            || event.on_behalf_of.is_some()
            || event.source.is_some()
        {
            return None;
        }
        let revocation = Self::of(event)?;
        revocation.check().ok()?;
        let author = event.from.as_senator()?;
        Some(VerifiedSeatGrantRevocation {
            grant_id: revocation.grant_id,
            committee: event.committee.clone(),
            revoked_by: author.name().clone(),
            reason: revocation.reason,
            seq: event.seq,
            ts: event.ts,
        })
    }
}

/// Lifecycle status of a [`SeatGrantRecord`] at a point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeatGrantStatus {
    Active,
    Expired,
    Revoked,
}

impl SeatGrantStatus {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Expired => "expired",
            Self::Revoked => "revoked",
        }
    }

    pub fn label(self, l: Locale) -> &'static str {
        match self {
            Self::Active => l.pick("有效", "active"),
            Self::Expired => l.pick("已过期", "expired"),
            Self::Revoked => l.pick("已撤销", "revoked"),
        }
    }
}

/// Who revoked a [`SeatGrantRecord`] and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatGrantRevokedInfo {
    pub by: Name,
    pub seq: Seq,
    pub ts: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// One folded [`SeatGrant`] from a committee's log, with its revocation state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatGrantRecord {
    pub grant_id: EventId,
    pub seq: Seq,
    pub issued_at: DateTime<Utc>,
    pub grant: SeatGrant,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked: Option<SeatGrantRevokedInfo>,
}

impl SeatGrantRecord {
    /// Current status at `now`. Fail-closed once `now >= expires_at`; a
    /// permanent grant (`expires_at: None`) stays active until revoked.
    pub fn status(&self, now: DateTime<Utc>) -> SeatGrantStatus {
        if self.revoked.is_some() {
            SeatGrantStatus::Revoked
        } else if self.grant.expires_at.is_some_and(|exp| now >= exp) {
            SeatGrantStatus::Expired
        } else {
            SeatGrantStatus::Active
        }
    }

    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        self.status(now) == SeatGrantStatus::Active
    }
}

/// `GET /v1/committees/{committee}/seat-grants` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatGrantsPage {
    pub committee: CommitteeId,
    pub head: Seq,
    #[serde(default)]
    pub grants: Vec<SeatGrantRecord>,
}

impl SeatGrantsPage {
    /// Whether a current seat grant covers this delivery. See [`Self::delivery_grant`].
    pub fn allows_delivery(
        &self,
        event: &Event,
        seat: &SenatorName,
        owner: &Name,
        people: &People,
        triage: Option<&TriagePayload>,
        now: DateTime<Utc>,
    ) -> bool {
        self.delivery_grant(event, seat, owner, people, triage, now)
            .is_some()
    }

    /// Recheck a collaborator request against a fresh grant page. For agents
    /// the receiver cannot infer the caller's owner. Only the exact grant
    /// named by the Speaker's deterministic triage can authorize that seat.
    /// Callers must supply the Speaker note for this root, never caller metadata.
    pub fn delivery_grant(
        &self,
        event: &Event,
        seat: &SenatorName,
        owner: &Name,
        people: &People,
        triage: Option<&TriagePayload>,
        now: DateTime<Utc>,
    ) -> Option<&SeatGrantRecord> {
        if self.committee != event.committee
            || event.kind != Kind::Request
            || event.thread.is_some()
        {
            return None;
        }
        // The Speaker left it to a person.
        if triage.is_some_and(|t| t.verdict != TriageVerdict::Agent) {
            return None;
        }
        let caller = event
            .on_behalf_of
            .as_ref()
            .unwrap_or(&event.from)
            .as_senator()?;
        let person = personal_caller(
            &event.from,
            event.on_behalf_of.as_ref(),
            event.source.as_ref(),
        )
        .is_some_and(|caller| people.is_person(caller));
        let decision = triage.filter(|t| {
            t.verdict == TriageVerdict::Agent && t.rule.as_deref() == Some(RULE_SEAT_GRANT)
        });
        // A person can be matched directly. An agent needs a trusted
        // decision naming the exact grant for this seat.
        let evidence = if person {
            None
        } else {
            match decision?.seat_grants.as_deref() {
                Some(entries) => Some(agent_grant(entries, &event.to, seat)?),
                None => None, // Older Speakers only recorded a localized reason.
            }
        };
        self.grants.iter().find(|record| {
            let grant = &record.grant;
            record.is_active(now)
                && grant.committee == self.committee
                && &grant.target_seat == seat
                && &grant.granted_by == owner
                && if person {
                    caller.name() == &grant.grantee
                } else {
                    grant.include_their_agents
                        && match evidence {
                            Some(entry) => {
                                entry.grant_id == record.grant_id
                                    && entry.granted_by == grant.granted_by
                                    && entry.grantee == grant.grantee
                            }
                            None => decision
                                .and_then(|t| t.reason.as_deref())
                                .is_some_and(|why| record.matched_grant().appears_in(why)),
                        }
                }
        })
    }
}

/// Pure incremental fold of a committee's [`SeatGrant`] and
/// [`SeatGrantRevocation`] notes.
///
/// A revocation ends a grant folded before it when it is in the same committee.
/// The server checked, when it stored the revocation, that its author made or
/// received the grant or owned `grant.target_seat`. A log does not say who
/// owned a seat then, so the fold does not judge it again.
///
/// One that comes before its grant ends it when `grant.granted_by` or
/// `grant.grantee` wrote it, or when [`Self::records_with_roster`] confirms
/// that the current owner of `grant.target_seat` did.
#[derive(Debug, Clone, Default)]
pub struct SeatGrantFold {
    people: People,
    human_people: People,
    head: Seq,
    grants: BTreeMap<EventId, SeatGrantRecord>,
    /// Revocations of grants not folded before them.
    early_revocations: Vec<VerifiedSeatGrantRevocation>,
}

impl SeatGrantFold {
    pub fn new(people: People) -> Self {
        let human_people = people.clone();
        Self::with_human_people(people, human_people)
    }

    pub fn with_human_people(people: People, human_people: People) -> Self {
        Self {
            people,
            human_people,
            head: Seq::ZERO,
            grants: BTreeMap::new(),
            early_revocations: Vec::new(),
        }
    }

    pub fn fold<'a>(events: impl IntoIterator<Item = &'a Event>, people: People) -> Self {
        let mut fold = Self::new(people);
        for event in events {
            fold.observe(event);
        }
        fold
    }

    pub fn head(&self) -> Seq {
        self.head
    }

    /// Whether it was made with exactly these people.
    #[cfg(feature = "memory")]
    pub(crate) fn is_for(&self, people: &People, human_people: &People) -> bool {
        &self.people == people && &self.human_people == human_people
    }

    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        if event.meta.contains_key(meta::SEAT_GRANT)
            && let Some(grant) =
                SeatGrant::grant_of_with_humans(event, &self.people, &self.human_people)
        {
            let pre_revoked = self
                .early_revocations
                .iter()
                .find(|rev| {
                    rev.grant_id == event.id
                        && rev.committee == grant.committee
                        && (rev.revoked_by == grant.granted_by || rev.revoked_by == grant.grantee)
                })
                .map(|rev| SeatGrantRevokedInfo {
                    by: rev.revoked_by.clone(),
                    seq: rev.seq,
                    ts: rev.ts,
                    reason: rev.reason.clone(),
                });
            self.grants
                .entry(event.id.clone())
                .or_insert_with(|| SeatGrantRecord {
                    grant_id: event.id.clone(),
                    seq: event.seq,
                    issued_at: event.ts,
                    grant,
                    revoked: pre_revoked,
                });
        }
        if event.meta.contains_key(meta::SEAT_GRANT_REVOKE)
            && let Some(rev) = SeatGrantRevocation::verified(event, &self.human_people)
        {
            if let Some(record) = self.grants.get_mut(&rev.grant_id) {
                if record.grant.committee == rev.committee && record.revoked.is_none() {
                    record.revoked = Some(SeatGrantRevokedInfo {
                        by: rev.revoked_by,
                        seq: rev.seq,
                        ts: rev.ts,
                        reason: rev.reason,
                    });
                }
            } else {
                // Retain out-of-order revocation tombstone so a delayed/retried
                // grant write with the revoked EventId lands already revoked.
                self.early_revocations.push(rev);
            }
        }
    }

    pub fn get(&self, grant_id: &EventId) -> Option<&SeatGrantRecord> {
        self.grants.get(grant_id)
    }

    /// All folded grants ordered by issuance `seq` ascending.
    pub fn records(&self) -> Vec<SeatGrantRecord> {
        let mut out: Vec<SeatGrantRecord> = self.grants.values().cloned().collect();
        out.sort_by_key(|r| r.seq);
        out
    }

    /// Like [`Self::records`], also reflecting revocations written by the
    /// current [`Roster::owner_of`] `grant.target_seat`.
    pub fn records_with_roster(&self, roster: &Roster) -> Vec<SeatGrantRecord> {
        let mut out = self.records();
        for record in &mut out {
            if record.revoked.is_some() {
                continue;
            }
            if let Some(rev) = self.early_revocations.iter().find(|rev| {
                rev.grant_id == record.grant_id
                    && rev.committee == record.grant.committee
                    && roster.owner_of(&record.grant.target_seat) == Some(&rev.revoked_by)
            }) {
                record.revoked = Some(SeatGrantRevokedInfo {
                    by: rev.revoked_by.clone(),
                    seq: rev.seq,
                    ts: rev.ts,
                    reason: rev.reason.clone(),
                });
            }
        }
        out
    }

    /// Active grants on `committee` targeting `target_seat` at `now`, newest
    /// (`seq` descending) first.
    pub fn active_for<'a>(
        &'a self,
        committee: &CommitteeId,
        target_seat: &SenatorName,
        now: DateTime<Utc>,
    ) -> Vec<&'a SeatGrantRecord> {
        let mut out: Vec<&SeatGrantRecord> = self
            .grants
            .values()
            .filter(|r| {
                r.grant.committee == *committee
                    && r.grant.target_seat == *target_seat
                    && r.is_active(now)
            })
            .collect();
        out.sort_by_key(|r| std::cmp::Reverse(r.seq));
        out
    }
}

/// One [`SeatGrant`] that authorized a recipient of a `Kind::Request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchedSeatGrant {
    pub grant_id: EventId,
    pub target_seat: SenatorName,
    pub granted_by: Name,
    pub grantee: Name,
}

// Agent callers need one grant per distinct recipient, all for the same
// grantee. Validate the mapping once, but check liveness per delivery so
// revoking another seat never cancels this one.
fn agent_grant<'a>(
    entries: &'a [MatchedSeatGrant],
    recipients: &[Address],
    seat: &SenatorName,
) -> Option<&'a MatchedSeatGrant> {
    if let ([entry], [target]) = (entries, recipients) {
        return (&entry.target_seat == seat && target.as_senator()? == seat).then_some(entry);
    }
    let first = entries.first()?;
    let mut remaining = recipients
        .iter()
        .map(Address::as_senator)
        .collect::<Option<BTreeSet<_>>>()?;
    let mut ids = BTreeSet::new();
    for entry in entries {
        if entry.grantee != first.grantee
            || !remaining.remove(&entry.target_seat)
            || !ids.insert(&entry.grant_id)
        {
            return None;
        }
    }
    if !remaining.is_empty() {
        return None;
    }
    entries.iter().find(|g| &g.target_seat == seat)
}

impl SeatGrantRecord {
    fn matched_grant(&self) -> MatchedSeatGrant {
        MatchedSeatGrant {
            grant_id: self.grant_id.clone(),
            target_seat: self.grant.target_seat.clone(),
            granted_by: self.grant.granted_by.clone(),
            grantee: self.grant.grantee.clone(),
        }
    }
}

fn grant_list_layout(l: Locale) -> (&'static str, &'static str) {
    match l {
        Locale::Zh => ("按席位授权放行：", "；"),
        Locale::En => ("Authorized by seat grants: ", "; "),
    }
}

impl MatchedSeatGrant {
    fn list_entry(&self, l: Locale) -> String {
        match l {
            Locale::Zh => format!(
                "{}（{} 授权给 {}，席位 [senator::{}]）",
                self.grant_id, self.granted_by, self.grantee, self.target_seat
            ),
            Locale::En => format!(
                "{} (granted by {} to {} for [senator::{}])",
                self.grant_id, self.granted_by, self.grantee, self.target_seat
            ),
        }
    }

    // Legacy records carry the grant ID in the localized reason. Compare
    // complete rendered entries so an ID in a handle cannot authorize a seat.
    fn appears_in(&self, reason: &str) -> bool {
        Locale::ALL.into_iter().any(|l| {
            let (prefix, separator) = grant_list_layout(l);
            if let Some(list) = reason.strip_prefix(prefix) {
                let entry = self.list_entry(l);
                list.contains(separator) && list.split(separator).any(|part| part == entry)
            } else {
                reason == seat_grant_reason(std::slice::from_ref(self), l)
            }
        })
    }
}

/// Localized audit reason recording every matched `grant_id`, `granted_by`,
/// and `grantee`.
pub fn seat_grant_reason(matched: &[MatchedSeatGrant], l: Locale) -> String {
    match matched {
        [] => String::new(),
        [g] => match l {
            Locale::Zh => format!(
                "按席位授权 {} 放行（{} 授权给 {}，席位 [senator::{}]）",
                g.grant_id, g.granted_by, g.grantee, g.target_seat
            ),
            Locale::En => format!(
                "Authorized by seat grant {} (granted by {} to {} for [senator::{}])",
                g.grant_id, g.granted_by, g.grantee, g.target_seat
            ),
        },
        many => {
            let (prefix, separator) = grant_list_layout(l);
            let parts: Vec<_> = many.iter().map(|g| g.list_entry(l)).collect();
            format!("{prefix}{}", parts.join(separator))
        }
    }
}

/// Build the deterministic [`TriagePayload`] for matched seat grants.
pub fn seat_grant_triage(matched: &[MatchedSeatGrant], l: Locale) -> TriagePayload {
    TriagePayload {
        verdict: TriageVerdict::Agent,
        p_needs_human: 0.0,
        p_agent: 0.0,
        p_unsure: 0.0,
        rule: Some(RULE_SEAT_GRANT.to_owned()),
        reason: Some(seat_grant_reason(matched, l)),
        seat_grants: Some(matched.to_vec()),
    }
}

fn is_human_person(roster: &Roster, handle: &Name) -> bool {
    roster
        .principal(handle)
        .is_some_and(|principal| principal.kind.is_person())
}

/// The senator who makes a request as themselves, directly or through a real
/// chat that the Speaker relays. Everybody else speaks for somebody.
fn personal_caller<'a>(
    from: &'a Address,
    on_behalf_of: Option<&'a Address>,
    source: Option<&Source>,
) -> Option<&'a SenatorName> {
    if source.is_some_and(|s| s.simulated || s.sender_is_bot) {
        return None;
    }
    match on_behalf_of {
        None => from.as_senator(),
        Some(person) if *from == Address::Speaker && source.is_some() => person.as_senator(),
        Some(_) => None,
    }
}

/// Human caller of a `Kind::Request`: either directly (`from` is a human
/// person, unproxied, unsimulated) or a real Speaker chat relay
/// (`from == Address::Speaker`, `on_behalf_of` is a human person, non-simulated
/// platform `source`).
pub fn human_request_caller<'a>(
    from: &'a Address,
    on_behalf_of: Option<&'a Address>,
    source: Option<&Source>,
    roster: &Roster,
) -> Option<&'a Name> {
    personal_caller(from, on_behalf_of, source)
        .map(SenatorName::name)
        .filter(|name| is_human_person(roster, name))
}

enum RequestCaller<'a> {
    Person(&'a Name),
    AgentOf(&'a Name),
}

fn classify_caller<'a>(
    from: &'a Address,
    on_behalf_of: Option<&'a Address>,
    source: Option<&Source>,
    roster: &'a Roster,
) -> Option<RequestCaller<'a>> {
    if let Some(person) = human_request_caller(from, on_behalf_of, source, roster) {
        return Some(RequestCaller::Person(person));
    }
    if on_behalf_of.is_none()
        && !source.is_some_and(|s| s.simulated || s.sender_is_bot)
        && roster.is_agent_address(from)
        && let Some(agent) = from.as_senator()
        && let Some(owner) = roster.owner_of(agent)
        && is_human_person(roster, owner)
    {
        return Some(RequestCaller::AgentOf(owner));
    }
    None
}

/// Deterministic `SeatGrant` scope check for a `Kind::Request`.
///
/// Returns `Some(matched)` (non-empty) when EVERY recipient in `to` is a local
/// `Address::Senator(target)` covered by either:
/// - `own_agent` (for a human caller owning `target`), OR
/// - an active [`SeatGrant`] in `fold` for `(committee, target)` whose owner
///   still matches `grant.granted_by`, whose `target_seat` is still in
///   `seated_on_committee`, and whose caller matches `grantee` (or an agent of
///   `grantee` when `include_their_agents == true`),
///
/// AND at least one recipient relied on a [`SeatGrant`]. Returns `None`
/// otherwise (fail closed to `RULE_REQUEST`).
#[allow(clippy::too_many_arguments)]
pub fn authorize_request(
    committee: &CommitteeId,
    kind: &Kind,
    from: &Address,
    on_behalf_of: Option<&Address>,
    source: Option<&Source>,
    to: &[Address],
    request_ts: Option<DateTime<Utc>>,
    fold: &SeatGrantFold,
    roster: &Roster,
    seated_on_committee: &[SenatorName],
    now: DateTime<Utc>,
) -> Option<Vec<MatchedSeatGrant>> {
    if *kind != Kind::Request || to.is_empty() {
        return None;
    }
    let caller = classify_caller(from, on_behalf_of, source, roster)?;
    let mut matched = Vec::new();
    for recipient in to {
        // v1 is strictly local to this committee: never cross Address::Child or
        // non-senator addresses.
        let target = recipient.as_senator()?;
        if let RequestCaller::Person(person) = caller
            && roster.owner_of(target) == Some(person)
        {
            continue;
        }
        if !seated_on_committee.contains(target) {
            return None;
        }
        let record = fold
            .active_for(committee, target, now)
            .into_iter()
            .find(|record| {
                request_ts.is_none_or(|ts| record.grant.expires_at.is_none_or(|exp| ts < exp))
                    && roster.owner_of(&record.grant.target_seat) == Some(&record.grant.granted_by)
                    && is_human_person(roster, &record.grant.granted_by)
                    && is_human_person(roster, &record.grant.grantee)
                    && match caller {
                        RequestCaller::Person(person) => &record.grant.grantee == person,
                        RequestCaller::AgentOf(owner) => {
                            record.grant.include_their_agents && &record.grant.grantee == owner
                        }
                    }
            })?;
        if !matched
            .iter()
            .any(|m: &MatchedSeatGrant| m.grant_id == record.grant_id)
        {
            matched.push(record.matched_grant());
        }
    }
    (!matched.is_empty()).then_some(matched)
}

/// Convenience wrapper around [`authorize_request`] for a stored root [`Event`].
pub fn authorize_event(
    event: &Event,
    fold: &SeatGrantFold,
    roster: &Roster,
    seated_on_committee: &[SenatorName],
    now: DateTime<Utc>,
) -> Option<Vec<MatchedSeatGrant>> {
    if event.thread.is_some() {
        return None;
    }
    authorize_request(
        &event.committee,
        &event.kind,
        &event.from,
        event.on_behalf_of.as_ref(),
        event.source.as_ref(),
        &event.to,
        Some(event.ts),
        fold,
        roster,
        seated_on_committee,
        now,
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
