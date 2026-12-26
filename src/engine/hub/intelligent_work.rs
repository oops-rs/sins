//! Replaceable intelligent task delegation, lease management, authorization
//! re-verification, and validated result commitment on [`ServerHub`].

mod discovery;

use std::collections::{BTreeMap, BTreeSet};

use crate::hub::SCAN_PAGE;
use crate::memory::{
    DIGEST_WINDOW, MAX_DIGEST_POINTS, MAX_NEW_POINTS, MemoryFold, is_digest_activity, one_line,
    retired_lines, summary_edits,
};
use crate::secretary_work::{
    DEFAULT_INTELLIGENT_LEASE_SECS, IntelligentMemoryDraft, IntelligentTaskClaim,
    IntelligentTaskGrant, IntelligentTaskItem, IntelligentTaskKind, IntelligentTaskState,
    IntelligentTaskSubmission, MAX_INTELLIGENT_LEASE_SECS,
};
use crate::{
    Address, CommitteeId, DigestPayload, DigestPoint, DigestTrigger, EventId, HubError, Kind,
    MemoryPayload, Name, NewEvent, Seq, StatusPayload, StatusState, TriagePayload,
    derived_event_id, meta, triage_note_event,
};
use chrono::Duration as ChronoDuration;
use serde::{Deserialize, Serialize};

use super::secretary_work::SecretaryWorkError;
use super::{ServerHub, log_error};

const TASK_PREFIX: &str = "intelligent-task:";
const GRANT_PREFIX: &str = "intelligent-grant:";
const MAX_ERROR_BYTES: usize = 1024;
const MAX_REASON_BYTES: usize = 1024;
const MAX_TOP_LINES: usize = 5;
const MEMORY_KINDS: [IntelligentTaskKind; 2] = [
    IntelligentTaskKind::MemoryDigest,
    IntelligentTaskKind::BriefTop,
];
const DEFAULT_BUSY_DIGEST_MESSAGES: usize = 12;

#[derive(Debug, Clone)]
pub struct NewIntelligentTask {
    pub id: EventId,
    pub dedup_key: Option<String>,
    pub supersede_prefix: Option<String>,
    pub kind: IntelligentTaskKind,
    pub committee: CommitteeId,
    pub thread: Option<Seq>,
    pub input_revision: Seq,
    pub from_seq: Seq,
    pub through_seq: Seq,
    pub input_refs: Vec<Seq>,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IntelligentTaskRecord {
    item: IntelligentTaskItem,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dedup_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_claim_op: Option<(crate::SenatorName, EventId)>,
    /// The secretary's appointment the last claim was made under. A later
    /// appointment never takes that claim over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claimed_under: Option<EventId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_submit_op: Option<(crate::SenatorName, EventId)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_fail_op: Option<(crate::SenatorName, EventId)>,
    /// Single-event decisions have exactly one possible log position under
    /// commit_if_head. Persist only the lookup keys, never the submitted text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_effect: Option<PendingEffect>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingEffect {
    seq: Seq,
    event: EventId,
    operation: EventId,
}

impl IntelligentTaskRecord {
    fn complete(&mut self, actor: crate::SenatorName, operation: EventId, seq: Option<Seq>) {
        self.item.state = IntelligentTaskState::Completed;
        self.item.claim = None;
        self.item.last_error = None;
        self.item.completed_by = Some(actor.clone());
        self.item.result_seq = seq;
        self.item.updated_at = crate::storage::now();
        self.last_submit_op = Some((actor, operation));
        self.pending_effect = None;
    }
}

/// What lets an actor work on a task.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TaskBasis {
    /// The Speaker's office, or an intelligent task grant.
    Standing,
    /// A secretary's appointment for the task's committee.
    Appointed(EventId),
}

impl TaskBasis {
    fn appointment(&self) -> Option<&EventId> {
        match self {
            Self::Standing => None,
            Self::Appointed(id) => Some(id),
        }
    }
}

/// What a secretary may do for a committee it is appointed for. Triage and
/// cover for the Speaker stay with the Speaker's office.
fn secretary_may(kind: IntelligentTaskKind) -> bool {
    match kind {
        IntelligentTaskKind::RouteSelection
        | IntelligentTaskKind::MemoryDigest
        | IntelligentTaskKind::BriefTop
        | IntelligentTaskKind::AgreementCheck => true,
        IntelligentTaskKind::SemanticTriage | IntelligentTaskKind::OfflineCover => false,
    }
}

fn task_key(id: &EventId) -> String {
    format!("{TASK_PREFIX}{id}")
}

fn grant_key(worker: &crate::SenatorName) -> String {
    format!("{GRANT_PREFIX}{worker}")
}

fn read_task_record(value: serde_json::Value) -> Result<IntelligentTaskRecord, HubError> {
    serde_json::from_value(value).map_err(|e| HubError::Other(Box::new(e)))
}

fn basis_ended() -> SecretaryWorkError {
    SecretaryWorkError::Conflict(
        "the authority this task was claimed under has ended: claim it again".into(),
    )
}

fn format_top_lines(raw: &str) -> String {
    raw.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(MAX_TOP_LINES)
        .map(one_line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_digest_body(points: &[DigestPoint]) -> String {
    points
        .iter()
        .map(|p| format!("- {}", p.text))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The ID of a memory point: its number among those of the digest that covers
/// `through`.
fn memory_point_id(committee: &CommitteeId, through: Seq, number: usize) -> EventId {
    derived_event_id(&[
        "memory",
        committee.as_str(),
        &through.to_string(),
        &number.to_string(),
    ])
}

/// What may be stored of a digest. Drafts whose text is in `stored` stay, so
/// that they count as they did in the try that stored them.
fn checked_digest_drafts(
    points_in: Vec<DigestPoint>,
    memory_in: Vec<IntelligentMemoryDraft>,
    shown: &BTreeSet<Seq>,
    memory: &MemoryFold,
    stored: &[String],
) -> (Vec<DigestPoint>, Vec<IntelligentMemoryDraft>) {
    let retired = retired_lines(memory);
    let cite = |refs: Vec<Seq>| -> Vec<Seq> {
        let mut kept: Vec<Seq> = refs.into_iter().filter(|r| shown.contains(r)).collect();
        kept.sort();
        kept.dedup();
        kept
    };
    let points: Vec<DigestPoint> = points_in
        .into_iter()
        .filter_map(|p| {
            let text = one_line(&p.text);
            let refs = cite(p.refs);
            (!text.is_empty() && !refs.is_empty() && !retired.contains(text.as_str()))
                .then_some(DigestPoint { text, refs })
        })
        .take(MAX_DIGEST_POINTS)
        .collect();
    let known: BTreeSet<String> = memory.facts().map(|p| p.text.to_lowercase()).collect();
    let mut drafts: Vec<IntelligentMemoryDraft> = Vec::new();
    for draft in memory_in {
        let text = one_line(&draft.text);
        let refs = cite(draft.refs);
        let folded = text.to_lowercase();
        if text.is_empty()
            || refs.is_empty()
            || retired.contains(text.as_str())
            || (known.contains(&folded) && !stored.contains(&folded))
            || refs.iter().any(|r| memory.is_deleted_ref(*r))
        {
            continue;
        }
        let by_person = |seq: &Seq| {
            memory.is_in_force(*seq) && memory.get(*seq).is_some_and(|hit| hit.point.by_person())
        };
        if draft.supersedes.iter().any(by_person) {
            continue;
        }
        let supersedes = draft.supersedes.into_iter();
        let supersedes = supersedes.filter(|seq| memory.is_in_force(*seq));
        // One text is one point, with all that its copies cite and replace.
        let same = drafts.iter_mut().find(|d| d.text.to_lowercase() == folded);
        if let Some(first) = same {
            first.refs.extend(refs);
            first.supersedes.extend(supersedes);
        } else {
            let supersedes = supersedes.collect();
            drafts.push(IntelligentMemoryDraft {
                text,
                refs,
                supersedes,
            });
        }
    }
    for draft in &mut drafts {
        draft.refs.sort();
        draft.refs.dedup();
        draft.supersedes.sort();
        draft.supersedes.dedup();
    }
    drafts.truncate(MAX_NEW_POINTS);
    (points, drafts)
}

fn distinct_principals(events: &[crate::Event]) -> usize {
    events
        .iter()
        .map(|e| e.on_behalf_of.as_ref().unwrap_or(&e.from))
        .collect::<BTreeSet<_>>()
        .len()
}

impl ServerHub {
    async fn load_task_record(
        &self,
        id: &EventId,
    ) -> Result<Option<IntelligentTaskRecord>, HubError> {
        let Some(value) = self
            .store
            .registry_value(&task_key(id))
            .await
            .map_err(log_error)?
        else {
            return Ok(None);
        };
        read_task_record(value).map(Some)
    }

    /// The task a worker names. One that is gone was withdrawn before anybody
    /// claimed it, and whoever listed it before that is told so.
    async fn issued_task(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        id: &EventId,
    ) -> Result<IntelligentTaskRecord, SecretaryWorkError> {
        self.verify_intelligent_caller(person, actor)?;
        self.load_task_record(id).await?.ok_or_else(|| {
            SecretaryWorkError::Conflict("intelligent task inputs are no longer current".into())
        })
    }

    /// The texts of the memory points that earlier tries of the same digest
    /// stored, in force or not, by their numbers. Another event may hold a
    /// number, and every number before the first free one is in use.
    async fn stored_digest_points(
        &self,
        item: &IntelligentTaskItem,
    ) -> Result<Vec<String>, HubError> {
        let mut stored = Vec::new();
        for number in 0.. {
            let id = memory_point_id(&item.committee, item.through_seq, number);
            let Some(event) = self.get_by_id(&item.committee, &id).await? else {
                break;
            };
            if let Some(MemoryPayload::Point { .. }) = MemoryPayload::of(&event) {
                stored.push(event.body.to_lowercase());
            }
        }
        Ok(stored)
    }

    /// Cancel a task. A worker that claimed it may still ask about it. If
    /// nobody did, no record stays, and this returns `false`.
    async fn withdraw_task(&self, record: &mut IntelligentTaskRecord) -> Result<bool, HubError> {
        if record.item.attempts == 0 {
            self.store
                .put_registry(&task_key(&record.item.id), None)
                .await
                .map_err(log_error)?;
            return Ok(false);
        }
        if record.item.state != IntelligentTaskState::Cancelled {
            record.item.state = IntelligentTaskState::Cancelled;
            record.item.claim = None;
            record.item.updated_at = crate::storage::now();
            self.save_task_record(record).await?;
        }
        Ok(true)
    }

    // Under secretary_gate, before cancellation, lease expiry or a retry.
    async fn recover_task(
        &self,
        mut record: IntelligentTaskRecord,
    ) -> Result<IntelligentTaskRecord, HubError> {
        if let Some(pending) = record.pending_effect.take() {
            let event = self
                .ask_writer(&record.item.committee, |reply| {
                    super::CommitteeMsg::ReadEffect(pending.seq, reply)
                })
                .await?
                .map_err(log_error)?;
            if let (Some(event), Some(claim)) = (event, &record.item.claim)
                && event.id == pending.event
                && event.from == Address::Speaker
                && event.meta.get(meta::ACTED_BY) == Some(&serde_json::json!(claim.worker))
            {
                record.complete(claim.worker.clone(), pending.operation, Some(event.seq));
            }
            self.save_task_record(&record).await?;
        }
        Ok(record)
    }

    async fn save_task_record(&self, record: &IntelligentTaskRecord) -> Result<(), HubError> {
        let value = serde_json::to_value(record).map_err(|e| HubError::Other(Box::new(e)))?;
        self.store
            .put_registry(&task_key(&record.item.id), Some(value))
            .await
            .map_err(log_error)
    }

    pub async fn load_intelligent_grant(
        &self,
        worker: &crate::SenatorName,
    ) -> Result<Option<IntelligentTaskGrant>, HubError> {
        self.store
            .registry_value(&grant_key(worker))
            .await
            .map_err(log_error)?
            .map(|v| serde_json::from_value(v).map_err(|e| HubError::Other(Box::new(e))))
            .transpose()
    }

    async fn person_may_delegate_intelligent_kinds(
        &self,
        roster: &crate::Roster,
        person: &Name,
        committee: Option<&CommitteeId>,
        kinds: &BTreeSet<IntelligentTaskKind>,
    ) -> Result<bool, HubError> {
        if !roster.principal(person).is_some_and(|p| p.kind.is_person()) {
            return Ok(false);
        }
        let answers_for_speaker = roster.office().is_some_and(|o| {
            o.speaker.senate().is_none() && roster.may_act_as(person, o.speaker.name()).is_ok()
        });
        if answers_for_speaker {
            return Ok(true);
        }
        // Only the Speaker's office may delegate semantic triage or Speaker offline cover,
        // or issue an unscoped (all-committee) intelligent task grant.
        if kinds.iter().any(|k| {
            matches!(
                k,
                IntelligentTaskKind::SemanticTriage | IntelligentTaskKind::OfflineCover
            )
        }) {
            return Ok(false);
        }
        let Some(c) = committee else {
            return Ok(false);
        };
        let chair = self.chair(c).await?.chair;
        Ok(chair.is_some_and(|ch| roster.may_act_as(person, &ch).is_ok()))
    }

    pub(crate) async fn set_intelligent_grant_by_person(
        &self,
        gate: tokio::sync::OwnedMutexGuard<()>,
        person: &Name,
        actor: &crate::SenatorName,
        worker: crate::SenatorName,
        grant: Option<IntelligentTaskGrant>,
    ) -> Result<Option<IntelligentTaskGrant>, SecretaryWorkError> {
        let roster = self.roster_now();
        if actor != person || !roster.is_human_person(actor) {
            return Err(SecretaryWorkError::Forbidden(
                "only a human principal may grant or revoke intelligent task authority".into(),
            ));
        }
        if !roster.is_agent(&worker)
            || roster.owner_of(&worker) != Some(person)
            || roster.built_in() == Some(&worker)
        {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{person} does not own external agent worker {worker}"
            )));
        }
        let stored = grant.filter(|g| !g.kinds.is_empty());
        if let Some(ref g) = stored {
            match g.committees.as_ref() {
                Some(committees) if !committees.is_empty() => {
                    for committee in committees {
                        if !self.can_access_committee(person, committee, None).await? {
                            return Err(SecretaryWorkError::Forbidden(format!(
                                "{person} cannot grant access to committee {committee}"
                            )));
                        }
                        if !self
                            .person_may_delegate_intelligent_kinds(
                                &roster,
                                person,
                                Some(committee),
                                &g.kinds,
                            )
                            .await?
                        {
                            return Err(SecretaryWorkError::Forbidden(format!(
                                "{person} lacks Speaker or Chair authority to delegate {:?} on {committee}",
                                g.kinds
                            )));
                        }
                    }
                }
                _ => {
                    if !self
                        .person_may_delegate_intelligent_kinds(&roster, person, None, &g.kinds)
                        .await?
                    {
                        return Err(SecretaryWorkError::Forbidden(format!(
                            "{person} lacks Speaker authority to issue an unscoped intelligent task grant"
                        )));
                    }
                }
            }
        }
        if let Some(wanted) = &stored
            && !self
                .load_intelligent_grant(&worker)
                .await?
                .is_some_and(|held| wanted.within(&held))
        {
            return Err(SecretaryWorkError::Forbidden(
                crate::engine::authority::RETIRED.into(),
            ));
        }
        let value = stored
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| HubError::Other(Box::new(e)))?;
        let store = self.store.clone();
        super::finish(async move {
            let _gate = gate;
            store.put_registry(&grant_key(&worker), value).await
        })
        .await?;
        Ok(stored)
    }

    fn verify_intelligent_caller(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
    ) -> Result<bool, SecretaryWorkError> {
        let roster = self.roster_now();
        let as_person = actor == person && roster.is_person(actor);
        let as_owned_agent = roster.is_agent(actor)
            && roster.owner_of(actor) == Some(person)
            && roster.built_in() != Some(actor);
        if !as_person && !as_owned_agent {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{person} does not run {actor}"
            )));
        }
        Ok(as_person)
    }

    /// Check whether `(person, actor)` is currently authorized for `committee`
    /// and (when `kind` is `Some`) for that specific [`IntelligentTaskKind`].
    pub(crate) async fn worker_authorized_for_task(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        committee: &CommitteeId,
        kind: Option<IntelligentTaskKind>,
    ) -> Result<bool, SecretaryWorkError> {
        let basis = self.task_basis(person, actor, committee, kind).await?;
        Ok(basis.is_some())
    }

    /// What authorizes the actor now. An appointment is asked last, so holding
    /// one never disturbs work that rests on something else.
    async fn task_basis(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        committee: &CommitteeId,
        kind: Option<IntelligentTaskKind>,
    ) -> Result<Option<TaskBasis>, SecretaryWorkError> {
        if self
            .standing_for_task(person, actor, committee, kind)
            .await?
        {
            return Ok(Some(TaskBasis::Standing));
        }
        if !self.appointed_authority()
            || !kind.is_none_or(secretary_may)
            || !self.can_access_committee(person, committee, None).await?
        {
            return Ok(None);
        }
        let info = self.chair(committee).await?;
        Ok(info
            .secretary(actor)
            .map(|held| TaskBasis::Appointed(held.id.clone())))
    }

    async fn standing_for_task(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        committee: &CommitteeId,
        kind: Option<IntelligentTaskKind>,
    ) -> Result<bool, SecretaryWorkError> {
        let as_person = self.verify_intelligent_caller(person, actor)?;
        if !self.can_access_committee(person, committee, None).await? {
            return Ok(false);
        }
        let roster = self.roster_now();
        if as_person {
            return Ok(crate::engine::authority::office(&roster, person, actor));
        }
        if let Some(grant) = self.load_intelligent_grant(actor).await? {
            let grant_matches = match kind {
                Some(k) => grant.allows(k, committee),
                None => {
                    !grant.kinds.is_empty()
                        && grant
                            .committees
                            .as_ref()
                            .is_none_or(|allowed| allowed.contains(committee))
                }
            };
            if !grant_matches {
                return Ok(false);
            }
            let check_kinds: BTreeSet<IntelligentTaskKind> = match kind {
                Some(k) => BTreeSet::from([k]),
                None => grant.kinds.clone(),
            };
            return Ok(self
                .person_may_delegate_intelligent_kinds(
                    &roster,
                    person,
                    Some(committee),
                    &check_kinds,
                )
                .await?);
        }
        // Clearing a scoped grant restores only independently held office authority.
        // Personal team membership grants access to shared work, not intelligent tasks.
        Ok(crate::engine::authority::office(&roster, person, actor))
    }

    /// Enqueue or deduplicate an intelligent task requested by Senate.
    #[cfg(feature = "fixture")]
    pub async fn enqueue_intelligent_task(
        &self,
        spec: NewIntelligentTask,
    ) -> Result<(IntelligentTaskItem, bool), HubError> {
        let _guard = self.secretary_gate.lock().await;
        self.enqueue_intelligent_task_locked(spec).await
    }

    pub(crate) async fn enqueue_intelligent_task_locked(
        &self,
        mut spec: NewIntelligentTask,
    ) -> Result<(IntelligentTaskItem, bool), HubError> {
        spec.input_refs.sort();
        spec.input_refs.dedup();
        let rows = self.store.registry(TASK_PREFIX).await.map_err(log_error)?;
        let mut duplicate = None;
        for (_, value) in rows {
            let record = read_task_record(value)?;
            if record.item.kind != spec.kind || record.item.committee != spec.committee {
                if record.item.id == spec.id {
                    return Err(HubError::Rejected(
                        "task id belongs to a different scope".into(),
                    ));
                }
                continue;
            }
            let mut record = self.recover_task(record).await?;
            if record.item.id == spec.id {
                return Ok((record.item, true));
            }
            if let Some(ref key) = spec.dedup_key
                && record.dedup_key.as_deref() == Some(key.as_str())
                && record.item.state != IntelligentTaskState::Cancelled
            {
                duplicate = Some(record.item);
                continue;
            }
            if let Some(ref prefix) = spec.supersede_prefix
                && matches!(
                    record.item.state,
                    IntelligentTaskState::Pending | IntelligentTaskState::Claimed
                )
                && record
                    .dedup_key
                    .as_deref()
                    .is_some_and(|k| k.starts_with(prefix) && Some(k) != spec.dedup_key.as_deref())
            {
                self.withdraw_task(&mut record).await?;
            }
        }
        if let Some(existing) = duplicate {
            return Ok((existing, true));
        }
        Ok((self.insert_task_locked(spec).await?, false))
    }

    async fn insert_task_locked(
        &self,
        spec: NewIntelligentTask,
    ) -> Result<IntelligentTaskItem, HubError> {
        let now = crate::storage::now();
        let record = IntelligentTaskRecord {
            item: IntelligentTaskItem {
                id: spec.id,
                kind: spec.kind,
                committee: spec.committee,
                thread: spec.thread,
                input_revision: spec.input_revision,
                from_seq: spec.from_seq,
                through_seq: spec.through_seq,
                input_refs: spec.input_refs,
                state: IntelligentTaskState::Pending,
                claim: None,
                attempts: 0,
                last_error: None,
                completed_by: None,
                result_seq: None,
                payload: spec.payload,
                created_at: now,
                updated_at: now,
            },
            dedup_key: spec.dedup_key,
            last_claim_op: None,
            claimed_under: None,
            last_submit_op: None,
            last_fail_op: None,
            pending_effect: None,
        };
        self.save_task_record(&record).await?;
        Ok(record.item)
    }

    /// Scan `committee` (or all open non-archived committees when `None`) for
    /// due [`IntelligentTaskKind::MemoryDigest`] and [`IntelligentTaskKind::BriefTop`]
    /// work without requiring the built-in session.
    ///
    /// Uses oldest-first forward batching of at most [`DIGEST_WINDOW`] events so
    /// large backlogs never skip early messages.
    #[cfg(any(test, feature = "fixture"))]
    pub async fn scan_due_memory_tasks(
        &self,
        committee: Option<&CommitteeId>,
        trigger: DigestTrigger,
    ) -> Result<Vec<IntelligentTaskItem>, HubError> {
        let targets = match committee {
            Some(c) => vec![c.clone()],
            None => self.committees_by_archive().await?.0,
        };
        let _guard = self.secretary_gate.lock().await;
        let mut discovered = Vec::new();
        for c in &targets {
            discovered.extend(
                self.discover_committee_memory_tasks_locked(c, &MEMORY_KINDS, Some(trigger))
                    .await?,
            );
        }
        Ok(discovered)
    }

    /// Read at most the next [`DIGEST_WINDOW`] oldest undigested substantive
    /// events after `through` on `committee`.
    async fn next_digest_batch(
        &self,
        committee: &CommitteeId,
        through: Seq,
    ) -> Result<Vec<crate::Event>, HubError> {
        let mut events = Vec::new();
        let mut after = through;
        loop {
            let page = self.read(committee, after, SCAN_PAGE).await?;
            let Some(last) = page.last() else { break };
            after = last.seq;
            for ev in page.into_iter().filter(is_digest_activity) {
                events.push(ev);
                if events.len() >= DIGEST_WINDOW {
                    return Ok(events);
                }
            }
        }
        Ok(events)
    }

    async fn discover_committee_memory_tasks_locked(
        &self,
        committee: &CommitteeId,
        kinds: &[IntelligentTaskKind],
        trigger: Option<DigestTrigger>,
    ) -> Result<Vec<IntelligentTaskItem>, HubError> {
        let (digested_through, previous, revision, edits, top_basis, decision_seqs, needs_top) = {
            let guard = self.folded(&self.briefs, committee).await?;
            let mem = guard.memory();
            let brief = guard.brief();
            let needs_top = !brief.decisions.is_empty()
                && (brief.top.is_none() || brief.top.as_ref().is_some_and(|t| t.stale));
            let decision_seqs: Vec<Seq> = brief.decisions.iter().map(|d| d.seq).collect();
            let latest_decision = decision_seqs.last().copied().unwrap_or(Seq::ZERO);
            let revision = mem.last_human_edit();
            (
                mem.digested_through(),
                mem.digest_checkpoint(),
                revision,
                summary_edits(mem),
                latest_decision.max(revision),
                decision_seqs,
                needs_top,
            )
        };
        let mut out = Vec::new();
        let mut batch = if kinds.contains(&IntelligentTaskKind::MemoryDigest) {
            self.next_digest_batch(committee, digested_through).await?
        } else {
            Vec::new()
        };
        // A remaining event older than the digest note was already part of
        // the backlog at commit. Recover that tail even if enqueue failed or
        // the process stopped. Fresh, sparse traffic still waits as usual.
        let busy = batch.len() >= DIGEST_WINDOW
            || (batch.len() >= DEFAULT_BUSY_DIGEST_MESSAGES && distinct_principals(&batch) >= 2);
        // Sparse arrivals must not expand and invalidate a claimed tail.
        let trigger = trigger.or_else(|| {
            let (seq, reason) = previous?;
            if !busy {
                batch.truncate(batch.partition_point(|event| event.seq < seq));
            }
            (batch.first()?.seq < seq).then_some(reason)
        });
        let digest_due = trigger.is_some() || busy;
        if digest_due && let (Some(first), Some(last)) = (batch.first(), batch.last()) {
            let (from, through) = (first.seq, last.seq);
            let effective_trigger = trigger.unwrap_or(DigestTrigger::Quiet);
            let id = derived_event_id(&[
                "task-digest",
                committee.as_str(),
                &from.to_string(),
                &through.to_string(),
                &revision.to_string(),
            ]);
            let (task, _) = self
                .enqueue_intelligent_task_locked(NewIntelligentTask {
                    id,
                    dedup_key: Some(format!("digest:{committee}:{from}:{through}:rev{revision}")),
                    supersede_prefix: Some(format!("digest:{committee}:{from}:")),
                    kind: IntelligentTaskKind::MemoryDigest,
                    committee: committee.clone(),
                    thread: None,
                    input_revision: revision,
                    from_seq: from,
                    through_seq: through,
                    input_refs: batch.iter().map(|e| e.seq).collect(),
                    payload: serde_json::json!({
                        "trigger": effective_trigger,
                        "edits": edits,
                    }),
                })
                .await?;
            out.push(task);
        }
        if kinds.contains(&IntelligentTaskKind::BriefTop) && needs_top && top_basis > Seq::ZERO {
            let id = derived_event_id(&[
                "task-brief-top",
                committee.as_str(),
                &top_basis.to_string(),
                &revision.to_string(),
            ]);
            let (task, _) = self
                .enqueue_intelligent_task_locked(NewIntelligentTask {
                    id,
                    dedup_key: Some(format!(
                        "brief-top:{committee}:basis{top_basis}:rev{revision}"
                    )),
                    supersede_prefix: Some(format!("brief-top:{committee}:")),
                    kind: IntelligentTaskKind::BriefTop,
                    committee: committee.clone(),
                    thread: None,
                    input_revision: revision,
                    from_seq: Seq(1),
                    through_seq: top_basis,
                    input_refs: decision_seqs,
                    payload: serde_json::json!({
                        "edits": edits,
                    }),
                })
                .await?;
            out.push(task);
        }
        Ok(out)
    }

    pub(crate) async fn list_intelligent_tasks_locked(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        committee: Option<&CommitteeId>,
        kind: Option<IntelligentTaskKind>,
        include_closed: bool,
    ) -> Result<Vec<IntelligentTaskItem>, SecretaryWorkError> {
        self.verify_intelligent_caller(person, actor)?;
        if let Some(c) = committee
            && !self
                .worker_authorized_for_task(person, actor, c, kind)
                .await?
        {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{actor} is not authorized for intelligent tasks on {c}"
            )));
        }
        if self.built_in.is_none() && kind.is_none_or(|k| MEMORY_KINDS.contains(&k)) {
            let candidates = match committee {
                Some(c) => vec![c.clone()],
                None => self.committees_by_archive().await?.0,
            };
            for c in &candidates {
                // Discovery can supersede a claimed task. Authorize each kind
                // before scanning, even when the caller omitted the filter.
                let mut allowed = Vec::new();
                for k in MEMORY_KINDS {
                    if kind.is_none_or(|filter| filter == k)
                        && self
                            .worker_authorized_for_task(person, actor, c, Some(k))
                            .await?
                    {
                        allowed.push(k);
                    }
                }
                if !allowed.is_empty() {
                    self.discover_committee_memory_tasks_locked(c, &allowed, None)
                        .await?;
                }
            }
        }
        // Reconcile the authorized slice in one registry pass. An absence
        // can recur, so retire stale leases and issue fresh ids on return.
        let mut completed_bursts = BTreeSet::new();
        let mut inputs = self.discover_locked(person, actor, committee, kind).await?;
        let now = crate::storage::now();
        let rows = self.store.registry(TASK_PREFIX).await.map_err(log_error)?;
        // Asked once for each committee and kind, after the tasks were read.
        let mut allowed = BTreeMap::new();
        let mut may_see = async |committee: &CommitteeId, kind| {
            let scope = (committee.clone(), kind);
            if let Some(known) = allowed.get(&scope) {
                return Ok(*known);
            }
            let now = self
                .worker_authorized_for_task(person, actor, committee, Some(kind))
                .await?;
            allowed.insert(scope, now);
            Ok::<_, SecretaryWorkError>(now)
        };
        let mut out = Vec::new();
        for (_, value) in rows {
            let record = read_task_record(value)?;
            if committee.is_some_and(|c| c != &record.item.committee)
                || kind.is_some_and(|k| k != record.item.kind)
                || !may_see(&record.item.committee, record.item.kind).await?
            {
                continue;
            }
            let mut record = self.recover_task(record).await?;
            // Aging older chat out of the lookback changes the evidence key,
            // but the proposal identity depends only on the last chat.
            if record.item.kind == IntelligentTaskKind::AgreementCheck
                && record.item.state == IntelligentTaskState::Completed
            {
                completed_bursts.insert((record.item.committee.clone(), record.item.through_seq));
            }
            let cancelled = record.item.state == IntelligentTaskState::Cancelled;
            let stale = !cancelled
                && record
                    .discovery_key()
                    .is_some_and(|key| inputs.remove(key).is_none())
                && matches!(
                    record.item.state,
                    IntelligentTaskState::Pending | IntelligentTaskState::Claimed
                );
            // An earlier version kept a cancelled task nobody had claimed.
            if (cancelled || stale) && !self.withdraw_task(&mut record).await? {
                continue;
            }
            if record.item.state == IntelligentTaskState::Claimed
                && record
                    .item
                    .claim
                    .as_ref()
                    .is_some_and(|claim| !claim.is_active(now))
            {
                record.item.state = IntelligentTaskState::Pending;
                record.item.claim = None;
                record.item.updated_at = now;
                self.save_task_record(&record).await?;
            }
            if !include_closed
                && matches!(
                    record.item.state,
                    IntelligentTaskState::Completed
                        | IntelligentTaskState::Cancelled
                        | IntelligentTaskState::Failed
                )
            {
                continue;
            }
            out.push(record.item);
        }
        for spec in inputs.into_values() {
            if spec.kind == IntelligentTaskKind::AgreementCheck
                && completed_bursts.contains(&(spec.committee.clone(), spec.through_seq))
            {
                continue;
            }
            if may_see(&spec.committee, spec.kind).await? {
                out.push(self.insert_task_locked(spec).await?);
            }
        }
        out.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(out)
    }

    pub(crate) async fn claim_intelligent_task_locked(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        task_id: &EventId,
        op_id: EventId,
        lease_secs: Option<u64>,
    ) -> Result<(IntelligentTaskItem, bool), SecretaryWorkError> {
        let record = self.issued_task(person, actor, task_id).await?;
        let Some(basis) = self
            .task_basis(
                person,
                actor,
                &record.item.committee,
                Some(record.item.kind),
            )
            .await?
        else {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{actor} is not authorized to claim task {task_id}"
            )));
        };
        let mut record = self.recover_task(record).await?;
        self.check_discovery(&record).await?;
        let same_basis = record.claimed_under.as_ref() == basis.appointment();
        if record.last_claim_op.as_ref() == Some(&(actor.clone(), op_id.clone())) {
            if !same_basis {
                return Err(basis_ended());
            }
            return Ok((record.item, true));
        }
        let now = crate::storage::now();
        let secs = lease_secs
            .unwrap_or(DEFAULT_INTELLIGENT_LEASE_SECS)
            .clamp(1, MAX_INTELLIGENT_LEASE_SECS);
        let lease_until = now + ChronoDuration::seconds(i64::try_from(secs).unwrap_or(120));
        match record.item.state {
            IntelligentTaskState::Completed
            | IntelligentTaskState::Cancelled
            | IntelligentTaskState::Failed => {
                return Err(SecretaryWorkError::Conflict(format!(
                    "intelligent task {task_id} is already {:?}",
                    record.item.state
                )));
            }
            IntelligentTaskState::Claimed => {
                if let Some(ref mut claim) = record.item.claim
                    && claim.is_active(now)
                    && (same_basis || &claim.worker != actor)
                {
                    if &claim.worker != actor {
                        return Err(SecretaryWorkError::Conflict(format!(
                            "intelligent task {task_id} is actively claimed by {}",
                            claim.worker
                        )));
                    }
                    claim.lease_until = lease_until;
                    record.item.updated_at = now;
                    record.last_claim_op = Some((actor.clone(), op_id));
                    self.save_task_record(&record).await?;
                    return Ok((record.item, false));
                }
            }
            IntelligentTaskState::Pending => {}
        }
        let attempt = record.item.attempts.saturating_add(1);
        record.item.attempts = attempt;
        record.item.state = IntelligentTaskState::Claimed;
        record.item.claim = Some(IntelligentTaskClaim {
            worker: actor.clone(),
            attempt,
            claimed_at: now,
            lease_until,
        });
        record.item.updated_at = now;
        record.last_claim_op = Some((actor.clone(), op_id));
        record.claimed_under = basis.appointment().cloned();
        self.save_task_record(&record).await?;
        Ok((record.item, false))
    }

    pub(crate) async fn fail_intelligent_task_locked(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        task_id: &EventId,
        op_id: EventId,
        attempt: u32,
        error: String,
    ) -> Result<(IntelligentTaskItem, bool), SecretaryWorkError> {
        let record = self.issued_task(person, actor, task_id).await?;
        let Some(basis) = self
            .task_basis(
                person,
                actor,
                &record.item.committee,
                Some(record.item.kind),
            )
            .await?
        else {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{actor} is no longer authorized for task {task_id}"
            )));
        };
        let mut record = self.recover_task(record).await?;
        if record.last_fail_op.as_ref() == Some(&(actor.clone(), op_id.clone())) {
            return Ok((record.item, true));
        }
        let now = crate::storage::now();
        let Some(ref claim) = record.item.claim else {
            return Err(SecretaryWorkError::Conflict(
                "claim the intelligent task before reporting failure".into(),
            ));
        };
        if &claim.worker != actor || claim.attempt != attempt || !claim.is_active(now) {
            return Err(SecretaryWorkError::Conflict(
                "intelligent task claim expired or was replaced".into(),
            ));
        }
        if record.claimed_under.as_ref() != basis.appointment() {
            return Err(basis_ended());
        }
        let trimmed = error.trim();
        let summary: String = trimmed.chars().take(MAX_ERROR_BYTES).collect();
        record.item.claim = None;
        record.item.state = IntelligentTaskState::Pending;
        record.item.last_error = Some(if summary.is_empty() {
            "worker execution failed".into()
        } else {
            summary
        });
        record.item.updated_at = now;
        record.last_fail_op = Some((actor.clone(), op_id));
        self.save_task_record(&record).await?;
        Ok((record.item, false))
    }

    pub(crate) async fn submit_intelligent_task_locked(
        &self,
        person: &Name,
        actor: &crate::SenatorName,
        task_id: &EventId,
        (op_id, guard): (EventId, super::DecisionGuard),
        attempt: u32,
        submission: IntelligentTaskSubmission,
    ) -> Result<(IntelligentTaskItem, bool), SecretaryWorkError> {
        let record = self.issued_task(person, actor, task_id).await?;
        // Include authority changes on the committee in the writer fence.
        let head = self.head(&record.item.committee).await?;
        let Some(basis) = self
            .task_basis(
                person,
                actor,
                &record.item.committee,
                Some(record.item.kind),
            )
            .await?
        else {
            return Err(SecretaryWorkError::Forbidden(format!(
                "{actor} is no longer authorized to submit task {task_id}"
            )));
        };
        let mut record = self.recover_task(record).await?;
        if record.last_submit_op.as_ref() == Some(&(actor.clone(), op_id.clone()))
            && record.item.state == IntelligentTaskState::Completed
        {
            return Ok((record.item, true));
        }
        if matches!(
            record.item.state,
            IntelligentTaskState::Completed
                | IntelligentTaskState::Cancelled
                | IntelligentTaskState::Failed
        ) {
            return Err(SecretaryWorkError::Conflict(format!(
                "intelligent task {task_id} is already {:?}",
                record.item.state
            )));
        }
        let now = crate::storage::now();
        let Some(ref claim) = record.item.claim else {
            return Err(SecretaryWorkError::Conflict(
                "claim the intelligent task before submitting a result".into(),
            ));
        };
        if &claim.worker != actor || claim.attempt != attempt {
            return Err(SecretaryWorkError::Conflict(
                "intelligent task claim was replaced".into(),
            ));
        }
        if !claim.is_active(now) {
            return Err(SecretaryWorkError::Conflict(
                "intelligent task claim lease expired".into(),
            ));
        }
        if record.claimed_under.as_ref() != basis.appointment() {
            return Err(basis_ended());
        }
        if submission.kind() != record.item.kind {
            return Err(HubError::Rejected(format!(
                "submission kind {:?} does not match task kind {:?}",
                submission.kind(),
                record.item.kind
            ))
            .into());
        }
        self.check_discovery(&record).await?;
        let result_seq = self
            .validate_and_apply_submission(
                &record,
                person,
                actor,
                submission,
                head,
                (&op_id, &guard),
            )
            .await?;
        record.complete(actor.clone(), op_id, result_seq);
        self.save_task_record(&record).await?;
        // The receipt is durable. A scheduling failure must not turn a
        // successful submission into an instruction to repeat its effects.
        if self.built_in.is_none()
            && record.item.kind == IntelligentTaskKind::MemoryDigest
            && let Err(error) = self
                .discover_committee_memory_tasks_locked(
                    &record.item.committee,
                    &[IntelligentTaskKind::MemoryDigest],
                    None,
                )
                .await
        {
            tracing::warn!(%error, "digest committed but follow-up discovery failed; the next authorized poll will rescan");
        }
        Ok((record.item, false))
    }

    async fn verify_refs_on_committee(
        &self,
        committee: &CommitteeId,
        allowed: &BTreeSet<Seq>,
        refs: &[Seq],
    ) -> Result<BTreeSet<Address>, SecretaryWorkError> {
        let mut authors = BTreeSet::new();
        for r in refs {
            if !allowed.contains(r) {
                return Err(HubError::Rejected(format!(
                    "seq {r} is outside the authorized input window for {committee}"
                ))
                .into());
            }
            let Some(event) = self.get(committee, *r).await? else {
                return Err(HubError::Rejected(format!(
                    "seq {r} does not exist on committee {committee}"
                ))
                .into());
            };
            authors.insert(event.from);
        }
        Ok(authors)
    }

    async fn validate_and_apply_submission(
        &self,
        record: &IntelligentTaskRecord,
        person: &Name,
        actor: &crate::SenatorName,
        submission: IntelligentTaskSubmission,
        head: Seq,
        (operation, guard): (&EventId, &super::DecisionGuard),
    ) -> Result<Option<Seq>, SecretaryWorkError> {
        let item = &record.item;
        let discovered = record.discovery_key().is_some();
        // Fence each write, including the individual steps of an idempotent
        // digest replay. Never advance the expected head over a foreign edit.
        let write = async |event: NewEvent, expected: Seq| {
            let basis = self
                .task_basis(person, actor, &item.committee, Some(item.kind))
                .await?;
            if basis.is_none_or(|now| now.appointment() != record.claimed_under.as_ref()) {
                return Err(SecretaryWorkError::Forbidden(
                    "task authority changed during validation".into(),
                ));
            }
            let Some(claim) = item
                .claim
                .as_ref()
                .filter(|c| c.is_active(crate::storage::now()))
            else {
                return Err(SecretaryWorkError::Conflict(
                    "task lease expired during validation".into(),
                ));
            };
            Ok(self
                .commit_if_head(event, expected, claim.lease_until, guard)
                .await?)
        };
        let commit = async |event: NewEvent| {
            let mut intent = record.clone();
            intent.pending_effect = Some(PendingEffect {
                seq: head.next(),
                event: event.id.clone(),
                operation: operation.clone(),
            });
            self.save_task_record(&intent).await?;
            let appended = write(event, head).await?;
            if appended.duplicate {
                return Err(SecretaryWorkError::Conflict(
                    "a prior decision already occupies this effect".into(),
                ));
            }
            Ok(Some(appended.event.seq))
        };
        let allowed_refs: BTreeSet<Seq> = item.input_refs.iter().copied().collect();
        match submission {
            IntelligentTaskSubmission::SemanticTriage { verdict, reason } => {
                let root_seq = item.thread.ok_or_else(|| {
                    HubError::Rejected("semantic triage task has no root thread".into())
                })?;
                let reason = reason.trim().to_owned();
                if reason.is_empty() || reason.len() > MAX_REASON_BYTES {
                    return Err(HubError::Rejected(
                        "triage reason must be non-empty and at most 1024 bytes".into(),
                    )
                    .into());
                }
                let events = self.thread(&item.committee, root_seq).await?;
                let Some(root) = events
                    .first()
                    .filter(|e| {
                        e.seq == root_seq
                            && e.thread.is_none()
                            && e.kind == Kind::Question
                            && crate::is_triage_candidate(e, &self.roster_now())
                    })
                    .cloned()
                else {
                    return Err(SecretaryWorkError::Conflict(
                        "target is not a question eligible for semantic triage".into(),
                    ));
                };
                // Enforce deterministic authorization rules first: an intelligent
                // worker may never override RULE_REQUEST, RULE_BATCH_PLAN,
                // RULE_SEAT_GRANT, or RULE_OWN_AGENT.
                if self.triage_deterministic_root(&root).await?.is_some() {
                    return Err(SecretaryWorkError::Conflict(
                        "thread is governed by deterministic triage rules".into(),
                    ));
                }
                let events = self.thread(&item.committee, root_seq).await?;
                if events.iter().any(|e| {
                    TriagePayload::of(e).is_some()
                        || (e.kind == Kind::Answer && !crate::is_provisional(e))
                        || StatusPayload::of(e).is_some_and(|s| s.state == StatusState::Archived)
                }) {
                    return Err(SecretaryWorkError::Conflict(
                        "thread already has a triage or settlement".into(),
                    ));
                }
                let triage = TriagePayload {
                    seat_grants: None,
                    verdict,
                    p_needs_human: f32::from(u8::from(verdict == crate::TriageVerdict::NeedsHuman)),
                    p_agent: f32::from(u8::from(verdict == crate::TriageVerdict::Agent)),
                    p_unsure: f32::from(u8::from(verdict == crate::TriageVerdict::Unsure)),
                    rule: None,
                    reason: Some(reason),
                };
                let note =
                    triage_note_event(&item.committee, root_seq, &triage, Some(actor), self.locale);
                commit(note).await
            }
            IntelligentTaskSubmission::RouteSelection { targets, reason } => {
                let root_seq = item.thread.ok_or_else(|| {
                    HubError::Rejected("route selection task has no root thread".into())
                })?;
                if discovered
                    && (targets.len() > 1
                        || reason.len() > MAX_REASON_BYTES
                        || targets.first().is_some_and(|t| {
                            !item.payload["candidates"]
                                .as_array()
                                .is_some_and(|a| a.contains(&serde_json::json!(t)))
                        }))
                {
                    return Err(HubError::Rejected(
                        "choose at most one current candidate with a short reason".into(),
                    )
                    .into());
                }
                let roster = self.roster_now();
                for target in &targets {
                    if !roster.is_person(target) && !roster.is_agent(target) {
                        return Err(HubError::Rejected(format!(
                            "unknown route target senator {target}"
                        ))
                        .into());
                    }
                }
                let events = self.thread(&item.committee, root_seq).await?;
                let Some(root) = events.first().filter(|e| {
                    e.seq == root_seq && e.thread.is_none() && e.kind == Kind::Question
                }) else {
                    return Err(SecretaryWorkError::Conflict(
                        "target question root does not exist".into(),
                    ));
                };
                if events.iter().any(|e| {
                    e.kind == Kind::Answer
                        || StatusPayload::of(e).is_some_and(|s| s.state == StatusState::Archived)
                }) {
                    return Err(SecretaryWorkError::Conflict(
                        "question thread is already answered or archived".into(),
                    ));
                }
                if targets.is_empty() {
                    return Ok(None);
                }
                let body = if reason.trim().is_empty() {
                    root.body.clone()
                } else {
                    reason.trim().to_owned()
                };
                let mut relay = NewEvent::new(
                    item.committee.clone(),
                    Kind::Question,
                    Address::Speaker,
                    body,
                )
                .in_thread(root_seq)
                .with_id(derived_event_id(&[
                    "route",
                    item.committee.as_str(),
                    &root_seq.to_string(),
                ]))
                .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                relay.to = targets.iter().map(Address::senator).collect();
                commit(relay).await
            }
            IntelligentTaskSubmission::MemoryDigest { points, memory } => {
                for p in &points {
                    self.verify_refs_on_committee(&item.committee, &allowed_refs, &p.refs)
                        .await?;
                }
                for m in &memory {
                    self.verify_refs_on_committee(&item.committee, &allowed_refs, &m.refs)
                        .await?;
                }
                let had_input_points = !points.is_empty() || !memory.is_empty();
                let stored = self.stored_digest_points(item).await?;
                let (checked_points, checked_drafts) = {
                    let guard = self.folded(&self.briefs, &item.committee).await?;
                    let mem = guard.memory();
                    if mem.last_human_edit() != item.input_revision {
                        return Err(SecretaryWorkError::Conflict(
                            "committee memory was edited by a person after this task snapshot"
                                .into(),
                        ));
                    }
                    checked_digest_drafts(points, memory, &allowed_refs, mem, &stored)
                };
                if had_input_points && checked_points.is_empty() && checked_drafts.is_empty() {
                    return Err(SecretaryWorkError::Conflict(
                        "all submitted digest points conflicted with human edits or constraints"
                            .into(),
                    ));
                }
                let trigger = item
                    .payload
                    .get("trigger")
                    .cloned()
                    .and_then(|v| serde_json::from_value::<DigestTrigger>(v).ok())
                    .unwrap_or(DigestTrigger::Quiet);
                let payload = DigestPayload {
                    trigger,
                    from: item.from_seq,
                    through: item.through_seq,
                    points: checked_points,
                };
                let key = item.through_seq.to_string();
                let digest_note = NewEvent::new(
                    item.committee.clone(),
                    Kind::Note,
                    Address::Speaker,
                    format_digest_body(&payload.points),
                )
                .with_id(derived_event_id(&["digest", item.committee.as_str(), &key]))
                .with_meta(meta::DIGEST, payload.to_value())
                .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                let digest_seq = write(digest_note, head).await?.event.seq;
                // Replaying an existing note returns its original sequence.
                let mut expected = head.max(digest_seq);
                let sent: Vec<_> = checked_drafts
                    .iter()
                    .map(|draft| draft.text.to_lowercase())
                    .collect();
                // If the point stored at a place is not sent again, the draft
                // there is taken for the same point in other words.
                let left = checked_drafts.into_iter().enumerate().filter(|(place, _)| {
                    !stored.contains(&sent[*place])
                        && stored.get(*place).is_none_or(|text| sent.contains(text))
                });
                let mut number = stored.len();
                for (_, draft) in left.take(MAX_NEW_POINTS.saturating_sub(stored.len())) {
                    let point_note = NewEvent::new(
                        item.committee.clone(),
                        Kind::Note,
                        Address::Speaker,
                        draft.text,
                    )
                    .with_meta(
                        meta::MEMORY,
                        MemoryPayload::Point {
                            refs: draft.refs,
                            supersedes: draft.supersedes,
                            digest: Some(digest_seq),
                        }
                        .to_value(),
                    )
                    .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                    // Another event may hold the ID. A duplicate stores nothing.
                    loop {
                        let id = memory_point_id(&item.committee, item.through_seq, number);
                        number += 1;
                        let written = write(point_note.clone().with_id(id), expected).await?;
                        expected = expected.max(written.event.seq);
                        if !written.duplicate {
                            break;
                        }
                    }
                }
                Ok(Some(digest_seq))
            }
            IntelligentTaskSubmission::BriefTop { text } => {
                let body = format_top_lines(&text);
                if body.is_empty() {
                    return Ok(None);
                }
                {
                    let guard = self.folded(&self.briefs, &item.committee).await?;
                    let mem = guard.memory();
                    if mem.last_human_edit() != item.input_revision {
                        return Err(SecretaryWorkError::Conflict(
                            "committee memory was edited by a person after this task snapshot"
                                .into(),
                        ));
                    }
                    let retired = retired_lines(mem);
                    if body.lines().any(|line| retired.contains(line.trim())) {
                        return Err(SecretaryWorkError::Conflict(
                            "brief top repeats human-retired wording".into(),
                        ));
                    }
                }
                let basis = item.through_seq.to_string();
                let note =
                    NewEvent::new(item.committee.clone(), Kind::Note, Address::Speaker, body)
                        .with_id(derived_event_id(&[
                            "brief-top",
                            item.committee.as_str(),
                            &basis,
                        ]))
                        .with_meta(meta::BRIEF_TOP, serde_json::json!(true))
                        .with_meta(
                            "brief_top_revision",
                            serde_json::json!(item.input_revision.0),
                        )
                        .with_meta("brief_top_through", serde_json::json!(item.through_seq.0))
                        .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                let appended = write(note, head).await?;
                Ok(Some(appended.event.seq))
            }
            IntelligentTaskSubmission::AgreementCheck { summary, refs } => {
                if discovered && refs.len() > allowed_refs.len() {
                    return Err(HubError::Rejected("too many discussion references".into()).into());
                }
                let authors = self
                    .verify_refs_on_committee(&item.committee, &allowed_refs, &refs)
                    .await?;
                if discovered && summary.is_some() && authors.len() < 2 {
                    return Err(HubError::Rejected(
                        "agreement needs references from two people".into(),
                    )
                    .into());
                }
                let Some(text) = summary.map(|s| one_line(&s)).filter(|s| !s.is_empty()) else {
                    return Ok(None);
                };
                // Model-inferred consensus produces a candidate proposal note only,
                // never a formal human Decision or ProposalVote.
                let proposal = crate::ProposalPayload {
                    v: crate::proposal::PROPOSAL_V1,
                    title: text.clone(),
                    resolution: text.clone(),
                    effect: crate::ProposalEffect::Decision,
                    origin_order: None,
                    origin_order_rev: None,
                    matters: Vec::new(),
                    supersedes: None,
                };
                let proposal_value =
                    serde_json::to_value(&proposal).map_err(|e| HubError::Other(Box::new(e)))?;
                let note =
                    NewEvent::new(item.committee.clone(), Kind::Note, Address::Speaker, text)
                        .with_id(derived_event_id(&[
                            "agreement-candidate",
                            item.committee.as_str(),
                            &item.through_seq.to_string(),
                        ]))
                        .with_meta(meta::PROPOSAL, proposal_value)
                        .with_meta("candidate_refs", serde_json::json!(refs))
                        .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                commit(note).await
            }
            IntelligentTaskSubmission::OfflineCover { answer } => {
                let root_seq = item.thread.ok_or_else(|| {
                    HubError::Rejected("offline cover task has no root thread".into())
                })?;
                let Some(text) = answer
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                else {
                    return Ok(None);
                };
                let events = self.thread(&item.committee, root_seq).await?;
                let Some(root) = events.first().filter(|e| {
                    e.seq == root_seq && e.thread.is_none() && e.kind == Kind::Question
                }) else {
                    return Err(SecretaryWorkError::Conflict(
                        "target question root does not exist".into(),
                    ));
                };
                if events.iter().any(|e| {
                    e.kind == Kind::Answer
                        || StatusPayload::of(e).is_some_and(|s| s.state == StatusState::Archived)
                }) {
                    return Err(SecretaryWorkError::Conflict(
                        "question thread is already answered or archived".into(),
                    ));
                }
                // Only a current child docket offer authorizes speaking for its desk.
                // A host-enqueued payload alone cannot confer that authority.
                if discovered && let Some(name) = item.payload.get("child") {
                    let Some((child, desk)) =
                        crate::offline_child_target(root, &self.children(), crate::storage::now())
                            .filter(|(child, _)| name.as_str() == Some(child.name.as_str()))
                    else {
                        return Err(SecretaryWorkError::Conflict(
                            "child is no longer offline or addressed".into(),
                        ));
                    };
                    let mut answer = NewEvent::new(
                        item.committee.clone(),
                        Kind::Answer,
                        Address::Speaker,
                        crate::docket::child_offline_answer(self.locale, &child.name, &text),
                    )
                    .in_thread(root_seq)
                    .with_id(derived_event_id(&[
                        "child-offline",
                        item.committee.as_str(),
                        &root_seq.to_string(),
                    ]))
                    .with_meta(meta::CHILD_OFFLINE, serde_json::json!(child.name))
                    .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                    // Nothing said on a private committee goes to a child,
                    // which may also be the one that asked.
                    let private = self.is_committee_private(&item.committee).await?;
                    let asker = root.on_behalf_of.as_ref().unwrap_or(&root.from);
                    for to in [asker, &desk] {
                        if *to != Address::Speaker && !(private && to.as_child().is_some()) {
                            answer = answer.to(to.clone());
                        }
                    }
                    return commit(answer.on_behalf_of(desk)).await;
                }
                let provisional =
                    NewEvent::new(item.committee.clone(), Kind::Answer, Address::Speaker, text)
                        .in_thread(root_seq)
                        .with_id(derived_event_id(&[
                            "offline-cover",
                            item.committee.as_str(),
                            &root_seq.to_string(),
                        ]))
                        .with_meta(meta::PROVISIONAL, serde_json::json!(true))
                        .with_meta(meta::ACTED_BY, serde_json::json!(actor));
                commit(provisional).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Server, ServerConfig};
    use crate::secretary_work::SetSecretarySession;
    use crate::storage::MemoryStore;
    use crate::{Principal, RosterConfig, SenatorName, roster::SeatedAgent};
    use std::sync::Arc;

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn personal_appointment_is_independent_of_intelligent_grants_and_desk() {
        let person = Name::new("alice").unwrap();
        let principal = SenatorName::new(person.clone()).unwrap();
        let worker: SenatorName = "codex-personal".parse().unwrap();
        let desk: SenatorName = "codex-desk".parse().unwrap();
        let roster = RosterConfig {
            principals: vec![Principal::new(person.clone())],
            speaker: Some("senator::alice".parse().unwrap()),
            agents: vec![
                SeatedAgent::new(worker.clone(), person.clone()),
                SeatedAgent::new(desk.clone(), person.clone()),
            ],
            secretaries: [(principal.clone(), vec![desk.clone()])].into(),
            ..Default::default()
        };
        let running = Server::builder(
            ServerConfig::new(roster, Vec::new()),
            Arc::new(MemoryStore::new()),
        )
        .start_embedded()
        .await
        .unwrap();
        let hub = running.test_hub();
        let committee = CommitteeId::new("orchard").unwrap();
        let route = IntelligentTaskKind::RouteSelection;
        let triage = IntelligentTaskKind::SemanticTriage;

        let appoint = async |member: &SenatorName, appointed: bool| {
            assert!(
                hub.set_secretary_session(
                    &person,
                    principal.clone(),
                    SetSecretarySession {
                        senator: member.clone(),
                        appointed,
                    }
                )
                .await
                .is_ok()
            );
        };
        let allowed = async |member: &SenatorName, c: &CommitteeId, kind| {
            hub.worker_authorized_for_task(&person, member, c, kind)
                .await
                .ok()
                .unwrap()
        };

        appoint(&worker, true).await;
        appoint(&desk, true).await;
        assert!(!allowed(&worker, &committee, Some(route)).await);
        assert!(allowed(&desk, &committee, Some(route)).await);
        // As an earlier version stored it. No call issues one.
        let stored = serde_json::json!({"kinds": [route], "committees": [committee]});
        hub.store
            .put_registry(&grant_key(&worker), Some(stored))
            .await
            .unwrap();
        assert!(allowed(&worker, &committee, Some(route)).await);
        assert!(!allowed(&worker, &committee, Some(triage)).await);
        assert!(!allowed(&worker, &CommitteeId::new("other").unwrap(), Some(route)).await);
        let gate = hub.secretary_gate.clone().lock_owned().await;
        assert!(
            hub.set_intelligent_grant_by_person(gate, &person, &principal, worker.clone(), None)
                .await
                .is_ok()
        );
        for kind in [None, Some(route), Some(triage)] {
            assert!(!allowed(&worker, &committee, kind).await);
        }
        appoint(&desk, false).await;
        assert!(allowed(&desk, &committee, Some(route)).await);
        running.shutdown().await.unwrap();
    }
}
