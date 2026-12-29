//! Poll-driven discovery. Rebuild the same inputs at claim and submission so
//! the registry is never an authority on today's docket, seats or presence.
use super::*;
use crate::engine::actors::committee::CommitteeMsg;
use crate::{Awaiting, Event, SenatorName};
use IntelligentTaskKind as Task;
use serde_json::{Value, json};
use std::collections::BTreeMap;

const DISCOVERY: &str = "discovery-v1:";
pub(super) type Inputs = BTreeMap<String, NewIntelligentTask>;

fn offer(
    out: &mut Inputs,
    c: &CommitteeId,
    kind: Task,
    thread: Option<Seq>,
    refs: Vec<Seq>,
    payload: Value,
) {
    let (Some(&first), Some(&last)) = (refs.first(), refs.last()) else {
        return;
    };
    let key = format!(
        "{DISCOVERY}{}",
        derived_event_id(&[
            c.as_str(),
            &json!(kind).to_string(),
            &json!(refs).to_string(),
            &payload.to_string()
        ])
    );
    out.insert(
        key.clone(),
        NewIntelligentTask {
            id: EventId::new(),
            dedup_key: Some(key),
            supersede_prefix: None,
            kind,
            committee: c.clone(),
            thread,
            input_revision: last,
            from_seq: first,
            through_seq: last,
            input_refs: refs,
            payload,
        },
    );
}

impl IntelligentTaskRecord {
    pub(super) fn discovery_key(&self) -> Option<&str> {
        self.dedup_key
            .as_deref()
            .filter(|key| key.starts_with(DISCOVERY))
    }
}

impl ServerHub {
    pub(super) async fn discover_locked(
        &self,
        person: &Name,
        actor: &SenatorName,
        committee: Option<&CommitteeId>,
        kind: Option<Task>,
    ) -> Result<Inputs, SecretaryWorkError> {
        let mut inputs = Inputs::new();
        if matches!(kind, Some(Task::BriefTop | Task::MemoryDigest)) {
            return Ok(inputs);
        }
        let committees = match committee {
            Some(c) => vec![c.clone()],
            None => self.committees().await?,
        };
        for c in committees {
            let mut kinds = BTreeSet::new();
            for k in [
                Task::SemanticTriage,
                Task::RouteSelection,
                Task::OfflineCover,
                Task::AgreementCheck,
            ] {
                if kind.is_none_or(|filter| filter == k)
                    && self
                        .worker_authorized_for_task(person, actor, &c, Some(k))
                        .await?
                {
                    kinds.insert(k);
                }
            }
            if !kinds.is_empty() {
                self.collect_inputs(&c, &kinds, None, &mut inputs).await?;
            }
        }
        Ok(inputs)
    }

    pub(super) async fn check_discovery(
        &self,
        record: &IntelligentTaskRecord,
    ) -> Result<(), SecretaryWorkError> {
        let Some(key) = record.discovery_key() else {
            return Ok(());
        };
        let item = &record.item;
        let mut inputs = Inputs::new();
        self.collect_inputs(
            &item.committee,
            &BTreeSet::from([item.kind]),
            item.thread,
            &mut inputs,
        )
        .await?;
        if !inputs.contains_key(key) {
            return Err(SecretaryWorkError::Conflict(
                "intelligent task inputs are no longer current".into(),
            ));
        }
        Ok(())
    }

    async fn collect_inputs(
        &self,
        c: &CommitteeId,
        kinds: &BTreeSet<Task>,
        only: Option<Seq>,
        out: &mut Inputs,
    ) -> Result<(), HubError> {
        if self.built_in.is_some()
            || self
                .ask_writer(c, CommitteeMsg::IsArchived)
                .await?
                .is_some()
        {
            return Ok(());
        }
        let roster = self.roster_now();
        if kinds.contains(&Task::AgreementCheck) {
            // Match the built-in burst bounds. Never mix platforms, groups,
            // rehearsals, bots or agents with real people's discussion.
            let after = Seq(self.head(c).await?.0.saturating_sub(400));
            let mut groups = BTreeMap::<_, Vec<Event>>::new();
            for e in self.read(c, after, 400).await? {
                if e.kind != Kind::Chat
                    || e.is_bot_chat()
                    || e.is_simulated()
                    || !roster.is_human_person_address(&e.from)
                    || e.on_behalf_of.is_some()
                {
                    continue;
                }
                let Some(source) = &e.source else { continue };
                let burst = groups
                    .entry((source.platform.clone(), source.group_id.clone()))
                    .or_default();
                if burst
                    .last()
                    .is_some_and(|prev| e.ts - prev.ts > ChronoDuration::minutes(30))
                {
                    burst.clear();
                }
                burst.push(e);
            }
            for events in groups.values() {
                let burst = &events[events.len().saturating_sub(60)..];
                if distinct_principals(burst) >= 2 {
                    offer(
                        out,
                        c,
                        Task::AgreementCheck,
                        None,
                        burst.iter().map(|e| e.seq).collect(),
                        Value::Null,
                    );
                }
            }
        }
        if kinds.contains(&Task::SemanticTriage) {
            let untriaged = self.with_tasks(c, |board| {
                board
                    .threads_where(|t| {
                        t.state == StatusState::Processing
                            && only.is_none_or(|seq| seq == t.root)
                            && t.kind == Kind::Question
                            && !t.answered
                            && t.triage.is_none()
                            && t.takeover.is_none()
                            && t.escalation.is_none()
                            && t.waiting.is_none()
                    })
                    .into_iter()
                    .map(|t| t.root)
                    .collect::<Vec<Seq>>()
            });
            for seq in untriaged.await? {
                let Some(root) = self.get(c, seq).await? else {
                    continue;
                };
                if !root.is_simulated()
                    && crate::is_triage_candidate(&root, &roster)
                    && crate::deterministic_root_triage(&root, &roster, self.locale).is_none()
                {
                    self.offer_question(out, &root, Task::SemanticTriage, Value::Null)
                        .await?;
                }
            }
        }
        if kinds.contains(&Task::RouteSelection) || kinds.contains(&Task::OfflineCover) {
            let mut seated = Vec::new();
            if kinds.contains(&Task::RouteSelection) {
                for agent in self.committee_agents(c).await? {
                    if let Some(person) = roster.owner_of(&agent)
                        && self.can_access_committee(person, c, None).await?
                    {
                        seated.push(agent);
                    }
                }
                seated.sort();
            }
            for entry in self.docket(c).await?.items {
                let root = entry.event;
                // What is asked inside the thread of somebody else moves nobody's root.
                let inside = entry.waiting.is_some() && !crate::awaits_speaker(&root);
                if inside
                    || only.is_some_and(|seq| seq != root.seq)
                    || root.kind != Kind::Question
                    || root.thread.is_some()
                    || root.is_hosted_approval(&roster.people())
                    || root.is_chair_discussion()
                    || root.is_simulated()
                {
                    continue;
                }
                match entry.awaiting {
                    Awaiting::Away { agents }
                        if kinds.contains(&Task::OfflineCover)
                            && agents.iter().all(|a| roster.is_agent(a)) =>
                    {
                        self.offer_question(out, &root, Task::OfflineCover, json!({"away":agents}))
                            .await?;
                    }
                    Awaiting::ChildOffline { child } if kinds.contains(&Task::OfflineCover) => {
                        self.offer_question(out, &root, Task::OfflineCover, json!({"child":child}))
                            .await?;
                    }
                    awaiting @ (Awaiting::Pick { .. } | Awaiting::Addressed)
                        if kinds.contains(&Task::RouteSelection) =>
                    {
                        let mut candidates = seated.clone();
                        if let Awaiting::Pick {
                            candidates: allowed,
                            owner,
                        } = awaiting
                        {
                            candidates.retain(|a| {
                                allowed.contains(a)
                                    && owner.as_ref().is_none_or(|p| roster.owner_of(a) == Some(p))
                            });
                        }

                        if !candidates.is_empty() {
                            self.offer_question(
                                out,
                                &root,
                                Task::RouteSelection,
                                json!({"candidates":candidates}),
                            )
                            .await?;
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    async fn offer_question(
        &self,
        out: &mut Inputs,
        root: &Event,
        kind: Task,
        payload: Value,
    ) -> Result<(), HubError> {
        let events = self.thread(&root.committee, root.seq).await?;
        if events.iter().any(|e| {
            (e.kind == Kind::Answer && (kind != Task::SemanticTriage || !crate::is_provisional(e)))
                || TriagePayload::of(e).is_some_and(|t| {
                    kind == Task::SemanticTriage || t.verdict == crate::TriageVerdict::NeedsHuman
                })
                || StatusPayload::of(e).is_some_and(|s| {
                    s.takeover.is_some()
                        || s.escalated_to.is_some()
                        || s.waiting_on.is_some()
                        || matches!(s.state, StatusState::Archived | StatusState::Suspended)
                })
        }) {
            return Ok(());
        }
        offer(
            out,
            &root.committee,
            kind,
            Some(root.seq),
            events.iter().map(|e| e.seq).collect(),
            payload,
        );
        Ok(())
    }
}

// These start the HTTP server to reach its hub.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Server, ServerConfig};
    use crate::storage::MemoryStore;
    use crate::{Principal, RosterConfig};
    use std::sync::Arc;

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn memory_submission_requires_current_head_and_live_lease() {
        let person = Name::new("alice").unwrap();
        let actor = SenatorName::new(person.clone()).unwrap();
        let roster = RosterConfig {
            principals: vec![Principal::new(person.clone())],
            speaker: Some("senator::alice".parse().unwrap()),
            ..Default::default()
        };
        let running = Server::builder(
            ServerConfig::new(roster, Vec::new()),
            Arc::new(MemoryStore::new()),
        )
        .start_embedded()
        .await
        .unwrap();
        let hub = &running.test_hub();
        let committee = CommitteeId::new("test").unwrap();
        hub.append(NewEvent::new(
            committee.clone(),
            Kind::Decision,
            Address::senator(&actor),
            "use SQLite",
        ))
        .await
        .unwrap();
        let tasks = hub
            .scan_due_memory_tasks(Some(&committee), DigestTrigger::Quiet)
            .await
            .unwrap();
        assert_eq!(tasks.len(), 2);
        let guard = Arc::new(hub.secretary_gate.clone().lock_owned().await);
        for task in tasks {
            let mut record = hub.load_task_record(&task.id).await.unwrap().unwrap();
            let now = crate::storage::now();
            record.item.state = IntelligentTaskState::Claimed;
            record.item.claim = Some(IntelligentTaskClaim {
                worker: actor.clone(),
                attempt: 1,
                claimed_at: now,
                lease_until: now + ChronoDuration::minutes(1),
            });
            let submission = match task.kind {
                Task::MemoryDigest => IntelligentTaskSubmission::MemoryDigest {
                    points: vec![],
                    memory: vec![],
                },
                Task::BriefTop => IntelligentTaskSubmission::BriefTop {
                    text: "use SQLite".into(),
                },
                _ => unreachable!(),
            };
            let head = hub.head(&committee).await.unwrap();
            // Model a committee append between the snapshot and the writer.
            hub.append(NewEvent::new(
                committee.clone(),
                Kind::Note,
                Address::Speaker,
                "intervening change",
            ))
            .await
            .unwrap();
            let op = EventId::new();
            let apply = async |record: &IntelligentTaskRecord, expected| {
                hub.validate_and_apply_submission(
                    record,
                    &person,
                    &actor,
                    submission.clone(),
                    expected,
                    (&op, &guard),
                )
                .await
            };
            assert!(matches!(
                apply(&record, head).await,
                Err(SecretaryWorkError::Hub(HubError::Rejected(_)))
            ));
            record.item.claim.as_mut().unwrap().lease_until = now;
            assert!(matches!(
                apply(&record, head.next()).await,
                Err(SecretaryWorkError::Conflict(_))
            ));
            assert_eq!(hub.head(&committee).await.unwrap(), head.next());
        }
        drop(guard);
        running.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn returning_child_cannot_change_presence_mid_submission() {
        let alice = Name::new("alice").unwrap();
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone())],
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
        let name = Name::new("south").unwrap();
        let mut child = crate::ChildSenate::new(name.clone(), SenatorName::new(alice).unwrap());
        let offline = chrono::Utc::now() - ChronoDuration::minutes(10);
        child.last_seen = Some(offline);
        hub.register_child(child).await.unwrap();
        // secretary_work holds this from discovery validation through append.
        let submitting = hub.secretary_gate.lock().await;
        let returning = hub.set_child_seats(&name, vec![]);
        tokio::pin!(returning);
        assert!(futures::poll!(&mut returning).is_pending());
        assert_eq!(hub.child(&name).unwrap().last_seen, Some(offline));
        drop(submitting);
        assert!(returning.await.unwrap().last_seen > Some(offline));
        running.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn writer_rejects_intervening_append_but_accepts_current_head() {
        let roster = RosterConfig {
            principals: vec![Principal::new(Name::new("alice").unwrap())],
            ..Default::default()
        };
        let running = Server::builder(
            ServerConfig::new(roster, Vec::new()),
            Arc::new(MemoryStore::new()),
        )
        .start_embedded()
        .await
        .unwrap();
        let hub = &running.test_hub();
        let committee = CommitteeId::new("test").unwrap();
        let note = |body| NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, body);
        let before = hub.head(&committee).await.unwrap();
        let latest = hub
            .append(note("intervening change"))
            .await
            .unwrap()
            .event
            .seq;
        let result = note("validated result");
        let deadline = crate::storage::now() + ChronoDuration::minutes(1);
        let guard = Arc::new(hub.secretary_gate.clone().lock_owned().await);
        assert!(matches!(
            hub.commit_if_head(result.clone(), before, deadline, &guard)
                .await,
            Err(HubError::Rejected(_))
        ));
        assert_eq!(hub.head(&committee).await.unwrap(), latest);
        assert!(matches!(
            hub.commit_if_head(result.clone(), latest, crate::storage::now(), &guard)
                .await,
            Err(HubError::Rejected(_))
        ));
        let written = hub
            .commit_if_head(result, latest, deadline, &guard)
            .await
            .unwrap();
        assert!(!written.duplicate);
        let latest = written.event.seq;
        let result = note("queued result");
        // The first poll enqueues on the live writer. Cancel the RPC before
        // the current-thread runtime can schedule that writer.
        {
            let call = hub.commit_if_head(result, latest, deadline, &guard);
            tokio::pin!(call);
            assert!(futures::poll!(&mut call).is_pending());
        }
        drop(guard);
        assert!(hub.secretary_gate.try_lock().is_err());
        let _next = hub.secretary_gate.lock().await;
        assert_eq!(hub.head(&committee).await.unwrap().0, latest.0 + 1);
        drop(_next);
        running.shutdown().await.unwrap();
    }
}
