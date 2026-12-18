use crate::hub::FixtureBackend;
use crate::{DelegationPresence, Kind, Roster};
use async_trait::async_trait;
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use tokio::sync::broadcast;

use super::*;
use crate::continuity::{CheckpointFiles, CheckpointPayload, CheckpointTrigger};
use crate::event::{BindingAction, BindingPayload, GroupRole, meta};
use crate::roster::{Principal, SeatedAgent};

fn path(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

/// A hub over a vector: only the required methods, so every default is
/// the one under test.
struct VecHub {
    logs: Mutex<BTreeMap<CommitteeId, Vec<Event>>>,
    roster: Roster,
    connected: Mutex<HashSet<SenatorName>>,
    tx: broadcast::Sender<Event>,
}

impl VecHub {
    /// alice runs claude and codex, bob runs copilot, carol none.
    fn new() -> Self {
        Self::with(
            Roster::new(
                vec![
                    Principal::new(name("alice")),
                    Principal::new(name("bob")),
                    Principal::new(name("carol")),
                ],
                vec![
                    SeatedAgent::new(path("claude"), name("alice")),
                    SeatedAgent::new(path("codex"), name("alice")),
                    SeatedAgent::new(path("copilot"), name("bob")),
                ],
            )
            .unwrap(),
        )
    }

    fn with(roster: Roster) -> Self {
        Self {
            logs: Mutex::default(),
            roster,
            connected: Mutex::default(),
            tx: broadcast::channel(16).0,
        }
    }

    fn connect(&self, agent: &str) {
        self.connected.lock().unwrap().insert(path(agent));
    }
}

#[async_trait]
impl FixtureBackend for VecHub {
    async fn append(&self, event: NewEvent) -> Result<Appended, HubError> {
        if !event.is_resolved() {
            return Err(HubError::Rejected("unresolved recipient".into()));
        }
        let mut logs = self.logs.lock().unwrap();
        let log = logs.entry(event.committee.clone()).or_default();
        if let Some(stored) = log.iter().find(|e| e.id == event.id) {
            return Ok(Appended {
                event: stored.clone(),
                duplicate: true,
            });
        }
        let stored = event.into_event(Seq(log.len() as u64 + 1), Utc::now());
        log.push(stored.clone());
        let _ = self.tx.send(stored.clone());
        Ok(Appended {
            event: stored,
            duplicate: false,
        })
    }

    async fn read(
        &self,
        committee: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Event>, HubError> {
        let logs = self.logs.lock().unwrap();
        Ok(logs
            .get(committee)
            .into_iter()
            .flatten()
            .filter(|e| e.seq > after)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn get(&self, committee: &CommitteeId, seq: Seq) -> Result<Option<Event>, HubError> {
        Ok(self
            .read(committee, Seq(seq.0.saturating_sub(1)), 1)
            .await?
            .pop())
    }

    fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.tx.subscribe()
    }

    async fn committees(&self) -> Result<Vec<CommitteeId>, HubError> {
        Ok(self.logs.lock().unwrap().keys().cloned().collect())
    }

    async fn roster(&self) -> Result<Roster, HubError> {
        Ok(self.roster.clone())
    }

    async fn is_agent_connected(&self, _committee: &CommitteeId, agent: &SenatorName) -> bool {
        self.connected.lock().unwrap().contains(agent)
    }

    async fn cursor(&self, _committee: &CommitteeId, _name: &str) -> Result<Seq, HubError> {
        Ok(Seq::ZERO)
    }

    async fn set_cursor(
        &self,
        _committee: &CommitteeId,
        _name: &str,
        _seq: Seq,
    ) -> Result<(), HubError> {
        Ok(())
    }

    async fn epoch(&self) -> Result<String, HubError> {
        Ok("test".into())
    }

    async fn put_mirror(&self, _mirror: MirrorRef) -> Result<(), HubError> {
        Ok(())
    }

    async fn mirrors_of_seq(
        &self,
        _committee: &CommitteeId,
        _seq: Seq,
        _platform: &str,
    ) -> Result<Vec<MirrorRef>, HubError> {
        Ok(Vec::new())
    }

    async fn mirror_of_message(
        &self,
        _platform: &str,
        _message_ref: &str,
    ) -> Result<Option<MirrorRef>, HubError> {
        Ok(None)
    }
}

fn ev(kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(c(), kind, addr(from), body)
}

fn at(agent: &str, state: PresenceState, owner: Option<&str>) -> AgentPresence {
    AgentPresence {
        dir: None,
        branch: None,
        hosted: None,
        paused: false,
        agent: path(agent),
        state,
        since: Utc::now(),
        since_seq: Seq(1),
        seq: Some(Seq(1)),
        last_seen: None,
        cursor: Some(Seq(4)),
        lag: None,
        new_owner: owner.map(path),
        duty: None,
    }
}

#[test]
fn reassignment_rules() {
    let people = People::new([name("alice"), name("bob")]);
    let now = Utc::now();
    let alice = path("claude");
    let bob = path("copilot");
    // From any state, also with no presence known.
    let p = reassign_transition(&[], &people, Seq(9), &alice, &bob, now)
        .unwrap()
        .unwrap();
    assert_eq!(p.state, PresenceState::Reassigned);
    assert_eq!(p.new_owner, Some(bob.clone()));
    let online = [at("claude", PresenceState::Online, None)];
    let p = reassign_transition(&online, &people, Seq(9), &alice, &bob, now)
        .unwrap()
        .unwrap();
    assert_eq!(p.previous, Some(PresenceState::Online));
    assert_eq!(p.lag, Some(5));
    // Already so; undo; nothing to undo; no chains.
    let moved = [at("claude", PresenceState::Reassigned, Some("copilot"))];
    assert_eq!(
        reassign_transition(&moved, &people, Seq(9), &alice, &bob, now),
        Ok(None)
    );
    let back = reassign_transition(&moved, &people, Seq(9), &alice, &alice, now)
        .unwrap()
        .unwrap();
    assert_eq!(back.state, PresenceState::Online);
    assert_eq!(back.new_owner, None);
    assert_eq!(
        reassign_transition(&online, &people, Seq(9), &alice, &alice, now),
        Err(ReassignRefused::NotReassigned(alice.clone()))
    );
    let bob_moved = [at("copilot", PresenceState::Reassigned, Some("aider"))];
    assert_eq!(
        reassign_transition(&bob_moved, &people, Seq(9), &alice, &bob, now),
        Err(ReassignRefused::OwnerReassigned(bob.clone()))
    );
}

#[test]
fn work_is_reassigned_between_agents_named_in_full() {
    let people = People::new([name("alice"), name("bob")]);
    let now = Utc::now();
    let alice = path("claude");
    // A person is not an agent, on either side.
    assert_eq!(
        reassign_transition(&[], &people, Seq(9), &alice, &path("bob"), now),
        Err(ReassignRefused::NotAnAgent(path("bob")))
    );
    assert_eq!(
        reassign_transition(&[], &people, Seq(9), &path("alice"), &path("copilot"), now),
        Err(ReassignRefused::NotAnAgent(path("alice")))
    );
    // One of a person's agents may hand its work to another of theirs,
    // and that is not an undo.
    let p = reassign_transition(&[], &people, Seq(9), &alice, &path("codex"), now)
        .unwrap()
        .unwrap();
    assert_eq!(p.state, PresenceState::Reassigned);
    assert_eq!(p.new_owner, Some(path("codex")));
    // A sibling being reassigned does not make this agent so.
    let sibling = [at("codex", PresenceState::Reassigned, Some("copilot"))];
    assert_eq!(
        reassign_transition(&sibling, &people, Seq(9), &alice, &alice, now),
        Err(ReassignRefused::NotReassigned(alice.clone()))
    );

    let event = reassign_event(c(), &p, &name("pm"));
    assert_eq!(event.on_behalf_of, Some(addr("senator::pm")));
    assert_eq!(event.from, Address::Committee);
}

#[tokio::test]
async fn the_wildcard_is_resolved_before_anything_is_appended() {
    let question = || ev(Kind::Question, "senator::carol", "?");

    // One agent on the committee: it goes to that agent.
    let one = VecHub::with(
        Roster::new(
            vec![Principal::new(name("carol"))],
            vec![SeatedAgent::new(path("copilot"), name("carol"))],
        )
        .unwrap(),
    );
    let appended = one
        .resolve_and_append(question().to(addr("senator::*")))
        .await
        .unwrap();
    assert_eq!(appended.event.to, [addr("senator::copilot")]);
    // None: to the Senate's person.
    let none = VecHub::with(Roster::of_person(name("carol")));
    let appended = none
        .resolve_and_append(question().to(addr("senator::*")))
        .await
        .unwrap();
    assert_eq!(appended.event.to, [addr("senator::carol")]);
    // Several: refused with the candidates, and nothing is stored.
    let hub = VecHub::new();
    let err = hub
        .resolve_and_append(question().to(addr("senator::*")))
        .await
        .unwrap_err();
    match err {
        HubError::Unresolved(ResolveError::Ambiguous { candidates }) => {
            assert_eq!(candidates, [path("claude"), path("codex"), path("copilot")]);
        }
        other => panic!("{other}"),
    }
    assert!(hub.read(&c(), Seq::ZERO, 10).await.unwrap().is_empty());
    // A plain append never stores a wildcard.
    assert!(matches!(
        hub.append(question().to(addr("senator::*"))).await,
        Err(HubError::Rejected(_))
    ));
    assert!(hub.read(&c(), Seq::ZERO, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_delegation_is_reachable_through_any_one_connected_agent() {
    let hub = VecHub::new();
    hub.connect("codex");
    assert!(!hub.is_agent_connected(&c(), &path("claude")).await);
    assert_eq!(
        hub.delegation_presence(&c(), &name("alice")).await.unwrap(),
        DelegationPresence::Present
    );
    assert_eq!(
        hub.delegation_presence(&c(), &name("bob")).await.unwrap(),
        DelegationPresence::Absent
    );
    assert_eq!(
        hub.delegation_presence(&c(), &name("carol")).await.unwrap(),
        DelegationPresence::NoAgents
    );
}

#[tokio::test]
async fn thread_and_search_scan_the_log() {
    let hub = VecHub::new();
    let q = hub
        .append(ev(Kind::Question, "senator::copilot", "Which HEADER?").to(addr("senator::claude")))
        .await
        .unwrap()
        .event
        .seq;
    hub.append(ev(Kind::Note, "senator::copilot", "unrelated header note"))
        .await
        .unwrap();
    hub.append(ev(Kind::Answer, "senator::claude", "the idempotency header").in_thread(q))
        .await
        .unwrap();

    let thread = hub.thread(&c(), q).await.unwrap();
    assert_eq!(
        thread.iter().map(|e| e.seq).collect::<Vec<_>>(),
        [Seq(1), Seq(3)]
    );
    // Every term, any case, newest first, bounded.
    let hits = hub.search(&c(), "header", 10).await.unwrap();
    assert_eq!(
        hits.iter().map(|e| e.seq).collect::<Vec<_>>(),
        [Seq(3), Seq(2), Seq(1)]
    );
    assert_eq!(hub.search(&c(), "header", 2).await.unwrap().len(), 2);
    let both = hub.search(&c(), "Idempotency header", 10).await.unwrap();
    assert_eq!(both.len(), 1);
    assert!(hub.search(&c(), "   ", 10).await.unwrap().is_empty());

    let tasks = hub.tasks(&c()).await.unwrap();
    assert!(tasks.get(q).unwrap().answered);
    let brief = hub.brief(&c()).await.unwrap();
    assert_eq!(brief.head, Seq(3));
    assert!(brief.open_questions.is_empty());
}

#[tokio::test]
async fn bindings_are_gathered_across_committees() {
    let hub = VecHub::new();
    let other = CommitteeId::new("billing").unwrap();
    let bind = |committee: &CommitteeId, group: &str| {
        NewEvent::new(committee.clone(), Kind::Binding, Address::Speaker, "").with_binding(
            &BindingPayload {
                action: BindingAction::Bind,
                platform: "chat".into(),
                group_id: group.into(),
                group_name: None,
                role: GroupRole::People,
            },
        )
    };
    hub.append(bind(&c(), "backend")).await.unwrap();
    hub.append(ev(Kind::Note, "speaker", "x")).await.unwrap();
    hub.append(bind(&other, "finance")).await.unwrap();
    let groups: Vec<String> = hub
        .bindings()
        .await
        .unwrap()
        .iter()
        .filter_map(|e| e.binding())
        .map(|b| b.group_id)
        .collect();
    assert_eq!(groups, ["finance", "backend"]);
}

#[tokio::test]
async fn the_latest_checkpoint_is_the_named_agents_own() {
    let hub = VecHub::new();
    let payload = CheckpointPayload {
        branch: "senate/refund-v2/alice".into(),
        commit: "a41f9c2".into(),
        pushed: true,
        remote_url: None,
        files: CheckpointFiles::default(),
        session_transcript: false,
        trigger: CheckpointTrigger::Commit,
    };
    for (from, body) in [
        ("senator::claude", "claude one"),
        ("senator::codex", "codex one"),
        ("senator::claude", "claude two"),
    ] {
        hub.append(ev(Kind::Checkpoint, from, body).with_meta(meta::CHECKPOINT, payload.value()))
            .await
            .unwrap();
    }
    let latest = |agent: &str| {
        let agent = path(agent);
        let hub = &hub;
        async move { hub.latest_checkpoint(&c(), &agent).await.unwrap() }
    };
    assert_eq!(latest("claude").await.unwrap().body, "claude two");
    assert_eq!(latest("codex").await.unwrap().body, "codex one");
    // An agent with none is not covered by its sibling's.
    assert!(latest("copilot").await.is_none());
    assert!(latest("alice").await.is_none());
}

#[tokio::test]
async fn only_an_away_agent_is_taken_over() {
    let hub = VecHub::new();
    let alice = path("claude");
    // No presence at all.
    assert!(matches!(
        hub.mark_taken_over(&c(), &alice).await,
        Err(HubError::Rejected(_))
    ));
    let transition = |agent: &str, state| PresencePayload {
        dir: None,
        branch: None,
        hosted: None,
        paused: false,
        agent: path(agent),
        state,
        since: Utc::now(),
        since_seq: Seq(0),
        previous: None,
        last_seen: None,
        cursor: Some(Seq(0)),
        lag: None,
        new_owner: None,
    };
    hub.append(presence_event(
        c(),
        &transition("claude", PresenceState::Disconnected),
    ))
    .await
    .unwrap();
    hub.append(presence_event(
        c(),
        &transition("codex", PresenceState::Online),
    ))
    .await
    .unwrap();

    let written = hub.mark_taken_over(&c(), &alice).await.unwrap().unwrap();
    let payload = PresencePayload::of(&written).unwrap();
    assert_eq!(payload.agent, alice);
    assert_eq!(payload.state, PresenceState::TakenOver);
    assert_eq!(payload.previous, Some(PresenceState::Disconnected));
    assert_eq!(payload.lag, Some(2));
    // Already so.
    assert_eq!(hub.mark_taken_over(&c(), &alice).await.unwrap(), None);
    // The sibling is online, and stays its own.
    let err = hub.mark_taken_over(&c(), &path("codex")).await.unwrap_err();
    assert!(
        err.to_string().contains("senator::codex is online"),
        "{err}"
    );
    crate::testing::assert_senate_vocabulary(&err.to_string());

    let page = hub.presence(&c()).await.unwrap();
    assert_eq!(page.head, Seq(3));
    assert_eq!(
        page.agents
            .iter()
            .map(|p| (p.agent.to_string(), p.state))
            .collect::<Vec<_>>(),
        [
            ("claude".to_string(), PresenceState::TakenOver),
            ("codex".to_string(), PresenceState::Online)
        ]
    );
}

#[tokio::test]
async fn a_hub_that_does_not_keep_presence_refuses_to_reassign() {
    let hub = VecHub::new();
    let refused = hub
        .reassign(&c(), &path("claude"), &path("copilot"), &name("pm"))
        .await;
    assert!(matches!(refused, Err(HubError::Rejected(_))));
    assert_eq!(hub.epoch().await.unwrap(), "test");
    assert_eq!(hub.roster().await.unwrap().named_speaker(), None);
}

#[test]
fn search_terms_are_lowercased_and_all_must_match() {
    let terms = search_terms("  Retry  CAP ");
    assert_eq!(terms, ["retry", "cap"]);
    assert!(matches_terms("the retry cap is 3", &terms));
    assert!(!matches_terms("the retry limit is 3", &terms));
    assert!(!matches_terms("anything", &[]));
}
