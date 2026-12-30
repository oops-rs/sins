#![cfg(all(feature = "assembly", feature = "log"))]
//! A chair the Speaker appoints may put its person's agents to work. Synthetic
//! identities; in-memory or `tempfile` stores.
use std::sync::Arc;

use sins::{
    Address, Admin, Administration, AppointmentBasis, ChairPayload, CommitteeId,
    CommitteeSeatAction, DelegationPermit, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload,
    Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq, StatusPayload,
    StatusState,
    api::{AppointChair, ChairInfo, Heartbeat, SetCommitteeSeat, SetSecretaries},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, ops::roles::appoint_chair, procedure::invoke},
        procedure::{
            AddSecretaries, AppendEvent, GetChair, PutChair, ReadDelegation, SendHeartbeat, SetSeat,
        },
    },
    meta,
    storage::{self, LogStore, MemoryStore},
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

struct Senate(Host, Arc<Admin>);

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn committee() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn request(from: &str, to: &str) -> NewEvent {
    NewEvent::new(
        committee(),
        Kind::Request,
        Address::senator(&seat(from)),
        "build it",
    )
    .with_to(vec![Address::senator(&seat(to))])
}

fn appointing(chair: &str) -> AppointChair {
    AppointChair {
        id: EventId::new(),
        committee: committee(),
        senator: seat(chair),
        acted_by: None,
        expected: None,
        unverified: false,
    }
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
        let agents = [
            ("lead", &alice),
            ("next", &alice),
            ("worker", &alice),
            ("desk", &alice),
            ("bob-agent", &bob),
        ]
        .map(|(agent, owner)| SeatedAgent::new(seat(agent), owner.clone()));
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
            agents: agents.into(),
            speaker: Some(format!("senator::{speaker}").parse()?),
            ..Default::default()
        };
        let mut config = ServerConfig::new(
            roster,
            vec![
                TokenConfig::with_token(alice.clone(), "alice-token"),
                TokenConfig::with_token(bob.clone(), "bob-token"),
            ],
        );
        config.owners = vec![alice.clone()];
        let local = Name::new(speaker)?;
        let (hosted, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(local),
            [alice, bob].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self(hosted, admin))
    }

    /// Every agent seated, `lead` named chair and the switch on.
    async fn ready(store: Arc<dyn LogStore>) -> Result<Self> {
        let senate = Self::open(store, "alice").await?;
        for agent in ["lead", "next", "worker", "desk", "bob-agent"] {
            senate.join(agent).await?;
        }
        senate.name_chair("alice", "lead").await?;
        senate.1.set_appointed_authority(true).await?;
        Ok(senate)
    }

    fn local(&self) -> host::ops::Person {
        let local = self.0.local.as_ref().unwrap();
        local.identify(&self.0.requests).unwrap()
    }

    fn remote(&self, who: &str) -> host::ops::Person {
        let managed = &self.0.managed[&Name::new(who).unwrap()];
        managed.identify(&self.0.requests).unwrap()
    }

    async fn join(&self, agent: &str) -> Result {
        let owner = if agent == "bob-agent" { "bob" } else { "alice" };
        let from = Address::senator(&seat(agent));
        let note = NewEvent::new(committee(), Kind::Note, from, "ready");
        let ctx = &self.0.requests;
        Box::pin(invoke(ctx, &self.remote(owner), None, AppendEvent(note))).await?;
        let beat = Heartbeat {
            agent: seat(agent),
            dir: None,
            branch: None,
            sessions: 1,
            cursor: Seq::ZERO,
            left: false,
            paused: false,
            hosted: None,
        };
        let beat = SendHeartbeat(committee(), beat);
        Box::pin(invoke(ctx, &self.remote(owner), None, beat)).await?;
        Ok(())
    }

    async fn name_chair(&self, who: &str, chair: &str) -> Reply<ChairInfo> {
        let put = PutChair {
            committee: committee(),
            senator: seat(chair),
            acted_by: None,
        };
        Box::pin(invoke(&self.0.requests, &self.remote(who), None, put)).await
    }

    async fn appoint(&self, chair: &str) -> Reply<ChairInfo> {
        let done = appoint_chair(&self.0.requests, &self.local(), appointing(chair)).await?;
        Ok(done.chair)
    }

    async fn chair(&self) -> Result<ChairInfo> {
        let read = GetChair(committee());
        Ok(Box::pin(invoke(&self.0.requests, &self.remote("alice"), None, read)).await?)
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let append = AppendEvent(event);
        let sent = Box::pin(invoke(
            &self.0.requests,
            &self.remote("alice"),
            None,
            append,
        ))
        .await?;
        Ok(sent.event)
    }

    async fn permit(&self, seq: Seq) -> Reply<Option<DelegationPermit>> {
        let read = ReadDelegation(committee(), seq);
        Box::pin(invoke(&self.0.requests, &self.remote("alice"), None, read)).await
    }

    async fn unseat(&self, agent: &str) -> Result {
        let change = SetCommitteeSeat {
            id: EventId::new(),
            senator: seat(agent),
            action: CommitteeSeatAction::Unseat,
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        let change = SetSeat(committee(), change);
        Box::pin(invoke(
            &self.0.requests,
            &self.remote("alice"),
            None,
            change,
        ))
        .await?;
        Ok(())
    }
}

fn stamp(event: &Event) -> Option<EventId> {
    match ExecutionAuthPayload::of(event)?.mode {
        ExecutionAuthMode::Appointed { appointment, .. } => Some(appointment),
        other => panic!("unexpected authorization {other:?}"),
    }
}

fn memory() -> Arc<dyn LogStore> {
    Arc::new(MemoryStore::new())
}

#[tokio::test]
async fn nothing_changes_until_the_switch_is_on_and_the_speaker_appoints() -> Result {
    let s = Senate::ready(memory()).await?;
    s.1.set_appointed_authority(false).await?;
    assert!(s.appoint("lead").await.is_err(), "the switch is off");
    let held = s.send(request("lead", "worker")).await?;
    assert_eq!(stamp(&held), None);

    s.1.set_appointed_authority(true).await?;
    assert_eq!(
        s.chair().await?.appointment(),
        None,
        "naming is not appointing"
    );
    assert_eq!(stamp(&s.send(request("lead", "worker")).await?), None);

    let info = s.appoint("lead").await?;
    let term = info.appointment().expect("appointed").clone();
    assert_eq!((term.chair, term.by), (seat("lead"), seat("alice")));
    let sent = s.send(request("lead", "worker")).await?;
    assert_eq!(stamp(&sent), Some(term.id.clone()));
    let permit = s.permit(sent.seq).await?.expect("may start");
    assert_eq!(permit.grant_id, term.id);
    let alice = Name::new("alice")?;
    assert!(permit.allows(&sent, &seat("worker"), &alice));
    assert!(!permit.allows(&sent, &seat("lead"), &alice));
    assert!(!permit.allows(&held, &seat("worker"), &alice));

    // What was held before stays held.
    assert_eq!(s.permit(held.seq).await?, None);
    Ok(())
}

#[tokio::test]
async fn only_the_speaker_in_person_appoints_or_replaces() -> Result {
    let s = Senate::ready(memory()).await?;
    let ctx = &s.0.requests;
    // The Speaker's own token is not enough: its agents hold it too.
    for who in ["alice", "bob"] {
        let person = s.remote(who);
        assert!(
            appoint_chair(ctx, &person, appointing("next"))
                .await
                .is_err()
        );
    }
    s.name_chair("alice", "lead").await?;
    assert_eq!(s.chair().await?.appointment(), None);

    let term = s.appoint("lead").await?.appointment().unwrap().id.clone();
    for who in ["alice", "bob"] {
        assert!(
            s.name_chair(who, "next").await.is_err(),
            "{who} replaced it"
        );
    }
    let host = s.1.set_chair(&committee(), seat("next")).await;
    assert!(host.is_err(), "the host replaced it");
    // Naming the sitting chair again changes nothing.
    s.name_chair("bob", "lead").await?;
    assert_eq!(s.chair().await?.appointment().map(|a| &a.id), Some(&term));
    Ok(())
}

#[tokio::test]
async fn only_plain_work_for_the_same_persons_ordinary_agents_is_stamped() -> Result {
    let s = Senate::ready(memory()).await?;
    let desk = SetSecretaries {
        secretaries: vec![seat("desk")],
        acted_by: None,
    };
    let desk = AddSecretaries(seat("alice"), desk);
    invoke(&s.0.requests, &s.remote("alice"), None, desk).await?;
    let term = s.appoint("lead").await?.appointment().unwrap().id.clone();

    for (from, to) in [("lead", "bob-agent"), ("lead", "desk"), ("next", "worker")] {
        let sent = s.send(request(from, to)).await?;
        assert_eq!(stamp(&sent), None, "{from} -> {to}");
        assert_eq!(s.permit(sent.seq).await?, None);
    }
    let mut question = request("lead", "worker");
    question.kind = Kind::Question;
    assert_eq!(stamp(&s.send(question).await?), None);

    // Nobody writes the stamp or the appointment themselves.
    let mut auth = serde_json::json!({
        "authorized_by": "alice",
        "mode": {"kind": "appointed", "chair": "lead", "appointment": term}
    });
    let forged = request("lead", "worker").with_meta(meta::EXECUTION_AUTH, auth.clone());
    assert!(s.send(forged).await.is_err());
    auth["mode"] = serde_json::json!({"kind": "from_later"});
    let unknown = request("lead", "worker").with_meta(meta::EXECUTION_AUTH, auth);
    assert!(s.send(unknown).await.is_err());

    s.unseat("worker").await?;
    let sent = s.send(request("lead", "worker")).await;
    assert!(sent.is_err() || stamp(&sent?).is_none(), "worker left");
    Ok(())
}

#[tokio::test]
async fn each_term_authorizes_only_its_own_work() -> Result {
    let s = Senate::ready(memory()).await?;
    let first = s.appoint("lead").await?.appointment().unwrap().id.clone();
    let work = s.send(request("lead", "worker")).await?;
    // A second confirmation, or a retry after a lost reply.
    let again = s.appoint("lead").await?;
    assert_eq!(again.appointment().map(|a| &a.id), Some(&first));
    assert!(s.permit(work.seq).await?.is_some());

    s.appoint("next").await?;
    assert_eq!(s.permit(work.seq).await?, None, "its term ended");
    assert_eq!(stamp(&s.send(request("lead", "worker")).await?), None);
    let second = s.appoint("lead").await?.appointment().unwrap().id.clone();
    assert_ne!(first, second);
    assert_eq!(
        s.permit(work.seq).await?,
        None,
        "the old term never resumes"
    );
    assert_eq!(stamp(&work), Some(first), "but the record stands");
    let fresh = s.send(request("lead", "worker")).await?;
    assert_eq!(stamp(&fresh), Some(second));

    // Closing the thread ends its permit; leaving the committee ends the term.
    let other = s.send(request("lead", "worker")).await?;
    let status = StatusPayload::new(StatusState::Archived);
    let done = NewEvent::new(committee(), Kind::Status, fresh.from.clone(), "")
        .in_thread(fresh.seq)
        .with_meta(meta::STATUS, serde_json::to_value(status)?);
    s.send(done).await?;
    assert_eq!(s.permit(fresh.seq).await?, None);
    assert!(s.permit(other.seq).await?.is_some());
    s.unseat("lead").await?;
    assert_eq!(s.chair().await?.appointment(), None);
    assert_eq!(s.permit(other.seq).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_retry_keeps_the_answer_of_the_first_attempt() -> Result {
    let s = Senate::ready(memory()).await?;
    let early = request("lead", "worker");
    assert_eq!(stamp(&s.send(early.clone()).await?), None);
    let term = s.appoint("lead").await?.appointment().unwrap().id.clone();
    assert_eq!(stamp(&s.send(early).await?), None, "a retry gains nothing");

    let sent = request("lead", "worker");
    let first = s.send(sent.clone()).await?;
    s.appoint("next").await?;
    let retried = s.send(sent.clone()).await?;
    assert_eq!(retried, first);
    assert_eq!(stamp(&retried), Some(term));
    assert_eq!(s.permit(retried.seq).await?, None, "nor does it start work");
    let mut changed = sent;
    changed.body = "something else".into();
    assert!(s.send(changed).await.is_err());
    Ok(())
}

#[tokio::test]
async fn removal_and_dispatch_are_decided_in_one_order() -> Result {
    let s = Senate::ready(memory()).await?;
    let mut seen = [0; 2];
    for round in 0..40 {
        s.appoint("lead").await?;
        // Hold the removal back a little longer each time, so either can win.
        let removal = async {
            for _ in 0..round {
                tokio::task::yield_now().await;
            }
            s.appoint("next").await
        };
        let (sent, info) = tokio::join!(s.send(request("lead", "worker")), removal);
        let (sent, info) = (sent?, info?);
        let ended = info.appointments[info.appointments.len() - 2].clone();
        let before = sent.seq < ended.ended.expect("replaced");
        seen[usize::from(before)] += 1;
        assert_eq!(stamp(&sent), before.then_some(ended.id));
        assert_eq!(s.permit(sent.seq).await?, None);
    }
    assert!(
        seen.iter().all(|n| *n > 0),
        "one order never happened: {seen:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_restart_a_new_speaker_and_the_switch_keep_the_record() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let s = Senate::ready(storage::connect(&url).await?).await?;
    let term = s.appoint("lead").await?.appointment().unwrap().clone();
    let work = s.send(request("lead", "worker")).await?;
    s.0.runtime.shutdown().await?;

    // Bob is Speaker now. The chair Alice appointed stays; only Bob appoints.
    let s = Senate::open(storage::connect(&url).await?, "bob").await?;
    s.join("worker").await?;
    assert_eq!(s.chair().await?.appointment(), Some(&term));
    assert!(s.permit(work.seq).await?.is_some());
    s.1.set_appointed_authority(false).await?;
    assert_eq!(s.permit(work.seq).await?, None);
    assert_eq!(stamp(&s.send(request("lead", "worker")).await?), None);
    s.0.runtime.shutdown().await?;

    let s = Senate::open(storage::connect(&url).await?, "alice").await?;
    s.join("worker").await?;
    assert_eq!(s.permit(work.seq).await?, None, "off is stored too");
    s.1.set_appointed_authority(true).await?;
    assert!(s.permit(work.seq).await?.is_some(), "the term never ended");
    s.0.runtime.shutdown().await?;
    Ok(())
}

#[test]
fn the_stored_shape_is_fixed() -> Result {
    let mut payload = ChairPayload::new(seat("lead"));
    assert_eq!(payload.value(), serde_json::json!({"senator": "lead"}));
    payload.by = Some(seat("alice"));
    payload.basis = Some(AppointmentBasis::Speaker {
        speaker: seat("alice"),
        session: false,
        unverified: false,
    });
    assert_eq!(
        payload.value(),
        serde_json::json!({
            "senator": "lead", "by": "alice",
            "basis": {"kind": "speaker", "speaker": "alice"}
        })
    );
    Ok(())
}
