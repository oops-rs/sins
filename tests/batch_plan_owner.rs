#![cfg(all(feature = "assembly", feature = "log"))]
//! A batch plan stands in for the consent of the person whose agent runs the
//! work, so only that person can write it.
use std::sync::Arc;

use chrono::{Duration, Utc};
use sins::{
    Address, Administration, BatchAction, BatchDispatch, BatchPlan, CommitteeId, Event, EventId,
    Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq, TriagePayload,
    TriageVerdict,
    api::Heartbeat,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, ReadBatchContext, SendHeartbeat},
    },
    meta,
    storage::{self, LogStore, MemoryStore},
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
const SHA: &str = "0a6e8a10c0ffee0a6e8a10c0ffee0a6e8a10c0ff";
const OWNERS: [(&str, &str); 4] = [
    ("lead", "alice"),
    ("runner", "alice"),
    ("other", "alice"),
    ("bob-agent", "bob"),
];

struct Senate(Host);

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}
fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}
fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}
fn note(from: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Note, Address::senator(&seat(from)), "note")
}
fn owner(from: &str) -> &str {
    OWNERS
        .iter()
        .find(|(a, _)| *a == from)
        .map_or(from, |(_, o)| *o)
}

/// A plan of `by`, and the note that carries it in thread `root`.
fn grant(root: Seq, by: &str, caller: &str, runner: &str) -> (BatchPlan, NewEvent) {
    let plan = BatchPlan {
        plan_id: EventId::new(),
        committee: ios(),
        parent_root: root,
        evaluation_id: None,
        repo: "acme/app".into(),
        base_sha: SHA.into(),
        authorized_by: name(by),
        authorized_caller: seat(caller),
        execution_seat: seat(runner),
        allowed_batches: vec!["a".into(), "b".into()],
        allowed_actions: vec![BatchAction::Test],
        expires_at: Utc::now() + Duration::hours(1),
    };
    let event = note(by)
        .in_thread(root)
        .with_id(plan.plan_id.clone())
        .with_meta(meta::BATCH_PLAN, plan.value());
    (plan, event)
}

fn dispatch(plan: &BatchPlan, batch: &str) -> NewEvent {
    let d = BatchDispatch {
        plan_id: plan.plan_id.clone(),
        parent_root: plan.parent_root,
        batch_id: batch.into(),
        action: BatchAction::Test,
        repo: plan.repo.clone(),
        base_sha: plan.base_sha.clone(),
    };
    NewEvent::new(
        ios(),
        Kind::Request,
        Address::Senator(plan.authorized_caller.clone()),
        "run it",
    )
    .to(Address::Senator(plan.execution_seat.clone()))
    .with_meta(meta::BATCH_DISPATCH, d.value())
    .with_id(d.event_id())
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        let people = ["alice", "bob", "dana"].map(name);
        let roster = RosterConfig {
            principals: people.iter().cloned().map(Principal::new).collect(),
            agents: OWNERS
                .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let mut config = ServerConfig::new(
            roster,
            people
                .iter()
                .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")))
                .collect(),
        );
        config.owners = vec![name("alice")];
        let (hosted, _) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let senate = Self(hosted);
        for (agent, _) in OWNERS {
            senate.send(note(agent)).await?;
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
            let who = senate.person(owner(agent));
            Box::pin(invoke(
                &senate.0.requests,
                &who,
                None,
                SendHeartbeat(ios(), beat),
            ))
            .await?;
        }
        Ok(senate)
    }

    fn person(&self, who: &str) -> host::ops::Person {
        self.0.managed[&name(who)]
            .identify(&self.0.requests)
            .unwrap()
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let from = event.from.as_senator().unwrap().to_string();
        let who = self.person(owner(&from));
        let sent = Box::pin(invoke(&self.0.requests, &who, None, AppendEvent(event))).await?;
        Ok(sent.event)
    }

    /// `by` opens an evaluation and grants a plan in it.
    async fn plan(&self, by: &str, caller: &str, runner: &str) -> Reply<BatchPlan> {
        let root = self.send(note(by)).await?.seq;
        let (plan, event) = grant(root, by, caller, runner);
        self.send(event).await?;
        Ok(plan)
    }

    /// The Speaker's verdict on `root`.
    async fn verdict(&self, root: &Event) -> TriageVerdict {
        let read = ReadBatchContext(
            ios(),
            sins::BatchContextQuery {
                plan_root: root.seq,
                dispatch: root.seq,
            },
        );
        let who = self.person("alice");
        let context = Box::pin(invoke(&self.0.requests, &who, None, read))
            .await
            .unwrap();
        let triage = context.dispatch_thread.iter().find_map(TriagePayload::of);
        triage.expect("no verdict").verdict
    }
}

async fn stores() -> Result<(tempfile::TempDir, Vec<Arc<dyn LogStore>>)> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let sqlite = storage::connect(&url).await?;
    Ok((dir, vec![Arc::new(MemoryStore::new()), sqlite]))
}

/// The owner's plan is granted, also for another person's agent as the caller.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_of_the_execution_seat_grants_a_plan() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        for caller in ["lead", "bob-agent"] {
            let plan = s.plan("alice", caller, "runner").await?;
            let sent = s.send(dispatch(&plan, "a")).await?;
            assert_eq!(s.verdict(&sent).await, TriageVerdict::Agent, "{caller}");
        }
    }
    Ok(())
}

/// Bob may ask Alice's agent, and Alice decides. His plan does not decide for
/// her, whichever agent it lets call.
#[tokio::test(flavor = "multi_thread")]
async fn nobody_else_grants_a_plan_for_it() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let plain = NewEvent::new(
            ios(),
            Kind::Request,
            Address::senator(&seat("bob-agent")),
            "run it",
        )
        .to(Address::senator(&seat("runner")));
        let plain = s.send(plain).await?;
        assert_eq!(s.verdict(&plain).await, TriageVerdict::NeedsHuman);
        for caller in ["bob-agent", "lead"] {
            let refused = s.plan("bob", caller, "runner").await;
            assert_eq!(refused.map(|_| ()).unwrap_err().status(), 403, "{caller}");
        }
    }
    Ok(())
}

/// Earlier versions stored such plans. They grant nothing now.
#[tokio::test(flavor = "multi_thread")]
async fn a_stored_plan_of_somebody_else_releases_nothing() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let root = store.append(note("bob")).await?.event.seq;
        let (theirs, event) = grant(root, "bob", "bob-agent", "runner");
        store.append(event).await?;
        let (own, event) = grant(root, "alice", "bob-agent", "runner");
        store.append(event).await?;
        let s = Senate::open(store).await?;
        let sent = s.send(dispatch(&theirs, "a")).await?;
        assert_eq!(s.verdict(&sent).await, TriageVerdict::NeedsHuman);
        let sent = s.send(dispatch(&own, "a")).await?;
        assert_eq!(s.verdict(&sent).await, TriageVerdict::Agent);
    }
    Ok(())
}
