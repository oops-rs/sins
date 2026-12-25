#![cfg(all(feature = "assembly", feature = "log"))]
//! Batch plans and seat grants: what a revocation ends, and that the server
//! and the receiver of a request judge a grant alike, before and after a
//! restart. Synthetic identities and temporary stores.
use std::sync::Arc;

use chrono::{Duration, Utc};
use sins::{
    Address, Admin, Administration, BatchAction, BatchContext, BatchDispatch, BatchPlan,
    BatchPlanRevocation, BatchRefusal, CommitteeId, DeliveryCheck, Event, EventId, Kind, Name,
    NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq, TriagePayload, TriageVerdict,
    api::{AppendResponse, Heartbeat},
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
const PEOPLE: [&str; 3] = ["alice", "bob", "dana"];
const AGENTS: [(&str, &str); 4] = [
    ("lead", "alice"),
    ("runner", "alice"),
    ("other", "alice"),
    ("bob-agent", "bob"),
];

/// A running Senate and who owns its agents.
struct Senate {
    host: Host,
    admin: Arc<Admin>,
    owners: Vec<(&'static str, &'static str)>,
}

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn addr(s: &str) -> Address {
    Address::senator(&seat(s))
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn note(from: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Note, addr(from), "note")
}

fn request(from: &str, to: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Request, addr(from), "do it").to(addr(to))
}

fn principals(names: &[&str]) -> Vec<Principal> {
    names.iter().map(|n| Principal::new(name(n))).collect()
}

/// Alice's plan for `lead` to send `agent` work, and the note that carries it.
fn plan_for(agent: &str, root: Seq) -> (BatchPlan, NewEvent) {
    let plan = BatchPlan {
        plan_id: EventId::new(),
        committee: ios(),
        parent_root: root,
        evaluation_id: None,
        repo: "acme/app".into(),
        base_sha: SHA.into(),
        authorized_by: name("alice"),
        authorized_caller: seat("lead"),
        execution_seat: seat(agent),
        allowed_batches: vec!["a".into(), "b".into(), "c".into()],
        allowed_actions: vec![BatchAction::Test],
        expires_at: Utc::now() + Duration::hours(1),
    };
    let event = note("alice")
        .in_thread(root)
        .with_id(plan.plan_id.clone())
        .with_meta(meta::BATCH_PLAN, plan.value());
    (plan, event)
}

fn payload(plan: &BatchPlan, batch: &str) -> BatchDispatch {
    BatchDispatch {
        plan_id: plan.plan_id.clone(),
        parent_root: plan.parent_root,
        batch_id: batch.into(),
        action: BatchAction::Test,
        repo: plan.repo.clone(),
        base_sha: plan.base_sha.clone(),
    }
}

fn dispatch_of(from: &str, to: &str, d: &BatchDispatch) -> NewEvent {
    request(from, to)
        .with_meta(meta::BATCH_DISPATCH, d.value())
        .with_id(d.event_id())
}

fn dispatch(plan: &BatchPlan, batch: &str) -> NewEvent {
    dispatch_of("lead", "runner", &payload(plan, batch))
}

fn plan_revocation(by: &str, plan: &EventId, thread: Seq) -> NewEvent {
    let revoke = BatchPlanRevocation {
        plan_id: plan.clone(),
        revoked_by: name(by),
        reason: None,
    };
    note(by)
        .in_thread(thread)
        .with_meta(meta::BATCH_PLAN_REVOKE, revoke.value())
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        Self::open_as(store, &PEOPLE, AGENTS.into()).await
    }

    async fn open_as(
        store: Arc<dyn LogStore>,
        people: &[&str],
        owners: Vec<(&'static str, &'static str)>,
    ) -> Result<Self> {
        let roster = RosterConfig {
            principals: principals(people),
            agents: owners
                .iter()
                .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
                .collect(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let mut config = ServerConfig::new(
            roster,
            people
                .iter()
                .map(|p| TokenConfig::with_token(name(p), format!("{p}-token")))
                .collect(),
        );
        config.owners = vec![name("alice")];
        let (host, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.iter().map(|p| name(p)).collect(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let senate = Self {
            host,
            admin,
            owners,
        };
        for (agent, owner) in &senate.owners {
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
            let who = senate.person(owner);
            Box::pin(invoke(
                &senate.host.requests,
                &who,
                None,
                SendHeartbeat(ios(), beat),
            ))
            .await?;
        }
        Ok(senate)
    }

    async fn close(self) -> Result {
        self.host.runtime.shutdown().await?;
        Ok(())
    }

    fn person(&self, who: &str) -> host::ops::Person {
        self.host.managed[&name(who)]
            .identify(&self.host.requests)
            .unwrap()
    }

    async fn append(&self, event: NewEvent) -> Reply<AppendResponse> {
        let from = event.from.as_senator().unwrap().to_string();
        let owner = self.owners.iter().find(|(agent, _)| *agent == from);
        let who = self.person(owner.map_or(from.as_str(), |(_, owner)| owner));
        Box::pin(invoke(&self.host.requests, &who, None, AppendEvent(event))).await
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        Ok(self.append(event).await?.event)
    }

    /// Alice opens an evaluation and grants a plan in it.
    async fn plan(&self) -> Reply<BatchPlan> {
        let root = self.send(note("alice")).await?.seq;
        let (plan, event) = plan_for("runner", root);
        self.send(event).await?;
        Ok(plan)
    }

    async fn context(&self, plan_root: Seq, dispatch: Seq) -> BatchContext {
        let query = sins::BatchContextQuery {
            plan_root,
            dispatch,
        };
        let who = self.person("alice");
        Box::pin(invoke(
            &self.host.requests,
            &who,
            None,
            ReadBatchContext(ios(), query),
        ))
        .await
        .unwrap()
    }

    /// The Speaker's verdict on the root `seq`.
    async fn verdict(&self, seq: Seq) -> TriageVerdict {
        self.triage(seq).await.verdict
    }

    async fn triage(&self, seq: Seq) -> TriagePayload {
        let context = self.context(seq, seq).await;
        let mut found = context.dispatch_thread.iter().filter_map(TriagePayload::of);
        found.next().expect("no verdict")
    }

    /// What the server says to a batch dispatch it stores.
    async fn judge(&self, event: NewEvent) -> Reply<TriageVerdict> {
        let sent = self.send(event).await?;
        Ok(self.verdict(sent.seq).await)
    }

    /// What the receiver of a stored dispatch does with it now.
    async fn recheck(&self, plan: &BatchPlan, sent: &Event) -> DeliveryCheck {
        let context = self.context(plan.parent_root, sent.seq).await;
        sins::delivery_check(sent, &context, Utc::now())
    }
}

async fn stores() -> Result<(tempfile::TempDir, Vec<Arc<dyn LogStore>>)> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let sqlite = storage::connect(&url).await?;
    Ok((dir, vec![Arc::new(MemoryStore::new()), sqlite]))
}

/// Whoever revoked a plan may leave. The plan stays revoked, for the server
/// and for the receiver of a dispatch it granted earlier.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_stays_revoked_when_the_revoker_leaves() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        let plan = s.plan().await?;
        let early = s.send(dispatch(&plan, "a")).await?;
        assert_eq!(s.verdict(early.seq).await, TriageVerdict::Agent);
        assert!(matches!(
            s.recheck(&plan, &early).await,
            DeliveryCheck::Deliver(_)
        ));
        s.send(plan_revocation("dana", &plan.plan_id, plan.parent_root))
            .await?;
        s.admin
            .set_principals(principals(&["alice", "bob"]))
            .await?;
        let revoked = |check| matches!(check, DeliveryCheck::Refused(BatchRefusal::Revoked { by, .. }) if by == name("dana"));
        assert!(revoked(s.recheck(&plan, &early).await));
        assert_eq!(
            s.judge(dispatch(&plan, "b")).await?,
            TriageVerdict::NeedsHuman
        );
        s.close().await?;
        let s = Senate::open_as(store, &["alice", "bob"], AGENTS.into()).await?;
        assert!(revoked(s.recheck(&plan, &early).await));
        assert_eq!(
            s.judge(dispatch(&plan, "c")).await?,
            TriageVerdict::NeedsHuman
        );
    }
    Ok(())
}
