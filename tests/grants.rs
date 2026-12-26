#![cfg(all(feature = "assembly", feature = "log"))]
//! Batch plans and seat grants: what a revocation ends, and that the server
//! and the receiver of a request judge a grant alike, before and after a
//! restart. Synthetic identities and temporary stores.
use std::sync::Arc;

use chrono::{Duration, Utc};
use sins::{
    Address, Admin, Administration, BatchAction, BatchContext, BatchDispatch, BatchPlan,
    BatchPlanRevocation, BatchRefusal, CommitteeId, CommitteeSeatAction, DeliveryCheck, Event,
    EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatGrant, SeatGrantRevocation,
    SeatGrantsPage, SeatedAgent, SenatorName, Seq, TriagePayload, TriageVerdict,
    api::{AppendResponse, Heartbeat, SetAlias, SetCommitteeSeat},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{
            AppendEvent, AssignAlias, ListSeatGrants, ReadBatchContext, SendHeartbeat, SetSeat,
        },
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

/// An agent that may have an alias.
const SESSION: &str = "codex-builder-1";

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

/// Alice lets Bob send requests to `runner`, for good.
fn seat_grant(their_agents: bool) -> NewEvent {
    let grant = SeatGrant {
        committee: ios(),
        target_seat: seat("runner"),
        granted_by: name("alice"),
        grantee: name("bob"),
        include_their_agents: their_agents,
        expires_at: None,
        note: None,
    };
    note("alice").with_meta(meta::SEAT_GRANT, grant.value())
}

fn seat_revocation(by: &str, grant: &EventId) -> NewEvent {
    let revoke = SeatGrantRevocation {
        grant_id: grant.clone(),
        reason: None,
    };
    note(by).with_meta(meta::SEAT_GRANT_REVOKE, revoke.value())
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

    async fn seat(&self, agent: &str, action: CommitteeSeatAction) -> Reply<()> {
        let change = SetCommitteeSeat {
            id: EventId::new(),
            senator: seat(agent),
            action,
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        let who = self.person("alice");
        Box::pin(invoke(
            &self.host.requests,
            &who,
            None,
            SetSeat(ios(), change),
        ))
        .await?;
        Ok(())
    }

    /// Give `agent` a name of its own on the committee.
    async fn alias(&self, agent: &str, alias: &str) -> Reply<()> {
        let alias = SetAlias {
            alias: seat(alias),
            initial: false,
            committee: Some(ios()),
            acted_by: None,
        };
        let who = self.person("alice");
        let assign = AssignAlias(seat(agent), alias);
        Box::pin(invoke(&self.host.requests, &who, None, assign)).await?;
        Ok(())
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

    async fn grants(&self) -> SeatGrantsPage {
        let who = self.person("alice");
        Box::pin(invoke(
            &self.host.requests,
            &who,
            None,
            ListSeatGrants(ios()),
        ))
        .await
        .unwrap()
    }

    /// Whether the one seat grant of the committee is in force.
    async fn seat_grant_active(&self) -> bool {
        let page = self.grants().await;
        assert_eq!(page.grants.len(), 1);
        page.grants[0].is_active(Utc::now())
    }
}

async fn stores() -> Result<(tempfile::TempDir, Vec<Arc<dyn LogStore>>)> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let sqlite = storage::connect(&url).await?;
    Ok((dir, vec![Arc::new(MemoryStore::new()), sqlite]))
}

fn status<T: std::fmt::Debug>(reply: Reply<T>) -> u16 {
    reply.expect_err("accepted").status()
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

/// The owner of an agent may end a grant that an earlier owner made. It does
/// not come back when the agent does, or when that owner leaves.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_owners_revocation_ends_a_seat_grant_for_good() -> Result {
    let passed_on = vec![("lead", "alice"), ("runner", "dana"), ("bob-agent", "bob")];
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        let grant = s.send(seat_grant(true)).await?;
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::Agent
        );
        // Dana does not own the agent yet.
        let refused = s.send(seat_revocation("dana", &grant.id)).await;
        assert_eq!(status(refused), 403);
        s.close().await?;

        let s = Senate::open_as(store.clone(), &PEOPLE, passed_on.clone()).await?;
        s.send(seat_revocation("dana", &grant.id)).await?;
        assert!(!s.seat_grant_active().await);
        s.close().await?;

        let s = Senate::open_as(store, &["alice", "bob"], AGENTS.into()).await?;
        assert!(!s.seat_grant_active().await);
        for from in ["bob", "bob-agent"] {
            assert_eq!(
                s.judge(request(from, "runner")).await?,
                TriageVerdict::NeedsHuman
            );
        }
    }
    Ok(())
}

/// A grant counts for the people listed now, not for those listed when the
/// committee's grants were first read.
#[tokio::test(flavor = "multi_thread")]
async fn a_seat_grant_follows_the_roster_without_a_restart() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        assert!(s.grants().await.grants.is_empty());
        s.admin.set_principals(principals(&PEOPLE)).await?;
        let grant = s.send(seat_grant(false)).await?;
        assert!(s.seat_grant_active().await);
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::Agent
        );

        // Without Bob it is not in force, and with him it is again.
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        assert!(s.grants().await.grants.is_empty());
        s.admin.set_principals(principals(&PEOPLE)).await?;
        assert!(s.seat_grant_active().await);

        // It can be revoked while he is away, and then stays so.
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        s.send(seat_revocation("alice", &grant.id)).await?;
        s.admin.set_principals(principals(&PEOPLE)).await?;
        assert!(!s.seat_grant_active().await);
        s.close().await?;
        let s = Senate::open(store).await?;
        assert!(!s.seat_grant_active().await);
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::NeedsHuman
        );
    }
    Ok(())
}

/// A revocation the server takes ends a plan. One that names no plan of its
/// thread is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_revocation_that_would_end_nothing_is_refused() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let plan = s.plan().await?;
        let (id, root) = (&plan.plan_id, plan.parent_root);
        let sent = s.send(dispatch(&plan, "a")).await?;
        let plain = s.send(note("alice").in_thread(root)).await?;
        for (id, thread) in [
            (id, sent.seq),
            (id, Seq(999)),
            (&EventId::new(), root),
            // An event of the thread, but no plan.
            (&plain.id, root),
        ] {
            let reply = s.send(plan_revocation("alice", id, thread)).await;
            assert_eq!(status(reply), 400);
        }
        assert_eq!(s.judge(dispatch(&plan, "b")).await?, TriageVerdict::Agent);

        // The right one is taken, also twice, and ends it.
        let revoke = plan_revocation("alice", id, root);
        assert!(!s.append(revoke.clone()).await?.duplicate);
        assert!(s.append(revoke).await?.duplicate);
        assert_eq!(
            s.judge(dispatch(&plan, "c")).await?,
            TriageVerdict::NeedsHuman
        );
    }
    Ok(())
}

/// A grant or a revocation means something only on its own committee. One
/// that would be delivered to another is refused, not stored there.
#[tokio::test(flavor = "multi_thread")]
async fn a_grant_or_revocation_does_not_move_to_another_committee() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let mut lab = note("alice");
        lab.committee = CommitteeId::new("lab")?;
        s.send(lab).await?;
        let grant = s.send(seat_grant(false)).await?;
        let plan = s.plan().await?;
        let to = |event: NewEvent, seat: &str| event.with_meta(meta::INTENDED, seat.into());
        let end_plan = || plan_revocation("alice", &plan.plan_id, plan.parent_root);
        let end_grant = || seat_revocation("alice", &grant.id);
        for event in [
            seat_grant(true),
            plan_for("runner", plan.parent_root).1,
            end_grant(),
            end_plan(),
        ] {
            assert_eq!(status(s.send(to(event, "lab::chair")).await), 400);
        }
        assert!(s.seat_grant_active().await);
        assert_eq!(s.judge(dispatch(&plan, "a")).await?, TriageVerdict::Agent);

        // Naming a seat of the same committee moves nothing.
        s.send(to(end_grant(), "ios::senator::runner")).await?;
        assert!(!s.seat_grant_active().await);
        s.send(to(end_plan(), "ios::senator::runner")).await?;
        assert_eq!(
            s.judge(dispatch(&plan, "b")).await?,
            TriageVerdict::NeedsHuman
        );
    }
    Ok(())
}

/// A plan releases nothing to an agent that was removed from the committee.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_releases_nothing_to_a_removed_seat() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let plan = s.plan().await?;
        let early = s.send(dispatch(&plan, "a")).await?;
        assert_eq!(s.verdict(early.seq).await, TriageVerdict::Agent);
        s.seat("runner", CommitteeSeatAction::Unseat).await?;
        assert!(matches!(
            s.recheck(&plan, &early).await,
            DeliveryCheck::Refused(BatchRefusal::SeatGone { .. })
        ));
        assert_eq!(
            s.judge(dispatch(&plan, "b")).await?,
            TriageVerdict::NeedsHuman
        );
        s.seat("runner", CommitteeSeatAction::Join).await?;
        assert!(matches!(
            s.recheck(&plan, &early).await,
            DeliveryCheck::Deliver(_)
        ));
        assert_eq!(s.judge(dispatch(&plan, "c")).await?, TriageVerdict::Agent);
    }
    Ok(())
}

/// A plan speaks for the owner of its execution seat. The receiver of a
/// dispatch it granted earlier hears that the agent has another owner now.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_releases_nothing_once_its_seat_has_another_owner() -> Result {
    let passed_on = vec![("lead", "alice"), ("runner", "dana"), ("other", "alice")];
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        let plan = s.plan().await?;
        let early = s.send(dispatch(&plan, "a")).await?;
        s.close().await?;

        let s = Senate::open_as(store.clone(), &PEOPLE, passed_on.clone()).await?;
        assert!(matches!(
            s.recheck(&plan, &early).await,
            DeliveryCheck::Refused(BatchRefusal::SeatGone { .. })
        ));
        assert_eq!(
            s.judge(dispatch(&plan, "b")).await?,
            TriageVerdict::NeedsHuman
        );
        s.close().await?;

        let s = Senate::open(store).await?;
        assert!(matches!(
            s.recheck(&plan, &early).await,
            DeliveryCheck::Deliver(_)
        ));
        s.close().await?;
    }
    Ok(())
}

/// What a note may set as a duty is judged on the note's own committee, and a
/// request to oneself by where it goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_intended_seat_passes_no_rule_by() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let mut lab = note("alice");
        lab.committee = CommitteeId::new("lab")?;
        s.send(lab).await?;
        let to = |event: NewEvent, seat: &str| event.with_meta(meta::INTENDED, seat.into());
        let duty = |from| {
            let duty = serde_json::json!({"senator": "bob-agent", "duty": "reviews"});
            note(from).with_meta(meta::DUTY, duty)
        };
        assert_eq!(status(s.send(to(duty("bob"), "lab::chair")).await), 400);
        s.send(to(duty("bob"), "ios::senator::runner")).await?;

        // The chair is `lead`.
        let mut own = request("bob-agent", "bob-agent");
        assert_eq!(status(s.send(own.clone()).await), 403);
        own.id = EventId::new();
        own.to.clear();
        assert_eq!(
            status(s.send(to(own, "ios::senator::bob-agent")).await),
            403
        );
    }
    Ok(())
}

/// A batch can be dispatched under one id only. A dispatch the plan can never
/// grant is refused before it takes that id.
#[tokio::test(flavor = "multi_thread")]
async fn a_mistaken_dispatch_does_not_use_up_its_batch() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let plan = s.plan().await?;
        let good = payload(&plan, "a");
        let wrong = |change: fn(&mut BatchDispatch)| {
            let mut d = good.clone();
            change(&mut d);
            dispatch_of("lead", "runner", &d)
        };
        for event in [
            dispatch_of("bob-agent", "runner", &good),
            dispatch_of("lead", "other", &good),
            dispatch_of("lead", "runner", &good).to(addr("other")),
            wrong(|d| d.repo = "acme/other".into()),
            wrong(|d| d.base_sha = "b".repeat(40)),
            wrong(|d| d.parent_root = Seq(1)),
        ] {
            assert_eq!(status(s.send(event).await), 400);
        }
        let sent = s.append(dispatch(&plan, "a")).await?;
        assert_eq!(s.verdict(sent.event.seq).await, TriageVerdict::Agent);
        assert!(s.append(dispatch(&plan, "a")).await?.duplicate);
        // A batch the plan does not list still goes to a person.
        assert_eq!(
            s.judge(dispatch(&plan, "z")).await?,
            TriageVerdict::NeedsHuman
        );
        // So does one under a plan that has ended, and it can be repeated.
        s.send(plan_revocation("alice", &plan.plan_id, plan.parent_root))
            .await?;
        assert_eq!(
            s.judge(dispatch(&plan, "c")).await?,
            TriageVerdict::NeedsHuman
        );
        assert!(s.append(dispatch(&plan, "c")).await?.duplicate);
    }
    Ok(())
}

/// The committee's alias of an agent stands for it in a dispatch too.
#[tokio::test(flavor = "multi_thread")]
async fn a_dispatch_may_name_its_agent_by_alias() -> Result {
    let mut owners = Vec::from(AGENTS);
    owners.push((SESSION, "alice"));
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open_as(store, &PEOPLE, owners.clone()).await?;
        s.alias(SESSION, "builder").await?;

        let root = s.send(note("alice")).await?.seq;
        let (plan, event) = plan_for(SESSION, root);
        s.send(event).await?;
        let by_alias = |batch| dispatch_of("lead", "builder", &payload(&plan, batch));
        assert_eq!(s.judge(by_alias("a")).await?, TriageVerdict::Agent);
        // Both names are one recipient.
        let both = by_alias("b").to(addr(SESSION));
        assert_eq!(s.judge(both).await?, TriageVerdict::Agent);
        // The alias of another agent does not stand for this one.
        let plan = s.plan().await?;
        let other = dispatch_of("lead", "builder", &payload(&plan, "a"));
        assert_eq!(status(s.send(other).await), 400);
    }
    Ok(())
}

/// A dispatch is judged by the recipients it is stored with: those that
/// `meta.intended` and a mention in its text lead to, not those it was sent
/// with.
#[tokio::test(flavor = "multi_thread")]
async fn a_dispatch_is_judged_by_where_it_goes() -> Result {
    let mut owners = Vec::from(AGENTS);
    owners.push((SESSION, "alice"));
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open_as(store, &PEOPLE, owners.clone()).await?;
        let mut lab = note("alice");
        lab.committee = CommitteeId::new("lab")?;
        s.send(lab).await?;
        let plan = s.plan().await?;
        let intended = |event: NewEvent, seat: &str| event.with_meta(meta::INTENDED, seat.into());

        let mut unaddressed = dispatch(&plan, "a");
        unaddressed.to.clear();
        assert_eq!(status(s.send(unaddressed.clone()).await), 400);
        let there = intended(unaddressed, "ios::senator::runner");
        assert_eq!(s.judge(there.clone()).await?, TriageVerdict::Agent);
        assert!(s.append(there).await?.duplicate);

        for elsewhere in [
            "ios::senator::other",
            "lab::senator::runner",
            "lab::chair",
            "far-away::ios::senator::runner",
        ] {
            let reply = s.send(intended(dispatch(&plan, "b"), elsewhere)).await;
            assert_eq!(status(reply), 400, "{elsewhere}");
        }
        // Several agents could be meant, as in any request.
        let mut anyone = dispatch(&plan, "b");
        anyone.to = vec![Address::AnyAgent];
        assert_eq!(status(s.send(anyone).await), 409);
        assert_eq!(s.judge(dispatch(&plan, "b")).await?, TriageVerdict::Agent);

        // The committee's secretary, named in the text, is one more recipient.
        s.alias(SESSION, "secretary").await?;
        let mut mention = dispatch(&plan, "c");
        mention.body = "ask @secretary first".into();
        assert_eq!(status(s.send(mention).await), 400);
        assert_eq!(s.judge(dispatch(&plan, "c")).await?, TriageVerdict::Agent);
    }
    Ok(())
}

/// Whoever sent a dispatch that does not fit its plan learns what is wrong,
/// and that no person was asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_dispatch_says_that_nobody_was_asked() -> Result {
    let s = Senate::open(Arc::new(MemoryStore::new())).await?;
    let plan = s.plan().await?;
    let good = payload(&plan, "a");
    let mut stale = good.clone();
    stale.base_sha = "b".repeat(40);
    for (event, wrong) in [
        (dispatch_of("lead", "runner", &stale), "base commit"),
        (
            dispatch_of("lead", "other", &good),
            "addressed to [senator::other]",
        ),
    ] {
        let why = s.send(event).await.expect_err("accepted").to_string();
        assert!(why.contains(wrong), "{why}");
        assert!(why.contains("was not stored and nobody was asked"), "{why}");
        assert!(!why.contains("needs a person"), "{why}");
        assert!(!why.contains("never an alias"), "{why}");
    }
    Ok(())
}

/// The receiver's check of a seat grant releases no request that the server
/// left to a person.
#[test]
fn the_receiver_takes_for_a_person_only_whom_the_server_does() -> Result {
    let now = Utc::now();
    let roster = sins::Roster::new(
        principals(&["alice", "bob"]),
        AGENTS
            .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
            .into(),
    )?;
    let people = roster.people();
    // For Bob himself, not for his agents.
    let granted = seat_grant(false).into_event(Seq(1), now);
    let fold = sins::SeatGrantFold::fold([&granted], people.clone());
    let page = SeatGrantsPage {
        committee: ios(),
        head: Seq(1),
        grants: fold.records(),
    };
    let source = |simulated, sender_is_bot| {
        serde_json::from_value::<sins::Source>(serde_json::json!({
            "platform": "test", "group_id": "g", "simulated": simulated, "sender_is_bot": sender_is_bot,
        }))
    };
    let for_bob = |from| {
        let mut event = NewEvent::new(ios(), Kind::Request, from, "do it").to(addr("runner"));
        event.on_behalf_of = Some(addr("bob"));
        event
    };
    let direct = || request("bob", "runner");
    for (what, event, agent) in [
        ("Bob", direct(), true),
        (
            "Bob from chat",
            for_bob(Address::Speaker).with_source(source(false, false)?),
            true,
        ),
        ("an agent for Bob", for_bob(addr("bob-agent")), false),
        (
            "an agent for Bob, naming a chat",
            for_bob(addr("bob-agent")).with_source(source(false, false)?),
            false,
        ),
        ("the Speaker for Bob", for_bob(Address::Speaker), false),
        (
            "a simulated chat",
            for_bob(Address::Speaker).with_source(source(true, false)?),
            false,
        ),
        (
            "a bot as Bob",
            direct().with_source(source(false, true)?),
            false,
        ),
        (
            "Bob, also to an agent without a grant",
            direct().to(addr("other")),
            false,
        ),
    ] {
        let event = event.into_event(Seq(2), now);
        let seated = [seat("runner"), seat("other")];
        let triage = sins::deterministic_root_triage(
            &event,
            &roster,
            &[],
            &fold,
            &seated,
            sins::Locale::En,
            now,
        )
        .unwrap();
        assert_eq!(triage.verdict == TriageVerdict::Agent, agent, "{what}");
        let delivers = |triage| {
            page.allows_delivery(
                &event,
                &seat("runner"),
                &name("alice"),
                &people,
                triage,
                now,
            )
        };
        assert_eq!(delivers(Some(&triage)), agent, "{what}");
        // Without the verdict the receiver cannot know the other recipients.
        if event.to.len() == 1 {
            assert_eq!(delivers(None), agent, "{what}, no verdict");
        }
    }
    Ok(())
}

/// A plan with a restriction this version does not know grants nothing,
/// whether it is new or a later version stored it.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_with_an_unknown_restriction_grants_nothing() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let limited = |(plan, mut event): (BatchPlan, NewEvent)| {
            event.meta.get_mut(meta::BATCH_PLAN).unwrap()["max_dispatches"] = 1.into();
            (plan, event)
        };
        let root = store.append(note("alice")).await?.event.seq;
        let (stored, event) = limited(plan_for("runner", root));
        store.append(event).await?;

        let s = Senate::open(store).await?;
        assert_eq!(
            status(s.send(limited(plan_for("runner", root)).1).await),
            400
        );
        let sent = s.send(dispatch(&stored, "a")).await?;
        assert_eq!(s.verdict(sent.seq).await, TriageVerdict::NeedsHuman);
        assert!(matches!(
            s.recheck(&stored, &sent).await,
            DeliveryCheck::Refused(_)
        ));
        // It is served as it was written, and can be revoked.
        let context = s.context(root, sent.seq).await;
        let served = context.plan_thread.iter().find(|e| e.id == stored.plan_id);
        assert_eq!(served.unwrap().meta[meta::BATCH_PLAN]["max_dispatches"], 1);
        s.send(plan_revocation("alice", &stored.plan_id, root))
            .await?;
    }
    Ok(())
}
