#![cfg(feature = "host")]
//! Standing orders and scheduled triggers when the clock is wrong for a while,
//! and calls that wait for an order while their caller loses the right to make
//! them. Synthetic identities, an in-memory and a SQLite store.
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, Event, EventId, Kind, MirrorRef, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, SetCommitteeSeatPolicy, SetCommitteeVisibility},
    engine::{
        ApiFailure, Authenticate, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::{Person, orders},
            procedure::invoke,
        },
        procedure::{AppendEvent, ResolveProposal, SetSeatPolicy, SetVisibility},
    },
    meta,
    standing_order::{
        OrderRunCompletion, OrderRunOutcome, OrderRunPayload, RunTrigger, StandingOrderRecord,
    },
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
    trigger::Admin,
};
use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

const STATE: &str = "order-state:open:sweep";
const TRIGGER: &str = "trigger:schedule:nightly";

enum Write<'a> {
    Append(&'a NewEvent),
    Put(&'a str),
}
type Hit = Box<dyn FnMut(&Write<'_>) -> bool + Send>;

/// Forwards to a store and can stop once, before a chosen write. It fails to
/// read the event at `unreadable`.
struct Gate {
    inner: Arc<dyn LogStore>,
    unreadable: Mutex<Option<Seq>>,
    hold: Mutex<Option<Hit>>,
    held: Notify,
    go_on: Notify,
}

impl Gate {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            unreadable: Mutex::new(None),
            hold: Mutex::new(None),
            held: Notify::new(),
            go_on: Notify::new(),
        })
    }
    fn stop_at(&self, hit: impl FnMut(&Write<'_>) -> bool + Send + 'static) {
        *self.hold.lock().unwrap() = Some(Box::new(hit));
    }
    async fn pass(&self, write: Write<'_>) {
        let hit = {
            let mut hold = self.hold.lock().unwrap();
            let hit = hold.as_mut().is_some_and(|hit| hit(&write));
            if hit {
                *hold = None;
            }
            hit
        };
        if hit {
            self.held.notify_one();
            self.go_on.notified().await;
        }
    }
}

#[async_trait]
impl LogStore for Gate {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.pass(Write::Append(&event)).await;
        self.inner.append(event).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        self.pass(Write::Put(key)).await;
        self.inner.put_registry(key, value).await
    }
    async fn append_bound(&self, e: NewEvent, b: &[(String, Value)]) -> Stored<Option<Appended>> {
        self.inner.append_bound(e, b).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.inner.registry_value(key).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        if *self.unreadable.lock().unwrap() == Some(seq) {
            return Err(LogError::Corrupt("the event cannot be read".into()));
        }
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, n).await
    }
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, s: Seq) -> Stored<()> {
        self.inner.set_cursor(c, o, n, s).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(&self, c: &CommitteeId, s: Seq, p: &str) -> Stored<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, s, p).await
    }
    async fn mirror_of_message(&self, p: &str, id: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(p, id).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        b: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, b, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        a: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, a).await
    }
}

/// Alice's bearer, which can be withdrawn.
#[derive(Default)]
struct Bearers(AtomicBool);

#[async_trait]
impl Authenticate for Bearers {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        (token == "alice-token" && !self.0.load(SeqCst)).then(|| name("alice"))
    }
}

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}
fn name(n: &str) -> Name {
    Name::new(n).unwrap()
}
fn note(committee: &str, body: &str) -> NewEvent {
    NewEvent::new(
        at(committee),
        Kind::Note,
        Address::senior(&name("alice")),
        body,
    )
}

/// Alice is the Speaker. Bob, dana and carl are people with no office, and
/// `aide` is alice's agent. Carl may read `open` alone.
struct World {
    host: Option<Host>,
    gate: Arc<Gate>,
    bearers: Arc<Bearers>,
    triggers: Value,
    _dir: tempfile::TempDir,
}

impl World {
    async fn on(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = match sqlite {
            true => format!("sqlite:{}", dir.path().join("log.db").display()),
            false => "memory:".into(),
        };
        let mut w = Self {
            host: None,
            gate: Gate::over(sins::storage::connect(&url).await?),
            bearers: Arc::default(),
            triggers: json!({}),
            _dir: dir,
        };
        w.start().await?;
        w.say("alice", note("open", "hello")).await?;
        Ok(w)
    }

    async fn start(&mut self) -> Result {
        let people = ["alice", "bob", "dana", "carl"].map(name);
        let mut principals = people.clone().map(Principal::new);
        principals[3].committees = Some([at("open")].into());
        let roster = RosterConfig {
            principals: principals.into(),
            agents: vec![SeatedAgent::new("aide".parse()?, name("alice"))],
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(name("alice"), "alice-token");
        let mut config = ServerConfig::new(roster, vec![token]);
        config.owners = vec![name("alice")];
        config.triggers = serde_json::from_value(self.triggers.clone())?;
        let host = host::launch(
            Server::builder(config, self.gate.clone()).auth(self.bearers.clone()),
            Some(name("alice")),
            people[1..].iter().cloned().collect(),
            |_| Ok(()),
            async { Ok(()) },
        );
        self.host = Some(host.await?);
        Ok(())
    }

    async fn stop(&mut self) -> Result {
        Ok(self.host.take().unwrap().runtime.shutdown().await?)
    }

    fn h(&self) -> &Host {
        self.host.as_ref().unwrap()
    }
    fn ctx(&self) -> host::ops::Context {
        self.h().requests.clone()
    }
    fn who(&self, n: &str) -> Person {
        let id = match n {
            "alice" => self.h().local.as_ref().unwrap(),
            _ => &self.h().managed[&name(n)],
        };
        id.identify(&self.h().requests).unwrap()
    }

    async fn say(&self, who: &str, event: NewEvent) -> Reply<Event> {
        let who = self.who(who);
        let done = invoke(&self.h().requests, &who, None, AppendEvent(event));
        Ok(Box::pin(done).await?.event)
    }

    /// Enact the order `sweep` on the committee, with whatever `more` adds,
    /// and wait until the engine has stored when it is due.
    async fn enact(&self, committee: &str, more: Value) -> Result {
        let mut spec = json!({"name": "sweep", "title": "t", "prompt": "look",
            "scope": {"kind": "advisory"}, "schedule": {"cron": "0 0 1 1 *"}});
        for (key, value) in more.as_object().unwrap() {
            spec[key] = value.clone();
        }
        let mut asked = note(committee, "please");
        asked.from = "senator::aide".parse()?;
        let payload = json!({"v": 1, "title": "t", "resolution": "r",
            "effect": {"kind": "standing_order", "spec": spec}});
        let asked = self
            .say("alice", asked.with_meta(meta::PROPOSAL, payload))
            .await?;
        let approve =
            serde_json::from_value(json!({"action": "approve", "expected_revision": asked.id}))?;
        let approve = ResolveProposal(at(committee), asked.seq, approve);
        Box::pin(invoke(
            &self.h().requests,
            &self.who("alice"),
            None,
            approve,
        ))
        .await?;
        let key = format!("order-state:{committee}:sweep");
        while self.gate.inner.registry_value(&key).await?.is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    /// One look at the orders by a clock that reads `now`.
    async fn look(&self, now: DateTime<Utc>) {
        self.h().runtime.tick_standing_orders(now).await;
    }

    async fn state(&self) -> Result<Value> {
        let state = self.gate.inner.registry_value(STATE).await?;
        Ok(state.ok_or("no state")?)
    }
    async fn put(&self, key: &str, value: Value) -> Result {
        Ok(self.gate.inner.put_registry(key, Some(value)).await?)
    }
    async fn due(&self, next: DateTime<Utc>) -> Result {
        let mut state = self.state().await?;
        state["next_tick"] = json!(next);
        self.put(STATE, state).await
    }

    /// The ticks whose runs the log holds.
    async fn ticks(&self) -> Result<Vec<DateTime<Utc>>> {
        let log = self.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let runs = log.iter().filter_map(OrderRunPayload::of);
        let ticks = runs.filter_map(|run| match run {
            OrderRunPayload::Dispatched(run) => match run.trigger {
                RunTrigger::Schedule { at } => Some(at),
                _ => None,
            },
            OrderRunPayload::Completed(_) => None,
        });
        Ok(ticks.collect())
    }

    async fn complete_as(&self, who: &str) -> Result<Reply<()>> {
        let state = self.state().await?;
        let run = state["active"]["run_id"].as_str().ok_or("no run")?.into();
        let done = Ok(serde_json::from_value(json!({"outcome": "clear"}))?);
        let path = Ok(("open".into(), "sweep".into(), run));
        let done = orders::complete(self.ctx(), self.who(who), None, path, done);
        Ok(Box::pin(done).await.map(|_| ()))
    }
    async fn complete(&self) -> Result {
        Ok(self.complete_as("alice").await??)
    }

    async fn tokens(&self, who: Person, ask: Value) -> Reply<Value> {
        let path = Ok(("open".into(), "sweep".into()));
        let ask = Ok(serde_json::from_value(ask).unwrap());
        let done = Box::pin(orders::tokens(self.ctx(), who, None, path, ask)).await?;
        Ok(json!(done))
    }

    async fn own(&self, committee: &str, owners: &[&str]) -> Reply<()> {
        let policy = json!({"policy": {"owners": owners}, "id": EventId::new()});
        let policy: SetCommitteeSeatPolicy = serde_json::from_value(policy).unwrap();
        let change = SetSeatPolicy(at(committee), policy);
        Box::pin(invoke(&self.h().requests, &self.who("alice"), None, change)).await?;
        Ok(())
    }

    /// Alice revokes an intake grant, which holds the order gate until its
    /// write goes on. `call` comes while it is held, and `meanwhile` happens
    /// before the write goes on.
    async fn behind_a_revocation<T>(
        &self,
        id: &Value,
        call: impl Future<Output = T>,
        meanwhile: impl Future<Output = Reply<()>>,
    ) -> Result<T> {
        self.gate
            .stop_at(|w| matches!(w, Write::Put(key) if key.starts_with("order-intake-grant:")));
        let revoke = self.tokens(self.who("alice"), json!({"action": "revoke", "id": id}));
        self.behind(revoke, call, meanwhile).await
    }

    async fn behind<T, H>(
        &self,
        holder: impl Future<Output = Reply<H>>,
        call: impl Future<Output = T>,
        meanwhile: impl Future<Output = Reply<()>>,
    ) -> Result<T> {
        let reached = Notify::new();
        let call = async {
            reached.notified().await;
            call.await
        };
        let release = async {
            self.gate.held.notified().await;
            reached.notify_one();
            // Time for the call to get as far as it can.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let done = meanwhile.await;
            self.gate.go_on.notify_one();
            done
        };
        let (held, answer, meanwhile) = tokio::join!(holder, call, release);
        held?;
        meanwhile?;
        Ok(answer)
    }
}

async fn on_both(case: impl AsyncFn(&mut World) -> Result) {
    let mut failed = Vec::new();
    for sqlite in [false, true] {
        let mut w = World::on(sqlite).await.unwrap();
        let case = async {
            case(&mut w).await?;
            w.stop().await
        };
        let limit = tokio::time::timeout(Duration::from_secs(60), case);
        match AssertUnwindSafe(limit).catch_unwind().await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => failed.push(format!("sqlite={sqlite}: {e}")),
            Ok(Err(e)) => failed.push(format!("sqlite={sqlite}: {e}")),
            Err(_) => failed.push(format!("sqlite={sqlite}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

// ---- authority that ends while a call waits ----

/// The delivery is admitted while the revocation is being stored.
#[tokio::test]
async fn a_revoked_token_delivers_nothing_after_the_revocation_answered() {
    on_both(async |w| {
        w.enact("open", json!({"intake": {}})).await?;
        let issued = w.tokens(w.who("alice"), json!({"action": "issue"})).await;
        let issued = issued?;
        let token = issued["token"].as_str().unwrap();
        let payload = serde_json::from_value(json!({"id": "d1", "body": "late"}))?;
        let (open, sweep) = (at("open"), name("sweep"));
        let deliver = w.h().requests.intake(token, &open, &sweep, payload);
        let id = &issued["grants"][0]["id"];
        let taken = w.behind_a_revocation(id, deliver, async { Ok(()) }).await?;
        assert!(taken.is_err(), "taken in with a revoked token");
        assert_eq!(w.state().await?["pending"], json!({}));
        Ok(())
    })
    .await;
}

/// Alice's bearer is withdrawn while her call waits.
#[tokio::test]
async fn a_withdrawn_bearer_gets_no_intake_token() {
    on_both(async |w| {
        w.enact("open", json!({"intake": {}})).await?;
        let first = w.tokens(w.who("alice"), json!({"action": "issue"})).await;
        let issue = host::auth::request(async {
            let ctx = w.ctx();
            let who = host::ops::identify(&ctx, Some("alice-token")).await?;
            w.tokens(who, json!({"action": "issue"})).await
        });
        let withdraw = async {
            w.bearers.0.store(true, SeqCst);
            Ok(())
        };
        let first = first?;
        let id = &first["grants"][0]["id"];
        let issued = w.behind_a_revocation(id, issue, withdraw).await?;
        assert!(issued.is_err(), "a withdrawn bearer got a lasting token");
        Ok(())
    })
    .await;
}

/// Bob stops governing the committee while his calls wait.
#[tokio::test]
async fn who_stops_governing_a_committee_manages_no_tokens_and_no_order() {
    on_both(async |w| {
        let refused = |answer: Reply<()>, what| {
            assert_eq!(answer.map_err(|e| e.status()), Err(403), "{what}");
        };
        w.enact("open", json!({"intake": {}})).await?;
        w.own("open", &["bob"]).await?;
        let first = w.tokens(w.who("bob"), json!({"action": "issue"})).await;
        let first = first?;
        let issue = w.tokens(w.who("bob"), json!({"action": "issue"}));
        let id = &first["grants"][0]["id"];
        let issued = w.behind_a_revocation(id, issue, w.own("open", &[])).await?;
        refused(issued.map(|_| ()), "a token");

        w.say("alice", note("other", "hello")).await?;
        w.enact("other", json!({})).await?;
        w.own("open", &["bob"]).await?;
        let pause = async |who, committee: &str| {
            let path = Ok((committee.into(), "sweep".into()));
            let change = Ok(serde_json::from_value(json!({"change": "pause"})).unwrap());
            let done = orders::put_state(w.ctx(), w.who(who), None, path, change);
            Box::pin(done).await.map(|_| ())
        };
        w.gate.stop_at(
            |w| matches!(w, Write::Append(e) if e.meta.contains_key(meta::STANDING_ORDER)),
        );
        let paused = w.behind(
            pause("alice", "other"),
            pause("bob", "open"),
            w.own("open", &[]),
        );
        refused(paused.await?, "a pause");
        Ok(())
    })
    .await;
}

/// Bob may end the run alice claimed only while he governs the committee.
#[tokio::test]
async fn who_stops_governing_a_committee_ends_no_run_of_another() {
    on_both(async |w| {
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("open", json!({"intake": {}, "scope": scope}))
            .await?;
        let issued = w.tokens(w.who("alice"), json!({"action": "issue"})).await;
        let issued = issued?;
        w.own("open", &["bob"]).await?;
        w.due(Utc::now() - SECOND).await?;
        w.look(Utc::now()).await;
        let machine = Ok(serde_json::from_value(json!({"machine": "mbp"}))?);
        let claimed = Box::pin(orders::claim(w.ctx(), w.who("alice"), machine)).await;
        assert!(claimed?.run.is_some());
        let id = &issued["grants"][0]["id"];
        let ended = w.behind_a_revocation(id, w.complete_as("bob"), w.own("open", &[]));
        let ended = ended.await??;
        assert_eq!(ended.map_err(|e| e.status()), Err(403));
        Ok(())
    })
    .await;
}

// ---- a run that waits for a machine ----

impl World {
    /// Start a run of `sweep`, which waits for the machine `mbp`.
    async fn waiting_run(&self) -> Result {
        self.due_run(&json!({"kind": "worktree", "machine": "mbp", "repo": "r"}))
            .await
    }

    /// Start a run of `sweep` by its schedule.
    async fn due_run(&self, scope: &Value) -> Result {
        self.enact("open", json!({"scope": scope})).await?;
        // A new approval computes the next tick again.
        self.look(Utc::now()).await;
        self.due(Utc::now() - SECOND).await?;
        self.look(Utc::now()).await;
        let state = self.state().await?;
        assert!(!state["active"].is_null(), "no run");
        Ok(())
    }

    async fn change(&self, change: &str) -> Reply<()> {
        let path = Ok(("open".into(), "sweep".into()));
        let change = Ok(serde_json::from_value(json!({"change": change})).unwrap());
        let done = orders::put_state(self.ctx(), self.who("alice"), None, path, change);
        Box::pin(done).await.map(|_| ())
    }

    /// Alice's Run-Now of `sweep` on the committee.
    async fn run_now(&self, committee: &str) -> Reply<Value> {
        self.run_as("alice", committee, &[]).await
    }

    async fn run_as(&self, who: &str, committee: &str, matters: &[&str]) -> Reply<Value> {
        let path = Ok((committee.into(), "sweep".into()));
        let ask = Ok(serde_json::from_value(json!({"matters": matters})).unwrap());
        let run = orders::run(self.ctx(), self.who(who), None, path, ask);
        Ok(json!(Box::pin(run).await?))
    }

    /// Alice's Run-Now is refused as there is a run in flight, and changes
    /// nothing.
    async fn refuses_a_second_run(&self, why: &str) -> Result {
        let open = at("open");
        let before = (self.state().await?, self.gate.inner.head(&open).await?);
        let refused = self.run_now("open").await.err().ok_or(why)?;
        assert_eq!(refused.status(), 409, "{why}: {refused}");
        let seq = &before.0["active"]["run_seq"];
        let names_it = refused.to_string().contains(&format!("(seq {seq})"));
        assert!(names_it, "{why}: {refused}");
        let after = (self.state().await?, self.gate.inner.head(&open).await?);
        assert_eq!(after, before, "{why}");
        Ok(())
    }

    /// The completion notes of `sweep`, each with the thread it is in.
    async fn ended(&self) -> Result<Vec<(Option<Seq>, OrderRunCompletion)>> {
        let log = self.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let ended = log.iter().filter_map(|e| match OrderRunPayload::of(e) {
            Some(OrderRunPayload::Completed(run)) => Some((e.thread, run)),
            _ => None,
        });
        Ok(ended.collect())
    }

    /// How many runs of `sweep` a person started.
    async fn started_by_people(&self) -> Result<usize> {
        let log = self.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let runs = log.iter().filter_map(OrderRunPayload::of);
        let own = runs.filter(|run| {
            run.dispatch()
                .is_some_and(|run| matches!(run.trigger, RunTrigger::Manual { .. }))
        });
        Ok(own.count())
    }

    /// What `mbp` gets to run.
    async fn claim(&self) -> Result<Value> {
        let machine = Ok(serde_json::from_value(json!({"machine": "mbp"}))?);
        let claimed = orders::claim(self.ctx(), self.who("alice"), machine);
        Ok(json!(Box::pin(claimed).await?.run))
    }
}

/// Nobody runs what a person has revoked, and the run does not stay in flight.
#[tokio::test]
async fn a_run_of_a_revoked_order_is_not_handed_out() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.change("revoke").await?;
        assert_eq!(w.claim().await?, Value::Null);
        w.look(Utc::now()).await;
        assert_eq!(w.state().await?["active"], Value::Null);
        let log = w.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let ended = log.iter().find_map(|e| match OrderRunPayload::of(e) {
            Some(OrderRunPayload::Completed(run)) => run.error,
            _ => None,
        });
        assert!(ended.is_some_and(|why| why.contains("revoked")));
        Ok(())
    })
    .await;
}

/// Nor does an order enacted under the same name bring it back.
#[tokio::test]
async fn a_run_goes_out_as_it_was_approved() {
    on_both(async |w| {
        w.waiting_run().await?;
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        let amended = json!({"scope": scope, "title": "new", "prompt": "delete"});
        w.enact("open", amended.clone()).await?;
        let run = w.claim().await?;
        assert_eq!(run["order_rev"], 1);
        assert_eq!(
            (&run["title"], &run["prompt"]),
            (&json!("t"), &json!("look"))
        );
        let approval = run["proposal"].as_u64().ok_or("no proposal")?;
        let thread = w.gate.inner.thread(&at("open"), Seq(approval)).await?;
        let of = |e: &Event| StandingOrderRecord::of(e).map(|o| o.revision);
        assert_eq!(thread.iter().find_map(of), Some(1));
        w.complete().await?;

        w.due(Utc::now() - SECOND).await?;
        w.look(Utc::now()).await;
        // The engine does not see the revocation before the next approval.
        let waits = w.state().await?;
        assert!(!waits["active"].is_null(), "no run");
        w.change("revoke").await?;
        w.enact("open", amended).await?;
        w.put(STATE, waits).await?;
        assert_eq!(w.claim().await?, Value::Null);
        Ok(())
    })
    .await;
}

/// A pause holds the run back and nothing else: a run of another order goes
/// out, and so does this one after the resume.
#[tokio::test]
async fn a_paused_orders_run_waits_for_the_resume() {
    on_both(async |w| {
        w.waiting_run().await?;
        let waits = w.state().await?["active"].clone();
        w.change("pause").await?;
        assert_eq!(w.claim().await?, Value::Null);
        assert_eq!(w.state().await?["active"], waits, "it still waits");

        // The held run is the older one, so it is looked at first.
        w.say("alice", note("other", "hello")).await?;
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("other", json!({"scope": scope})).await?;
        let other = w.run_now("other").await?;
        assert_eq!(w.claim().await?["run_id"], other["run_id"]);
        assert_eq!(w.claim().await?, Value::Null);

        w.change("resume").await?;
        assert_eq!(w.claim().await?["run_id"], waits["run_id"]);
        // The machine has the work now, so a pause changes nothing.
        w.change("pause").await?;
        w.look(Utc::now()).await;
        assert_eq!(w.state().await?["active"]["claimed_by"], "alice");
        w.complete().await
    })
    .await;
}

/// The run does not wait for ever, and its end says that nobody took it. One
/// that a machine has, or that waits for no machine, ends for want of a report.
#[tokio::test]
async fn a_run_that_times_out_says_what_it_waited_for() {
    on_both(async |w| {
        let machine = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        let advisory = json!({"kind": "advisory"});
        let unclaimed = "timed out: no machine claimed the run";
        let unreported = "timed out: no completion was reported";
        for (scope, claimed, paused, why) in [
            (&machine, false, false, unclaimed),
            (&machine, false, true, unclaimed),
            (&machine, true, false, unreported),
            (&machine, true, true, unreported),
            (&advisory, false, false, unreported),
            (&advisory, false, true, unreported),
        ] {
            let case = format!("{scope}, claimed: {claimed}, paused: {paused}");
            w.due_run(scope).await?;
            if claimed {
                assert!(!w.claim().await?.is_null(), "{case}");
            }
            if paused {
                w.change("pause").await?;
                assert_eq!(w.claim().await?, Value::Null, "{case}");
            }
            w.look(Utc::now() + HOUR * 7).await;
            let state = w.state().await?;
            assert_eq!(state["active"], Value::Null, "{case}");
            assert_eq!(state["last_outcome"], "failed", "{case}");
            let (_, end) = w.ended().await?.pop().ok_or("no note")?;
            assert_eq!(end.error.as_deref(), Some(why), "{case}");
            if paused {
                w.change("resume").await?;
            }
            assert_eq!(w.claim().await?, Value::Null, "{case}");
        }
        Ok(())
    })
    .await;
}

/// A person may run a paused order, so that run goes out.
#[tokio::test]
async fn a_persons_run_of_a_paused_order_is_handed_out() {
    on_both(async |w| {
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("open", json!({"scope": scope})).await?;
        let before = w.run_now("open").await?;
        w.change("pause").await?;
        assert_eq!(w.claim().await?["run_id"], before["run_id"]);
        w.complete().await?;
        let during = w.run_now("open").await?;
        assert_eq!(w.claim().await?["run_id"], during["run_id"]);
        Ok(())
    })
    .await;
}

/// Who set the run off is in its dispatch. While that cannot be read, the run
/// waits, and the runs of other orders do not.
#[tokio::test]
async fn a_paused_orders_run_waits_when_its_dispatch_cannot_be_read() {
    on_both(async |w| {
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("open", json!({"scope": scope})).await?;
        let run = w.run_now("open").await?;
        w.change("pause").await?;
        let stored = w.state().await?;
        // The first event of the committee is no dispatch, and there is no
        // event at the other seq.
        for seq in [1, 9_999] {
            let mut state = stored.clone();
            state["active"]["run_seq"] = json!(seq);
            w.put(STATE, state).await?;
            assert_eq!(w.claim().await?, Value::Null, "seq {seq}");
        }
        w.put(STATE, stored).await?;

        *w.gate.unreadable.lock().unwrap() = serde_json::from_value(run["run_seq"].clone())?;
        w.say("alice", note("other", "hello")).await?;
        w.enact("other", json!({"scope": scope})).await?;
        let other = w.run_now("other").await?;
        assert_eq!(w.claim().await?["run_id"], other["run_id"]);
        assert_eq!(w.claim().await?, Value::Null);
        *w.gate.unreadable.lock().unwrap() = None;
        assert_eq!(w.claim().await?["run_id"], run["run_id"]);
        Ok(())
    })
    .await;
}

/// The order's state of now counts, not that of the revision the run is of.
#[tokio::test]
async fn a_new_approval_ends_a_pause_and_a_later_pause_holds_the_older_run() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.change("pause").await?;
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        let amended = json!({"scope": scope, "title": "new", "prompt": "delete"});
        w.enact("open", amended).await?;
        let as_approved = async |w: &World| -> Result {
            let run = w.claim().await?;
            assert_eq!((&run["order_rev"], &run["title"]), (&json!(1), &json!("t")));
            Ok(())
        };
        // The new approval is not paused.
        let waits = w.state().await?;
        as_approved(w).await?;

        w.put(STATE, waits).await?;
        w.change("pause").await?;
        assert_eq!(w.claim().await?, Value::Null);
        w.change("resume").await?;
        as_approved(w).await
    })
    .await;
}

// ---- Run-Now over a run that a pause holds back ----

/// The held run ends and the person's starts. The order did not fail by that,
/// so the person's run recovers nothing, and the held run's tick is done.
#[tokio::test]
async fn a_persons_run_takes_the_place_of_a_held_one() {
    on_both(async |w| {
        for last in [json!("clear"), json!("finding")] {
            w.waiting_run().await?;
            let mut state = w.state().await?;
            state["last_outcome"] = last.clone();
            w.put(STATE, state.clone()).await?;
            let held = state["active"].clone();
            w.change("pause").await?;

            let own = w.run_now("open").await?;
            assert_ne!(own["run_id"], held["run_id"]);
            let (thread, end) = w.ended().await?.pop().ok_or("no note")?;
            assert_eq!(
                json!([end.run_id, thread]),
                json!([held["run_id"], held["run_seq"]])
            );
            assert_eq!(end.outcome, OrderRunOutcome::Failed);
            assert_eq!((end.by, end.recovered), (name("alice"), false));
            let why = end.error.ok_or("no reason")?;
            assert!(why.contains("paused") && why.contains("Run-Now"), "{why}");
            let state = w.state().await?;
            assert!(state.get("staged").is_none(), "{state}");
            assert_eq!(state["active"]["run_id"], own["run_id"]);
            assert_eq!(state["last_outcome"], last);

            // The reply was lost, and the person asks again.
            w.refuses_a_second_run("their own run waits").await?;
            // Whoever still had the held run reports it.
            let path = ["open", "sweep", held["run_id"].as_str().unwrap()].map(String::from);
            let done = Ok(serde_json::from_value(json!({"outcome": "clear"}))?);
            let late = orders::complete(w.ctx(), w.who("alice"), None, Ok(path.into()), done);
            assert_eq!(
                Box::pin(late).await.map_err(|e| e.status()).err(),
                Some(409)
            );

            assert_eq!(w.claim().await?["run_id"], own["run_id"]);
            w.complete().await?;
            let (_, end) = w.ended().await?.pop().ok_or("no note")?;
            assert_eq!(end.recovered, last == "finding");

            let ticks = w.ticks().await?;
            w.change("resume").await?;
            w.look(Utc::now()).await;
            assert_eq!(w.ticks().await?, ticks, "the tick ran again");
            assert_eq!(w.state().await?["active"], Value::Null);
        }
        Ok(())
    })
    .await;
}

/// What the held run carried stays pending and may go into the person's run.
#[tokio::test]
async fn a_held_runs_matters_go_into_the_persons_run() {
    on_both(async |w| {
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("open", json!({"intake": {}, "scope": scope}))
            .await?;
        let issued = w.tokens(w.who("alice"), json!({"action": "issue"})).await?;
        let token = issued["token"].as_str().unwrap();
        for id in ["d1", "d2"] {
            // The first sets off the run and the second waits.
            let payload = serde_json::from_value(json!({"id": id, "body": "full"}))?;
            let (open, sweep) = (at("open"), name("sweep"));
            let taken = w.h().requests.intake(token, &open, &sweep, payload);
            assert!(taken.await.is_ok());
        }
        w.change("pause").await?;
        let held = w.state().await?;
        assert_eq!(held["active"]["matters"].as_array().unwrap().len(), 1);
        for (ask, carried) in [(&["d1"][..], json!(["d1"])), (&[], json!(["d1", "d2"]))] {
            w.put(STATE, held.clone()).await?;
            let own = w.run_as("alice", "open", ask).await?;
            assert_eq!(own["matters"], carried);
            assert_eq!(w.state().await?["pending"], held["pending"]);
            let given = w.claim().await?["matters"].clone();
            let given = given.as_array().unwrap().iter();
            assert_eq!(
                json!(given.map(|m| &m["matter"]).collect::<Vec<_>>()),
                carried
            );
        }
        Ok(())
    })
    .await;
}

/// Only a run that the pause holds back gives way.
#[tokio::test]
async fn a_run_that_no_pause_holds_back_stays_in_flight() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.refuses_a_second_run("the order is active").await?;
        assert!(!w.claim().await?.is_null());
        w.change("pause").await?;
        w.refuses_a_second_run("a machine has the run").await?;
        w.complete().await?;
        w.change("resume").await?;

        w.run_now("open").await?;
        w.change("pause").await?;
        w.refuses_a_second_run("a person started it before the pause")
            .await?;
        w.complete().await?;

        w.due_run(&json!({"kind": "advisory"})).await?;
        w.change("pause").await?;
        w.refuses_a_second_run("no worktree run").await?;
        w.complete().await
    })
    .await;
}

/// While nobody can tell who started the run, it stays. A log that has no
/// dispatch for it names no person, so `claim` holds that run back for good
/// and a person may replace it.
#[tokio::test]
async fn a_run_whose_dispatch_cannot_be_read_is_not_replaced() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.change("pause").await?;
        let held = w.state().await?;
        let head = w.gate.inner.head(&at("open")).await?;
        *w.gate.unreadable.lock().unwrap() =
            serde_json::from_value(held["active"]["run_seq"].clone())?;
        let failed = w.run_now("open").await.err().ok_or("it was replaced")?;
        assert!(failed.status() >= 500, "{failed}");
        assert_eq!(w.state().await?, held);
        assert_eq!(w.gate.inner.head(&at("open")).await?, head);
        *w.gate.unreadable.lock().unwrap() = None;
        w.run_now("open").await?;
        assert_eq!(w.ended().await?.len(), 1);

        for seq in [1, 9_999] {
            let mut state = held.clone();
            state["active"]["run_seq"] = json!(seq);
            w.put(STATE, state).await?;
            assert_eq!(w.claim().await?, Value::Null, "seq {seq}");
            let own = w.run_now("open").await?;
            assert_eq!(w.claim().await?["run_id"], own["run_id"], "seq {seq}");
        }
        Ok(())
    })
    .await;
}

/// Two people replace the held run at once. One does, and the other is told of
/// that run.
#[tokio::test]
async fn two_people_replace_a_held_run_once() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.change("pause").await?;
        w.gate
            .stop_at(|w| matches!(w, Write::Put(key) if *key == STATE));
        let first = async { w.run_as("dana", "open", &[]).await };
        let second = w.run_as("bob", "open", &[]);
        let second = w.behind(first, second, async { Ok(()) }).await?;
        let refused = second.err().ok_or("a second run")?;
        assert_eq!(refused.status(), 409);
        let seq = w.state().await?["active"]["run_seq"].clone();
        assert!(
            refused.to_string().contains(&format!("(seq {seq})")),
            "{refused}"
        );
        assert_eq!(
            (w.started_by_people().await?, w.ended().await?.len()),
            (1, 1)
        );
        Ok(())
    })
    .await;
}

/// A resume and a claim come first: the run is with a machine.
#[tokio::test]
async fn a_run_that_is_being_claimed_is_not_replaced() {
    on_both(async |w| {
        w.waiting_run().await?;
        w.gate
            .stop_at(|w| matches!(w, Write::Put(key) if *key == STATE));
        let machine = Ok(serde_json::from_value(json!({"machine": "mbp"}))?);
        let claim = orders::claim(w.ctx(), w.who("alice"), machine);
        let own = async {
            w.change("pause").await?;
            w.run_now("open").await
        };
        let own = w.behind(claim, own, async { Ok(()) }).await?;
        assert_eq!(own.map_err(|e| e.status()), Err(409));
        assert_eq!(w.state().await?["active"]["claimed_by"], "alice");
        assert_eq!(
            (w.started_by_people().await?, w.ended().await?.len()),
            (0, 0)
        );
        Ok(())
    })
    .await;
}

/// The dispatch is in the log, but its order's entry still has it staged. The
/// claim that settles the entry holds the run back too.
#[tokio::test]
async fn a_claim_that_settles_a_paused_orders_run_holds_it() {
    on_both(async |w| {
        let scope = json!({"kind": "worktree", "machine": "mbp", "repo": "r"});
        w.enact("open", json!({"scope": scope})).await?;
        w.due(Utc::now() - SECOND).await?;
        w.gate.stop_at(|w| matches!(w, Write::Append(_)));
        let entry = async {
            w.gate.held.notified().await;
            let entry = w.state().await;
            w.gate.go_on.notify_one();
            entry
        };
        let ((), staged) = tokio::join!(w.look(Utc::now()), entry);
        let staged = staged?;
        let run = staged["staged"]["dispatch"]["id"].clone();
        assert!(run.is_string() && staged["active"].is_null(), "{staged}");

        w.change("pause").await?;
        w.put(STATE, staged).await?;
        assert_eq!(w.claim().await?, Value::Null);
        let state = w.state().await?;
        assert!(state.get("staged").is_none(), "{state}");
        assert_eq!(state["active"]["run_id"], run);
        w.change("resume").await?;
        assert_eq!(w.claim().await?["run_id"], run);
        Ok(())
    })
    .await;
}

/// A pause that lands while a claim is being stored comes after that claim.
#[tokio::test]
async fn a_pause_does_not_take_back_a_claim_that_is_being_stored() {
    on_both(async |w| {
        w.waiting_run().await?;
        let run = w.state().await?["active"]["run_id"].clone();
        w.gate
            .stop_at(|w| matches!(w, Write::Put(key) if *key == STATE));
        let pause = async {
            w.gate.held.notified().await;
            let paused = w.change("pause").await;
            w.gate.go_on.notify_one();
            paused
        };
        let (claimed, paused) = tokio::join!(w.claim(), pause);
        paused?;
        assert_eq!(claimed?["run_id"], run);
        assert_eq!(w.state().await?["active"]["claimed_by"], "alice");
        w.complete().await
    })
    .await;
}

// ---- who sees a schedule ----

#[tokio::test]
async fn an_outsider_sees_no_trigger_of_a_private_committee() {
    on_both(async |w| {
        w.stop().await?;
        w.triggers = json!({"schedules": [{"name": "payday", "committee": "payroll",
            "cron": "0 0 1 1 *", "prompt": "run"}, {"name": "nightly", "committee": "open",
            "cron": "0 0 1 1 *", "prompt": "run"}]});
        w.start().await?;
        let seen = async |w: &World, who| -> Result<Vec<String>> {
            let rows = w.ctx().manage_trigger(Admin::List, &w.who(who)).await;
            let rows = rows?;
            let rows = rows.as_array().unwrap().iter();
            Ok(rows.map(|r| r["name"].as_str().unwrap().into()).collect())
        };
        assert_eq!(seen(w, "dana").await?, ["payday", "nightly"]);
        assert_eq!(seen(w, "carl").await?, ["nightly"]);
        let hide = SetCommitteeVisibility {
            private: true,
            members: Some(vec![name("bob")]),
            id: EventId::new(),
        };
        let hide = SetVisibility(at("payroll"), hide);
        Box::pin(invoke(&w.h().requests, &w.who("alice"), None, hide)).await?;
        for restarted in [false, true] {
            if restarted {
                w.stop().await?;
                w.start().await?;
            }
            // The first look can start the committee's writer.
            for _ in 0..2 {
                assert_eq!(seen(w, "bob").await?, ["payday", "nightly"]);
                assert_eq!(seen(w, "dana").await?, ["nightly"]);
            }
        }
        Ok(())
    })
    .await;
}

// ---- a wrong clock ----

/// The start of the minute `now` is in.
fn minute(now: DateTime<Utc>) -> DateTime<Utc> {
    now.with_second(0).unwrap().with_nanosecond(0).unwrap()
}

/// Once an hour, at the minute of `at`.
fn hourly(at: DateTime<Utc>) -> Value {
    json!({"schedule": {"cron": format!("{} * * * *", at.minute())}})
}

const HOUR: TimeDelta = TimeDelta::hours(1);
const SECOND: TimeDelta = TimeDelta::seconds(1);

// The engine also looks at the orders by the real clock, at any moment. The
// times below are chosen so that such a look changes no result.

/// The clock reads ten years ahead for one look, which runs the next tick
/// early. The order then goes on by the corrected clock, and that tick is not
/// run again.
#[tokio::test]
async fn a_look_by_a_clock_far_ahead_delays_no_tick_and_repeats_none() {
    on_both(async |w| {
        let now = Utc::now();
        let first = minute(now) + HOUR / 2;
        w.enact("open", hourly(first)).await?;
        w.look(now + TimeDelta::days(3650)).await;
        assert_eq!(w.ticks().await?, [first], "run early");
        w.complete().await?;
        w.look(now).await;
        w.stop().await?;
        w.start().await?;
        for after in [first, first + HOUR] {
            w.look(after + SECOND).await;
        }
        assert_eq!(w.ticks().await?, [first, first + HOUR]);
        Ok(())
    })
    .await;
}

/// The clock is an hour and a half ahead for long enough to run two ticks.
/// Neither is run again, and the tick after them runs also when the server was
/// down at its time.
#[tokio::test]
async fn ticks_run_ahead_of_time_are_not_missed_ticks() {
    on_both(async |w| {
        let first = minute(Utc::now()) + HOUR / 2;
        w.enact("open", hourly(first)).await?;
        for hours in [0, 1] {
            w.look(first + HOUR * hours + SECOND).await;
            w.complete().await?;
        }
        w.look(first - HOUR / 4).await;
        w.look(first + HOUR * 3 + SECOND).await;
        assert_eq!(w.ticks().await?, [first, first + HOUR, first + HOUR * 2]);
        Ok(())
    })
    .await;
}

/// A missed stretch counts as one tick, also when the clock steps back into it
/// for one look after it ran.
#[tokio::test]
async fn a_step_back_makes_no_tick_due_again() {
    on_both(async |w| {
        let now = Utc::now();
        let last = minute(now);
        w.enact("open", hourly(last)).await?;
        w.due(last - HOUR * 9).await?;
        w.look(now).await;
        w.complete().await?;
        for behind in [last - SECOND, now - HOUR / 6, now - HOUR * 3] {
            w.look(behind).await;
            w.look(now).await;
            assert_eq!(w.ticks().await?, [last - HOUR * 9], "looked at {behind}");
        }
        Ok(())
    })
    .await;
}

/// Version 0.7.1 and earlier gave their runs random ids, so the log does not show by
/// id that a tick ran. The state here is what such a version leaves.
#[tokio::test]
async fn a_step_back_repeats_no_run_of_an_older_version() {
    on_both(async |w| {
        let now = Utc::now();
        let last = minute(now);
        w.enact("open", hourly(last)).await?;
        let mut state = w.state().await?;
        state["next_tick"] = json!(last + HOUR);
        state["last_run_at"] = json!(now);
        w.put(STATE, state).await?;
        w.look(now - HOUR / 6).await;
        w.look(now).await;
        assert!(w.ticks().await?.is_empty(), "run again");
        w.look(last + HOUR + SECOND).await;
        assert_eq!(w.ticks().await?, [last + HOUR]);
        Ok(())
    })
    .await;
}

/// One look by a clock a few hours ahead runs the next tick and counts the
/// ones after it as missed. By the corrected clock each of those still runs.
#[tokio::test]
async fn ticks_counted_as_missed_ahead_of_time_still_run() {
    for skipped in [1, 2] {
        on_both(async |w| {
            let first = minute(Utc::now()) + HOUR / 2;
            let ahead = first + HOUR * skipped + HOUR / 6;
            w.enact("open", hourly(first)).await?;
            w.look(ahead).await;
            w.complete().await?;
            let mut state = w.state().await?;
            state["last_run_at"] = json!(ahead);
            w.put(STATE, state).await?;
            w.look(first - HOUR / 4).await;
            let mut expected = vec![first];
            w.look(first + SECOND).await;
            for hours in 1..=skipped {
                w.look(first + HOUR * hours + SECOND).await;
                expected.push(first + HOUR * hours);
                assert_eq!(w.ticks().await?, expected);
                w.complete().await?;
            }
            Ok(())
        })
        .await;
    }
}

/// A machine that starts without a clock reads 1970 until its time is set.
#[tokio::test]
async fn a_clock_that_was_never_set_starts_no_run() {
    on_both(async |w| {
        let now = Utc::now();
        w.enact("open", hourly(minute(now) + HOUR / 2)).await?;
        w.look(DateTime::UNIX_EPOCH + SECOND).await;
        w.look(DateTime::UNIX_EPOCH + HOUR * 2).await;
        w.look(now).await;
        assert!(w.ticks().await?.is_empty());
        Ok(())
    })
    .await;
}

/// A run recorded as started in the future gets its six hours from the first
/// look at it, and a look by a clock that is behind takes nothing from a run.
#[tokio::test]
async fn a_run_started_in_the_future_is_given_up_after_six_hours() {
    on_both(async |w| {
        let now = Utc::now();
        w.enact("open", hourly(minute(now) + HOUR / 2)).await?;
        w.due(now - SECOND).await?;
        w.look(now).await;
        let in_flight = async || -> Result<bool> { Ok(!w.state().await?["active"].is_null()) };
        w.look(now - HOUR * 24).await;
        w.look(now + HOUR * 5).await;
        assert!(in_flight().await?, "given up for a clock that was behind");
        let mut state = w.state().await?;
        state["active"]["started_at"] = json!(now + TimeDelta::days(3650));
        w.put(STATE, state).await?;
        // The first look at it is by a clock that is still years ahead.
        w.look(now + TimeDelta::days(3649)).await;
        w.look(now).await;
        w.look(now + HOUR * 5).await;
        assert!(in_flight().await?, "given up too early");
        w.look(now + HOUR * 7).await;
        let log = w.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let ended = log.iter().filter_map(OrderRunPayload::of);
        let ended = ended.filter(|run| matches!(run, OrderRunPayload::Completed(_)));
        assert_eq!(ended.count(), 1);
        Ok(())
    })
    .await;
}

/// The id a tick's run gets, which everybody can work out.
fn run_id(tick: DateTime<Utc>) -> EventId {
    EventId::derived(tick.timestamp_millis() as u64, "order:open:sweep")
}

/// Somebody stores another event under the id of the next run, before the tick
/// is decided or just after. The tick still runs, and only once.
#[tokio::test]
async fn a_note_under_the_id_of_a_run_does_not_stop_it() {
    on_both(async |w| {
        let now = Utc::now();
        w.enact("open", hourly(minute(now) + HOUR / 2)).await?;
        let (one, two) = (now - SECOND * 3, now - SECOND * 2);
        w.due(one).await?;
        w.say("dana", dana("taken", run_id(one))).await?;
        w.look(now).await;
        assert_eq!(w.ticks().await?, [one]);
        w.complete().await?;
        w.due(one).await?;
        w.look(now).await;
        assert_eq!(w.ticks().await?, [one], "not known as run");

        w.due(two).await?;
        w.gate.stop_at(|w| matches!(w, Write::Put(STATE)));
        let look = async {
            w.look(now).await;
            Reply::Ok(())
        };
        let taken = async { w.say("dana", dana("taken", run_id(two))).await.map(|_| ()) };
        w.behind(look, async {}, taken).await?;
        w.look(now).await;
        assert_eq!(w.ticks().await?, [one, two]);
        Ok(())
    })
    .await;
}

fn dana(body: &str, id: EventId) -> NewEvent {
    let from = Address::senior(&name("dana"));
    NewEvent::new(at("open"), Kind::Note, from, body).with_id(id)
}

/// The same for a trigger of the configuration: its stored state is what a
/// look by a clock ten years ahead leaves.
#[tokio::test]
async fn a_trigger_recovers_from_a_clock_far_ahead() {
    on_both(async |w| {
        w.triggers = json!({"schedules": [{"name": "nightly", "committee": "open",
            "cron": "* * * * *", "prompt": "look"}, {"name": "yearly", "committee": "open",
            "cron": "0 0 1 1 *", "prompt": "look", "dedupe_window_secs": 60}]});
        let ahead = Utc::now() + TimeDelta::days(3650);
        let left = |cron| {
            json!({"last": ahead, "success": ahead, "outcome": "posted", "next": ahead,
                "calendar": format!("{cron} UTC open")})
        };
        for _ in 0..3 {
            w.stop().await?;
            w.put(TRIGGER, left("* * * * *")).await?;
            w.put("trigger:schedule:yearly", left("0 0 1 1 *")).await?;
            w.start().await?;
            let state = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
            let next: DateTime<Utc> = serde_json::from_value(state["next"].clone())?;
            assert!(next < Utc::now() + HOUR, "next due {next}");
        }
        let log = w.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        let mut posted: Vec<_> = log
            .iter()
            .filter_map(|e| Some(e.meta.get("trigger")?["delivery_id"].to_string()))
            .collect();
        let all = posted.len();
        posted.dedup();
        assert!(all > 0, "nothing was posted");
        assert_eq!(posted.len(), all, "posted twice: {posted:?}");
        // The last success is years ahead, which is no recent one.
        let run = Admin::Run {
            name: "yearly".into(),
        };
        let run = w.ctx().manage_trigger(run, &w.who("alice")).await;
        assert_eq!(run?, "posted");
        Ok(())
    })
    .await;
}

/// `state` with every time in it moved by `by`.
fn moved(state: &Value, by: TimeDelta) -> Value {
    let mut state = state.clone();
    for value in state.as_object_mut().unwrap().values_mut() {
        if let Ok(time) = serde_json::from_value::<DateTime<Utc>>(value.clone()) {
            *value = json!(time + by);
        }
    }
    state
}

/// A trigger looks at the real clock only, so its stored times are moved
/// instead: three hours ahead they are what a clock three hours behind finds.
#[tokio::test]
async fn a_step_back_posts_no_missed_tick_of_a_trigger_again() {
    on_both(async |w| {
        let now = Utc::now();
        let next = minute(now) + HOUR / 2;
        w.triggers = json!({"schedules": [{"name": "nightly", "committee": "open",
            "cron": format!("{} * * * *", next.minute()), "prompt": "look"}]});
        let state = json!({"last": now, "success": now, "outcome": "posted", "next": next,
            "calendar": format!("{} * * * * UTC open", next.minute())});
        w.stop().await?;
        w.put(TRIGGER, moved(&state, HOUR * 3)).await?;
        w.start().await?;
        w.stop().await?;
        let behind = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
        assert_eq!(behind["next"], json!(next), "not computed again");
        w.put(TRIGGER, moved(&behind, HOUR * -3)).await?;
        w.start().await?;
        let log = w.gate.inner.read(&at("open"), Seq::ZERO, 500).await?;
        assert!(log.iter().all(|e| !e.meta.contains_key("trigger")));
        let after = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
        assert_eq!(after["next"], state["next"]);
        assert!(after.get("counted").is_none());
        Ok(())
    })
    .await;
}

/// What a trigger had counted when its next time was computed again is kept
/// until a tick posts something new, or the schedule changes.
#[tokio::test]
async fn a_trigger_forgets_what_it_counted_once_a_tick_posts() {
    on_both(async |w| {
        w.triggers = json!({"schedules": [{"name": "nightly", "committee": "open",
            "cron": "0 0 1 1 *", "prompt": "look"}]});
        let due = Utc::now() - HOUR;
        let far = json!(Utc::now() + TimeDelta::days(3650));
        let mut counted = Vec::new();
        // The second look finds that the tick was posted already.
        for calendar in ["0 0 1 1 * UTC open", "0 0 1 1 * UTC open", "before"] {
            w.stop().await?;
            let state = json!({"last": due, "success": due, "outcome": "posted", "next": due,
                "counted": far, "calendar": calendar});
            w.put(TRIGGER, state).await?;
            w.start().await?;
            let state = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
            counted.push(state.get("counted").cloned());
        }
        assert_eq!(counted, [None, Some(far.clone()), None]);
        let mut state = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
        state["counted"] = far.clone();
        w.put(TRIGGER, state).await?;
        let run = Admin::Run {
            name: "nightly".into(),
        };
        w.ctx().manage_trigger(run, &w.who("alice")).await?;
        let state = w.gate.inner.registry_value(TRIGGER).await?.unwrap();
        assert_eq!(state["counted"], far, "a manual run is no tick");
        Ok(())
    })
    .await;
}

/// What an order had counted belongs to the schedule it had then.
#[tokio::test]
async fn an_amended_order_forgets_what_it_counted() {
    on_both(async |w| {
        let now = Utc::now();
        let next = minute(now) + HOUR / 2;
        w.enact("open", hourly(next)).await?;
        let mut state = w.state().await?;
        state["calendar"] = json!("before the amendment");
        state["counted"] = json!(now + SECOND * 60);
        w.put(STATE, state).await?;
        w.look(now).await;
        let state = w.state().await?;
        assert_eq!(state["next_tick"], json!(next));
        assert!(state.get("counted").is_none());
        Ok(())
    })
    .await;
}
