//! Standing-order runs: one dispatch and one completion note for each run,
//! whatever is cut between the log and the registry. See
//! `docs/design/order-runs.md`.
//!
//! Every case runs on an in-memory store and on a SQLite one, and on the
//! second also when the first fails.
use chrono::{DateTime, TimeDelta, Utc};
use futures::FutureExt as _;
use host::ops::orders;
use sins::{
    OrderRunOutcome,
    api::{
        ClaimOrderRunResponse, OrderIntakePayload, OrderIntakeReceipt, OrderStateChange,
        OrderTokenAdmin, ProposalAction, ResolveProposalRequest,
    },
    procedure::ResolveProposal,
    standing_order::OrderRunPayload,
};
use std::{panic::AssertUnwindSafe, time::Duration};

use super::*;

const STATE: &str = "order-state:ios:sweep";
/// Due once a year, so no tick of the background schedule runs it.
const YEARLY: &str = "0 0 1 1 *";

#[derive(Clone, Copy, Debug)]
enum Backing {
    Memory,
    Sqlite,
}

/// Run `case` on both kinds of store.
async fn on_both(case: impl AsyncFn(Backing) -> Result) {
    let mut failed = Vec::new();
    for backing in [Backing::Memory, Backing::Sqlite] {
        match AssertUnwindSafe(case(backing)).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("{backing:?}: {error}")),
            Err(_) => failed.push(format!("{backing:?}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// `wait`, or an error once it has taken ten seconds.
async fn soon<T>(wait: impl Future<Output = T>) -> Result<T> {
    let wait = tokio::time::timeout(Duration::from_secs(10), wait);
    Ok(wait.await.map_err(|_| "waited ten seconds")?)
}

/// A run for the machine `mbp`.
fn worktree() -> serde_json::Value {
    serde_json::json!({"kind": "worktree", "machine": "mbp", "repo": "senate"})
}

/// The order's state, as the registry holds it.
fn state(write: &Write<'_>) -> bool {
    matches!(write, Write::Put(key, Some(_)) if *key == STATE)
}

/// A run's dispatch or its completion note.
fn run_event(write: &Write<'_>) -> bool {
    matches!(write, Write::Append(event) if event.meta.contains_key(meta::ORDER_RUN))
}

/// The order's state, once a run was written to the log.
fn state_after_a_run() -> impl Fn(&Write<'_>) -> bool + Send + 'static {
    let written = AtomicBool::new(false);
    move |write| {
        if run_event(write) {
            written.store(true, Relaxed);
        }
        written.load(Relaxed) && state(write)
    }
}

/// The `n`th write, from 0, of the order's state or of a run to the log.
fn nth(n: usize) -> impl Fn(&Write<'_>) -> bool + Send + 'static {
    let seen = AtomicUsize::new(0);
    move |write| (state(write) || run_event(write)) && seen.fetch_add(1, Relaxed) == n
}

/// Enact the order `sweep` on `ios` and wait for the engine to store when it
/// is due.
async fn enact(s: &Senate, log: &Arc<dyn LogStore>, more: serde_json::Value) -> Result {
    let mut spec = serde_json::json!({
        "name": "sweep", "title": "t", "prompt": "look",
        "scope": {"kind": "advisory"}, "schedule": {"cron": YEARLY},
    });
    for (key, value) in more.as_object().into_iter().flatten() {
        spec[key] = value.clone();
    }
    let payload = serde_json::json!({
        "v": 1, "title": "t", "resolution": "r",
        "effect": {"kind": "standing_order", "spec": spec},
    });
    let asked = NewEvent::new(at("ios"), Kind::Note, senator("ios-lead"), "please");
    let asked = s.send(asked.with_meta(meta::PROPOSAL, payload)).await?;
    let approve = ResolveProposalRequest {
        action: ProposalAction::Approve,
        expected_revision: asked.id.clone(),
    };
    let approve = ResolveProposal(at("ios"), asked.seq, approve);
    Box::pin(invoke(&s.0.requests, &s.remote("alice"), None, approve)).await?;
    soon(async {
        while log.registry_value(STATE).await?.is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await?
}

/// What the log says of the order's runs.
#[derive(Debug)]
struct Runs {
    /// Each dispatched run with the matters it carries.
    dispatched: Vec<(EventId, Vec<String>)>,
    ended: Vec<(EventId, OrderRunOutcome)>,
}

impl Runs {
    fn ids(&self) -> Vec<EventId> {
        self.dispatched.iter().map(|(id, _)| id.clone()).collect()
    }
}

async fn runs(log: &Arc<dyn LogStore>) -> Result<Runs> {
    let (mut dispatched, mut ended) = (Vec::new(), Vec::new());
    for event in log.read(&at("ios"), Seq::ZERO, 1_000).await? {
        match OrderRunPayload::of(&event) {
            Some(OrderRunPayload::Dispatched(run)) => dispatched.push((run.run_id, run.matters)),
            Some(OrderRunPayload::Completed(done)) => ended.push((done.run_id, done.outcome)),
            None => {}
        }
    }
    Ok(Runs { dispatched, ended })
}

async fn stored(log: &Arc<dyn LogStore>) -> Result<serde_json::Value> {
    Ok(log.registry_value(STATE).await?.ok_or("no state")?)
}

/// The run that the registry says is in flight.
async fn in_flight(log: &Arc<dyn LogStore>) -> Result<Option<EventId>> {
    Ok(serde_json::from_value(
        stored(log).await?["active"]["run_id"].clone(),
    )?)
}

async fn run_now(s: &Senate) -> Result<EventId> {
    let (alice, sweep) = (Name::new("alice")?, Name::new("sweep")?);
    let run =
        s.1.run_order(&alice, &at("ios"), &sweep, Default::default())
            .await?;
    Ok(run.run_id)
}

fn run_path(run: &EventId) -> Reply<(String, String, String)> {
    Ok(("ios".into(), "sweep".into(), run.to_string()))
}

async fn complete_as(
    s: &Senate,
    who: host::ops::Person,
    run: &EventId,
    outcome: &str,
) -> Reply<()> {
    let done = serde_json::json!({"outcome": outcome, "summary": "done"});
    let done = serde_json::from_value(done).unwrap();
    let ctx = s.0.requests.clone();
    Box::pin(orders::complete(ctx, who, None, run_path(run), Ok(done))).await?;
    Ok(())
}

async fn complete(s: &Senate, run: &EventId, outcome: &str) -> Reply<()> {
    complete_as(s, s.local(), run, outcome).await
}

async fn claim_as(s: &Senate, who: host::ops::Person) -> Reply<ClaimOrderRunResponse> {
    let machine = serde_json::from_value(serde_json::json!({"machine": "mbp"}));
    let ctx = s.0.requests.clone();
    Box::pin(orders::claim(ctx, who, Ok(machine.unwrap()))).await
}

/// Bearer tokens that can be withdrawn while the server runs.
#[derive(Default)]
struct Bearers {
    withdrawn: AtomicBool,
}

#[async_trait]
impl Authenticate for Bearers {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        let known = token == "alice-token" && !self.withdrawn.load(Relaxed);
        known.then(|| Name::new("alice").unwrap())
    }
}

/// A Senate on a store whose writes can be made to fail, with the order
/// `sweep` enacted on `ios`.
struct Sweep {
    log: Arc<dyn LogStore>,
    store: Arc<Faulty>,
    senate: Option<Senate>,
    bearers: Arc<Bearers>,
    /// For intake, when the order takes any.
    token: Option<String>,
    _dir: tempfile::TempDir,
}

impl Sweep {
    async fn enacted(backing: Backing, more: serde_json::Value) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let log = match backing {
            Backing::Memory => memory(),
            Backing::Sqlite => {
                let url = format!("sqlite:{}", dir.path().join("log.db").display());
                storage::connect(&url).await?
            }
        };
        let store = Faulty::over(log.clone());
        let bearers = Arc::new(Bearers::default());
        let s = Senate::open_with(store.clone(), "alice", Some(bearers.clone())).await?;
        let s = s.seated().await?.with_chairs().await?;
        enact(&s, &log, more.clone()).await?;
        let mut token = None;
        if more.get("intake").is_some() {
            let path = Ok(("ios".into(), "sweep".into()));
            let issue = Ok(OrderTokenAdmin::Issue { label: None });
            let ctx = s.0.requests.clone();
            let issued = Box::pin(orders::tokens(ctx, s.local(), None, path, issue)).await?;
            token = issued.token;
        }
        Ok(Self {
            log,
            store,
            senate: Some(s),
            bearers,
            token,
            _dir: dir,
        })
    }

    fn s(&self) -> &Senate {
        self.senate.as_ref().unwrap()
    }

    /// Stop the server and start one on the same log, with no faults.
    async fn restart(&mut self) -> Result {
        self.senate.take().unwrap().stop().await?;
        self.senate = Some(Senate::open(self.log.clone(), "alice").await?);
        Ok(())
    }

    async fn stop(mut self) -> Result {
        self.senate.take().unwrap().stop().await
    }

    async fn tick(&self, now: DateTime<Utc>) {
        self.s().0.runtime.tick_standing_orders(now).await;
    }

    /// A delivery that is its own matter.
    async fn deliver(&self, id: &str) -> Result<OrderIntakeReceipt> {
        let payload = OrderIntakePayload {
            id: id.into(),
            matter: None,
            body: "the disk is full".into(),
        };
        let (token, ios, sweep) = (self.token.as_ref().unwrap(), at("ios"), Name::new("sweep")?);
        let taken = self.s().0.requests.intake(token, &ios, &sweep, payload);
        Ok(taken.await.map_err(|e| format!("{e:?}"))?.1)
    }

    async fn set(&self, change: OrderStateChange) -> Result {
        let (alice, sweep) = (Name::new("alice")?, Name::new("sweep")?);
        self.s()
            .1
            .put_order_state(&alice, &at("ios"), &sweep, change)
            .await?;
        Ok(())
    }

    /// Archive `ios`, which only a committee without sessions allows, or
    /// open it again.
    async fn archive(&self, archived: bool) -> Result {
        let s = self.s();
        for agent in AGENTS.into_iter().filter(|_| archived) {
            let owner = if agent == "bob-agent" { "bob" } else { "alice" };
            s.heartbeat("ios", agent, owner, true).await?;
        }
        let change = SetCommitteeArchive {
            archived,
            id: EventId::new(),
        };
        let change = SetArchive(at("ios"), change);
        Box::pin(invoke(&s.0.requests, &s.local(), None, change)).await?;
        Ok(())
    }

    /// Make a tick due a minute ago.
    async fn make_due(&self) -> Result<DateTime<Utc>> {
        let due = Utc::now() - TimeDelta::minutes(1);
        let mut state = stored(&self.log).await?;
        state["next_tick"] = serde_json::json!(due);
        self.log.put_registry(STATE, Some(state)).await?;
        Ok(due)
    }

    /// Count from now on how often the order's state is stored and how many
    /// run events are appended.
    fn count(&self) -> Arc<[AtomicUsize; 2]> {
        let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let seen = counts.clone();
        self.store.next(usize::MAX, Act::Fail, move |write| {
            if state(write) {
                seen[0].fetch_add(1, Relaxed);
            } else if run_event(write) {
                seen[1].fetch_add(1, Relaxed);
            }
            false
        });
        counts
    }

    /// Alice's bearer is admitted and then withdrawn before it makes `call`.
    async fn lapsed<T>(&self, call: impl AsyncFnOnce(host::ops::Person) -> Reply<T>) -> Reply<T> {
        host::auth::request(async {
            let ctx = &self.s().0.requests;
            let who = host::ops::identify(ctx, Some("alice-token")).await?;
            self.bearers.withdrawn.store(true, Relaxed);
            call(who).await
        })
        .await
    }

    /// The log holds exactly `expect` runs, and the registry holds the last
    /// of them in flight, or none when `expect` is 0.
    async fn holds(&self, expect: usize) -> Result {
        let ids = runs(&self.log).await?.ids();
        assert_eq!(ids.len(), expect, "dispatched: {ids:?}");
        assert_eq!(in_flight(&self.log).await?.as_ref(), ids.last());
        Ok(())
    }
}

fn pos(counts: &[AtomicUsize; 2]) -> (usize, usize) {
    (counts[0].load(Relaxed), counts[1].load(Relaxed))
}

// ---- every cut of every operation ----

#[derive(Clone, Copy, Debug)]
enum Op {
    /// A tick that is due.
    TickDue,
    /// A tick that gives up a run nobody completed.
    TickTimeout,
    /// The same, with a matter waiting for the next run.
    TickTimeoutFollowUp,
    /// A tick that finds a matter waiting with no run in flight.
    TickWaiting,
    /// A delivery that sets off a run.
    Intake,
    RunNow,
    /// A Run-Now over a run that a pause holds back.
    RunNowHeld,
    /// A report with a note.
    Complete,
    /// A report that writes no note.
    CompleteSilent,
    /// A report with a matter waiting for the next run.
    CompleteFollowUp,
}

/// What follows the cut.
#[derive(Clone, Copy, Debug)]
enum Then {
    /// The caller tries again.
    Repeat,
    /// The server restarts and the caller tries again.
    RestartAndRepeat,
    /// The server restarts and nobody calls.
    Restart,
}

struct Case {
    /// The run the operation is about.
    run: Option<EventId>,
    /// When the ticks of this case look.
    now: DateTime<Utc>,
    /// Deliveries the server acknowledged.
    taken: Vec<&'static str>,
}

impl Op {
    const ALL: [Self; 10] = [
        Self::TickDue,
        Self::TickTimeout,
        Self::TickTimeoutFollowUp,
        Self::TickWaiting,
        Self::Intake,
        Self::RunNow,
        Self::RunNowHeld,
        Self::Complete,
        Self::CompleteSilent,
        Self::CompleteFollowUp,
    ];

    fn spec(self) -> serde_json::Value {
        match self {
            Self::TickDue | Self::TickTimeout | Self::RunNow | Self::Complete => {
                serde_json::json!({})
            }
            Self::CompleteSilent => {
                serde_json::json!({"schedule": {"cron": YEARLY, "silent_when_green": true}})
            }
            Self::RunNowHeld => serde_json::json!({"intake": {}, "scope": worktree()}),
            Self::TickTimeoutFollowUp
            | Self::TickWaiting
            | Self::Intake
            | Self::CompleteFollowUp => serde_json::json!({"intake": {}}),
        }
    }

    /// Bring the order to where the operation starts.
    async fn prepare(self, o: &Sweep) -> Result<Case> {
        let mut case = Case {
            run: None,
            now: Utc::now(),
            taken: Vec::new(),
        };
        match self {
            Self::TickDue => {
                o.make_due().await?;
            }
            Self::TickTimeout | Self::TickTimeoutFollowUp => {
                case.run = Some(run_now(o.s()).await?);
                case.now += TimeDelta::hours(7);
            }
            Self::TickWaiting => o.set(OrderStateChange::Pause).await?,
            Self::Intake | Self::RunNow => {}
            Self::RunNowHeld => {
                o.deliver("d1").await?;
                case.taken.push("d1");
                case.run = in_flight(&o.log).await?;
                o.set(OrderStateChange::Pause).await?;
            }
            Self::Complete | Self::CompleteSilent => case.run = Some(run_now(o.s()).await?),
            Self::CompleteFollowUp => {
                o.deliver("d1").await?;
                case.taken.push("d1");
                case.run = runs(&o.log).await?.ids().pop();
            }
        }
        // A matter that arrives while a run is in flight, or while the order
        // is paused, waits.
        if matches!(
            self,
            Self::TickTimeoutFollowUp | Self::TickWaiting | Self::CompleteFollowUp
        ) {
            o.deliver("d2").await?;
            case.taken.push("d2");
        }
        Ok(case)
    }

    /// The operation, as its caller makes it. An error is the caller's to
    /// retry.
    async fn act(self, o: &Sweep, case: &mut Case) {
        let run = case.run.clone();
        match self {
            Self::TickDue | Self::TickTimeout | Self::TickTimeoutFollowUp => o.tick(case.now).await,
            Self::TickWaiting => {
                // Resuming wakes the schedule, which may look first.
                let _ = o.set(OrderStateChange::Resume).await;
                o.tick(case.now).await;
            }
            Self::Intake => {
                if o.deliver("d1").await.is_ok() && !case.taken.contains(&"d1") {
                    case.taken.push("d1");
                }
            }
            Self::RunNow | Self::RunNowHeld => drop(run_now(o.s()).await),
            Self::Complete | Self::CompleteFollowUp => {
                drop(complete(o.s(), &run.unwrap(), "finding").await);
            }
            Self::CompleteSilent => drop(complete(o.s(), &run.unwrap(), "clear").await),
        }
    }
}

/// Where the log and the registry disagree, or a run or a delivery is lost.
async fn faults(o: &Sweep, case: &Case, silent: bool) -> Result<Vec<String>> {
    let (runs, state) = (runs(&o.log).await?, stored(&o.log).await?);
    let active: Option<EventId> = serde_json::from_value(state["active"]["run_id"].clone())?;
    let mut found = Vec::new();
    if state.get("staged").is_some() {
        found.push("something is still staged".into());
    }
    let mut open = Vec::new();
    for id in runs.ids() {
        match runs.ended.iter().filter(|(run, _)| *run == id).count() {
            0 => open.push(id),
            1 => {}
            n => found.push(format!("run {id} ended {n} times")),
        }
    }
    if let Some(active) = &active
        && !open.contains(active)
    {
        found.push(format!("{active} is in flight, and the log says otherwise"));
    }
    for id in open {
        // A run that ended without a note has none in the log.
        let quiet = silent && case.run.as_ref() == Some(&id);
        if active.as_ref() != Some(&id) && !quiet {
            found.push(format!("the log dispatched {id} and nothing holds it"));
        }
    }
    for matter in &case.taken {
        let carried = |(_, matters): &(EventId, Vec<String>)| matters.iter().any(|m| m == matter);
        if state["pending"].get(matter).is_none() && !runs.dispatched.iter().any(carried) {
            found.push(format!("delivery {matter} was acknowledged and is gone"));
        }
    }
    Ok(found)
}

/// Whether a Run-Now that was cut replaced the held run once, or not at all if
/// nobody asked `again`.
async fn replaced(o: &Sweep, case: &Case, again: bool) -> Result<Vec<String>> {
    let (runs, state) = (runs(&o.log).await?, stored(&o.log).await?);
    let mut found = Vec::new();
    match (&runs.dispatched[..], &runs.ended[..]) {
        ([(held, _)], []) if !again && case.run.as_ref() == Some(held) => {}
        ([(held, _), (_, carried)], [(ended, OrderRunOutcome::Failed)])
            if held == ended && carried == &["d1"] => {}
        _ => found.push(format!("not replaced once: {runs:?}")),
    }
    if state["last_outcome"] != serde_json::Value::Null {
        found.push(format!("the order {}", state["last_outcome"]));
    }
    Ok(found)
}

/// Each operation is cut at each of its writes in turn: the write fails, or
/// it is stored and its reply is lost. Then the caller tries again, or the
/// server restarts first, or it restarts and nobody calls. The log then holds
/// each run once with at most one end, the registry holds the one run that
/// has not ended, and every acknowledged delivery is pending or was carried.
#[tokio::test]
async fn no_cut_repeats_or_loses_a_run() {
    on_both(async |backing| {
        let mut found = Vec::new();
        for op in Op::ALL {
            let mut writes = 0;
            'cuts: for cut in 0.. {
                for (act, how) in [(Act::Fail, "fails"), (Act::LoseReply, "loses its reply")] {
                    for then in [Then::Repeat, Then::RestartAndRepeat, Then::Restart] {
                        let mut o = Sweep::enacted(backing, op.spec()).await?;
                        let mut case = op.prepare(&o).await?;
                        o.store.next(1, act, nth(cut));
                        op.act(&o, &mut case).await;
                        if !o.store.spent() {
                            // The operation has no such write.
                            o.stop().await?;
                            break 'cuts;
                        }
                        writes = cut + 1;
                        if !matches!(then, Then::Repeat) {
                            o.restart().await?;
                        }
                        if !matches!(then, Then::Restart) {
                            op.act(&o, &mut case).await;
                        }
                        // The schedule looks again within 15 seconds.
                        o.tick(case.now).await;
                        let silent = matches!(op, Op::CompleteSilent);
                        let mut faults = faults(&o, &case, silent).await?;
                        if matches!(op, Op::RunNowHeld) {
                            let again = !matches!(then, Then::Restart);
                            faults.extend(replaced(&o, &case, again).await?);
                        }
                        for fault in faults {
                            found.push(format!("{op:?}, write {cut} {how}, {then:?}: {fault}"));
                        }
                        o.stop().await?;
                    }
                }
            }
            assert!(writes > 0, "{op:?} wrote nothing");
        }
        assert!(found.is_empty(), "{found:#?}");
        Ok(())
    })
    .await;
}

// ---- cuts after the log was written ----

/// The dispatch is in the log, the order's state is not stored after it, and
/// the server stops. The person asks again once it is back.
#[tokio::test]
async fn a_run_cut_off_after_its_dispatch_is_not_dispatched_again() {
    on_both(async |backing| {
        let mut o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        o.restart().await?;
        // It answers with the run or says that one is in flight.
        let _ = run_now(o.s()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The same, and nobody asks again: the server that starts finishes it.
#[tokio::test]
async fn a_restart_finishes_a_cut_run_without_being_asked() {
    on_both(async |backing| {
        let mut o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        o.restart().await?;
        let started = std::time::Instant::now();
        while in_flight(&o.log).await?.is_none() {
            assert!(started.elapsed() < Duration::from_secs(5), "nothing held");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The dispatch is stored and its reply is lost: the caller cannot tell
/// whether it was written.
#[tokio::test]
async fn a_dispatch_with_a_lost_reply_is_not_dispatched_again() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::LoseReply, run_event);
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        let _ = run_now(o.s()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The caller goes away while the dispatch is being written. The write is
/// finished all the same.
#[tokio::test]
async fn a_dispatch_whose_caller_went_away_is_not_dispatched_again() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        *o.store.hold.lock().unwrap() = Some(At::OrderRun);
        {
            let mut gone = Box::pin(run_now(o.s()));
            tokio::select! {
                done = &mut gone => return Err(format!("not held: {done:?}").into()),
                () = o.store.held.notified() => {}
            }
        }
        o.store.go_on.notify_one();
        soon(async {
            while runs(&o.log).await?.dispatched.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Result::Ok(())
        })
        .await??;
        let _ = run_now(o.s()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The dispatch is stored and its reply is lost, and then the committee is
/// archived. An archived committee takes no new threads, so its writer
/// refuses the same event again although the log holds it: a refusal does not
/// say that nothing was written.
#[tokio::test]
async fn a_dispatch_stored_before_its_committee_was_archived_stays_in_flight() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::LoseReply, run_event);
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        o.archive(true).await?;
        let _ = run_now(o.s()).await;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The dispatch is stored and its reply is lost, and then a person pauses or
/// revokes the order. A run that the log holds is in flight all the same, as
/// one dispatched a moment before the change is.
#[tokio::test]
async fn a_dispatch_stored_before_its_order_was_stopped_stays_in_flight() {
    on_both(async |backing| {
        for change in [OrderStateChange::Pause, OrderStateChange::Revoke] {
            let o = Sweep::enacted(backing, serde_json::json!({})).await?;
            o.store.next(1, Act::LoseReply, run_event);
            assert!(run_now(o.s()).await.is_err());
            assert!(o.store.spent());
            o.set(change).await?;
            o.tick(Utc::now()).await;
            o.holds(1).await?;
            o.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// A tick that was due dispatches its run and cannot store the state after.
/// The next look at the schedule does not run it again.
#[tokio::test]
async fn a_due_tick_is_dispatched_once() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.make_due().await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        o.tick(Utc::now()).await;
        assert!(o.store.spent());
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The completion note is in the log and the order's state is not stored
/// after it. The runner reports again.
#[tokio::test]
async fn a_completion_cut_off_after_its_note_is_recorded_once() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let run = run_now(o.s()).await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        assert!(complete(o.s(), &run, "finding").await.is_err());
        assert!(o.store.spent());
        // The run is over, which is what a report that comes twice is told.
        let again = complete(o.s(), &run, "finding").await;
        assert_eq!(again.unwrap_err().status(), 409);
        let ended = runs(&o.log).await?.ended;
        assert_eq!(ended.len(), 1, "one run ended: {ended:?}");
        o.stop().await
    })
    .await;
}

/// As above, and nobody reports again. Six hours later the log does not say
/// that the run which ended with a finding also failed for want of a report.
#[tokio::test]
async fn a_run_that_the_log_says_ended_is_not_timed_out() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let run = run_now(o.s()).await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        assert!(complete(o.s(), &run, "finding").await.is_err());
        assert!(o.store.spent());
        o.tick(Utc::now() + TimeDelta::hours(7)).await;
        let ended = runs(&o.log).await?.ended;
        assert_eq!(ended, [(run, OrderRunOutcome::Finding)]);
        o.stop().await
    })
    .await;
}

/// A delivery sets off a run and the order's state is not stored after it.
/// The sender repeats the delivery, which is taken as the one it is.
#[tokio::test]
async fn a_delivery_repeated_after_an_error_sets_off_one_run() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
        o.store.next(1, Act::Fail, state_after_a_run());
        assert!(o.deliver("d1").await.is_err());
        assert!(o.store.spent());
        assert!(o.deliver("d1").await?.duplicate);
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// A machine's claim is stored and its reply is lost. Now: the run counts as
/// claimed, no later claim is handed it, and it fails when it times out.
#[tokio::test]
#[ignore = "not fixed here: a machine cannot yet ask again for a run it holds (decision 3 in docs/design/order-runs.md)"]
async fn a_claim_with_a_lost_reply_can_be_made_again() {
    on_both(async |backing| {
        let scope = serde_json::json!({"kind": "worktree", "machine": "mbp", "repo": "senate"});
        let o = Sweep::enacted(backing, serde_json::json!({"scope": scope})).await?;
        let run = run_now(o.s()).await?;
        o.store.next(1, Act::LoseReply, state);
        assert!(claim_as(o.s(), o.s().local()).await.is_err());
        assert!(o.store.spent());
        let again = claim_as(o.s(), o.s().local()).await?;
        let again = again.run.map(|claimed| claimed.run_id);
        assert_eq!(again, Some(run), "the machine never learnt of its run");
        o.stop().await
    })
    .await;
}

// ---- a decided run that never reached the log ----

/// A delivery's run is decided and its dispatch cannot be written. Then the
/// committee is archived, which takes no new run: the decision is dropped,
/// and the matter and the delivery stay. It runs once the committee is open
/// again.
#[tokio::test]
async fn a_run_that_never_reached_an_archived_committee_is_dropped() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
        o.store.next(1, Act::Fail, run_event);
        assert!(o.deliver("d1").await.is_err());
        assert!(o.store.spent());
        assert!(stored(&o.log).await?.get("staged").is_some());
        o.archive(true).await?;
        o.tick(Utc::now()).await;
        let state = stored(&o.log).await?;
        assert!(state.get("staged").is_none(), "{state}");
        assert!(state["pending"].get("d1").is_some(), "{state}");
        assert!(o.deliver("d1").await?.duplicate);
        o.holds(0).await?;

        o.archive(false).await?;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        assert_eq!(runs(&o.log).await?.dispatched[0].1, ["d1"]);
        o.stop().await
    })
    .await;
}

/// The same when the order is paused or revoked before the dispatch reaches
/// the log: the order may no longer start the run.
#[tokio::test]
async fn a_run_that_never_reached_the_log_of_a_stopped_order_is_dropped() {
    on_both(async |backing| {
        for change in [OrderStateChange::Pause, OrderStateChange::Revoke] {
            let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
            o.store.next(1, Act::Fail, run_event);
            assert!(o.deliver("d1").await.is_err());
            assert!(o.store.spent());
            o.set(change).await?;
            o.tick(Utc::now()).await;
            let state = stored(&o.log).await?;
            assert!(state.get("staged").is_none(), "{state}");
            assert!(state["pending"].get("d1").is_some(), "{state}");
            o.holds(0).await?;
            o.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// A person's Run-Now runs a paused order, so one that was decided still goes
/// out after a pause. A revoked order runs nothing.
#[tokio::test]
async fn a_decided_run_now_goes_out_on_a_paused_order_only() {
    on_both(async |backing| {
        for (change, expect) in [(OrderStateChange::Pause, 1), (OrderStateChange::Revoke, 0)] {
            let o = Sweep::enacted(backing, serde_json::json!({})).await?;
            o.store.next(1, Act::Fail, run_event);
            assert!(run_now(o.s()).await.is_err());
            assert!(o.store.spent());
            o.set(change).await?;
            o.tick(Utc::now()).await;
            o.holds(expect).await?;
            o.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// The end of a held run and the person's run in its place are decided, and
/// neither reaches the log. If the person's run may no longer start by then,
/// the held one has ended all the same, and its matter waits.
#[tokio::test]
async fn a_decided_replacement_ends_the_held_run_whatever_becomes_of_the_other() {
    on_both(async |backing| {
        for revoked in [false, true] {
            let spec = serde_json::json!({"intake": {}, "scope": worktree()});
            let o = Sweep::enacted(backing, spec).await?;
            o.deliver("d1").await?;
            let held = in_flight(&o.log).await?.ok_or("no run")?;
            o.set(OrderStateChange::Pause).await?;
            // The pause wakes the schedule, which may look at any time.
            o.store.next(usize::MAX, Act::Fail, run_event);
            assert!(run_now(o.s()).await.is_err());
            assert!(stored(&o.log).await?.get("staged").is_some());
            match revoked {
                true => o.set(OrderStateChange::Revoke).await?,
                false => o.archive(true).await?,
            }
            o.store.next(0, Act::Fail, run_event);
            o.tick(Utc::now()).await;
            let (runs, state) = (runs(&o.log).await?, stored(&o.log).await?);
            assert_eq!(runs.ids(), std::slice::from_ref(&held));
            assert_eq!(runs.ended, [(held, OrderRunOutcome::Failed)]);
            assert!(state.get("staged").is_none(), "{state}");
            assert_eq!(state["active"], serde_json::Value::Null);
            assert!(state["pending"].get("d1").is_some(), "{state}");
            o.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// A Run-Now that is refused leaves the held run as it is and stores nothing.
#[tokio::test]
async fn a_refused_run_now_leaves_the_held_run() {
    on_both(async |backing| {
        let spec = serde_json::json!({"intake": {"batch_limit": 1}, "scope": worktree()});
        let o = Sweep::enacted(backing, spec).await?;
        o.deliver("d1").await?;
        o.deliver("d2").await?;
        o.set(OrderStateChange::Pause).await?;
        let held = stored(&o.log).await?;
        assert!(held["active"]["run_id"].is_string(), "{held}");
        let ctx = o.s().0.requests.clone();
        let ask = async |who, matters: &[&str]| {
            let path = Ok(("ios".into(), "sweep".into()));
            let ask = Ok(serde_json::from_value(serde_json::json!({"matters": matters})).unwrap());
            let run = orders::run(ctx.clone(), who, None, path, ask);
            Box::pin(run).await.map(|run| run.run_id)
        };
        let counts = o.count();
        let refused = async |answer: Reply<EventId>, status, why: &str| -> Result {
            let answer = answer.map_err(|e| (e.status(), e.to_string()));
            let (got, text) = answer.err().ok_or(format!("a run: {why}"))?;
            assert_eq!(got, status, "{text}");
            assert!(text.contains(why), "{text}");
            assert_eq!(stored(&o.log).await?, held, "{why}");
            assert_eq!(pos(&counts), (0, 0), "{why}");
            Ok(())
        };
        let answer = ask(o.s().local(), &["d9"]).await;
        refused(answer, 400, "not a pending matter").await?;
        let answer = ask(o.s().local(), &["d1", "d2"]).await;
        refused(answer, 400, "at most 1 matters").await?;
        let answer = o.lapsed(async |who| ask(who, &[]).await).await;
        refused(answer, 401, "").await?;
        o.archive(true).await?;
        refused(ask(o.s().local(), &[]).await, 400, "archived").await?;
        o.archive(false).await?;

        // The look that follows a revocation ends the held run for that.
        o.set(OrderStateChange::Revoke).await?;
        let answer = ask(o.s().local(), &[]).await.map_err(|e| e.status());
        assert_eq!(answer, Err(409));
        o.tick(Utc::now()).await;
        let runs = runs(&o.log).await?;
        assert_eq!((runs.dispatched.len(), runs.ended.len()), (1, 1));
        o.stop().await
    })
    .await;
}

/// A run that ended is said to have ended, also when its order was revoked
/// before the note reached the log.
#[tokio::test]
async fn a_decided_completion_note_is_written_for_a_stopped_order() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let run = run_now(o.s()).await?;
        o.store.next(1, Act::Fail, run_event);
        assert!(complete(o.s(), &run, "finding").await.is_err());
        assert!(o.store.spent());
        o.set(OrderStateChange::Revoke).await?;
        o.tick(Utc::now()).await;
        let ended = runs(&o.log).await?.ended;
        assert_eq!(ended, [(run, OrderRunOutcome::Finding)]);
        assert_eq!(in_flight(&o.log).await?, None);
        o.stop().await
    })
    .await;
}

/// A due tick is decided, its dispatch cannot be written, and the order is
/// paused. The tick is dropped and is due again, so it runs once when the
/// order is resumed, as a tick that falls during a pause does.
#[tokio::test]
async fn a_tick_dropped_for_a_pause_runs_once_on_resume() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let due = o.make_due().await?;
        o.store.next(1, Act::Fail, run_event);
        o.tick(Utc::now()).await;
        assert!(o.store.spent());
        o.set(OrderStateChange::Pause).await?;
        o.tick(Utc::now()).await;
        let state = stored(&o.log).await?;
        assert!(state.get("staged").is_none(), "{state}");
        assert_eq!(state["next_tick"], serde_json::json!(due));
        o.holds(0).await?;

        o.set(OrderStateChange::Resume).await?;
        o.tick(Utc::now()).await;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// An active order with a due tick on an archived committee: the tick waits,
/// and looking at it stores nothing. It runs once the committee is open.
#[tokio::test]
async fn a_tick_due_on_an_archived_committee_waits_and_stores_nothing() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.archive(true).await?;
        let due = o.make_due().await?;
        let counts = o.count();
        for _ in 0..3 {
            o.tick(Utc::now()).await;
        }
        assert_eq!(pos(&counts), (0, 0));
        assert_eq!(stored(&o.log).await?["next_tick"], serde_json::json!(due));
        o.holds(0).await?;

        o.archive(false).await?;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// A report of a run on an archived committee ends the run, with a matter
/// waiting too. The matter waits until the committee is open again, and
/// looking at it stores nothing.
#[tokio::test]
async fn a_report_on_an_archived_committee_ends_its_run() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
        o.deliver("d1").await?;
        let run = runs(&o.log).await?.ids().pop().ok_or("no run")?;
        o.deliver("d2").await?;
        o.archive(true).await?;
        complete(o.s(), &run, "finding").await?;
        let ended = runs(&o.log).await?.ended;
        assert_eq!(ended, [(run, OrderRunOutcome::Finding)]);
        assert_eq!(in_flight(&o.log).await?, None);
        let counts = o.count();
        o.tick(Utc::now()).await;
        assert_eq!(pos(&counts), (0, 0));
        assert!(stored(&o.log).await?["pending"].get("d2").is_some());

        o.archive(false).await?;
        o.tick(Utc::now()).await;
        o.holds(2).await?;
        assert_eq!(runs(&o.log).await?.dispatched[1].1, ["d2"]);
        o.stop().await
    })
    .await;
}

/// A run's dispatch waits in the writer's queue behind the revocation of its
/// order, and the caller that sent it has gone away. Whoever settles the run
/// next sees a revoked order. It asks the writer first, which has by then
/// handled the dispatch, and only then looks the run up. Otherwise the run
/// would be dropped and then written.
#[tokio::test]
async fn a_run_its_caller_left_in_the_queue_is_looked_up_after_the_writer_handled_it() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        // The Run-Now is decided and stops at storing that.
        o.store.next(1, Act::Late, state);
        let mut asked = Box::pin(run_now(o.s()));
        tokio::select! {
            done = &mut asked => return Err(format!("not held: {done:?}").into()),
            held = soon(o.store.held.notified()) => held?,
        }
        // The revocation reaches the writer first, which stops at writing it.
        *o.store.hold.lock().unwrap() = Some(At::Order);
        let mut revoked = Box::pin(o.set(OrderStateChange::Revoke));
        tokio::select! {
            done = &mut revoked => return Err(format!("not held: {done:?}").into()),
            held = soon(o.store.held.notified()) => held?,
        }
        // The decision is stored, and its dispatch joins the queue.
        o.store.late.release.notify_one();
        soon(o.store.late.stored.notified()).await?;
        let sent = tokio::time::timeout(Duration::from_millis(100), &mut asked).await;
        assert!(sent.is_err(), "the dispatch did not wait: {sent:?}");
        drop(asked);
        // The writer stores the revocation, and stops at storing the dispatch.
        *o.store.hold.lock().unwrap() = Some(At::OrderRun);
        o.store.go_on.notify_one();
        soon(revoked).await??;
        soon(o.store.held.notified()).await?;

        // The look waits for the writer. If it did not, it has dropped the
        // run by now.
        let mut tick = Box::pin(o.tick(Utc::now()));
        let waits = tokio::time::timeout(Duration::from_millis(200), &mut tick).await;
        o.store.go_on.notify_one();
        if waits.is_err() {
            soon(&mut tick).await?;
        }
        drop(tick);
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// The committee's writer dies while it appends a dispatch, the store
/// finishes that append later, and the order is revoked in between. Nothing
/// in SINS ends a writer during an append: this takes a store whose append
/// panics and still writes. The run is then looked up before it lands.
#[tokio::test]
#[ignore = "a limit, not fixed: an append that a store finishes after its writer died (Limits in docs/design/order-runs.md)"]
async fn a_dispatch_that_lands_after_its_writer_died_is_held() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::Die, run_event);
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        o.set(OrderStateChange::Revoke).await?;
        o.tick(Utc::now()).await;
        o.store.late.release.notify_one();
        soon(o.store.late.stored.notified()).await?;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

// ---- whose credentials ----

/// A run is decided and its dispatch cannot be written. The next caller's
/// bearer has lapsed. The run is dispatched all the same, as the server's own
/// write, and the caller's own change is refused.
#[tokio::test]
async fn a_decided_run_is_dispatched_whatever_the_next_caller_may_do() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.store.next(1, Act::Fail, run_event);
        assert!(run_now(o.s()).await.is_err());
        assert!(o.store.spent());
        let staged = stored(&o.log).await?["staged"]["dispatch"]["id"].clone();
        let run: EventId = serde_json::from_value(staged)?;

        let refused = o
            .lapsed(async |who| complete_as(o.s(), who, &run, "finding").await)
            .await;
        assert!(refused.is_err());
        let runs = runs(&o.log).await?;
        assert_eq!(runs.ids(), std::slice::from_ref(&run));
        assert!(runs.ended.is_empty(), "{runs:?}");
        assert_eq!(in_flight(&o.log).await?, Some(run));
        o.stop().await
    })
    .await;
}

/// A bearer that lapsed after it was admitted starts no run: nothing is
/// decided and nothing is written.
#[tokio::test]
async fn a_lapsed_bearer_starts_no_run() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let before = stored(&o.log).await?;
        let path = Ok(("ios".into(), "sweep".into()));
        let ctx = o.s().0.requests.clone();
        let refused = o
            .lapsed(async |who| orders::run(ctx, who, None, path, Ok(Default::default())).await)
            .await;
        assert!(refused.is_err());
        assert_eq!(stored(&o.log).await?, before);
        o.holds(0).await?;
        o.stop().await
    })
    .await;
}

/// Nor does it claim a run.
#[tokio::test]
async fn a_lapsed_bearer_claims_no_run() {
    on_both(async |backing| {
        let scope = serde_json::json!({"kind": "worktree", "machine": "mbp", "repo": "senate"});
        let o = Sweep::enacted(backing, serde_json::json!({"scope": scope})).await?;
        run_now(o.s()).await?;
        let before = stored(&o.log).await?;
        let refused = o.lapsed(async |who| claim_as(o.s(), who).await).await;
        assert!(refused.is_err(), "{:?}", refused.map(|claimed| claimed.run));
        assert_eq!(stored(&o.log).await?, before);
        o.stop().await
    })
    .await;
}

/// Nor does it dismiss a matter.
#[tokio::test]
async fn a_lapsed_bearer_dismisses_no_matter() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
        o.set(OrderStateChange::Pause).await?;
        o.deliver("d1").await?;
        let before = stored(&o.log).await?;
        let path = Ok(("ios".into(), "sweep".into(), "d1".into()));
        let ctx = o.s().0.requests.clone();
        let refused = o
            .lapsed(async |who| orders::dismiss(ctx, who, None, path).await)
            .await;
        assert!(refused.is_err());
        assert_eq!(stored(&o.log).await?, before);
        o.stop().await
    })
    .await;
}

/// Nor does it end a run, with a note or without one.
#[tokio::test]
async fn a_lapsed_bearer_ends_no_run() {
    on_both(async |backing| {
        let silent = serde_json::json!({"schedule": {"cron": YEARLY, "silent_when_green": true}});
        for (spec, outcome) in [(silent, "clear"), (serde_json::json!({}), "finding")] {
            let o = Sweep::enacted(backing, spec).await?;
            let run = run_now(o.s()).await?;
            let before = stored(&o.log).await?;
            let refused = o
                .lapsed(async |who| complete_as(o.s(), who, &run, outcome).await)
                .await;
            assert!(refused.is_err(), "{outcome}");
            assert_eq!(stored(&o.log).await?, before, "{outcome}");
            assert!(runs(&o.log).await?.ended.is_empty(), "{outcome}");
            o.stop().await?;
        }
        Ok(())
    })
    .await;
}

// ---- what stays as it was ----

/// A server that starts looks at every order with no call to prompt it.
#[tokio::test]
async fn a_restart_looks_at_the_orders_without_being_asked() {
    on_both(async |backing| {
        let mut o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.senate.take().unwrap().stop().await?;
        // A tick came due while it was stopped.
        let mut state = stored(&o.log).await?;
        state["next_tick"] = serde_json::json!(Utc::now() - TimeDelta::minutes(1));
        o.log.put_registry(STATE, Some(state)).await?;

        o.senate = Some(Senate::open(o.log.clone(), "alice").await?);
        let started = std::time::Instant::now();
        while runs(&o.log).await?.dispatched.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(5), "no tick");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        o.stop().await
    })
    .await;
}

/// A tick that falls while its order is paused is still due when the order is
/// resumed, and runs once.
#[tokio::test]
async fn a_tick_missed_while_paused_runs_once_on_resume() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        o.set(OrderStateChange::Pause).await?;
        o.make_due().await?;
        o.tick(Utc::now()).await;
        o.holds(0).await?;
        o.set(OrderStateChange::Resume).await?;
        o.tick(Utc::now()).await;
        o.tick(Utc::now()).await;
        o.holds(1).await?;
        o.stop().await
    })
    .await;
}

/// A report that comes twice is told that the run is over.
#[tokio::test]
async fn a_second_report_of_a_run_is_a_conflict() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let run = run_now(o.s()).await?;
        complete(o.s(), &run, "finding").await?;
        let again = complete(o.s(), &run, "finding").await;
        assert_eq!(again.unwrap_err().status(), 409);
        o.stop().await
    })
    .await;
}

/// Once nothing is staged, an order's entry has the fields that 0.6.2 stores
/// and no other, with a run in flight and after it. A server that starts on
/// such an entry completes its run.
#[tokio::test]
async fn a_settled_entry_is_what_0_6_2_stores() {
    on_both(async |backing| {
        let mut o = Sweep::enacted(backing, serde_json::json!({})).await?;
        let log = o.log.clone();
        let fields = async || -> Result<Vec<String>> {
            let state = stored(&log).await?;
            Ok(state.as_object().unwrap().keys().cloned().collect())
        };
        let known = [
            "active",
            "calendar",
            "deliveries",
            "generation",
            "last_outcome",
            "last_run_at",
            "next_tick",
            "pending",
        ];
        let run = run_now(o.s()).await?;
        assert_eq!(fields().await?, known);
        o.restart().await?;
        complete(o.s(), &run, "finding").await?;
        assert_eq!(fields().await?, known);
        assert_eq!(runs(&o.log).await?.ended.len(), 1);
        o.stop().await
    })
    .await;
}

/// How often each change stores the order's state and writes to the log. A
/// change that writes to the log stores the state before and after. A look at
/// an order with nothing to do writes nothing.
#[tokio::test]
async fn what_each_change_writes() {
    on_both(async |backing| {
        let o = Sweep::enacted(backing, serde_json::json!({"intake": {}})).await?;
        let counts = o.count();
        let mut last = (0, 0);
        let mut wrote = || {
            let now = pos(&counts);
            let since = (now.0 - last.0, now.1 - last.1);
            last = now;
            since
        };
        o.tick(Utc::now()).await;
        assert_eq!(wrote(), (0, 0), "a look with nothing to do");
        let run = run_now(o.s()).await?;
        assert_eq!(wrote(), (2, 1), "a dispatch");
        o.tick(Utc::now()).await;
        assert_eq!(wrote(), (0, 0), "a look at a run in flight");
        o.deliver("d1").await?;
        assert_eq!(wrote(), (1, 0), "a delivery that waits");
        complete(o.s(), &run, "finding").await?;
        assert_eq!(wrote(), (2, 2), "a completion and the run that follows");
        let next = runs(&o.log).await?.ids().pop().unwrap();
        complete(o.s(), &next, "finding").await?;
        assert_eq!(wrote(), (2, 1), "a completion");
        o.deliver("d2").await?;
        assert_eq!(wrote(), (2, 1), "a delivery that sets off a run");
        o.stop().await?;

        let silent = serde_json::json!({"schedule": {"cron": YEARLY, "silent_when_green": true}});
        let o = Sweep::enacted(backing, silent).await?;
        let run = run_now(o.s()).await?;
        let counts = o.count();
        complete(o.s(), &run, "clear").await?;
        assert_eq!(pos(&counts), (1, 0), "a completion without a note");
        o.stop().await?;

        let o = Sweep::enacted(backing, serde_json::json!({"scope": worktree()})).await?;
        o.make_due().await?;
        o.tick(Utc::now()).await;
        o.set(OrderStateChange::Pause).await?;
        let counts = o.count();
        run_now(o.s()).await?;
        assert_eq!(pos(&counts), (2, 2), "a run in the place of a held one");
        o.stop().await
    })
    .await;
}

// ---- across versions ----

/// The steps of `verification/compat/order_runs.sh`, which runs them in turn
/// on a released version and on this checkout, over one SQLite file.
mod versions {
    use super::*;

    const WHY: &str = "a step of verification/compat/order_runs.sh";

    async fn log() -> Result<Arc<dyn LogStore>> {
        let path = std::env::var("ORDER_RUNS_DB").map_err(|_| WHY)?;
        Ok(storage::connect(&format!("sqlite:{path}")).await?)
    }

    async fn staged(log: &Arc<dyn LogStore>) -> Result<Option<EventId>> {
        let staged = stored(log).await?["staged"]["dispatch"]["id"].clone();
        Ok(serde_json::from_value(staged)?)
    }

    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn enact_the_order() -> Result {
        let log = log().await?;
        let s = Senate::staffed(log.clone()).await?;
        enact(&s, &log, serde_json::json!({})).await?;
        s.stop().await
    }

    /// A Run-Now is decided and its dispatch is not written.
    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn leave_a_run_staged() -> Result {
        let log = log().await?;
        let store = Faulty::over(log.clone());
        let s = Senate::open(store.clone(), "alice").await?;
        store.next(1, Act::Fail, run_event);
        assert!(run_now(&s).await.is_err());
        assert!(store.spent());
        assert!(staged(&log).await?.is_some());
        assert!(runs(&log).await?.dispatched.is_empty());
        s.stop().await
    }

    /// 0.6.2 reads an entry with a staged run and leaves it as it is.
    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn read_the_orders() -> Result {
        let log = log().await?;
        let before = stored(&log).await?;
        let s = Senate::open(log.clone(), "alice").await?;
        let page = s.1.orders(&at("ios")).await?;
        assert_eq!(page.orders.len(), 1);
        assert!(page.orders[0].active_run.is_none());
        s.0.runtime.tick_standing_orders(Utc::now()).await;
        assert_eq!(stored(&log).await?, before);
        s.stop().await
    }

    /// 0.6.2 takes a staged entry for the state before the run: it starts a
    /// run of its own, and storing that removes what was staged.
    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn run_now_over_a_staged_run() -> Result {
        let log = log().await?;
        let was = staged(&log).await?.ok_or("nothing staged")?;
        let s = Senate::open(log.clone(), "alice").await?;
        let run = run_now(&s).await?;
        assert_ne!(run, was);
        assert!(stored(&log).await?.get("staged").is_none());
        assert_eq!(runs(&log).await?.ids(), std::slice::from_ref(&run));
        assert_eq!(in_flight(&log).await?, Some(run));
        s.stop().await
    }

    /// The staged run is dispatched by the server that starts, unasked.
    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn settle_the_staged_run() -> Result {
        let log = log().await?;
        let was = staged(&log).await?.ok_or("nothing staged")?;
        let s = Senate::open(log.clone(), "alice").await?;
        let started = std::time::Instant::now();
        while in_flight(&log).await?.is_none() {
            assert!(started.elapsed() < Duration::from_secs(5), "nothing held");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(runs(&log).await?.ids(), std::slice::from_ref(&was));
        assert_eq!(in_flight(&log).await?, Some(was));
        s.stop().await
    }

    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn start_a_run() -> Result {
        let log = log().await?;
        let s = Senate::open(log.clone(), "alice").await?;
        let run = run_now(&s).await?;
        assert_eq!(in_flight(&log).await?, Some(run));
        s.stop().await
    }

    /// The one run in the log is in flight, and its report ends it.
    #[tokio::test]
    #[ignore = "a step of verification/compat/order_runs.sh"]
    async fn complete_the_run_in_flight() -> Result {
        let log = log().await?;
        let s = Senate::open(log.clone(), "alice").await?;
        s.0.runtime.tick_standing_orders(Utc::now()).await;
        let ids = runs(&log).await?.ids();
        assert_eq!(ids.len(), 1, "{ids:?}");
        assert_eq!(in_flight(&log).await?.as_ref(), ids.first());
        complete(&s, &ids[0], "finding").await?;
        assert_eq!(
            runs(&log).await?.ended,
            [(ids[0].clone(), OrderRunOutcome::Finding)]
        );
        assert_eq!(in_flight(&log).await?, None);
        assert!(stored(&log).await?.get("staged").is_none());
        s.stop().await
    }
}
