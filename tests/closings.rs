#![cfg(feature = "host")]
//! Closings that owe records. An adjournment and the dissolution of a joint
//! mandate store that they ended and then write to the logs. These tests cut
//! them between the two. See `docs/design/owed-closings.md`.
//!
//! Every case runs on an in-memory store and on a SQLite one, and on the
//! second also when the first fails.
//!
//! The ignored tests describe the design and fail today. The `probe_*` tests
//! pass and record what the server does today. Since 0.6.2 only the standing
//! orders changed in `src/`, so both say the same of 0.6.2.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, ConferenceId, Event, EventId, Kind, MirrorRef, Name, NewEvent,
    Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, SetCommitteeArchive},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::{conference, mandates},
            procedure::invoke,
        },
        procedure::{AppendEvent, SetArchive},
    },
    joint::JointDissolve,
    meta,
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

/// How long a server gets to finish a closing on its own after it started.
const GRACE: Duration = Duration::from_millis(400);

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

/// A write of a closing: the record of a room or of a mandate, or an event
/// one of them puts in a log.
fn closing_event(event: &NewEvent) -> bool {
    event.committee.as_str().starts_with("conf-")
        || event.meta.contains_key(meta::CONFERENCE_ID)
        || event.body.starts_with("Joint mandate joint:")
}

fn closing_key(key: &str) -> bool {
    key.starts_with("conference:") || key.starts_with("joint:")
}

/// Forwards to a log. Only the writes of a closing are counted, so a
/// presence event cannot shift a cut.
struct Faulty {
    inner: Arc<dyn LogStore>,
    /// Closing writes still allowed. Each later one fails. Negative: all pass.
    budget: AtomicI64,
    /// With an exhausted budget, store the first failing write anyway.
    lose_reply: AtomicBool,
    /// A closing event for this committee is not stored.
    down: Mutex<Option<CommitteeId>>,
    writes: AtomicU64,
}

impl Faulty {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            budget: AtomicI64::new(-1),
            lose_reply: false.into(),
            down: Mutex::default(),
            writes: AtomicU64::new(0),
        })
    }
    /// The process ends at closing write `at`, counted from 0 from now on:
    /// that write is `stored` or not, and neither it nor a later one answers.
    fn cut(&self, at: i64, stored: bool) {
        self.budget.store(at, SeqCst);
        self.lose_reply.store(stored, SeqCst);
    }
    fn heal(&self) {
        self.cut(-1, false);
        *self.down.lock().unwrap() = None;
    }
    /// Whether the write may reach the log, and whether its caller hears so.
    fn admit(&self, ours: bool) -> (bool, bool) {
        if !ours {
            return (true, true);
        }
        self.writes.fetch_add(1, SeqCst);
        match self.budget.load(SeqCst) {
            0 => (self.lose_reply.swap(false, SeqCst), false),
            left => {
                if left > 0 {
                    self.budget.store(left - 1, SeqCst);
                }
                (true, true)
            }
        }
    }
}

fn injected<T>() -> Stored<T> {
    Err(LogError::Task("injected".into()))
}

#[async_trait]
impl LogStore for Faulty {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn close(&self) -> Stored<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        let ours = closing_event(&event);
        if ours && self.down.lock().unwrap().as_ref() == Some(&event.committee) {
            return injected();
        }
        let (write, reply) = self.admit(ours);
        if write {
            let done = self.inner.append(event).await;
            if reply {
                return done;
            }
        }
        injected()
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        let (write, reply) = self.admit(closing_key(key));
        if write {
            self.inner.put_registry(key, value).await?;
        }
        if reply { Ok(()) } else { injected() }
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        self.inner.append_bound(event, bindings).await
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
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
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
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, name: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, name).await
    }
    async fn set_cursor(
        &self,
        c: &CommitteeId,
        o: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Stored<()> {
        self.inner.set_cursor(c, o, name, seq).await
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
    async fn mirrors_of_seq(
        &self,
        c: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Stored<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, seq, platform).await
    }
    async fn mirror_of_message(&self, platform: &str, id: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(platform, id).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, agent).await
    }
}

/// Alice is the Speaker, at this machine, and owns the agent `lead`. Bob is
/// another person.
async fn launch(store: Arc<dyn LogStore>) -> Result<Host> {
    let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
    let roster = RosterConfig {
        principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
        agents: vec![SeatedAgent::new("lead".parse()?, alice.clone())],
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(alice.clone(), "test-only")],
    );
    Ok(host::launch(
        Server::builder(config, store),
        Some(alice),
        [bob, Name::new("lead")?].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

/// A server on a store whose closing writes can be cut. The committees
/// `home`, `ios` and `web` exist, each with one plain note.
struct World {
    log: Arc<dyn LogStore>,
    store: Arc<Faulty>,
    host: Option<Host>,
    _dir: tempfile::TempDir,
}

impl World {
    async fn open(backing: Backing) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let log: Arc<dyn LogStore> = match backing {
            Backing::Memory => Arc::new(MemoryStore::new()),
            Backing::Sqlite => {
                let url = format!("sqlite:{}", dir.path().join("log.db").display());
                storage::connect(&url).await?
            }
        };
        let store = Faulty::over(log.clone());
        let host = launch(store.clone()).await?;
        let world = Self {
            log,
            store,
            host: Some(host),
            _dir: dir,
        };
        for committee in ["home", "ios", "web"] {
            let alice = Address::senior(&Name::new("alice")?);
            let note = NewEvent::new(committee.parse()?, Kind::Note, alice, "ready");
            invoke(
                &world.h().requests,
                &world.who("alice"),
                None,
                AppendEvent(note),
            )
            .await?;
        }
        Ok(world)
    }

    fn h(&self) -> &Host {
        self.host.as_ref().unwrap()
    }

    fn who(&self, name: &str) -> host::ops::Person {
        let h = self.h();
        let id = match name {
            "alice" => h.local.as_ref().unwrap(),
            other => &h.managed[&Name::new(other).unwrap()],
        };
        id.identify(&h.requests).unwrap()
    }

    /// Stop the server, as cut as it is, and start one on the same log with
    /// no faults.
    async fn restart(&mut self) -> Result {
        self.host.take().unwrap().runtime.shutdown().await?;
        self.store.heal();
        self.host = Some(launch(self.store.clone()).await?);
        Ok(())
    }

    async fn stop(mut self) -> Result {
        Ok(self.host.take().unwrap().runtime.shutdown().await?)
    }

    async fn events(&self, committee: &str) -> Result<Vec<Event>> {
        Ok(self.log.read(&committee.parse()?, Seq::ZERO, 500).await?)
    }

    async fn stored(&self, key: &str) -> Result<Value> {
        Ok(self.log.registry_value(key).await?.ok_or("no record")?)
    }

    /// Archive a committee, or open it again, as the Speaker in person.
    async fn archive(&self, committee: &str, archived: bool) -> Result {
        let change = SetCommitteeArchive {
            archived,
            id: EventId::new(),
        };
        let change = SetArchive(committee.parse()?, change);
        invoke(&self.h().requests, &self.who("alice"), None, change).await?;
        Ok(())
    }
}

// ---- A. Adjournment --------------------------------------------------------

const SEATS: [&str; 2] = ["ios::senator::bob", "web::senator::bob"];

/// A room that `lead` convened from `home`, in session: bob took its seats
/// for `ios` and for `web`.
async fn room(w: &World) -> Result<ConferenceId> {
    let seats: Vec<_> = SEATS.iter().map(|s| json!({ "target": s })).collect();
    let body = serde_json::from_value(json!({
        "topic": "Plan", "seats": seats, "from": "senator::lead",
        "origin": "home", "sla_secs": 3600
    }))?;
    let ctx = w.h().requests.clone();
    let made = conference::create(ctx, w.who("alice"), None, Ok(body)).await?;
    for target in SEATS {
        attend(w, &made.id, target).await?;
    }
    Ok(made.id)
}

async fn attend(w: &World, id: &ConferenceId, target: &str) -> Reply<()> {
    let action = serde_json::from_value(json!({ "action": "attend", "target": target })).unwrap();
    let ctx = w.h().requests.clone();
    conference::rsvp(ctx, w.who("bob"), Ok(id.to_string()), Ok(action)).await?;
    Ok(())
}

/// The convener adjourns and asks for a decision record.
async fn adjourn(w: &World, id: &ConferenceId) -> Reply<Value> {
    let body = serde_json::from_value(json!({
        "summary": "Closed", "from": "senator::lead", "record_decision": true
    }))
    .unwrap();
    let ctx = w.h().requests.clone();
    let summary = conference::adjourn(ctx, w.who("alice"), Ok(id.to_string()), Ok(body)).await?;
    Ok(serde_json::to_value(summary).unwrap())
}

/// Bob approves for one of his seats. The last approval adjourns the room.
async fn approve(w: &World, id: &ConferenceId, target: &str) -> Reply<()> {
    let body = serde_json::from_value(json!({ "stance": "approve", "target": target })).unwrap();
    let ctx = w.h().requests.clone();
    conference::signoff(ctx, w.who("bob"), Ok(id.to_string()), Ok(body)).await?;
    Ok(())
}

async fn detail(w: &World, id: &ConferenceId) -> Result<Value> {
    let ctx = w.h().requests.clone();
    let room = conference::get(ctx, w.who("alice"), Ok(id.to_string())).await?;
    Ok(serde_json::to_value(room)?)
}

/// What a finished adjournment leaves in the logs: each record once.
fn finished() -> BTreeMap<String, usize> {
    [
        "room report",
        "home decision",
        "home memory",
        "ios report",
        "web report",
    ]
    .into_iter()
    .map(|record| (record.to_owned(), 1))
    .collect()
}

/// The records of the room's end that the logs hold, with how often.
async fn records(w: &World, id: &ConferenceId) -> Result<BTreeMap<String, usize>> {
    let mut found = BTreeMap::new();
    for (committee, label) in [
        (id.as_str(), "room"),
        ("home", "home"),
        ("ios", "ios"),
        ("web", "web"),
    ] {
        for event in w.events(committee).await? {
            if event.meta.get(meta::CONFERENCE_ID) != Some(&json!(id)) {
                continue;
            }
            let kind = if event.meta.contains_key(meta::MEMORY) {
                "memory"
            } else if event.meta.contains_key(meta::CONFERENCE_DECISION) {
                "decision"
            } else if event.meta.contains_key(meta::CONFERENCE_REPORT) {
                "report"
            } else {
                continue;
            };
            *found.entry(format!("{label} {kind}")).or_default() += 1;
        }
    }
    Ok(found)
}

/// What is wrong with the room as the store holds it now. Nothing, if it is
/// in session with no record of an end, or adjourned with each record once.
async fn room_faults(w: &World, id: &ConferenceId) -> Result<Vec<String>> {
    let record = w.stored(&format!("conference:{id}")).await?;
    let found = records(w, id).await?;
    let mut faults = Vec::new();
    for (name, count) in &found {
        if *count > 1 {
            faults.push(format!("repeated: {name} x{count}"));
        }
    }
    if record["state"] == "adjourned" {
        for name in finished().keys() {
            if !found.contains_key(name) {
                faults.push(format!("owed: {name}"));
            }
        }
        let left = record["publications"].as_array().map_or(0, Vec::len);
        if faults.is_empty() && left > 0 {
            faults.push(format!("all written, {left} still marked as owed"));
        }
    } else {
        if !found.is_empty() {
            faults.push(format!("in session with {found:?}"));
        }
        let seats = record["seats"].as_array().unwrap();
        if seats.iter().all(|seat| {
            seat["signoffs"]
                .as_array()
                .and_then(|s| s.last())
                .is_some_and(|last| last["stance"] == "approve")
        }) {
            faults.push("approved by every seat and still in session".into());
        }
    }
    Ok(faults)
}

/// The room's faults once the server had `GRACE` to finish on its own.
async fn room_faults_soon(w: &World, id: &ConferenceId) -> Result<Vec<String>> {
    let until = tokio::time::Instant::now() + GRACE;
    loop {
        let faults = room_faults(w, id).await?;
        if faults.is_empty() || tokio::time::Instant::now() >= until {
            return Ok(faults);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Close {
    /// The convener adjourns.
    Adjourn,
    /// The last seat approves.
    LastApproval,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    /// The caller makes the same call again.
    Repeat,
    /// The server starts again and nobody calls.
    Restart,
}

impl Close {
    /// A room one call away from this end.
    async fn ready(self, w: &World) -> Result<ConferenceId> {
        let id = room(w).await?;
        if self == Self::LastApproval {
            approve(w, &id, SEATS[0]).await?;
        }
        Ok(id)
    }
    async fn call(self, w: &World, id: &ConferenceId) -> Reply<()> {
        match self {
            Self::Adjourn => adjourn(w, id).await.map(drop),
            Self::LastApproval => approve(w, id, SEATS[1]).await,
        }
    }
}

/// Cut the close at each of its writes, stored or not, and report what each
/// cut leaves behind after `then`.
async fn cut_each_write_of(close: Close, then: Then, backing: Backing) -> Result<Vec<String>> {
    // How many writes the close makes when nothing fails.
    let writes = {
        let w = World::open(backing).await?;
        let id = close.ready(&w).await?;
        let before = w.store.writes.load(SeqCst);
        close.call(&w, &id).await?;
        assert_eq!(room_faults(&w, &id).await?, Vec::<String>::new());
        let writes = w.store.writes.load(SeqCst) - before;
        w.stop().await?;
        writes as i64
    };
    let mut report = Vec::new();
    for at in 0..writes {
        for stored in [false, true] {
            let mut w = World::open(backing).await?;
            let id = close.ready(&w).await?;
            w.store.cut(at, stored);
            let answer = close.call(&w, &id).await;
            let faults = match then {
                Then::Repeat => {
                    w.store.heal();
                    let again = close.call(&w, &id).await;
                    let mut faults = room_faults(&w, &id).await?;
                    // The cut that loses only the last reply leaves nothing
                    // to do, and its repeat is told that the room is closed.
                    if let Err(error) = again
                        && error.status() != 409
                    {
                        faults.push(format!("the repeat answered {error:?}"));
                    }
                    faults
                }
                Then::Restart => {
                    w.restart().await?;
                    room_faults_soon(&w, &id).await?
                }
            };
            if !faults.is_empty() {
                let stored = if stored { "stored" } else { "not stored" };
                let answer = if answer.is_ok() { "ok" } else { "an error" };
                report.push(format!(
                    "{close:?}, write {at} of {writes} {stored}, answered {answer}: {faults:?}"
                ));
            }
            w.stop().await?;
        }
    }
    Ok(report)
}

/// A caller that repeats its call after an error finishes the end, and each
/// record is in the logs once: the records' IDs are stored with the end.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_close_writes_each_record_once() {
    on_both(async |backing| {
        for close in [Close::Adjourn, Close::LastApproval] {
            let report = cut_each_write_of(close, Then::Repeat, backing).await?;
            assert!(report.is_empty(), "{report:#?}");
        }
        Ok(())
    })
    .await;
}

/// The same cuts with no caller left: the server starts again and has to
/// finish what the end owes on its own.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: a restart finishes nothing, see docs/design/owed-closings.md"]
async fn no_cut_leaves_an_adjournment_unfinished() {
    on_both(async |backing| {
        let mut report = Vec::new();
        for close in [Close::Adjourn, Close::LastApproval] {
            report.extend(cut_each_write_of(close, Then::Restart, backing).await?);
        }
        assert!(report.is_empty(), "{} cuts: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// A room whose end is stored and whose first record is not.
async fn cut_after_the_end_is_stored(w: &World) -> Result<ConferenceId> {
    let id = room(w).await?;
    w.store.cut(0, true);
    assert!(adjourn(w, &id).await.is_err());
    w.store.heal();
    assert_eq!(
        w.stored(&format!("conference:{id}")).await?["state"],
        "adjourned"
    );
    Ok(id)
}

/// What 0.6.2 does: four calls finish an adjournment, each only for a caller
/// who may make it. No read, no other write and no restart does. Goes when
/// the server finishes it on its own.
#[tokio::test(flavor = "multi_thread")]
async fn probe_which_calls_finish_an_adjournment() {
    on_both(async |backing| {
        let calls = [
            "get",
            "list",
            "post",
            "settle_invites",
            "escalate",
            "restart",
            "sign-off",
            "rsvp",
            "start",
            "adjourn",
        ];
        let mut finish = Vec::new();
        for call in calls {
            let mut w = World::open(backing).await?;
            let id = cut_after_the_end_is_stored(&w).await?;
            let ctx = w.h().requests.clone();
            let path = Ok(id.to_string());
            let _ = match call {
                "get" => detail(&w, &id).await.map(drop).map_err(|e| e.to_string()),
                "list" => (conference::list(ctx, w.who("alice")).await)
                    .map(drop)
                    .map_err(|e| format!("{e:?}")),
                "post" => {
                    let body = json!({ "from": "senator::lead", "body": "anyone?" });
                    let body = serde_json::from_value(body)?;
                    (conference::post_event(ctx, w.who("alice"), path, Ok(body)).await)
                        .map(drop)
                        .map_err(|e| format!("{e:?}"))
                }
                "settle_invites" => (conference::settle_invites(ctx, w.who("alice"), id.clone())
                    .await)
                    .map(drop)
                    .map_err(|e| format!("{e:?}")),
                "escalate" => {
                    let body = serde_json::from_value(json!({ "from": "senator::lead" }))?;
                    (conference::escalate(ctx, w.who("alice"), path, Ok(body)).await)
                        .map(drop)
                        .map_err(|e| format!("{e:?}"))
                }
                "restart" => w.restart().await.map_err(|e| e.to_string()),
                "sign-off" => (approve(&w, &id, SEATS[0]).await).map_err(|e| format!("{e:?}")),
                "rsvp" => (attend(&w, &id, SEATS[0]).await).map_err(|e| format!("{e:?}")),
                "start" => (conference::start(ctx, w.who("alice"), path).await)
                    .map(drop)
                    .map_err(|e| format!("{e:?}")),
                _ => adjourn(&w, &id)
                    .await
                    .map(drop)
                    .map_err(|e| format!("{e:?}")),
            };
            if room_faults_soon(&w, &id).await?.is_empty() {
                finish.push(call);
            }
            w.stop().await?;
        }
        assert_eq!(finish, ["sign-off", "rsvp", "start", "adjourn"]);
        Ok(())
    })
    .await;
}

/// An adjourned room whose records are not written reads exactly like a
/// finished one, in its detail and in the list.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: nothing in a room's summary says that records are owed"]
async fn an_owed_adjournment_shows_in_the_room() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = cut_after_the_end_is_stored(&w).await?;
        let room = detail(&w, &id).await?;
        // What 0.6.2 shows: adjourned, with its report, and no record in any log.
        assert_eq!(room["state"], "adjourned");
        assert_eq!(room["report"]["summary"], "Closed");
        assert!(records(&w, &id).await?.is_empty());
        let listed = conference::list(w.h().requests.clone(), w.who("alice")).await?;
        let listed = serde_json::to_value(&listed.conferences[0])?;
        for (view, summary) in [("detail", &room), ("list", &listed)] {
            let owed = summary["owed"].as_array().map_or(0, Vec::len);
            assert!(owed > 0, "the {view} does not say that records are owed");
        }
        w.stop().await
    })
    .await;
}

/// A committee that refuses its copy of the report must not keep the other
/// committees from theirs, and the room has to say which copy is missing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: the first refused record stops every later one, on every attempt"]
async fn a_refused_record_does_not_hold_up_the_others() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        let id = room(&w).await?;
        w.archive("ios", true).await?;
        let first = adjourn(&w, &id).await;
        let again = adjourn(&w, &id).await;
        w.restart().await?;
        let found = records(&w, &id).await?;
        let mut faults = Vec::new();
        if let Err(error) = &first {
            faults.push(format!("the adjournment answered {error:?}"));
        }
        if let Err(error) = &again {
            faults.push(format!("its repeat answered {error:?}"));
        }
        if !found.contains_key("web report") {
            faults.push("web has no report, though only ios refused one".into());
        }
        let room = detail(&w, &id).await?;
        if !room["unrecorded"].to_string().contains("ios") {
            faults.push("the room does not say that ios holds no report".into());
        }
        assert!(faults.is_empty(), "{faults:#?} with {found:?}");
        w.stop().await
    })
    .await;
}

/// The writer of an archived committee refuses before it looks for the
/// event's ID, so a record that is already stored is refused too. That is
/// not a reason to keep the room unfinished.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: a stored record refused on replay keeps the room unfinished"]
async fn a_record_stored_before_its_committee_was_archived_counts_as_written() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        // Everything is written. Only the last save of the room fails.
        let before = w.store.writes.load(SeqCst);
        w.store.cut(6, false);
        assert!(adjourn(&w, &id).await.is_err());
        assert_eq!(w.store.writes.load(SeqCst) - before, 7);
        w.store.heal();
        assert_eq!(records(&w, &id).await?, finished());
        w.archive("ios", true).await?;
        let again = adjourn(&w, &id).await;
        let record = w.stored(&format!("conference:{id}")).await?;
        let left = record["publications"].as_array().map_or(0, Vec::len);
        assert!(again.is_ok() && left == 0, "{again:?}, {left} still owed");
        assert_eq!(records(&w, &id).await?, finished());
        w.stop().await
    })
    .await;
}

/// The reader of a room's record is the one 0.6.2 has. It takes a record
/// with fields it does not know, and so will 0.6.2 take one a later version
/// wrote.
#[tokio::test(flavor = "multi_thread")]
async fn probe_a_room_with_unknown_fields_still_loads() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        adjourn(&w, &id).await?;
        let key = format!("conference:{id}");
        let mut record = w.stored(&key).await?;
        record["unrecorded"] = json!([{ "committee": "ios", "reason": "archived" }]);
        w.log.put_registry(&key, Some(record)).await?;
        let mut shown = detail(&w, &id).await?;
        assert_eq!(shown["state"], "adjourned");
        // A client built on 0.6.2 reads an answer with fields it does not know.
        shown["owed"] = json!(["web"]);
        shown["unrecorded"] = json!([{ "committee": "ios", "reason": "archived" }]);
        serde_json::from_value::<sins::ConferenceDetail>(shown)?;
        // An adjourned room with nothing owed is not stored again, so the
        // fields stay.
        assert!(adjourn(&w, &id).await.is_err());
        assert!(w.stored(&key).await?["unrecorded"].is_array());
        w.stop().await
    })
    .await;
}

// ---- B. Dissolution of a joint mandate -------------------------------------

const OUTCOME: &str = "Both migrated.";

async fn open_mandate(w: &World, more: Value) -> Reply<()> {
    let mut mandate = json!({
        "name": "migrate", "committees": ["ios", "web"], "goal": "Move both to v2"
    });
    mandate
        .as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    let mandate = serde_json::from_value(mandate).unwrap();
    mandates::open(w.h().requests.clone(), w.who("alice"), mandate).await?;
    Ok(())
}

async fn dissolve(w: &World) -> Reply<Value> {
    let body = JointDissolve {
        summary: Some(OUTCOME.into()),
    };
    let ctx = w.h().requests.clone();
    let name = "migrate".parse().unwrap();
    let info = mandates::dissolve(ctx, w.who("alice"), name, Some(body)).await?;
    Ok(serde_json::to_value(info).unwrap())
}

async fn listed(w: &World) -> Result<Value> {
    let all = mandates::list(w.h().requests.clone(), w.who("alice"), None).await?;
    Ok(serde_json::to_value(&all[0])?)
}

/// The notes of the mandate's end that a committee's log holds.
async fn notes(w: &World, committee: &str) -> Result<Vec<String>> {
    let mut notes = w.events(committee).await?;
    notes.retain(|event| {
        event
            .body
            .starts_with("Joint mandate joint:migrate dissolved.")
    });
    Ok(notes.into_iter().map(|event| event.body).collect())
}

/// What is wrong with the mandate as the store holds it now. Nothing, if it
/// stands with no note, or is dissolved with one note, and the outcome in
/// it, in each member committee.
async fn mandate_faults(w: &World) -> Result<Vec<String>> {
    let dissolved = !w.stored("joint:migrate").await?["dissolved_at"].is_null();
    let mut faults = Vec::new();
    for committee in ["ios", "web"] {
        let notes = notes(w, committee).await?;
        match (dissolved, notes.as_slice()) {
            (false, []) => {}
            (false, _) => faults.push(format!("{committee}: a note, and it is not dissolved")),
            (true, []) => faults.push(format!("{committee}: no note")),
            (true, [note]) if note.contains(&format!("Outcome: {OUTCOME}")) => {}
            (true, [_]) => faults.push(format!("{committee}: a note without the outcome")),
            (true, more) => faults.push(format!("{committee}: {} notes", more.len())),
        }
    }
    Ok(faults)
}

async fn mandate_faults_soon(w: &World) -> Result<Vec<String>> {
    let until = tokio::time::Instant::now() + GRACE;
    loop {
        let faults = mandate_faults(w).await?;
        if faults.is_empty() || tokio::time::Instant::now() >= until {
            return Ok(faults);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A dissolution makes three writes: the mandate, then a note for each
/// member committee. Cut it at each, stored or not. Whether the person
/// repeats the call or the server starts again, each committee has to end up
/// with its note, and the outcome the person gave in it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: a note that was not written the first time is never written"]
async fn no_cut_leaves_a_dissolution_without_its_notes() {
    on_both(async |backing| {
        let mut report = Vec::new();
        for then in [Then::Repeat, Then::Restart] {
            for at in 0..3 {
                for stored in [false, true] {
                    let mut w = World::open(backing).await?;
                    open_mandate(&w, json!({})).await?;
                    w.store.cut(at, stored);
                    let answer = dissolve(&w).await;
                    let faults = match then {
                        Then::Repeat => {
                            w.store.heal();
                            let again = dissolve(&w).await;
                            let mut faults = mandate_faults(&w).await?;
                            if let Err(error) = again {
                                faults.push(format!("the repeat answered {error:?}"));
                            }
                            faults
                        }
                        Then::Restart => {
                            w.restart().await?;
                            mandate_faults_soon(&w).await?
                        }
                    };
                    if !faults.is_empty() {
                        let stored = if stored { "stored" } else { "not stored" };
                        let answer = if answer.is_ok() { "ok" } else { "an error" };
                        report.push(format!(
                            "{then:?}, write {at} of 3 {stored}, answered {answer}: {faults:?}"
                        ));
                    }
                    w.stop().await?;
                }
            }
        }
        assert!(report.is_empty(), "{} cuts: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// One committee's log fails once. The call answers as if nothing had
/// happened, and neither a repeat nor a restart writes the note.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: the failure is a warning in the server's log and nothing else"]
async fn a_note_that_failed_is_written_later() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        *w.store.down.lock().unwrap() = Some("web".parse()?);
        let answer = dissolve(&w).await;
        // What 0.6.2 does: the person is told that all is well.
        assert!(answer.is_ok(), "{answer:?}");
        assert_eq!(mandate_faults(&w).await?, ["web: no note"]);
        w.store.heal();
        let mut faults = Vec::new();
        dissolve(&w).await?;
        if !mandate_faults(&w).await?.is_empty() {
            faults.push("a repeat does not write it");
        }
        w.restart().await?;
        if !mandate_faults_soon(&w).await?.is_empty() {
            faults.push("a restart does not write it");
        }
        assert!(faults.is_empty(), "{faults:?}");
        w.stop().await
    })
    .await;
}

/// The mandate has to keep what the person said and what it still owes, and
/// the list has to show it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: the outcome is not stored and nothing says that notes are owed"]
async fn an_owed_dissolution_keeps_its_outcome_and_shows_in_the_list() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        // The mandate is stored, and the process ends before the first note.
        w.store.cut(1, false);
        let _ = dissolve(&w).await;
        w.store.heal();
        let record = w.stored("joint:migrate").await?;
        assert!(!record["dissolved_at"].is_null());
        let mut faults = Vec::new();
        if record["summary"] != OUTCOME {
            faults.push("the record does not hold the outcome".to_owned());
        }
        let shown = listed(&w).await?;
        if shown["owed"] != json!(["ios", "web"]) {
            faults.push(format!("the list shows owed: {}", shown["owed"]));
        }
        assert!(faults.is_empty(), "{faults:#?}");
        w.stop().await
    })
    .await;
}

/// An archived committee takes no new thread, so it refuses the note. The
/// other committee still gets its note, and the mandate says which one did
/// not.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "fails on 0.6.2: the refusal is a warning in the server's log and nothing else"]
async fn a_note_refused_by_an_archived_committee_is_reported() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        w.archive("web", true).await?;
        let answer = dissolve(&w).await?;
        // What 0.6.2 does already: the other committee gets its note.
        assert_eq!(notes(&w, "ios").await?.len(), 1);
        assert!(notes(&w, "web").await?.is_empty());
        let mut faults = Vec::new();
        for (view, info) in [("answer", answer), ("list", listed(&w).await?)] {
            if !info["unrecorded"].to_string().contains("web") {
                faults.push(format!("the {view} does not say that web holds no note"));
            }
        }
        assert!(faults.is_empty(), "{faults:#?}");
        w.stop().await
    })
    .await;
}

/// A name is used once, so a later mandate cannot replace the record of one
/// that still owes notes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dissolved_name_is_not_used_again() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        dissolve(&w).await?;
        let record = w.stored("joint:migrate").await?;
        let again = open_mandate(&w, json!({ "goal": "Another one" })).await;
        assert!(again.is_err());
        assert_eq!(w.stored("joint:migrate").await?, record);
        w.stop().await
    })
    .await;
}

/// What 0.6.2 does when a mandate runs out: nothing is written. A person
/// who dissolves it afterwards gets the notes, dated when they did.
#[tokio::test(flavor = "multi_thread")]
async fn probe_an_expired_mandate_gets_no_note_until_it_is_dissolved() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        open_mandate(&w, json!({ "ttl_secs": 1 })).await?;
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(listed(&w).await?["status"], "expired");
        w.restart().await?;
        assert_eq!(listed(&w).await?["status"], "expired");
        for committee in ["ios", "web"] {
            assert!(notes(&w, committee).await?.is_empty());
        }
        let info = dissolve(&w).await?;
        assert_eq!(info["status"], "dissolved");
        assert!(info["dissolved_at"].as_str() > info["expires_at"].as_str());
        assert_eq!(mandate_faults(&w).await?, Vec::<String>::new());
        w.stop().await
    })
    .await;
}

/// The reader of a mandate is the one 0.6.2 has. It takes a record with
/// fields it does not know. When it dissolves that mandate again it stores
/// the record without them.
#[tokio::test(flavor = "multi_thread")]
async fn probe_a_mandate_with_unknown_fields_loads_and_loses_them_when_stored() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        dissolve(&w).await?;
        let mut record = w.stored("joint:migrate").await?;
        record["summary"] = json!(OUTCOME);
        record["owed"] = json!(["web"]);
        w.log
            .put_registry("joint:migrate", Some(record.clone()))
            .await?;
        assert_eq!(listed(&w).await?["status"], "dissolved");
        // A client built on 0.6.2 reads an answer with fields it does not know.
        record["status"] = json!("dissolved");
        serde_json::from_value::<sins::joint::JointInfo>(record)?;
        assert!(w.stored("joint:migrate").await?["owed"].is_array());
        dissolve(&w).await?;
        assert!(w.stored("joint:migrate").await?["owed"].is_null());
        w.stop().await
    })
    .await;
}
