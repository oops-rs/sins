#![cfg(feature = "host")]
//! Closings that owe records. An adjournment and the dissolution of a joint
//! mandate store that they ended and then write to the logs. These tests cut
//! them between the two. See `docs/design/owed-closings.md`.
//!
//! Every case runs on an in-memory store and on a SQLite one, and on the
//! second also when the first fails.
//!
//! The file also builds against the released 0.6.2, which finishes nothing
//! on its own: `verification/compat/closings.sh` runs it there and lets the
//! two versions take turns on one SQLite file (`versions`).
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, ConferenceId, Event, EventId, Kind, MirrorRef, Name, NewEvent,
    Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, SetCommitteeArchive},
    engine::{
        ApiFailure, Authenticate, Server, ServerConfig, TokenConfig,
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
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

/// How long a server gets to finish a closing on its own before what is
/// left counts as a fault. A case with nothing wrong returns at once.
/// `CLOSINGS_GRACE_MS` shortens it for a run against 0.6.2, where most cases
/// wait in vain.
fn grace() -> Duration {
    let ms = std::env::var("CLOSINGS_GRACE_MS").ok();
    Duration::from_millis(ms.and_then(|ms| ms.parse().ok()).unwrap_or(5_000))
}

/// `wait`, or an error once it has taken ten seconds.
async fn soon<T>(wait: impl Future<Output = T>) -> Result<T> {
    let wait = tokio::time::timeout(Duration::from_secs(10), wait);
    Ok(wait.await.map_err(|_| "waited ten seconds")?)
}

/// Wait until `ready` says so. An error once the server has had its time.
async fn until(what: &str, mut ready: impl AsyncFnMut() -> Result<bool>) -> Result {
    let end = tokio::time::Instant::now() + grace();
    while !ready().await? {
        if tokio::time::Instant::now() >= end {
            return Err(format!("waited in vain: {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

/// `Runtime::settle_closings` came after 0.6.2. Built against 0.6.2 the call
/// finds this instead, which does nothing: that server has no such turn.
#[allow(dead_code)]
trait NoTurn {
    async fn settle_closings(&self) {}
}
impl NoTurn for host::Runtime {}

#[derive(Clone, Copy, Debug)]
enum Backing {
    Memory,
    Sqlite,
}

/// Run `case` on both kinds of store.
async fn on_both(case: impl AsyncFn(Backing) -> Result) {
    let mut failed = Vec::new();
    for backing in [Backing::Memory, Backing::Sqlite] {
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(backing)))
            .catch_unwind()
            .await
        {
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
    /// Held while a write is counted. A close writes to several logs at once,
    /// and two writes must not take the same turn.
    counting: Mutex<()>,
    /// Closing writes still allowed. Each later one fails. Negative: all pass.
    budget: AtomicI64,
    /// With an exhausted budget, store the first failing write anyway.
    lose_reply: AtomicBool,
    /// Only that one write fails. The next ones pass.
    once: AtomicBool,
    /// A closing event for this committee is not stored.
    down: Mutex<Option<CommitteeId>>,
    /// How many were not.
    refused: AtomicU64,
    writes: AtomicU64,
    /// Closing writes to let through before one is held. Negative: none is.
    hold: AtomicI64,
    late: Arc<Late>,
    /// Committees whose closing events wait in the store, as with a writer
    /// that does not answer, until they are taken out again.
    stall: Mutex<BTreeSet<CommitteeId>>,
    /// The committees with an event waiting now.
    waiting: Mutex<BTreeSet<CommitteeId>>,
    /// How often a room's or a mandate's record was read, by key or prefix.
    reads: Mutex<BTreeMap<String, u64>>,
    /// The closing events handed to the log, each time, and whether each
    /// is a record of an end: a report, a decision or a mandate's note.
    appended: Mutex<Vec<(CommitteeId, EventId, bool)>>,
    /// Set once the next record of a room or a mandate is stored.
    after_save: Mutex<Option<Arc<AtomicBool>>>,
}

/// A write that waits to be let through. It is stored then, whether or not
/// its caller is still there: SQLite finishes a write it began.
#[derive(Default)]
struct Late {
    held: Notify,
    release: Notify,
    stored: Notify,
}

impl Faulty {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            counting: Mutex::default(),
            budget: AtomicI64::new(-1),
            lose_reply: false.into(),
            once: false.into(),
            down: Mutex::default(),
            refused: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            hold: AtomicI64::new(-1),
            late: Arc::default(),
            stall: Mutex::default(),
            waiting: Mutex::default(),
            reads: Mutex::default(),
            appended: Mutex::default(),
            after_save: Mutex::default(),
        })
    }
    fn stall(&self, committees: &[&str]) {
        *self.stall.lock().unwrap() = committees.iter().map(|c| c.parse().unwrap()).collect();
    }
    fn waiting(&self) -> BTreeSet<String> {
        let waiting = self.waiting.lock().unwrap();
        waiting.iter().map(|c| c.to_string()).collect()
    }
    /// How often `key`, a record's key or the prefix of a kind, was read.
    fn reads(&self, key: &str) -> u64 {
        self.reads.lock().unwrap().get(key).copied().unwrap_or(0)
    }
    fn read(&self, key: &str) {
        if closing_key(key) {
            *self
                .reads
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default() += 1;
        }
    }
    /// How often a record of an end was handed to `committee`'s log.
    fn handed(&self, committee: &str) -> usize {
        let appended = self.appended.lock().unwrap();
        appended
            .iter()
            .filter(|(c, _, end)| *end && c.as_str() == committee)
            .count()
    }
    /// Hold closing write `at`, counted from 0 from now on, until released.
    fn hold(&self, at: i64) {
        self.hold.store(at, SeqCst);
    }
    fn holds(&self, ours: bool) -> bool {
        if !ours {
            return false;
        }
        let _one = self.counting.lock().unwrap();
        match self.hold.load(SeqCst) {
            0 => {
                self.hold.store(-1, SeqCst);
                true
            }
            left => {
                if left > 0 {
                    self.hold.store(left - 1, SeqCst);
                }
                false
            }
        }
    }
    /// Make `write` once it is released, also if nobody waits for it by then.
    async fn late<T: Send + 'static>(
        &self,
        write: impl Future<Output = Stored<T>> + Send + 'static,
    ) -> Stored<T> {
        let late = self.late.clone();
        late.held.notify_one();
        let write = tokio::spawn(async move {
            late.release.notified().await;
            let done = write.await;
            late.stored.notify_one();
            done
        });
        write.await.unwrap()
    }
    /// The process ends at closing write `at`, counted from 0 from now on:
    /// that write is `stored` or not, and neither it nor a later one answers.
    fn cut(&self, at: i64, stored: bool) {
        self.budget.store(at, SeqCst);
        self.lose_reply.store(stored, SeqCst);
    }
    /// Closing write `at` is stored and its answer is lost. Nothing else
    /// fails.
    fn lose_the_answer_of(&self, at: i64) {
        self.cut(at, true);
        self.once.store(true, SeqCst);
    }
    fn heal(&self) {
        self.once.store(false, SeqCst);
        self.cut(-1, false);
        *self.down.lock().unwrap() = None;
    }
    /// Whether the write may reach the log, and whether its caller hears so.
    fn admit(&self, ours: bool) -> (bool, bool) {
        if !ours {
            return (true, true);
        }
        let _one = self.counting.lock().unwrap();
        self.writes.fetch_add(1, SeqCst);
        match self.budget.load(SeqCst) {
            0 => {
                if self.once.swap(false, SeqCst) {
                    self.budget.store(-1, SeqCst);
                }
                (self.lose_reply.swap(false, SeqCst), false)
            }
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
        let stored = self.append_bound(event, &[]).await?;
        Ok(stored.expect("nothing is bound"))
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        if self.holds(closing_key(key)) {
            let (inner, key) = (self.inner.clone(), key.to_owned());
            let write = async move { inner.put_registry(&key, value).await };
            return self.late(write).await;
        }
        let (write, reply) = self.admit(closing_key(key));
        if write {
            self.inner.put_registry(key, value).await?;
            if closing_key(key)
                && let Some(flag) = self.after_save.lock().unwrap().take()
            {
                flag.store(true, SeqCst);
            }
        }
        if reply { Ok(()) } else { injected() }
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let bindings = bindings.to_vec();
        let ours = closing_event(&event);
        if ours {
            let end = event.meta.contains_key(meta::CONFERENCE_REPORT)
                || event.meta.contains_key(meta::CONFERENCE_DECISION)
                || !event.meta.contains_key(meta::CONFERENCE_ID);
            let handed = (event.committee.clone(), event.id.clone(), end);
            self.appended.lock().unwrap().push(handed);
            while self.stall.lock().unwrap().contains(&event.committee) {
                (self.waiting.lock().unwrap()).insert(event.committee.clone());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            self.waiting.lock().unwrap().remove(&event.committee);
        }
        if ours && self.down.lock().unwrap().as_ref() == Some(&event.committee) {
            self.refused.fetch_add(1, SeqCst);
            return injected();
        }
        if self.holds(ours) {
            let inner = self.inner.clone();
            return self
                .late(async move { inner.append_bound(event, &bindings).await })
                .await;
        }
        let (write, reply) = self.admit(ours);
        if write {
            let done = self.inner.append_bound(event, &bindings).await;
            if reply {
                return done;
            }
        }
        injected()
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.read(prefix);
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.read(key);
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

/// Alice's bearer, which can be withdrawn while the server runs.
#[derive(Default)]
struct Bearers {
    withdrawn: Arc<AtomicBool>,
}

#[async_trait]
impl Authenticate for Bearers {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        let known = token == "alice-token" && !self.withdrawn.load(SeqCst);
        known.then(|| Name::new("alice").unwrap())
    }
}

/// Alice is the Speaker, at this machine, and owns the agent `lead`. Bob is
/// another person.
async fn launch(store: Arc<dyn LogStore>, bearers: Arc<Bearers>) -> Result<Host> {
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
        Server::builder(config, store).auth(bearers),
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
    bearers: Arc<Bearers>,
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
        Self::on(log, dir).await
    }

    /// A server on `log`. The committees are made if the log is new.
    async fn on(log: Arc<dyn LogStore>, dir: tempfile::TempDir) -> Result<Self> {
        let store = Faulty::over(log.clone());
        let bearers = Arc::new(Bearers::default());
        let host = Box::pin(launch(store.clone(), bearers.clone())).await?;
        let world = Self {
            log,
            store,
            host: Some(host),
            bearers,
            _dir: dir,
        };
        if !world.events("home").await?.is_empty() {
            return Ok(world);
        }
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
        let host = launch(self.store.clone(), self.bearers.clone());
        self.host = Some(Box::pin(host).await?);
        Ok(())
    }

    /// The task's next turn, now. It comes by itself when a record is
    /// marked, and 15 s after a write whose result was unknown.
    async fn turn(&self) {
        self.h().runtime.settle_closings().await;
    }

    /// Make `call` as alice by her bearer, which the server checks again
    /// before it stores a change.
    async fn by_bearer<T>(
        &self,
        call: impl AsyncFnOnce(host::ops::Person) -> Reply<T>,
    ) -> Reply<T> {
        host::auth::request(async {
            let who = host::ops::identify(&self.h().requests, Some("alice-token")).await?;
            call(who).await
        })
        .await
    }

    async fn stop(mut self) -> Result {
        Ok(self.host.take().unwrap().runtime.shutdown().await?)
    }

    /// Start `call`, and go away once it has reached the write that is
    /// held. That write is then stored.
    async fn leave<T>(&self, call: impl Future<Output = T>) -> Result {
        let late = self.store.late.clone();
        let mut call = Box::pin(call);
        tokio::select! {
            _ = &mut call => return Err("the call ended before the held write".into()),
            () = late.held.notified() => {}
        }
        drop(call);
        late.release.notify_one();
        soon(late.stored.notified()).await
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
    let made = Box::pin(conference::create(ctx, w.who("alice"), None, Ok(body))).await?;
    for target in SEATS {
        attend(w, &made.id, target).await?;
    }
    Ok(made.id)
}

async fn attend(w: &World, id: &ConferenceId, target: &str) -> Reply<()> {
    let action = serde_json::from_value(json!({ "action": "attend", "target": target })).unwrap();
    let ctx = w.h().requests.clone();
    Box::pin(conference::rsvp(
        ctx,
        w.who("bob"),
        Ok(id.to_string()),
        Ok(action),
    ))
    .await?;
    Ok(())
}

/// The convener adjourns and asks for a decision record.
async fn adjourn(w: &World, id: &ConferenceId) -> Reply<Value> {
    adjourn_as(w, w.who("alice"), id).await
}

async fn adjourn_as(w: &World, who: host::ops::Person, id: &ConferenceId) -> Reply<Value> {
    let body = serde_json::from_value(json!({
        "summary": "Closed", "from": "senator::lead", "record_decision": true
    }))
    .unwrap();
    let ctx = w.h().requests.clone();
    let adjourn = conference::adjourn(ctx, who, Ok(id.to_string()), Ok(body));
    let summary = Box::pin(adjourn).await?;
    Ok(serde_json::to_value(summary).unwrap())
}

/// Bob approves for one of his seats. The last approval adjourns the room.
async fn approve(w: &World, id: &ConferenceId, target: &str) -> Reply<()> {
    let body = serde_json::from_value(json!({ "stance": "approve", "target": target })).unwrap();
    let ctx = w.h().requests.clone();
    Box::pin(conference::signoff(
        ctx,
        w.who("bob"),
        Ok(id.to_string()),
        Ok(body),
    ))
    .await?;
    Ok(())
}

async fn detail(w: &World, id: &ConferenceId) -> Result<Value> {
    let ctx = w.h().requests.clone();
    let room = conference::get(ctx, w.who("alice"), Ok(id.to_string())).await?;
    Ok(serde_json::to_value(room)?)
}

async fn listed_room(w: &World) -> Result<Value> {
    let listed = conference::list(w.h().requests.clone(), w.who("alice")).await?;
    Ok(serde_json::to_value(&listed.conferences[0])?)
}

fn room_key(id: &ConferenceId) -> String {
    format!("conference:{id}")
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
    let record = w.stored(&room_key(id)).await?;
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

/// The room's faults once the server had its time to finish on its own.
async fn room_faults_soon(w: &World, id: &ConferenceId) -> Result<Vec<String>> {
    let end = tokio::time::Instant::now() + grace();
    loop {
        let faults = room_faults(w, id).await?;
        if faults.is_empty() || tokio::time::Instant::now() >= end {
            return Ok(faults);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The same after the task's next turn. A write that failed left a result
/// unknown, and the server's own try may have come before the store worked
/// again.
async fn room_faults_after_a_turn(w: &World, id: &ConferenceId) -> Result<Vec<String>> {
    w.turn().await;
    room_faults_soon(w, id).await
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
    /// The server keeps running and nobody calls.
    Alone,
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
    /// How many writes this end makes when nothing fails.
    async fn writes(self, backing: Backing) -> Result<i64> {
        let w = World::open(backing).await?;
        let id = self.ready(&w).await?;
        let before = w.store.writes.load(SeqCst);
        self.call(&w, &id).await?;
        assert_eq!(room_faults(&w, &id).await?, Vec::<String>::new());
        let writes = w.store.writes.load(SeqCst) - before;
        w.stop().await?;
        Ok(writes as i64)
    }
}

/// Cut the close at each of its writes, stored or not, and report what each
/// cut leaves behind after `then`.
async fn cut_each_write_of(close: Close, then: Then, backing: Backing) -> Result<Vec<String>> {
    let writes = close.writes(backing).await?;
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
                    // A repeated adjournment writes what is owed. A repeated
                    // approval may find the room closed: the server does.
                    let mut faults = room_faults_after_a_turn(&w, &id).await?;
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
                Then::Alone => {
                    w.store.heal();
                    room_faults_after_a_turn(&w, &id).await?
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

/// Let the caller of the close go away at each of its writes. The write it
/// left is stored, the server keeps running, nobody calls again and nobody
/// tells the server to look.
async fn leave_at_each_write_of(close: Close, backing: Backing) -> Result<Vec<String>> {
    let writes = close.writes(backing).await?;
    let mut report = Vec::new();
    for at in 0..writes {
        let w = World::open(backing).await?;
        let id = close.ready(&w).await?;
        w.store.hold(at);
        w.leave(close.call(&w, &id)).await?;
        let faults = room_faults_soon(&w, &id).await?;
        if !faults.is_empty() {
            report.push(format!(
                "{close:?}, left at write {at} of {writes}: {faults:?}"
            ));
        }
        w.stop().await?;
    }
    Ok(report)
}

/// After an error the caller repeats its call. The end is finished, and each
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
/// finish what the end owes on its own. 0.6.2 finishes nothing at a start.
#[tokio::test(flavor = "multi_thread")]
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

/// The same cuts on a server that keeps running: the store fails, the
/// caller gets an error or none and does not call again. That includes the
/// end that is stored while its reply is lost. 0.6.2 finishes nothing on
/// its own.
#[tokio::test(flavor = "multi_thread")]
async fn no_cut_leaves_an_adjournment_unfinished_while_the_server_runs() {
    on_both(async |backing| {
        let mut report = Vec::new();
        for close in [Close::Adjourn, Close::LastApproval] {
            report.extend(cut_each_write_of(close, Then::Alone, backing).await?);
        }
        assert!(report.is_empty(), "{} cuts: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// Nothing fails. The caller goes away while one of the writes is on its
/// way. On 0.6.2 the rest of the end goes with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_leaves_does_not_leave_an_adjournment_unfinished() {
    on_both(async |backing| {
        let mut report = Vec::new();
        for close in [Close::Adjourn, Close::LastApproval] {
            report.extend(leave_at_each_write_of(close, backing).await?);
        }
        assert!(report.is_empty(), "{} writes: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// The end is stored and only its answer is lost: the caller gets an error
/// and does not call again, nothing else fails, and nobody tells the server
/// to look. The room was marked before that save, so the server finishes
/// it. The same for the approval that decides the end.
#[tokio::test(flavor = "multi_thread")]
async fn an_adjournment_whose_answer_was_lost_is_finished_without_a_call() {
    on_both(async |backing| {
        for close in [Close::Adjourn, Close::LastApproval] {
            let w = World::open(backing).await?;
            let id = close.ready(&w).await?;
            w.store.lose_the_answer_of(0);
            assert!(close.call(&w, &id).await.is_err());
            assert_eq!(room_faults_soon(&w, &id).await?, [""; 0], "{close:?}");
            w.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// On 0.6.2 a caller that goes away lets go of the rooms' gate while its
/// write is still on its way. The next caller reads the room as it was
/// before, and the write that lands last undoes the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_save_whose_caller_left_does_not_undo_a_later_one() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        // Bob approves for ios and goes away while that is being stored.
        w.store.hold(0);
        let late = w.store.late.clone();
        let mut first = Box::pin(approve(&w, &id, SEATS[0]));
        tokio::select! {
            _ = &mut first => return Err("the sign-off ended before its write".into()),
            () = late.held.notified() => {}
        }
        drop(first);
        // He approves for web. Either this waits for the first write, or it
        // must not be lost to it.
        let mut second = Box::pin(approve(&w, &id, SEATS[1]));
        let early = tokio::time::timeout(Duration::from_millis(200), &mut second).await;
        late.release.notify_one();
        soon(late.stored.notified()).await?;
        match early {
            Ok(answer) => answer?,
            Err(_) => soon(&mut second).await??,
        }
        drop(second);
        let record = w.stored(&room_key(&id)).await?;
        let approved: Vec<bool> = (record["seats"].as_array().unwrap().iter())
            .map(|seat| seat["signoffs"].as_array().is_some_and(|s| !s.is_empty()))
            .collect();
        assert_eq!(approved, [true, true], "an answered approval is not stored");
        w.stop().await
    })
    .await;
}

/// A room whose end is stored and whose first record is not. The store goes
/// on failing, so nothing can be written yet.
async fn cut_after_the_end_is_stored(w: &World) -> Result<ConferenceId> {
    let id = room(w).await?;
    w.store.cut(0, true);
    assert!(adjourn(w, &id).await.is_err());
    assert_eq!(w.stored(&room_key(&id)).await?["state"], "adjourned");
    Ok(id)
}

/// An adjourned room whose records are not written says so, in its detail
/// and in the list. On 0.6.2 it reads exactly like a finished one.
#[tokio::test(flavor = "multi_thread")]
async fn an_owed_adjournment_shows_in_the_room() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = cut_after_the_end_is_stored(&w).await?;
        let room = detail(&w, &id).await?;
        assert_eq!(room["state"], "adjourned");
        assert_eq!(room["report"]["summary"], "Closed");
        assert!(records(&w, &id).await?.is_empty());
        let mut faults = Vec::new();
        for (view, summary) in [("detail", &room), ("list", &listed_room(&w).await?)] {
            let mut owed: Vec<_> = (summary["owed"].as_array().into_iter().flatten())
                .filter_map(|c| c.as_str())
                .collect();
            owed.sort_unstable();
            if owed != [id.as_str(), "home", "ios", "web"] {
                faults.push(format!("the {view} shows owed: {}", summary["owed"]));
            }
        }
        assert!(faults.is_empty(), "{faults:#?}");
        // Once everything is written the room says nothing of it.
        w.store.heal();
        assert_eq!(room_faults_after_a_turn(&w, &id).await?, [""; 0]);
        let room = detail(&w, &id).await?;
        assert!(room["owed"].is_null() && room["unrecorded"].is_null());
        assert!(!room["decision_record"].is_null());
        w.stop().await
    })
    .await;
}

/// The server finishes an adjournment, so the calls that used to on 0.6.2
/// no longer do: on an adjourned room they answer 409 whether or not it
/// owes records. No read and no refused call writes anything.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_repeated_adjournment_asks_the_server_to_write() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        let reads = w.store.reads(&room_key(&id));
        w.store.cut(0, true);
        assert!(adjourn(&w, &id).await.is_err());
        // The store still fails. The task tries once, as its mark tells it
        // to: it reads the room, then what it owes, and at the end what
        // became of it. After that it waits 15 s for its next turn.
        until("the task's try", async || {
            Ok(w.store.reads(&room_key(&id)) == reads + 4)
        })
        .await?;
        let before = w.store.writes.load(SeqCst);
        let ctx = w.h().requests.clone();
        detail(&w, &id).await?;
        listed_room(&w).await?;
        let start = conference::start(ctx, w.who("alice"), Ok(id.to_string())).await;
        let statuses = [
            approve(&w, &id, SEATS[0]).await.map_err(|e| e.status()),
            attend(&w, &id, SEATS[0]).await.map_err(|e| e.status()),
            start.map(drop).map_err(|e| e.status()),
        ];
        assert_eq!(statuses, [Err(409), Err(409), Err(409)]);
        assert_eq!(w.store.writes.load(SeqCst), before, "one of them wrote");
        w.store.heal();
        adjourn(&w, &id).await?;
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        assert_eq!(adjourn(&w, &id).await.unwrap_err().status(), 409);
        w.stop().await
    })
    .await;
}

/// A committee that refuses its copy of the report must not keep the other
/// committees from theirs, and the room has to say which copy is missing.
/// On 0.6.2 the first refused record stops every later one, on every attempt.
#[tokio::test(flavor = "multi_thread")]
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

/// A refused record is final for the server: neither its task nor a restart
/// tries it again, also once the committee is open again. The person who
/// repeats the adjournment has it tried once more.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_record_is_tried_again_only_when_a_person_repeats_the_adjournment() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        let id = room(&w).await?;
        w.archive("ios", true).await?;
        let answer = adjourn(&w, &id).await?;
        assert_eq!(answer["unrecorded"][0]["committee"], "ios");
        assert!(answer["owed"].is_null(), "{answer}");
        w.archive("ios", false).await?;
        let handed = w.store.handed("ios");
        w.turn().await;
        w.restart().await?;
        w.turn().await;
        let room = detail(&w, &id).await?;
        assert_eq!(room["unrecorded"][0]["committee"], "ios");
        assert!(!records(&w, &id).await?.contains_key("ios report"));
        assert_eq!(w.store.handed("ios"), handed, "the server tried again");
        // The person asks again.
        let answer = adjourn(&w, &id).await?;
        assert!(answer["unrecorded"].is_null(), "{answer}");
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        assert_eq!(adjourn(&w, &id).await.unwrap_err().status(), 409);
        w.stop().await
    })
    .await;
}

/// The writer of an archived committee takes no new record, but answers for
/// one that it holds. On 0.6.2 it refused that too, and the room stayed
/// unfinished.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_stored_before_its_committee_was_archived_counts_as_written() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        // Everything is written. Only the last save of the room fails.
        w.store.cut(6, false);
        assert!(adjourn(&w, &id).await.is_err());
        assert_eq!(records(&w, &id).await?, finished());
        let owed = w.stored(&room_key(&id)).await?["publications"].clone();
        assert_eq!(owed.as_array().map_or(0, Vec::len), 4);
        w.archive("ios", true).await?;
        w.store.heal();
        let again = adjourn(&w, &id).await;
        let record = w.stored(&room_key(&id)).await?;
        let left = record["publications"].as_array().map_or(0, Vec::len);
        // The server's own task may finish the room first.
        let done = (again.as_ref()).map_or_else(|error| error.status() == 409, |_| true);
        assert!(done && left == 0, "{again:?}, {left} still owed");
        assert!(record["refused"].is_null(), "{}", record["refused"]);
        assert_eq!(records(&w, &id).await?, finished());
        w.stop().await
    })
    .await;
}

/// The caller goes away while its record for `ios` is with that committee's
/// writer, and `ios` is archived next. The server hands the writer the same
/// record again. A writer handles what it is given in order, so the
/// server's copy comes after the caller's and before the archive: the log
/// holds the record once and nothing is set aside as refused. An archive
/// asks the writer before it changes anything, so it cannot come between
/// the two. For a record that an archived committee refuses though its log
/// holds it, see the test above.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_left_with_a_writer_is_written_once_though_its_committee_is_archived_next() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        w.store.stall(&["ios"]);
        let mut call = Box::pin(adjourn(&w, &id));
        until("the record for ios is with its writer", async || {
            let early = tokio::time::timeout(Duration::from_millis(10), &mut call).await;
            assert!(early.is_err(), "the adjournment ended: {early:?}");
            Ok(w.store.waiting().contains("ios") && records(&w, &id).await?.len() == 4)
        })
        .await?;
        // The archive waits behind that record.
        let mut archive = Box::pin(w.archive("ios", true));
        let early = tokio::time::timeout(Duration::from_millis(50), &mut archive).await;
        assert!(early.is_err(), "ios was archived ahead of the record");
        let reads = w.store.reads(&room_key(&id));
        drop(call);
        // The task reads what the room owes and asks each writer at once.
        until("the server takes the room over", async || {
            Ok(w.store.reads(&room_key(&id)) > reads)
        })
        .await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(w.store.handed("ios"), 1);
        w.store.stall(&[]);
        soon(archive).await??;
        assert_eq!(room_faults_soon(&w, &id).await?, [""; 0]);
        let record = w.stored(&room_key(&id)).await?;
        assert!(record["refused"].is_null(), "{}", record["refused"]);
        w.stop().await
    })
    .await;
}

/// The caller's bearer is checked last before the end is stored. One that
/// is withdrawn by then stores nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_bearer_withdrawn_before_the_end_is_stored_stores_nothing() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        let before = w.store.writes.load(SeqCst);
        let answer = w
            .by_bearer(async |who| {
                w.bearers.withdrawn.store(true, SeqCst);
                adjourn_as(&w, who, &id).await
            })
            .await;
        assert_eq!(answer.unwrap_err().status(), 401);
        w.turn().await;
        assert_eq!(w.stored(&room_key(&id)).await?["state"], "in_session");
        assert_eq!(w.store.writes.load(SeqCst), before);
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        w.stop().await
    })
    .await;
}

/// Once the end is stored, its records are the server's to write. A bearer
/// withdrawn right after that save does not stop them.
#[tokio::test(flavor = "multi_thread")]
async fn a_bearer_withdrawn_after_the_end_is_stored_does_not_stop_the_records() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        *w.store.after_save.lock().unwrap() = Some(w.bearers.withdrawn.clone());
        let answer = w.by_bearer(async |who| adjourn_as(&w, who, &id).await);
        answer.await?;
        assert!(w.bearers.withdrawn.load(SeqCst));
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        w.stop().await
    })
    .await;
}

/// Three committees whose writers do not answer. Their records are with
/// all three at the same time, so the wait is one timeout and not three, and
/// no gate is held meanwhile: reads and another room's changes go on. On
/// 0.6.2 the writers are asked one after another under the rooms' gate.
#[tokio::test(flavor = "multi_thread")]
async fn writers_that_do_not_answer_are_asked_together_and_hold_up_no_other_call() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        let other = room(&w).await?;
        w.store.stall(&["home", "ios", "web"]);
        let mut call = Box::pin(adjourn(&w, &id));
        until("all three writers have their record", async || {
            let early = tokio::time::timeout(Duration::from_millis(10), &mut call).await;
            assert!(early.is_err(), "the adjournment ended: {early:?}");
            Ok(w.store.waiting().len() == 3)
        })
        .await?;
        let prompt = Duration::from_secs(2);
        let room = tokio::time::timeout(prompt, detail(&w, &id)).await??;
        assert_eq!(room["state"], "adjourned");
        // Its own log has the report by now. What is written is taken off
        // the room once every committee has answered.
        assert_eq!(room["owed"].as_array().map_or(0, Vec::len), 4, "{room}");
        tokio::time::timeout(prompt, listed_room(&w)).await??;
        tokio::time::timeout(prompt, approve(&w, &other, SEATS[0])).await??;
        w.store.stall(&[]);
        soon(call).await??;
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        w.stop().await
    })
    .await;
}

/// The same with writers that never answer. The adjournment gives up after
/// one timeout of 30 s, whatever the number of committees, and the server
/// goes on.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "takes a writer's timeout of 30 s on each store"]
async fn writers_that_never_answer_cost_one_timeout() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        w.store.stall(&["home", "ios", "web"]);
        let started = tokio::time::Instant::now();
        let answer = adjourn(&w, &id).await;
        let took = started.elapsed();
        assert_eq!(answer.unwrap_err().status(), 503);
        assert!(
            took > Duration::from_secs(29) && took < Duration::from_secs(40),
            "{took:?}"
        );
        w.store.stall(&[]);
        assert_eq!(room_faults_after_a_turn(&w, &id).await?, [""; 0]);
        w.stop().await
    })
    .await;
}

/// A write whose result is unknown is tried again by the task itself, 15 s
/// later, with no call and no restart.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits for the task's own turn, 15 s on each store"]
async fn the_task_tries_an_unknown_result_again_by_itself() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        *w.store.down.lock().unwrap() = Some("ios".parse()?);
        assert!(adjourn(&w, &id).await.is_err());
        // The call tries and the task may look twice right after it. Leave
        // the log down until those are done: from then on there is only the
        // task's own turn. A task that never paused would ask a log that is
        // down all the time, and this would not end.
        let tries = || w.store.refused.load(SeqCst);
        let done = async {
            let mut seen = 0;
            while seen == 0 || seen != tries() {
                seen = tries();
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), done)
            .await
            .map_err(|_| format!("tried {} times at once", tries()))?;
        w.store.heal();
        let started = tokio::time::Instant::now();
        while !room_faults(&w, &id).await?.is_empty() {
            assert!(
                started.elapsed() < Duration::from_secs(25),
                "not tried again"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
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
    let info = Box::pin(mandates::dissolve(ctx, w.who("alice"), name, Some(body))).await?;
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
    let record = w.stored("joint:migrate").await?;
    let dissolved = !record["dissolved_at"].is_null();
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
    let left = record["owed"].as_array().map_or(0, Vec::len);
    if faults.is_empty() && left > 0 {
        faults.push(format!("all written, {left} still marked as owed"));
    }
    Ok(faults)
}

async fn mandate_faults_soon(w: &World) -> Result<Vec<String>> {
    let end = tokio::time::Instant::now() + grace();
    loop {
        let faults = mandate_faults(w).await?;
        if faults.is_empty() || tokio::time::Instant::now() >= end {
            return Ok(faults);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn mandate_faults_after_a_turn(w: &World) -> Result<Vec<String>> {
    w.turn().await;
    mandate_faults_soon(w).await
}

/// How many writes a dissolution makes when nothing fails: the mandate, a
/// note for each member committee, and since 0.6.2 the mandate again.
async fn writes_of_a_dissolution(backing: Backing) -> Result<i64> {
    let w = World::open(backing).await?;
    open_mandate(&w, json!({})).await?;
    let before = w.store.writes.load(SeqCst);
    dissolve(&w).await?;
    assert_eq!(mandate_faults(&w).await?, [""; 0]);
    let writes = w.store.writes.load(SeqCst) - before;
    w.stop().await?;
    Ok(writes as i64)
}

/// Cut a dissolution at each of its writes, stored or not, and report what
/// each cut leaves behind after `then`.
async fn cut_each_write_of_a_dissolution(then: Then, backing: Backing) -> Result<Vec<String>> {
    let writes = writes_of_a_dissolution(backing).await?;
    let mut report = Vec::new();
    for at in 0..writes {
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
                Then::Alone => {
                    w.store.heal();
                    mandate_faults_after_a_turn(&w).await?
                }
            };
            if !faults.is_empty() {
                let stored = if stored { "stored" } else { "not stored" };
                let answer = if answer.is_ok() { "ok" } else { "an error" };
                report.push(format!(
                    "{then:?}, write {at} of {writes} {stored}, answered {answer}: {faults:?}"
                ));
            }
            w.stop().await?;
        }
    }
    Ok(report)
}

/// Whether the person repeats the call or the server starts again, each
/// committee has to end up with its note, and the outcome the person gave in
/// it. On 0.6.2 a note that was not written the first time never is.
#[tokio::test(flavor = "multi_thread")]
async fn no_cut_leaves_a_dissolution_without_its_notes() {
    on_both(async |backing| {
        let mut report = Vec::new();
        for then in [Then::Repeat, Then::Restart] {
            report.extend(cut_each_write_of_a_dissolution(then, backing).await?);
        }
        assert!(report.is_empty(), "{} cuts: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// The same cuts on a server that keeps running, with nobody calling again.
#[tokio::test(flavor = "multi_thread")]
async fn no_cut_leaves_a_dissolution_without_its_notes_while_the_server_runs() {
    on_both(async |backing| {
        let report = cut_each_write_of_a_dissolution(Then::Alone, backing).await?;
        assert!(report.is_empty(), "{} cuts: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// Nothing fails. The person's client goes away while one of the writes is
/// on its way, the first of them being the mandate's own. Nobody calls again
/// and nobody tells the server to look. On 0.6.2 the notes are written in
/// the caller's task and stop with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_leaves_does_not_leave_a_dissolution_without_its_notes() {
    on_both(async |backing| {
        let writes = writes_of_a_dissolution(backing).await?;
        let mut report = Vec::new();
        for at in 0..writes {
            let w = World::open(backing).await?;
            open_mandate(&w, json!({})).await?;
            w.store.hold(at);
            w.leave(dissolve(&w)).await?;
            let faults = mandate_faults_soon(&w).await?;
            if !faults.is_empty() {
                report.push(format!("left at write {at} of {writes}: {faults:?}"));
            }
            w.stop().await?;
        }
        assert!(report.is_empty(), "{} writes: {report:#?}", report.len());
        Ok(())
    })
    .await;
}

/// The mandate is stored as dissolved and only that answer is lost: the
/// person gets an error and does not call again, nothing else fails, and
/// nobody tells the server to look. The mandate was marked before that save,
/// so the server writes the notes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dissolution_whose_answer_was_lost_is_finished_without_a_call() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        w.store.lose_the_answer_of(0);
        assert!(dissolve(&w).await.is_err());
        assert_eq!(mandate_faults_soon(&w).await?, [""; 0]);
        w.stop().await
    })
    .await;
}

/// One committee's log fails. The dissolution stands and is answered, and
/// the answer says which note is owed. A repeat writes it, and so does the
/// server. On 0.6.2 the failure is a warning in the server's log and nothing
/// else.
#[tokio::test(flavor = "multi_thread")]
async fn a_note_that_failed_is_written_later() {
    on_both(async |backing| {
        for by_repeat in [true, false] {
            let w = World::open(backing).await?;
            open_mandate(&w, json!({})).await?;
            *w.store.down.lock().unwrap() = Some("web".parse()?);
            let answer = dissolve(&w).await?;
            assert_eq!(mandate_faults(&w).await?, ["web: no note"]);
            let mut faults = Vec::new();
            if answer["owed"] != json!(["web"]) {
                faults.push(format!("the answer shows owed: {}", answer["owed"]));
            }
            w.store.heal();
            let left = if by_repeat {
                dissolve(&w).await?;
                mandate_faults(&w).await?
            } else {
                mandate_faults_after_a_turn(&w).await?
            };
            if !left.is_empty() {
                let who = if by_repeat { "a repeat" } else { "the server" };
                faults.push(format!("{who} does not write it: {left:?}"));
            }
            assert!(faults.is_empty(), "{faults:#?}");
            w.stop().await?;
        }
        Ok(())
    })
    .await;
}

/// The mandate has to keep what the person said and what it still owes, and
/// the list has to show it. On 0.6.2 the outcome is not stored and nothing
/// says that notes are owed.
#[tokio::test(flavor = "multi_thread")]
async fn an_owed_dissolution_keeps_its_outcome_and_shows_in_the_list() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        // The mandate is stored and no note can be written.
        w.store.cut(1, false);
        let _ = dissolve(&w).await;
        let record = w.stored("joint:migrate").await?;
        assert!(!record["dissolved_at"].is_null());
        let mut faults = Vec::new();
        if record["summary"] != OUTCOME {
            faults.push("the record does not hold the outcome".to_owned());
        }
        let shown = listed(&w).await?;
        if shown["owed"] != json!(["ios", "web"]) || shown["summary"] != OUTCOME {
            faults.push(format!("the list shows {shown}"));
        }
        assert!(faults.is_empty(), "{faults:#?}");
        // Once the notes are written the mandate keeps only the outcome.
        w.store.heal();
        assert_eq!(mandate_faults_after_a_turn(&w).await?, [""; 0]);
        let shown = listed(&w).await?;
        assert!(shown["owed"].is_null() && shown["summary"] == OUTCOME);
        w.stop().await
    })
    .await;
}

/// An archived committee takes no new thread, so it refuses the note. The
/// other committee still gets its note, and the mandate says which one did
/// not. The server does not try that note again, also once the committee is
/// open again. The person who repeats the dissolution has it tried once more.
/// On 0.6.2 the refusal is a warning in the server's log and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn a_note_refused_by_an_archived_committee_is_reported() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        w.archive("web", true).await?;
        let answer = dissolve(&w).await?;
        assert_eq!(notes(&w, "ios").await?.len(), 1);
        assert!(notes(&w, "web").await?.is_empty());
        let mut faults = Vec::new();
        for (view, info) in [("answer", answer), ("list", listed(&w).await?)] {
            if info["unrecorded"][0]["committee"] != "web" || !info["owed"].is_null() {
                faults.push(format!("the {view} does not say that web refused: {info}"));
            }
        }
        assert!(faults.is_empty(), "{faults:#?}");
        w.archive("web", false).await?;
        w.turn().await;
        w.restart().await?;
        w.turn().await;
        assert!(notes(&w, "web").await?.is_empty(), "the server tried again");
        let answer = dissolve(&w).await?;
        assert!(answer["unrecorded"].is_null(), "{answer}");
        assert_eq!(mandate_faults(&w).await?, [""; 0]);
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

/// A mandate that runs out gets no note: nobody gave an outcome. A person
/// who dissolves it afterwards gets the notes, dated when they did.
#[tokio::test(flavor = "multi_thread")]
async fn an_expired_mandate_gets_no_note_until_it_is_dissolved() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        open_mandate(&w, json!({ "ttl_secs": 1 })).await?;
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(listed(&w).await?["status"], "expired");
        w.restart().await?;
        w.turn().await;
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

/// A mandate that 0.6.2 dissolved has no outcome and no list of what is
/// owed in its record. It is left as it is: no note is made up for it at a
/// start or when the dissolution is repeated.
#[tokio::test(flavor = "multi_thread")]
async fn a_mandate_dissolved_before_the_upgrade_is_left_as_it_is() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        open_mandate(&w, json!({})).await?;
        let mut record = w.stored("joint:migrate").await?;
        record["dissolved_at"] = json!(Utc::now());
        w.log
            .put_registry("joint:migrate", Some(record.clone()))
            .await?;
        w.restart().await?;
        w.turn().await;
        let info = dissolve(&w).await?;
        assert_eq!(info["status"], "dissolved");
        assert!(info["owed"].is_null() && info["summary"].is_null());
        assert_eq!(w.stored("joint:migrate").await?, record);
        for committee in ["ios", "web"] {
            assert!(notes(&w, committee).await?.is_empty());
        }
        w.stop().await
    })
    .await;
}

// ---- C. The task -----------------------------------------------------------

/// With nothing owed the server reads each kind of record once at its
/// start. After that it reads and writes nothing for them.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_server_reads_and_writes_nothing_for_closings() {
    on_both(async |backing| {
        let mut w = World::open(backing).await?;
        let id = room(&w).await?;
        adjourn(&w, &id).await?;
        open_mandate(&w, json!({})).await?;
        dissolve(&w).await?;
        let scans = |w: &World| (w.store.reads("conference:"), w.store.reads("joint:"));
        let before = scans(&w);
        w.restart().await?;
        until("the server reads what is owed at its start", async || {
            Ok(scans(&w) == (before.0 + 1, before.1 + 1))
        })
        .await?;
        let reads = w.store.reads.lock().unwrap().clone();
        let writes = w.store.writes.load(SeqCst);
        let handed = w.store.appended.lock().unwrap().len();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*w.store.reads.lock().unwrap(), reads);
        assert_eq!(w.store.writes.load(SeqCst), writes);
        assert_eq!(w.store.appended.lock().unwrap().len(), handed);
        w.stop().await
    })
    .await;
}

/// A record is marked before the save that would make it owe something. If
/// that save is not stored, the mark costs the task one read of the record
/// and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn a_mark_whose_save_was_not_stored_costs_one_read() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        let id = room(&w).await?;
        let key = room_key(&id);
        let (reads, writes) = (w.store.reads(&key), w.store.writes.load(SeqCst));
        let handed = w.store.appended.lock().unwrap().len();
        w.store.cut(0, false);
        assert!(adjourn(&w, &id).await.is_err());
        // The call read the room once, and the task once.
        until("the task looks at the room", async || {
            Ok(w.store.reads(&key) == reads + 2)
        })
        .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(w.store.reads(&key), reads + 2);
        assert_eq!(w.store.writes.load(SeqCst), writes + 1);
        assert_eq!(w.store.appended.lock().unwrap().len(), handed);
        assert_eq!(w.stored(&key).await?["state"], "in_session");
        w.stop().await
    })
    .await;
}

/// A call and the task look at the same record. One of them writes: each
/// record is handed to its log once, and the end is stored twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_and_the_task_write_each_record_once() {
    on_both(async |backing| {
        let w = World::open(backing).await?;
        for (close, writes) in [(Close::Adjourn, 7), (Close::LastApproval, 9)] {
            for _ in 0..4 {
                let id = close.ready(&w).await?;
                let before = w.store.writes.load(SeqCst);
                close.call(&w, &id).await?;
                // The task has its look, and one more.
                w.turn().await;
                until("the task looks at the room", async || {
                    Ok(w.store.reads(&room_key(&id)) >= 4)
                })
                .await?;
                assert_eq!(room_faults(&w, &id).await?, [""; 0]);
                assert_eq!(w.store.writes.load(SeqCst) - before, writes, "{close:?}");
            }
        }
        open_mandate(&w, json!({})).await?;
        let before = w.store.writes.load(SeqCst);
        dissolve(&w).await?;
        w.turn().await;
        until("the task looks at the mandate", async || {
            Ok(w.store.reads("joint:migrate") >= 4)
        })
        .await?;
        assert_eq!(w.store.writes.load(SeqCst) - before, 4);
        let appended = w.store.appended.lock().unwrap().clone();
        let once: BTreeSet<_> = appended.iter().collect();
        assert_eq!(once.len(), appended.len(), "a record was handed over twice");
        w.stop().await
    })
    .await;
}

// ---- D. A released version and this one on one SQLite file ------------------

/// One step each, run by `verification/compat/closings.sh` in turn by the
/// two versions on the log that `CLOSINGS_DB` names. The same code runs on
/// both: what differs is the server.
mod versions {
    use super::*;

    async fn world() -> Result<World> {
        let path = std::env::var("CLOSINGS_DB")?;
        let log = storage::connect(&format!("sqlite:{path}")).await?;
        Box::pin(World::on(log, tempfile::tempdir()?)).await
    }

    /// The one room in the log.
    async fn the_room(w: &World) -> Result<ConferenceId> {
        let rooms = w.log.registry("conference:").await?;
        let (key, _) = rooms.first().ok_or("no room")?;
        Ok(ConferenceId::new(key.trim_start_matches("conference:"))?)
    }

    /// The end is stored and the process ends before any record is written.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn leave_an_adjournment_owed() -> Result {
        let w = world().await?;
        let id = cut_after_the_end_is_stored(&w).await?;
        assert!(records(&w, &id).await?.is_empty());
        w.stop().await
    }

    /// The last approval is stored and the process ends before the room is
    /// closed.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn leave_a_room_approved_and_in_session() -> Result {
        let w = world().await?;
        let id = Close::LastApproval.ready(&w).await?;
        w.store.cut(0, true);
        assert!(approve(&w, &id, SEATS[1]).await.is_err());
        let left = ["approved by every seat and still in session"];
        assert_eq!(room_faults(&w, &id).await?, left);
        w.stop().await
    }

    /// A committee refused its record, and the room says so.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn leave_a_room_with_a_refused_record() -> Result {
        let w = world().await?;
        let id = room(&w).await?;
        w.archive("ios", true).await?;
        let answer = adjourn(&w, &id).await?;
        assert_eq!(answer["unrecorded"][0]["committee"], "ios");
        w.stop().await
    }

    /// One committee refused its record and another's log fails, so the room
    /// holds a record set aside and one still owed.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn leave_a_room_with_a_record_refused_and_one_owed() -> Result {
        let w = world().await?;
        let id = room(&w).await?;
        w.archive("ios", true).await?;
        *w.store.down.lock().unwrap() = Some("web".parse()?);
        assert!(adjourn(&w, &id).await.is_err());
        let room = detail(&w, &id).await?;
        assert_eq!(room["unrecorded"][0]["committee"], "ios");
        assert_eq!(room["owed"], json!(["web"]));
        w.stop().await
    }

    /// A repeated adjournment writes the record that is owed. The room is
    /// stored without the record that was set aside, and no committee is
    /// asked for it.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn finish_the_room_and_forget_the_refusal() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        adjourn(&w, &id).await?;
        let record = w.stored(&room_key(&id)).await?;
        assert!(record["refused"].is_null() && record["publications"].is_null());
        assert_eq!(room_faults(&w, &id).await?, ["owed: ios report"]);
        w.stop().await
    }

    /// The room no longer says that a committee refused its record.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn find_the_refusal_forgotten() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        w.turn().await;
        let room = detail(&w, &id).await?;
        assert!(room["owed"].is_null() && room["unrecorded"].is_null());
        assert!(!records(&w, &id).await?.contains_key("ios report"));
        w.stop().await
    }

    /// The server starts, nobody calls, and the room is finished.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn find_the_room_finished() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        assert_eq!(room_faults_soon(&w, &id).await?, [""; 0]);
        let room = detail(&w, &id).await?;
        assert!(room["owed"].is_null() && room["unrecorded"].is_null());
        w.stop().await
    }

    /// The room still says which committee refused its record.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn find_the_refused_record_listed() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        w.turn().await;
        let room = detail(&w, &id).await?;
        assert_eq!(room["unrecorded"][0]["committee"], "ios");
        assert!(room["owed"].is_null());
        assert!(!records(&w, &id).await?.contains_key("ios report"));
        w.stop().await
    }

    /// The room that the other version adjourned reads as adjourned, the
    /// repeat is told so, and the record is left as it was.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn read_a_finished_room_and_change_nothing() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        let record = w.stored(&room_key(&id)).await?;
        assert_eq!(detail(&w, &id).await?["state"], "adjourned");
        assert_eq!(listed_room(&w).await?["state"], "adjourned");
        assert_eq!(adjourn(&w, &id).await.unwrap_err().status(), 409);
        assert_eq!(w.stored(&room_key(&id)).await?, record);
        w.stop().await
    }

    /// A repeated adjournment writes what the other version left owed.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn finish_the_room_by_a_repeat() -> Result {
        let w = world().await?;
        let id = the_room(&w).await?;
        adjourn(&w, &id).await?;
        assert_eq!(room_faults(&w, &id).await?, [""; 0]);
        w.stop().await
    }

    /// The mandate is dissolved and the note for `web` is not written.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn leave_a_dissolution_without_a_note() -> Result {
        let w = world().await?;
        open_mandate(&w, json!({})).await?;
        *w.store.down.lock().unwrap() = Some("web".parse()?);
        dissolve(&w).await?;
        assert_eq!(mandate_faults(&w).await?, ["web: no note"]);
        w.stop().await
    }

    /// The mandate reads as dissolved, whatever its record holds.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn read_the_mandate() -> Result {
        let w = world().await?;
        let record = w.stored("joint:migrate").await?;
        assert_eq!(listed(&w).await?["status"], "dissolved");
        assert_eq!(w.stored("joint:migrate").await?, record);
        w.stop().await
    }

    /// The dissolution is repeated and answered.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn dissolve_again() -> Result {
        let w = world().await?;
        assert_eq!(dissolve(&w).await?["status"], "dissolved");
        w.stop().await
    }

    /// The server starts, nobody calls, and each committee has its note.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn find_the_note_written() -> Result {
        let w = world().await?;
        assert_eq!(mandate_faults_soon(&w).await?, [""; 0]);
        w.stop().await
    }

    /// The server starts and writes no note: the record does not say that
    /// one is owed, nor how the mandate came out.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a step of verification/compat/closings.sh"]
    async fn find_the_note_lost_and_nothing_owed() -> Result {
        let w = world().await?;
        w.turn().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(mandate_faults(&w).await?, ["web: no note"]);
        assert!(w.stored("joint:migrate").await?["owed"].is_null());
        w.stop().await
    }
}
