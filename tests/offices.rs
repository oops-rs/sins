#![cfg(all(feature = "assembly", feature = "log"))]
//! Offices, seats and mandates: who speaks for an office that changed hands,
//! and what a decision relies on when an earlier write is still on its way
//! or two calls come at once. Synthetic identities; every case runs on an
//! in-memory store and on a SQLite one.
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Admin, Administration, Appended, CommitteeId, CommitteeSeatAction,
    ConferenceCreateKey, ConferenceId, DutyPayload, Event, EventId, Kind, MirrorRef, Name,
    NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{
        Cursor, CursorQuery, Heartbeat, OrderStateChange, ProposalAction, PutAgendaRequest,
        PutOrderStateRequest, ResolveProposalRequest, SetAlias, SetCommitteeSeat, StreamQuery,
    },
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::{conference, mandates, orders},
            procedure::invoke,
        },
        procedure::{
            AppendEvent, AssignAlias, GetCursor, ListBotSeats, ListCommitteeAliases, Procedure,
            PutChair, PutCursor, ReadPresence, ReplaceSecretaries, ResolveName, ResolveProposal,
            SendHeartbeat, SetBotSeat, SetSeat, SetSeatPolicy, SetVisibility, Subscribe,
        },
    },
    meta,
    standing_order::StandingOrderRecord,
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use tokio::sync::Notify;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;
type Hits = Box<dyn Fn(&NewEvent) -> bool + Send>;
type Looks = Mutex<Option<usize>>;

/// Forwards to a log. The next event that matches `hold` waits in the store,
/// as with a slow disk, and is stored once told to go on. The committee's
/// writer waits with it, whether or not the caller does.
struct Slow {
    inner: Arc<dyn LogStore>,
    hold: Mutex<Option<Hits>>,
    /// The last event it held.
    written: Mutex<Option<NewEvent>>,
    /// Hold a look at the head of a log, after letting this many pass.
    hold_look: Looks,
    /// The same for a look at the list of committees.
    hold_list: Looks,
    /// Hold the write of this registry entry.
    hold_entry: Mutex<Option<&'static str>>,
    held: Notify,
    go_on: Notify,
}

impl Slow {
    fn hold(&self, hits: impl Fn(&NewEvent) -> bool + Send + 'static) {
        *self.hold.lock().unwrap() = Some(Box::new(hits));
    }
    /// Wait until the store holds that event.
    async fn holds(&self) {
        let held = tokio::time::timeout(Duration::from_secs(10), self.held.notified());
        held.await.expect("no such event came");
    }
    async fn wait(&self) {
        self.held.notify_one();
        self.go_on.notified().await;
    }
    async fn look(&self, hold: &Looks) {
        let last = |left: &mut usize| left.checked_sub(1).map(|n| *left = n).is_none();
        let hit = hold.lock().unwrap().take_if(last);
        if hit.is_some() {
            self.wait().await;
        }
    }
}

#[async_trait]
impl LogStore for Slow {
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
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let hit = self.hold.lock().unwrap().take_if(|hits| hits(&event));
        if hit.is_some() {
            *self.written.lock().unwrap() = Some(event.clone());
            self.wait().await;
        }
        self.inner.append_bound(event, bindings).await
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
        self.look(&self.hold_look).await;
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.look(&self.hold_list).await;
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
    async fn mirror_of_message(&self, p: &str, m: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(p, m).await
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
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.inner.registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        let hit = self.hold_entry.lock().unwrap().take_if(|held| *held == key);
        if hit.is_some() {
            self.wait().await;
        }
        self.inner.put_registry(key, value).await
    }
}

/// Alice is the Speaker and owns the Senate. She runs `aide` and `next`. Bob
/// holds no office and runs `scout`, `ranger` and a coding session.
struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    log: Arc<Slow>,
    _dir: tempfile::TempDir,
}

const AGENTS: [(&str, &str); 5] = [
    ("aide", "alice"),
    ("next", "alice"),
    ("scout", "bob"),
    ("ranger", "bob"),
    (SESSION, "bob"),
];
/// Only a coding session may have an alias.
const SESSION: &str = "claude-b1";

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn seat(name: &str) -> SenatorName {
    name.parse().unwrap()
}

fn from_json<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn event(committee: &str, kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), kind, Address::senator(&seat(from)), body)
}

fn joining(agent: &str, action: CommitteeSeatAction) -> SetCommitteeSeat {
    SetCommitteeSeat {
        id: EventId::new(),
        senator: seat(agent),
        action,
        acted_by: None,
        duty: None,
        keep_alias: false,
    }
}

impl World {
    async fn new(sqlite: bool) -> Result<Self> {
        Self::with(sqlite, None).await
    }

    /// `open`, `ios` and `web` exist and nobody is seated there. The server may run a
    /// `built_in` session.
    async fn with(sqlite: bool, built_in: Option<SenatorName>) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let inner = if sqlite {
            storage::connect(&format!("sqlite:{}", dir.path().join("log.db").display())).await?
        } else {
            Arc::new(MemoryStore::new())
        };
        let log = Arc::new(Slow {
            inner,
            hold: Mutex::default(),
            written: Mutex::default(),
            held: Notify::new(),
            go_on: Notify::new(),
            hold_look: Mutex::default(),
            hold_list: Mutex::default(),
            hold_entry: Mutex::default(),
        });
        let people = [name("alice"), name("bob")];
        let agents = AGENTS.map(|(agent, owner)| SeatedAgent::new(seat(agent), name(owner)));
        let roster = RosterConfig {
            principals: people.clone().map(Principal::new).into(),
            agents: agents.into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let tokens = people
            .iter()
            .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")));
        let mut config = ServerConfig::new(roster, tokens.collect());
        config.owners = vec![name("alice")];
        let launched = assembly::launch(
            Server::builder(config, log.clone()).built_in_session(built_in),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        let (host, admin) = Box::pin(launched).await?;
        let w = Self {
            host,
            admin,
            log,
            _dir: dir,
        };
        for committee in ["open", "ios", "web"] {
            w.say(event(committee, Kind::Note, "alice", "hello"))
                .await?;
        }
        Ok(w)
    }

    fn who(&self, person: &str) -> host::ops::Person {
        let id = &self.host.managed[&name(person)];
        id.identify(&self.host.requests).unwrap()
    }

    /// Alice at her own machine.
    fn local(&self) -> host::ops::Person {
        let local = self.host.local.as_ref().unwrap();
        local.identify(&self.host.requests).unwrap()
    }

    fn ctx(&self) -> host::ops::Context {
        self.host.requests.clone()
    }

    async fn call<P: Procedure>(&self, person: &str, what: P) -> Reply<P::Output> {
        let who = self.who(person);
        Box::pin(invoke(&self.host.requests, &who, None, what)).await
    }

    /// Append `event` as whoever runs its sender.
    async fn say(&self, event: NewEvent) -> Reply<Event> {
        let from = event.from.as_senator().unwrap().to_string();
        let owner = AGENTS.iter().find(|(agent, _)| *agent == from);
        let person = owner.map_or(from.as_str(), |(_, owner)| owner);
        Ok(self.call(person, AppendEvent(event)).await?.event)
    }

    async fn events(&self, committee: &str) -> Result<Vec<Event>> {
        Ok(self.log.read(&at(committee), Seq::ZERO, 500).await?)
    }

    async fn chair(&self, committee: &str, agent: &str) -> Reply<()> {
        let put = PutChair {
            committee: at(committee),
            senator: seat(agent),
            acted_by: None,
        };
        self.call("alice", put).await?;
        Ok(())
    }

    async fn policy(&self, committee: &str, policy: Value) -> Reply<()> {
        let change = from_json(json!({"id": EventId::new(), "policy": policy}));
        let change = SetSeatPolicy(at(committee), change);
        self.call("alice", change).await?;
        Ok(())
    }

    async fn beat(&self, committee: &str, agent: &str, owner: &str) -> Reply<()> {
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
        self.call(owner, SendHeartbeat(at(committee), beat)).await
    }

    async fn stop(self) -> Result {
        Ok(self.host.runtime.shutdown().await?)
    }
}

/// Two calls came at once and the store got the other one's write first.
/// Nothing decides which, so the case starts again.
#[derive(Debug, thiserror::Error)]
#[error("the second call was first")]
struct WrongWayRound;

async fn on_one(sqlite: bool, case: &impl AsyncFn(World) -> Result) -> Result {
    for _ in 0..50 {
        let world = World::new(sqlite).await?;
        // The cases are deep: keep them off the test thread's stack.
        let case = AssertUnwindSafe(Box::pin(case(world))).catch_unwind();
        // A minute of it can pass on a stopped clock.
        match tokio::time::timeout(Duration::from_secs(120), case).await {
            Ok(Ok(Err(error))) if error.is::<WrongWayRound>() => {}
            Ok(Ok(done)) => return done,
            Err(_) => return Err("does not end".into()),
            Ok(Err(_)) => return Err("panicked, see above".into()),
        }
    }
    Err(WrongWayRound.into())
}

/// Run `case` on both kinds of store.
async fn on_both(case: impl AsyncFn(World) -> Result) {
    let mut failed = Vec::new();
    for sqlite in [false, true] {
        if let Err(error) = on_one(sqlite, &case).await {
            failed.push(format!("sqlite={sqlite}: {error}"));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[derive(Clone, Copy, PartialEq)]
enum First {
    /// The first call's caller goes away.
    Leaves,
    /// The first call gives up after 30 s.
    TimesOut,
}

/// The write of `first` is held by the store when its call ends. `second`
/// came with it, so it may be past some checks by then, and `with` tells the
/// write of the first, or it comes right after (`None`). The write is stored
/// once `second` has had time to go wrong.
async fn overtaken<A, B>(
    w: &World,
    ends: First,
    with: Option<fn(&NewEvent) -> bool>,
    first: impl Future<Output = A>,
    second: impl Future<Output = B>,
) -> Result<B> {
    let (mut first, mut second) = (Box::pin(first), Box::pin(second));
    tokio::select! {
        biased;
        _ = &mut first => panic!("the first call was answered"),
        _ = &mut second, if with.is_some() => panic!("the second call was answered"),
        () = w.log.holds() => {}
    }
    let written = w.log.written.lock().unwrap().take().unwrap();
    if with.is_some_and(|firsts| !firsts(&written)) {
        w.log.go_on.notify_one();
        return Err(WrongWayRound.into());
    }
    if ends == First::TimesOut {
        tokio::time::pause();
        tokio::select! {
            _ = &mut first => {}
            _ = &mut second, if with.is_some() => panic!("the second call was answered"),
        }
        tokio::time::resume();
    }
    drop(first);
    let early = tokio::time::timeout(Duration::from_millis(100), &mut second).await;
    w.log.go_on.notify_one();
    Ok(match early {
        Ok(answer) => answer,
        Err(_) => second.await,
    })
}

/// Run `second` while `first` is held at one of its looks at the store, or
/// after it if it looks less often.
async fn between_looks<A, B>(
    w: &World,
    hold: &Looks,
    looks: usize,
    first: impl Future<Output = A>,
    second: impl Future<Output = B>,
) -> (A, B) {
    *hold.lock().unwrap() = Some(looks);
    let (mut first, mut second) = (Box::pin(first), Box::pin(second));
    let done = tokio::select! {
        biased;
        done = &mut first => Some(done),
        () = w.log.holds() => None,
    };
    if let Some(done) = done {
        *hold.lock().unwrap() = None;
        return (done, second.await);
    }
    let early = tokio::time::timeout(Duration::from_millis(30), &mut second).await;
    w.log.go_on.notify_one();
    match early {
        Ok(second) => (first.await, second),
        Err(_) => tokio::join!(first, second),
    }
}

// ---- conferences: the seat of an office ------------------------------------

impl World {
    /// A room in session that Alice convened for `open`.
    async fn room(&self, seats: &[&str]) -> Reply<ConferenceId> {
        let id = self.convene(seats).await?;
        let start = conference::start(self.ctx(), self.who("alice"), Ok(id.to_string()));
        Box::pin(start).await?;
        Ok(id)
    }

    async fn convene(&self, seats: &[&str]) -> Reply<ConferenceId> {
        let ask = Ok(from_json(ask(seats)));
        let made = conference::create(self.ctx(), self.who("alice"), None, ask);
        Ok(Box::pin(made).await?.id)
    }

    async fn rsvp(&self, who: &str, id: &ConferenceId, action: Value) -> Reply<()> {
        let action = Ok(from_json(action));
        let done = conference::rsvp(self.ctx(), self.who(who), Ok(id.to_string()), action);
        Box::pin(done).await?;
        Ok(())
    }

    async fn attend(&self, who: &str, id: &ConferenceId, seat: &str, as_: &str) -> Reply<()> {
        let attend = json!({"action": "attend", "target": seat, "participant": as_});
        self.rsvp(who, id, attend).await
    }

    /// Approve for `seat` and return the room's state.
    async fn approve(&self, who: &str, id: &ConferenceId, seat: &str, as_: &str) -> Reply<Value> {
        let approve = from_json(json!({"stance": "approve", "target": seat, "from": as_}));
        let done = conference::signoff(self.ctx(), self.who(who), Ok(id.to_string()), Ok(approve));
        let room = serde_json::to_value(Box::pin(done).await?).unwrap();
        Ok(room["state"].clone())
    }

    /// The decision the room left in `open`.
    async fn decided(&self, id: &ConferenceId) -> Result<Option<String>> {
        let decided = |e: &Event| {
            e.kind == Kind::Decision && e.meta.get(meta::CONFERENCE_ID) == Some(&json!(id))
        };
        let events = self.events("open").await?;
        Ok(events.into_iter().find(decided).map(|e| e.body))
    }
}

fn ask(seats: &[&str]) -> Value {
    let seats: Vec<_> = seats.iter().map(|seat| json!({"target": seat})).collect();
    json!({"topic": "Plan", "origin": "open", "seats": seats})
}

const CHAIR: &str = "open::chair";
const SCOUT: &str = "senator::scout";

fn status(refused: Reply<impl Sized>) -> Option<u16> {
    refused.err().map(|failure| failure.status())
}

#[tokio::test]
async fn a_former_chair_does_not_sign_for_the_office() {
    on_both(async |w| {
        for unseated in [false, true] {
            w.chair("open", "scout").await?;
            let id = w.room(&[CHAIR]).await?;
            w.attend("bob", &id, CHAIR, SCOUT).await?;
            w.chair("open", "aide").await?;
            if unseated {
                let leave = joining("scout", CommitteeSeatAction::Unseat);
                w.call("bob", SetSeat(at("open"), leave)).await?;
            }
            let signed = w.approve("bob", &id, CHAIR, SCOUT).await;
            assert_eq!(status(signed), Some(403), "unseated: {unseated}");
            assert_eq!(w.decided(&id).await?, None);

            // The seat is the new chair's to take, and to sign for.
            w.attend("alice", &id, CHAIR, "senator::aide").await?;
            let state = w.approve("alice", &id, CHAIR, "senator::aide").await?;
            assert_eq!(state, "adjourned");
            let decided = w.decided(&id).await?.unwrap();
            assert!(decided.contains("senator::aide"), "{decided}");
            // Only now does the room itself refuse, whoever asks.
            let late = w.approve("alice", &id, CHAIR, "senator::aide").await;
            assert_eq!(status(late), Some(409));
        }
        w.stop().await
    })
    .await;
}

/// It neither sends somebody else to the seat nor sits down again.
#[tokio::test]
async fn a_former_chair_does_not_hand_on_the_seat() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        let id = w.room(&[CHAIR]).await?;
        w.attend("bob", &id, CHAIR, SCOUT).await?;
        w.chair("open", "aide").await?;
        for target in [json!(CHAIR), Value::Null] {
            let give =
                json!({"action": "delegate", "target": target, "senator": "senator::ranger"});
            assert_eq!(status(w.rsvp("bob", &id, give).await), Some(403));
            let sit = json!({"action": "attend", "target": target, "participant": SCOUT});
            assert_eq!(status(w.rsvp("bob", &id, sit).await), Some(403));
        }
        let signed = w.approve("bob", &id, CHAIR, "senator::ranger").await;
        assert_eq!(status(signed), Some(403));
        assert_eq!(w.decided(&id).await?, None);
        w.stop().await
    })
    .await;
}

/// A seat in the former chair's own name is not the office's.
#[tokio::test]
async fn a_former_chair_keeps_a_seat_of_its_own() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        let id = w.room(&[CHAIR, SCOUT]).await?;
        w.attend("bob", &id, CHAIR, SCOUT).await?;
        w.chair("open", "aide").await?;
        // Neither call names a seat. Only one is still Bob's.
        w.rsvp(
            "bob",
            &id,
            json!({"action": "attend", "participant": SCOUT}),
        )
        .await?;
        let approve = Ok(from_json(json!({"stance": "approve", "from": SCOUT})));
        let done = conference::signoff(w.ctx(), w.who("bob"), Ok(id.to_string()), approve);
        let room = serde_json::to_value(Box::pin(done).await?)?;
        assert_eq!(room["state"], "in_session");
        assert_eq!(room["signoffs"][0]["current"], Value::Null, "{room}");
        assert_eq!(room["signoffs"][1]["current"]["stance"], "approve");
        w.stop().await
    })
    .await;
}

/// The person who runs the chair may sit in person or send another of their
/// agents, also after the office passed between two of them.
#[tokio::test]
async fn the_chairs_person_signs_for_the_office() {
    on_both(async |w| {
        for (sits, delegated, successor) in [
            (SCOUT, false, None),
            ("senator::bob", false, None),
            ("senator::ranger", false, None),
            ("senator::ranger", true, None),
            (SCOUT, false, Some("ranger")),
        ] {
            w.chair("open", "scout").await?;
            let id = w.room(&[CHAIR]).await?;
            if delegated {
                let give = json!({"action": "delegate", "target": CHAIR, "senator": sits});
                w.rsvp("bob", &id, give).await?;
            } else {
                w.attend("bob", &id, CHAIR, sits).await?;
            }
            if let Some(successor) = successor {
                w.chair("open", successor).await?;
            }
            let state = w.approve("bob", &id, CHAIR, sits).await?;
            assert_eq!(state, "adjourned", "{sits} {successor:?}");
        }
        w.stop().await
    })
    .await;
}

/// What the chair approved in office stands when the office changes hands
/// before the other seats have answered.
#[tokio::test]
async fn an_approval_given_in_office_stands() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        let id = w.room(&[CHAIR, "senator::next"]).await?;
        w.attend("bob", &id, CHAIR, SCOUT).await?;
        w.approve("bob", &id, CHAIR, SCOUT).await?;
        w.chair("open", "aide").await?;
        // Nor can it be taken back any more.
        let concern = json!({"stance": "concern", "note": "no", "target": CHAIR, "from": SCOUT});
        let concern = Ok(from_json(concern));
        let done = conference::signoff(w.ctx(), w.who("bob"), Ok(id.to_string()), concern);
        assert_eq!(status(Box::pin(done).await), Some(403));

        w.attend("alice", &id, "senator::next", "senator::next")
            .await?;
        let state = w
            .approve("alice", &id, "senator::next", "senator::next")
            .await?;
        assert_eq!(state, "adjourned");
        let decided = w.decided(&id).await?.unwrap();
        assert!(decided.contains(SCOUT), "{decided}");
        // The seat was his to the end, and now the room itself refuses.
        assert_eq!(status(w.approve("bob", &id, CHAIR, SCOUT).await), Some(409));
        assert_eq!(status(w.attend("bob", &id, CHAIR, SCOUT).await), Some(409));
        w.stop().await
    })
    .await;
}

/// Unless the new chair's person takes the seat first.
#[tokio::test]
async fn a_new_chair_who_sits_down_signs_again() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        let id = w.room(&[CHAIR, "senator::next"]).await?;
        w.attend("bob", &id, CHAIR, SCOUT).await?;
        w.approve("bob", &id, CHAIR, SCOUT).await?;
        w.chair("open", "aide").await?;
        w.attend("alice", &id, CHAIR, "senator::aide").await?;
        let next = "senator::next";
        w.attend("alice", &id, next, next).await?;
        assert_eq!(w.approve("alice", &id, next, next).await?, "in_session");
        let state = w.approve("alice", &id, CHAIR, "senator::aide").await?;
        assert_eq!(state, "adjourned");
        w.stop().await
    })
    .await;
}

/// A committee that became private does not tell who chairs it now.
#[tokio::test]
async fn a_former_chair_is_not_told_who_chairs_a_private_committee() {
    on_both(async |w| {
        w.chair("ios", "scout").await?;
        let id = w.room(&["ios::chair"]).await?;
        w.attend("bob", &id, "ios::chair", SCOUT).await?;
        let hide = json!({"private": true, "id": EventId::new()});
        w.call("alice", SetVisibility(at("ios"), from_json(hide)))
            .await?;
        w.chair("ios", "aide").await?;
        let attend = json!({"action": "attend", "target": "ios::chair"});
        let refused = w.rsvp("bob", &id, attend).await.unwrap_err();
        assert_eq!(refused.status(), 403);
        assert!(!format!("{refused:?}").contains("aide"), "{refused:?}");
        w.stop().await
    })
    .await;
}

/// Nor when the office changes hands during the call.
#[tokio::test]
async fn a_chair_who_leaves_office_during_a_call_is_not_told_who_follows() {
    on_both(async |w| {
        w.chair("ios", "scout").await?;
        let id = w.room(&["ios::chair"]).await?;
        w.attend("bob", &id, "ios::chair", SCOUT).await?;
        let hide = json!({"private": true, "members": ["bob"], "id": EventId::new()});
        w.call("alice", SetVisibility(at("ios"), from_json(hide)))
            .await?;
        let mut refusals = 0;
        for looks in 0..6 {
            w.chair("ios", "scout").await?;
            let attend = json!({"action": "attend", "target": "ios::chair"});
            let attend = w.rsvp("bob", &id, attend);
            let (sat, changed) =
                between_looks(&w, &w.log.hold_list, looks, attend, w.chair("ios", "aide")).await;
            changed?;
            if let Err(refused) = sat {
                assert_eq!(refused.status(), 403);
                assert!(
                    !format!("{refused:?}").contains("aide"),
                    "{looks}: {refused:?}"
                );
                refusals += 1;
            }
        }
        assert!(refusals > 0, "the chair never changed in time");
        w.stop().await
    })
    .await;
}

/// The reminder of an overdue seat goes to whoever can sign for it now, and
/// to each of them once.
#[tokio::test]
async fn an_overdue_office_is_reminded_of_through_its_holder() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        let late = json!({"topic": "Plan", "origin": "open", "sla_secs": 0,
            "seats": [{"target": CHAIR}, {"target": "senator::next"}]});
        let late = conference::create(w.ctx(), w.who("alice"), None, Ok(from_json(late)));
        let id = Box::pin(late).await?.id;
        let mut told: Vec<Address> = Vec::new();
        let mut remind = async |now: &str| -> Result {
            for _ in 0..2 {
                let from = Ok(from_json(json!({"from": "senator::alice"})));
                let ask = conference::escalate(w.ctx(), w.who("alice"), Ok(id.to_string()), from);
                Box::pin(ask).await?;
            }
            told.push(now.parse()?);
            let mut sent = w.events("open").await?;
            sent.retain(|e| e.body.contains(&format!("({CHAIR})")) && e.body.contains("overdue"));
            let to: Vec<_> = sent.into_iter().flat_map(|e| e.to).collect();
            assert_eq!(to, told);
            Ok(())
        };
        // Nobody sits there yet.
        remind(SCOUT).await?;
        // The chair's person sent another agent of theirs, who can sign.
        w.attend("bob", &id, CHAIR, "senator::ranger").await?;
        remind("senator::ranger").await?;
        w.chair("open", "aide").await?;
        remind("senator::aide").await?;
        // With no chair set, the office falls to who opened the committee.
        let leave = joining("aide", CommitteeSeatAction::Unseat);
        w.call("alice", SetSeat(at("open"), leave)).await?;
        remind("senator::alice").await?;
        // The other seat is nobody's office and was reminded of once.
        let mut other = w.events("open").await?;
        other.retain(|e| e.body.contains("(senator::next)") && e.body.contains("overdue"));
        assert_eq!(other.len(), 1);
        w.stop().await
    })
    .await;
}

/// Until the new chair's person sits down, the former chair's takes part
/// like anybody in the room: they read, post and may close it.
#[tokio::test]
async fn a_former_chair_takes_part_until_the_seat_is_taken() {
    on_both(async |w| {
        for taken in [false, true] {
            w.chair("open", "scout").await?;
            let id = w.room(&[CHAIR]).await?;
            w.attend("bob", &id, CHAIR, SCOUT).await?;
            w.chair("open", "aide").await?;
            if taken {
                w.attend("alice", &id, CHAIR, "senator::aide").await?;
            }
            let expected = taken.then_some(403);
            let room = || Ok(id.to_string());
            let post = Ok(from_json(json!({"from": SCOUT, "body": "One more thing."})));
            let post = conference::post_event(w.ctx(), w.who("bob"), room(), post);
            assert_eq!(status(Box::pin(post).await), expected);
            let close = Ok(from_json(json!({"from": SCOUT, "summary": "Enough."})));
            let close = conference::adjourn(w.ctx(), w.who("bob"), room(), close);
            assert_eq!(status(Box::pin(close).await), expected);
            assert_eq!(w.decided(&id).await?, None);
        }
        w.stop().await
    })
    .await;
}

#[tokio::test]
async fn a_seat_in_another_senate_is_refused() {
    on_both(async |w| {
        w.chair("open", "scout").await?;
        for seat in [
            "/elsewhere::open::chair",
            "/elsewhere::open::senator::scout",
        ] {
            assert_eq!(status(w.convene(&[seat]).await), Some(400), "{seat}");
            let key = ConferenceCreateKey::new("key")?;
            let ask = from_json(ask(&[seat]));
            let made = conference::create_by_key(w.ctx(), w.who("alice"), None, key, ask);
            assert_eq!(status(Box::pin(made).await), Some(400), "{seat}");
        }
        assert!(w.log.registry("conference:").await?.is_empty());

        // This Senate may be named in full.
        let ask = ResolveName(sins::api::ResolveQuery {
            name: CHAIR.parse()?,
            committee: Some(at("open")),
        });
        let found = serde_json::to_value(w.call("alice", ask).await?)?;
        let full = found["locator"].as_str().unwrap();
        assert!(full.ends_with("::open::chair") && full.len() > "::open::chair".len());
        w.convene(&[full]).await?;
        w.stop().await
    })
    .await;
}

/// The turn does not pass to a local agent whose namesake was meant.
#[tokio::test]
async fn a_mention_of_somebody_in_another_senate_is_not_of_a_local_one() {
    on_both(async |w| {
        let id = w.room(&[SCOUT, "senator::next"]).await?;
        w.attend("bob", &id, SCOUT, SCOUT).await?;
        w.attend("alice", &id, "senator::next", "senator::next")
            .await?;
        for (body, theirs) in [
            ("Ask [/elsewhere::open::senator::scout].", false),
            ("Ask [open::senator::scout].", true),
        ] {
            let post = Ok(from_json(json!({"from": "senator::alice", "body": body})));
            let post = conference::post_event(w.ctx(), w.who("alice"), Ok(id.to_string()), post);
            let addressed = Box::pin(post).await?.floor.addressed;
            assert_eq!(addressed.contains(&SCOUT.parse()?), theirs, "{body}");
        }
        w.stop().await
    })
    .await;
}

/// The built-in session works at the desk of the Speaker and writes in process. Not
/// even the person who runs it acts for the office under its name.
#[tokio::test]
async fn nobody_acts_as_the_built_in_session() -> Result {
    for sqlite in [false, true] {
        let w = World::with(sqlite, Some(seat("desk"))).await?;
        let set = |of: &str, agent: &str, by: &str| {
            let set = json!({"secretaries": [agent], "acted_by": by});
            ReplaceSecretaries(seat(of), from_json(set))
        };
        w.call("alice", set("alice", "desk", "alice")).await?;
        for (by, may) in [("desk", false), ("alice", true)] {
            let word = NewEvent::new(at("ios"), Kind::Note, Address::Speaker, "hello");
            let word = word.with_meta(meta::ACTED_BY, by.into());
            let put = PutChair {
                committee: at("ios"),
                senator: seat("next"),
                acted_by: Some(seat(by)),
            };
            let mut named = alias("ios", "helper");
            named.1.acted_by = Some(seat(by));
            let mut seated = joining("scout", CommitteeSeatAction::Join);
            seated.acted_by = Some(seat(by));
            // These agents are Bob's.
            let calls = [
                (
                    "a message",
                    status(w.call("alice", AppendEvent(word)).await),
                ),
                ("a chair", status(w.call("alice", put).await)),
                (
                    "a secretary",
                    status(w.call("alice", set("ranger", "scout", by)).await),
                ),
                ("an alias", status(w.call("alice", named).await)),
                (
                    "a seat",
                    status(w.call("alice", SetSeat(at("ios"), seated)).await),
                ),
            ];
            for (what, status) in calls {
                assert_eq!(status, (!may).then_some(403), "{what} by {by}");
            }
        }
        w.stop().await?;
    }
    Ok(())
}

/// The first word of an agent shows its seat. No second event says that it is there.
#[tokio::test]
async fn an_agent_that_has_spoken_is_seated() {
    on_both(async |w| {
        w.say(event("ios", Kind::Note, "aide", "hello")).await?;
        let before = w.events("ios").await?;
        w.beat("ios", "aide", "alice").await?;
        w.beat("ios", "next", "alice").await?;
        assert_eq!(w.events("ios").await?, before);
        w.stop().await
    })
    .await;
}

// ---- names and seats on a committee ----------------------------------------

fn bot(id: &str, alias: &str) -> SetBotSeat {
    let change = json!({
        "change": {"action": "register", "platform": "feishu", "bot_id": id,
            "alias": alias, "duty": "answers questions", "registered_by": "alice"},
        "id": EventId::new(),
    });
    SetBotSeat(at("open"), from_json(change))
}

fn alias(committee: &str, alias: &str) -> AssignAlias {
    let request = SetAlias {
        alias: seat(alias),
        initial: false,
        committee: Some(at(committee)),
        acted_by: None,
    };
    AssignAlias(seat(SESSION), request)
}

/// The other order is refused too: a bot may not take an alias an agent has.
#[tokio::test]
async fn an_agent_does_not_take_a_seated_bots_alias() {
    on_both(async |w| {
        w.call("bob", alias("open", "first")).await?;
        assert!(w.call("alice", bot("b1", "first")).await.is_err());
        w.call("alice", bot("b2", "helper")).await?;
        assert!(w.call("bob", alias("open", "helper")).await.is_err());
        // The bot's person can still renew its seat under that name.
        w.call("alice", bot("b2", "helper")).await?;
        // The name is the bot's on its own committee only, and until it
        // leaves.
        w.call("bob", alias("ios", "helper")).await?;
        let leave = json!({
            "change": {"action": "unseat", "platform": "feishu", "bot_id": "b2", "by": "alice"},
            "id": EventId::new(),
        });
        w.call("alice", SetBotSeat(at("open"), from_json(leave)))
            .await?;
        w.call("bob", alias("open", "helper")).await?;
        w.stop().await
    })
    .await;
}

/// Nor does the server give it to a session that has no name yet.
#[tokio::test]
async fn a_default_name_is_not_a_seated_bots() {
    on_both(async |w| {
        w.call("alice", bot("b1", "helper")).await?;
        w.policy("open", json!({"default_alias_template": "helper"}))
            .await?;
        w.beat("open", SESSION, "bob").await?;
        let aliases = w.call("bob", ListCommitteeAliases).await?;
        let given = aliases.alias_of(&at("open"), &seat(SESSION));
        assert_eq!(given, Some(&seat("helper-2")));
        w.stop().await
    })
    .await;
}

/// A committee that is slow while it gives a default name does not hold up
/// the names of all the others.
#[tokio::test]
async fn names_are_read_while_a_default_name_is_chosen() {
    for looks in 0..8 {
        on_both(async |w| {
            w.policy("open", json!({"default_alias_template": "helper"}))
                .await?;
            *w.log.hold_look.lock().unwrap() = Some(looks);
            let mut beat = Box::pin(w.beat("open", SESSION, "bob"));
            let held = tokio::select! {
                biased;
                done = &mut beat => { done?; false }
                () = w.log.holds() => true,
            };
            if held {
                let read = w.call("bob", ListCommitteeAliases);
                let read = tokio::time::timeout(Duration::from_secs(5), read).await;
                w.log.go_on.notify_one();
                beat.await?;
                read.map_err(|_| format!("waits at look {looks}"))??;
            } else {
                drop(beat);
                *w.log.hold_look.lock().unwrap() = None;
            }
            let aliases = w.call("bob", ListCommitteeAliases).await?;
            let given = aliases.alias_of(&at("open"), &seat(SESSION));
            assert_eq!(given, Some(&seat("helper")));
            w.stop().await
        })
        .await;
    }
}

/// Bob owned the committee when he called, and no longer when his turn came.
#[tokio::test]
async fn an_owner_removed_while_waiting_registers_no_bot() {
    on_both(async |w| {
        w.policy("open", json!({"owners": ["bob"]})).await?;
        // An agent is being given a name there.
        *w.log.hold_entry.lock().unwrap() = Some("committee-aliases");
        let mut named = Box::pin(w.call("bob", alias("open", "first")));
        let mut register = Box::pin(w.call("bob", bot("b1", "helper")));
        tokio::select! {
            biased;
            _ = &mut named => panic!("answered"),
            () = w.log.holds() => {}
        }
        let early = tokio::time::timeout(Duration::from_millis(100), &mut register).await;
        assert!(early.is_err(), "it did not wait");
        w.policy("open", json!({"owners": ["alice"]})).await?;
        w.log.go_on.notify_one();
        let (named, registered) = tokio::join!(named, register);
        named?;
        assert!(registered.is_err(), "the bot was registered");
        assert!(
            w.call("alice", ListBotSeats(at("open")))
                .await?
                .seats
                .is_empty()
        );

        // An owner in office may.
        w.policy("open", json!({"owners": ["bob"]})).await?;
        w.call("bob", bot("b1", "helper")).await?;
        w.stop().await
    })
    .await;
}

#[tokio::test]
async fn bots_registered_at_once_share_no_name_and_no_place() {
    on_both(async |w| {
        w.policy("open", json!({"max_seats_per_owner": 2})).await?;
        let seats = async || -> Result<usize> {
            Ok(w.call("alice", ListBotSeats(at("open"))).await?.seats.len())
        };
        let twins = [bot("t1", "twin"), bot("t2", "twin")];
        futures::future::join_all(twins.map(|bot| w.call("alice", bot))).await;
        assert_eq!(seats().await?, 1, "one name for two");
        let more = [1, 2, 3].map(|n| bot(&format!("m{n}"), &format!("more-{n}")));
        futures::future::join_all(more.map(|bot| w.call("alice", bot))).await;
        assert_eq!(seats().await?, 2, "over the limit");
        w.stop().await
    })
    .await;
}

#[tokio::test]
async fn an_agent_and_a_bot_do_not_get_one_name_at_once() {
    on_both(async |w| {
        for looks in 0..8 {
            let name = format!("name-{looks}");
            let register = w.call("alice", bot(&name, &name));
            let take = w.call("bob", alias("open", &name));
            let (bot, agent) = between_looks(&w, &w.log.hold_look, looks, register, take).await;
            assert!(bot.is_ok() != agent.is_ok(), "{looks}: {bot:?} {agent:?}");
        }
        w.stop().await
    })
    .await;
}

/// An agent takes a name while a bot's registration under it is stored.
#[tokio::test]
async fn a_bot_whose_caller_left_keeps_its_name() {
    on_both(async |w| {
        w.log.hold(|e| e.meta.contains_key(meta::EXTERNAL_BOT_SEAT));
        let register = w.call("alice", bot("b1", "helper"));
        let taken = overtaken(
            &w,
            First::Leaves,
            None,
            register,
            w.call("bob", alias("open", "helper")),
        )
        .await?;
        assert!(taken.is_err(), "the bot has that name");
        w.stop().await
    })
    .await;
}

#[derive(Clone, Copy, Debug)]
enum Way {
    Join,
    Heartbeat,
    Stream,
    ReadCursor,
    PutCursor,
}

impl World {
    /// Bob's `agent` takes a seat on `ios`.
    async fn take(&self, way: Way, agent: &str) -> Reply<()> {
        let ios = at("ios");
        let whose = CursorQuery {
            senator: Some(seat(agent)),
            peek: false,
        };
        match way {
            Way::Join => {
                let join = joining(agent, CommitteeSeatAction::Join);
                self.call("bob", SetSeat(ios, join)).await?;
            }
            Way::Heartbeat => self.beat("ios", agent, "bob").await?,
            Way::Stream => {
                let query = StreamQuery {
                    after: Seq::ZERO,
                    senator: Some(seat(agent)),
                };
                self.call("bob", Subscribe(ios, query, false)).await?;
            }
            Way::ReadCursor => {
                let get = GetCursor {
                    committee: ios,
                    name: "inbox".into(),
                    query: whose,
                };
                self.call("bob", get).await?;
            }
            Way::PutCursor => {
                let put = PutCursor {
                    committee: ios,
                    name: "inbox".into(),
                    senator: whose.senator,
                    cursor: Cursor { seq: Seq::ZERO },
                };
                self.call("bob", put).await?;
            }
        }
        Ok(())
    }
}

/// Bob could read the committee when he called, and no longer when his turn
/// came: another change of a seat or a name was stored first.
#[tokio::test]
async fn who_may_no_longer_read_a_committee_takes_nothing_there() {
    async fn late(w: &World, held: &str, call: impl Future<Output = Reply<()>>) -> Result {
        *w.log.hold_entry.lock().unwrap() = Some("committee-aliases");
        let mut named = Box::pin(w.call("bob", alias(held, "first")));
        let mut call = Box::pin(call);
        tokio::select! {
            biased;
            _ = &mut named => panic!("answered"),
            () = w.log.holds() => {}
        }
        let early = tokio::time::timeout(Duration::from_millis(100), &mut call).await;
        assert!(early.is_err(), "it did not wait: {early:?}");
        let hide = from_json(json!({"private": true, "members": [], "id": EventId::new()}));
        w.call("alice", SetVisibility(at("ios"), hide)).await?;
        w.log.go_on.notify_one();
        let (named, late) = tokio::join!(named, call);
        named?;
        let late = late.expect_err("it was taken");
        let why = late.to_string();
        assert!(why.ends_with("unknown committee ios"), "{why}");
        assert_eq!(status(Err::<(), _>(late)), Some(404), "{why}");
        Ok(())
    }
    for way in [
        Way::Join,
        Way::Heartbeat,
        Way::Stream,
        Way::ReadCursor,
        Way::PutCursor,
    ] {
        on_both(async |w| {
            late(&w, "ios", w.take(way, "scout"))
                .await
                .map_err(|e| format!("{way:?}: {e}"))?;
            w.stop().await
        })
        .await;
    }
    on_both(async |w| {
        let duty = json!({"senator": "scout", "duty": "reviews"});
        let duty = event("ios", Kind::Note, "scout", "mine").with_meta(meta::DUTY, duty);
        late(&w, "ios", async { w.say(duty).await.map(|_| ()) }).await?;
        w.stop().await
    })
    .await;
    // Names wait for each other on every committee.
    on_both(async |w| {
        let name = async { w.call("bob", alias("ios", "second")).await.map(|_| ()) };
        late(&w, "web", name).await?;
        w.stop().await
    })
    .await;
}

#[tokio::test]
async fn an_owners_agents_take_one_place_at_once() {
    for way in [
        Way::Join,
        Way::Heartbeat,
        Way::Stream,
        Way::ReadCursor,
        Way::PutCursor,
    ] {
        on_both(async |w| {
            w.policy("ios", json!({"max_seats_per_owner": 1})).await?;
            let (one, two) = tokio::join!(w.take(way, "scout"), w.take(way, "ranger"));
            assert!(one.is_ok() != two.is_ok(), "{way:?}: {one:?} {two:?}");
            // The one that is seated comes back, the other does not get in.
            let (seated, other) = match one {
                Ok(()) => ("scout", "ranger"),
                Err(_) => ("ranger", "scout"),
            };
            w.take(way, seated).await?;
            assert_eq!(status(w.take(way, other).await), Some(409), "{way:?}");
            // Alice's agents have a place of their own.
            w.beat("ios", "next", "alice").await?;
            w.stop().await
        })
        .await;
    }
}

/// A stream looks at the log once more before it is attached.
#[tokio::test]
async fn nobody_gets_in_while_a_stream_is_opened() {
    for looks in 0..8 {
        on_both(async |w| {
            w.policy("ios", json!({"max_seats_per_owner": 1})).await?;
            let (one, two) = (w.take(Way::Stream, "scout"), w.take(Way::Stream, "ranger"));
            let (one, two) = between_looks(&w, &w.log.hold_look, looks, one, two).await;
            assert!(one.is_ok() != two.is_ok(), "{looks}: {one:?} {two:?}");
            w.stop().await
        })
        .await;
    }
}

/// The seat of an agent whose caller left counts once it is stored.
#[tokio::test]
async fn a_seat_that_is_still_being_stored_takes_its_place() {
    on_both(async |w| {
        w.policy("ios", json!({"max_seats_per_owner": 1})).await?;
        w.log.hold(|e| e.meta.contains_key(meta::COMMITTEE_SEAT));
        let (one, two) = (w.take(Way::Join, "scout"), w.take(Way::Join, "ranger"));
        let scouts = |e: &NewEvent| tells(e, meta::COMMITTEE_SEAT, "\"scout\"");
        let two = overtaken(&w, First::Leaves, Some(scouts), one, two).await?;
        assert_eq!(status(two), Some(409));
        w.stop().await
    })
    .await;
}

#[tokio::test]
async fn one_duty_is_not_given_twice_at_once() {
    on_both(async |w| {
        w.policy("ios", json!({"duplicate_duty": "reject"})).await?;
        for agent in ["scout", "ranger"] {
            w.take(Way::Join, agent).await?;
        }
        let duty = async |agent: &str| {
            let duty = DutyPayload {
                senator: seat(agent),
                duty: "reviews the billing code".into(),
            };
            let note = duty.note(at("ios"), Address::senator(&seat(agent)));
            w.say(note).await
        };
        let (one, two) = tokio::join!(duty("scout"), duty("ranger"));
        assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
        let held = w.call("bob", ReadPresence(at("ios"))).await?.duties;
        assert_eq!(held.len(), 1);
        w.stop().await
    })
    .await;
}

// ---- standing orders -------------------------------------------------------

impl World {
    /// A proposal of the order `sweep` with this prompt.
    async fn propose(&self, prompt: &str) -> Reply<Event> {
        let payload = json!({
            "v": 1, "title": "t", "resolution": "r",
            "effect": {"kind": "standing_order", "spec": {
                "name": "sweep", "title": "t", "prompt": prompt,
                "scope": {"kind": "advisory"}, "schedule": {"cron": "0 0 1 1 *"},
            }},
        });
        let asked = event("ios", Kind::Note, "next", "please");
        self.say(asked.with_meta(meta::PROPOSAL, payload)).await
    }

    async fn accept(&self, asked: &Event) -> Reply<()> {
        let approve = ResolveProposalRequest {
            action: ProposalAction::Approve,
            expected_revision: asked.id.clone(),
        };
        self.call("alice", ResolveProposal(at("ios"), asked.seq, approve))
            .await?;
        Ok(())
    }

    /// Change the order's state, through the embedded administration or as a
    /// client does.
    async fn order(&self, embedded: bool, change: OrderStateChange) -> Result<StandingOrderRecord> {
        let (ios, sweep) = (at("ios"), name("sweep"));
        if embedded {
            let alice = name("alice");
            let done = self.admin.put_order_state(&alice, &ios, &sweep, change);
            return Ok(Box::pin(done).await?);
        }
        let (path, body) = (
            ("ios".into(), "sweep".into()),
            PutOrderStateRequest { change },
        );
        let done = orders::put_state(self.ctx(), self.who("alice"), None, Ok(path), Ok(body));
        Ok(Box::pin(done).await?)
    }

    /// Every revision and state of the order, as stored.
    async fn stored_orders(&self) -> Result<Vec<(u64, String)>> {
        let events = self.events("ios").await?;
        let orders = events.iter().filter_map(StandingOrderRecord::of);
        Ok(orders
            .map(|o| (o.revision, format!("{:?}", o.spec.state)))
            .collect())
    }
}

/// Whether the entry `key` of an event contains `what`, as JSON.
fn tells(event: &NewEvent, key: &str, what: &str) -> bool {
    let entry = event.meta.get(key);
    entry.is_some_and(|entry| entry.to_string().contains(what))
}

fn an_order(event: &NewEvent) -> bool {
    event.meta.contains_key(meta::STANDING_ORDER)
}

fn states(expected: &[(u64, &str)]) -> Vec<(u64, String)> {
    let owned = |(revision, state): &(u64, &str)| (*revision, (*state).to_owned());
    expected.iter().map(owned).collect()
}

async fn a_revoked_order_stays_revoked(w: World, ends: First) -> Result {
    let asked = w.propose("look").await?;
    w.accept(&asked).await?;
    for (n, embedded) in [true, false].into_iter().enumerate() {
        if n > 0 {
            // Only a new proposal brings it back.
            w.accept(&w.propose("look again").await?).await?;
        }
        w.log.hold(an_order);
        let revoke = w.order(embedded, OrderStateChange::Revoke);
        let pause = w.order(embedded, OrderStateChange::Pause);
        let revokes = |e: &NewEvent| tells(e, meta::STANDING_ORDER, "\"revoked\"");
        let paused = overtaken(&w, ends, Some(revokes), revoke, pause).await?;
        assert!(paused.is_err(), "embedded: {embedded}");
        assert!(w.order(embedded, OrderStateChange::Resume).await.is_err());
    }
    let expected = [(1, "Active"), (1, "Revoked"), (2, "Active"), (2, "Revoked")];
    assert_eq!(w.stored_orders().await?, states(&expected));
    w.stop().await
}

#[tokio::test]
async fn a_revoked_order_stays_revoked_when_its_caller_left() {
    on_both(async |w| a_revoked_order_stays_revoked(w, First::Leaves).await).await;
}

/// In memory alone: the clock is stopped, which a file does not wait for.
#[tokio::test]
async fn a_revoked_order_stays_revoked_when_its_call_timed_out() -> Result {
    let case = async |w| a_revoked_order_stays_revoked(w, First::TimesOut).await;
    on_one(false, &case).await
}

#[tokio::test]
async fn two_approvals_give_an_order_two_revisions() {
    on_both(async |w| {
        let (one, two) = (w.propose("one").await?, w.propose("two").await?);
        w.log.hold(an_order);
        let ones = |e: &NewEvent| tells(e, meta::STANDING_ORDER, "\"prompt\":\"one\"");
        let (one, two) = (w.accept(&one), w.accept(&two));
        overtaken(&w, First::Leaves, Some(ones), one, two).await??;
        let expected = states(&[(1, "Active"), (2, "Active")]);
        assert_eq!(w.stored_orders().await?, expected);
        w.stop().await
    })
    .await;
}

/// The revocation ends the order as it is stored, not an earlier revision.
#[tokio::test]
async fn a_revocation_ends_the_revision_that_was_on_its_way() {
    on_both(async |w| {
        w.accept(&w.propose("one").await?).await?;
        let two = w.propose("two").await?;
        w.log.hold(an_order);
        let revoke = w.order(false, OrderStateChange::Revoke);
        let twos = |e: &NewEvent| tells(e, meta::STANDING_ORDER, "\"prompt\":\"two\"");
        let accept = w.accept(&two);
        let revoked = overtaken(&w, First::Leaves, Some(twos), accept, revoke).await??;
        assert_eq!(revoked.revision, 2);
        let last = w.admin.orders(&at("ios")).await?;
        let last = serde_json::to_value(&last)?;
        assert!(last.to_string().contains("\"revoked\""), "{last}");
        w.stop().await
    })
    .await;
}

/// Bob owned the committee when he called, and no longer when his turn came.
#[tokio::test]
async fn an_owner_removed_while_waiting_changes_nothing() {
    on_both(async |w| {
        w.accept(&w.propose("one").await?).await?;
        let (bob, ios) = (name("bob"), at("ios"));
        let agenda = || PutAgendaRequest {
            title: "Bob's".into(),
            state: Default::default(),
            body: "first things first".into(),
        };
        w.policy("ios", json!({"owners": ["bob"]})).await?;
        let sweep = name("sweep");
        // Another committee's agenda keeps everybody waiting.
        let late = name("late");
        let web = at("web");
        let alice = name("alice");
        w.log.hold(|e| e.meta.contains_key(meta::AGENDA));
        let mut busy = Box::pin(w.admin.put_agenda(&alice, &web, &late, agenda()));
        let mut order =
            Box::pin((w.admin).put_order_state(&bob, &ios, &sweep, OrderStateChange::Pause));
        let mut plan = Box::pin(w.admin.put_agenda(&bob, &ios, &late, agenda()));
        tokio::select! {
            biased;
            _ = &mut busy => panic!("answered"),
            () = w.log.holds() => {}
        }
        let waiting = async { tokio::join!(&mut order, &mut plan) };
        assert!(
            tokio::time::timeout(Duration::from_millis(100), waiting)
                .await
                .is_err()
        );
        w.policy("ios", json!({"owners": ["alice"]})).await?;
        w.log.go_on.notify_one();
        let (_, order, plan) = tokio::join!(busy, order, plan);
        assert!(order.is_err(), "the order was paused");
        assert!(plan.is_err(), "the agenda was set");
        assert_eq!(w.stored_orders().await?, states(&[(1, "Active")]));

        // An owner in office does both.
        w.policy("ios", json!({"owners": ["bob"]})).await?;
        w.admin
            .put_order_state(&bob, &ios, &sweep, OrderStateChange::Pause)
            .await?;
        w.admin.put_agenda(&bob, &ios, &late, agenda()).await?;
        w.stop().await
    })
    .await;
}

// ---- joint mandates --------------------------------------------------------

impl World {
    async fn mandate(&self) -> Reply<()> {
        for (committee, agent) in [("ios", "next"), ("web", "scout")] {
            let person = if agent == "next" { "alice" } else { "bob" };
            self.beat(committee, agent, person).await?;
        }
        let mandate = json!({
            "name": "apps", "committees": ["ios", "web"], "participants": "all",
        });
        mandates::open(self.ctx(), self.local(), from_json(mandate)).await?;
        Ok(())
    }

    async fn dissolve(&self) -> Reply<Value> {
        let done = mandates::dissolve(self.ctx(), self.local(), at("apps"), None);
        Ok(serde_json::to_value(Box::pin(done).await?).unwrap())
    }

    /// `next` on ios writes to `scout` on web, under the mandate.
    async fn across(&self, kind: Kind) -> Reply<Event> {
        let ask = event("ios", kind, "next", "deploy it");
        self.say(ask.with_meta(meta::INTENDED, "web::senator::scout".into()))
            .await
    }

    /// How many messages under the mandate ios holds.
    async fn sent(&self) -> Result<usize> {
        let events = self.events("ios").await?;
        let sent = |e: &&Event| e.meta.contains_key(meta::JOINT_RECIPIENT);
        Ok(events.iter().filter(sent).count())
    }

    /// When each message under the mandate was stored on web.
    async fn delivered(&self) -> Result<Vec<DateTime<Utc>>> {
        let events = self.events("web").await?;
        let delivered = |e: &&Event| e.meta.contains_key(meta::JOINT);
        Ok(events.iter().filter(delivered).map(|e| e.ts).collect())
    }

    async fn ended(&self) -> Result<Option<DateTime<Utc>>> {
        let stored = self.log.registry_value("joint:apps").await?.unwrap();
        Ok(serde_json::from_value(stored["dissolved_at"].clone())?)
    }
}

/// A mandate for all members is for those who have a seat.
#[tokio::test]
async fn nobody_writes_under_a_mandate_from_outside() {
    on_both(async |w| {
        w.mandate().await?;
        let ask = event("ios", Kind::Question, "aide", "deploy it?");
        let ask = ask.with_meta(meta::INTENDED, "web::senator::scout".into());
        // It is for the desk, like any other.
        assert_eq!(w.say(ask.clone()).await?.to, [Address::Speaker]);
        assert_eq!((w.sent().await?, w.delivered().await?.len()), (0, 0));
        w.beat("ios", "aide", "alice").await?;
        w.say(ask.with_id(EventId::new())).await?;
        assert_eq!((w.sent().await?, w.delivered().await?.len()), (1, 1));
        w.stop().await
    })
    .await;
}

/// The delivery is being stored when the mandate is dissolved. The end comes
/// after it.
async fn a_delivery_comes_before_the_end(w: World, ends: First) -> Result {
    w.mandate().await?;
    w.log.hold(|e| e.meta.contains_key(meta::EXECUTION_AUTH));
    let dissolved = overtaken(&w, ends, None, w.across(Kind::Request), w.dissolve()).await??;
    assert_eq!(dissolved["status"], "dissolved");
    assert_eq!(dissolved.get("owed"), None);
    let (delivered, ended) = (w.delivered().await?, w.ended().await?.unwrap());
    assert_eq!(delivered.len(), 1);
    assert!(delivered[0] <= ended, "{} after {ended}", delivered[0]);
    w.stop().await
}

#[tokio::test]
async fn a_mandate_ends_after_a_delivery_whose_caller_left() {
    on_both(async |w| a_delivery_comes_before_the_end(w, First::Leaves).await).await;
}

/// In memory alone, as above.
#[tokio::test]
async fn a_mandate_ends_after_a_delivery_that_timed_out() -> Result {
    let w = World::new(false).await?;
    Box::pin(a_delivery_comes_before_the_end(w, First::TimesOut)).await
}

/// `next` has written across and left. Its delivery waits at the writer of web
/// behind another write, which is returned. That one is stored once the store
/// goes on. On a very slow machine the delivery may not have come so far, and
/// then there is nothing to deliver either.
async fn a_delivery_waits(w: &World, kind: Kind) -> Result<impl Future<Output = Result>> {
    w.mandate().await?;
    w.across(kind.clone()).await?;
    assert_eq!(w.delivered().await?.len(), 1, "while it stands");

    // Web gets busy once the sender's own copy is being stored.
    w.log.hold(|e| e.meta.contains_key(meta::JOINT_RECIPIENT));
    let mut late = Box::pin(w.across(kind));
    tokio::select! {
        biased;
        _ = &mut late => panic!("answered"),
        () = w.log.holds() => {}
    }
    w.log.hold(|e| e.body == "busy");
    let mut busy = Box::pin(async move {
        w.say(event("web", Kind::Note, "alice", "busy")).await?;
        Result::Ok(())
    });
    tokio::select! {
        biased;
        _ = &mut busy => panic!("answered"),
        () = w.log.holds() => {}
    }
    // The first of the two goes on, and the delivery comes to the writer of
    // web.
    w.log.go_on.notify_one();
    while w.sent().await? < 2 {
        let early = tokio::time::timeout(Duration::from_millis(5), &mut late).await;
        assert!(early.is_err(), "it does not wait: {early:?}");
    }
    let early = tokio::time::timeout(Duration::from_millis(50), &mut late).await;
    assert!(early.is_err(), "it does not wait: {early:?}");
    Ok(busy)
}

/// The mandate is dissolved while a delivery waits. Then nothing is stored in
/// its name.
#[tokio::test]
async fn a_dissolved_mandate_authorizes_nothing_that_still_waits() {
    for kind in [Kind::Request, Kind::Question, Kind::Note] {
        on_both(async |w| {
            let busy = a_delivery_waits(&w, kind.clone()).await?;
            // The end is stored, and its note waits for web as well.
            let mut end = Box::pin(w.dissolve());
            while w.ended().await?.is_none() {
                let step = tokio::time::timeout(Duration::from_millis(10), &mut end).await;
                assert!(step.is_err(), "answered: {step:?}");
            }
            w.log.go_on.notify_one();
            busy.await?;
            assert_eq!(end.await?.get("owed"), None);
            assert_eq!(w.delivered().await?.len(), 1, "after the end");
            w.stop().await
        })
        .await;
    }
}

/// The receiving chair decides on requests from here on, also on one that was
/// on its way.
#[tokio::test]
async fn a_waiting_request_is_not_delivered_once_chairs_decide() {
    on_both(async |w| {
        let busy = a_delivery_waits(&w, Kind::Request).await?;
        w.admin.set_appointed_authority(true).await?;
        w.log.go_on.notify_one();
        busy.await?;
        // The writer answers in order.
        w.say(event("web", Kind::Note, "alice", "next")).await?;
        assert_eq!(w.delivered().await?.len(), 1);
        w.stop().await
    })
    .await;
}
