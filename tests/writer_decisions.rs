#![cfg(feature = "host")]
//! A committee's writer decides on what its log holds when the change is
//! stored, not on what the caller read before. Synthetic identities, an
//! in-memory and a SQLite store.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, Event, EventId, Kind, MirrorRef, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{CommitteeVisibilityInfo, Heartbeat, SetCommitteeVisibility, code},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::{conference, orders},
            procedure::invoke,
        },
        procedure::{AppendEvent, GetChair, Procedure, PutChair, ReadEvents, SetVisibility},
    },
    meta,
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::Poll,
};
use tokio::sync::Notify;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

/// Forwards to a store. It can stop the next append until it is told to go on.
struct Gate {
    inner: Arc<dyn LogStore>,
    hold: AtomicBool,
    held: Notify,
    go_on: Notify,
    /// How often the head of a log was read.
    heads: AtomicUsize,
}

#[async_trait]
impl LogStore for Gate {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        if self.hold.swap(false, SeqCst) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
        self.inner.append(event).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        let head = self.inner.head(c).await;
        self.heads.fetch_add(1, SeqCst);
        head
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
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
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner.get_by_id(c, id).await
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

fn at(committee: &str) -> CommitteeId {
    committee.parse().unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn note(committee: &str, from: &str) -> NewEvent {
    let from = Address::senator(&from.parse().unwrap());
    NewEvent::new(at(committee), Kind::Note, from, "all welcome")
}

fn private(members: Option<&[&str]>) -> SetCommitteeVisibility {
    let change = json!({"private": true, "members": members, "id": EventId::new()});
    serde_json::from_value(change).unwrap()
}

/// Alice is the Speaker. Bob and dana hold no office. Bob runs `scout` and
/// `guide`.
struct World {
    host: host::Hosted<(), ()>,
    gate: Arc<Gate>,
    _dir: tempfile::TempDir,
}

impl World {
    async fn on(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let gate = Arc::new(Gate {
            inner: sins::storage::connect(&url).await?,
            hold: false.into(),
            held: Notify::new(),
            go_on: Notify::new(),
            heads: 0.into(),
        });
        let roster = RosterConfig {
            principals: ["alice", "bob", "dana"]
                .map(|p| Principal::new(name(p)))
                .into(),
            agents: ["scout", "guide"]
                .map(|agent| SeatedAgent::new(agent.parse().unwrap(), name("bob")))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(name("alice"), "alice-token");
        let host = host::launch(
            Server::builder(ServerConfig::new(roster, vec![token]), gate.clone()),
            Some(name("alice")),
            ["bob", "dana"].map(name).into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        Ok(Self {
            host: Box::pin(host).await?,
            gate,
            _dir: dir,
        })
    }

    async fn call<P: Procedure>(&self, who: &str, call: P) -> Reply<P::Output> {
        let id = match who {
            "alice" => self.host.local.as_ref().unwrap(),
            _ => &self.host.managed[&name(who)],
        };
        let person = id.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &person, None, call)).await
    }

    async fn hide(
        &self,
        who: &str,
        committee: &str,
        change: &SetCommitteeVisibility,
    ) -> Reply<CommitteeVisibilityInfo> {
        let change = SetVisibility(at(committee), change.clone());
        self.call(who, change).await
    }

    async fn reads(&self, who: &str, committee: &str) -> bool {
        let read = ReadEvents(at(committee), Default::default());
        self.call(who, read).await.is_ok()
    }

    /// Run `first` until its event is about to be stored, and `second`, so many
    /// `changes` of visibility, until they wait for the same writer.
    async fn overlapping<A, B>(
        &self,
        first: impl Future<Output = A>,
        changes: usize,
        second: impl Future<Output = B>,
    ) -> (A, B) {
        self.gate.hold.store(true, SeqCst);
        let mut first = pin!(first);
        tokio::select! {
            _ = &mut first => panic!("nothing was stored"),
            () = self.gate.held.notified() => {}
        }
        let before = self.gate.heads.load(SeqCst);
        let mut second = pin!(second);
        let mut idle = 0;
        // Each looks at the log twice, then waits for the writer.
        while idle < 100 {
            let pending = poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx).is_pending())).await;
            assert!(pending, "the second did not wait");
            idle += usize::from(self.gate.heads.load(SeqCst) >= before + 2 * changes);
            tokio::task::yield_now().await;
        }
        self.gate.go_on.notify_one();
        tokio::join!(first, second)
    }
}

async fn on_both(case: impl AsyncFn(&World) -> Result) {
    for sqlite in [false, true] {
        let w = World::on(sqlite).await.unwrap();
        let done = Box::pin(case(&w)).await;
        done.unwrap_or_else(|e| panic!("sqlite={sqlite}: {e}"));
        w.host.runtime.shutdown().await.unwrap();
    }
}

fn stale<T: std::fmt::Debug>(reply: Reply<T>) {
    let refused = reply.unwrap_err();
    assert_eq!(
        (refused.status(), refused.code()),
        (409, code::STATE_CHANGED),
        "{refused}"
    );
}

#[tokio::test]
async fn a_second_founder_does_not_take_over_a_private_committee() {
    on_both(async |w| {
        let (dana, bob) = (private(Some(&["alice"])), private(None));
        let (founded, taken) = w
            .overlapping(
                w.hide("dana", "fresh", &dana),
                1,
                w.hide("bob", "fresh", &bob),
            )
            .await;
        assert_eq!(founded?.owner, Some(name("dana")));
        stale(taken);
        assert!(w.reads("dana", "fresh").await && !w.reads("bob", "fresh").await);
        // Asked again, it is as if the committee did not exist.
        let again = w.hide("bob", "fresh", &bob).await.unwrap_err();
        assert_eq!(again.status(), 404);
        // The founder's repeat still gets the founder's answer.
        let again = w.hide("dana", "fresh", &dana).await?;
        assert_eq!(again.owner, Some(name("dana")));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_founder_does_not_hide_a_committee_that_was_just_opened() {
    on_both(async |w| {
        let bob = private(None);
        let opening = w.call("dana", AppendEvent(note("fresh", "dana")));
        let (opened, hidden) = w
            .overlapping(opening, 1, w.hide("bob", "fresh", &bob))
            .await;
        opened?;
        stale(hidden);
        assert!(w.reads("dana", "fresh").await);
        let again = w.hide("bob", "fresh", &bob).await.unwrap_err();
        assert_eq!(again.status(), 403);
        Ok(())
    })
    .await;
}

/// Dana keeps the committee to herself while alice opens it to everybody. Both
/// saw the same list, so only the first to arrive decided on the present one.
#[tokio::test]
async fn of_two_changes_decided_on_the_same_state_one_is_refused() {
    on_both(async |w| {
        w.hide("dana", "payroll", &private(Some(&["bob"]))).await?;
        let alone = private(Some(&[]));
        let mut open = private(None);
        open.private = false;
        let both = async {
            tokio::join!(
                w.hide("dana", "payroll", &alone),
                w.hide("alice", "payroll", &open),
            )
        };
        let busy = w.call("dana", AppendEvent(note("payroll", "dana")));
        let (_, (closed, opened)) = w.overlapping(busy, 2, both).await;
        let (done, refused, who, change) = if closed.is_ok() {
            (closed, opened, "alice", &open)
        } else {
            (opened, closed, "dana", &alone)
        };
        assert_eq!(w.reads("bob", "payroll").await, !done?.private);
        stale(refused);
        // Asked again, it is decided on the present state. Only the Speaker
        // hides a public committee.
        let again = w.hide(who, "payroll", change).await;
        assert_eq!(again.is_ok(), who == "alice");
        Ok(())
    })
    .await;
}

/// Bob asks for what he sees, a public committee, while alice hides it. Which
/// of them comes first is open, so this is tried a few times.
#[tokio::test]
async fn confirming_a_public_committee_tells_nothing_once_it_is_private() {
    on_both(async |w| {
        for i in 0..30 {
            let committee = &format!("room-{i}");
            w.call("alice", AppendEvent(note(committee, "alice")))
                .await?;
            let hide = private(None);
            let mut open = private(None);
            open.private = false;
            let both = async {
                tokio::join!(
                    w.hide("alice", committee, &hide),
                    w.hide("bob", committee, &open),
                )
            };
            let busy = w.call("alice", AppendEvent(note(committee, "alice")));
            let (_, (hidden, confirmed)) = w.overlapping(busy, 2, both).await;
            assert!(hidden?.private);
            match confirmed {
                Ok(info) => assert!(!info.private, "{info:?}"),
                refused => stale(refused),
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_repeat_sent_before_the_first_answer_gets_that_answer() {
    on_both(async |w| {
        let dana = private(Some(&["alice"]));
        let (first, repeat) = w
            .overlapping(
                w.hide("dana", "fresh", &dana),
                1,
                w.hide("dana", "fresh", &dana),
            )
            .await;
        let (first, repeat) = (first?, repeat?);
        assert_eq!(first.owner, Some(name("dana")));
        assert_eq!((repeat.owner, repeat.members), (first.owner, first.members));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn naming_the_sitting_chair_again_writes_nothing() {
    on_both(async |w| {
        w.call("bob", AppendEvent(note("ios", "scout"))).await?;
        let chair = async |who: &str| {
            let put = PutChair {
                committee: at("ios"),
                senator: who.parse().unwrap(),
                acted_by: None,
            };
            let set = w.call("bob", put).await?;
            assert_eq!(set.chair, Some(who.parse().unwrap()));
            assert_eq!(set, w.call("bob", GetChair(at("ios"))).await?);
            let events = w.gate.read(&at("ios"), Seq::ZERO, 50).await.unwrap();
            let set = events.iter().filter(|e| e.meta.contains_key(meta::CHAIR));
            Reply::Ok(set.count())
        };
        // It chairs as the first agent until somebody names it.
        assert_eq!(chair("scout").await?, 1);
        assert_eq!(chair("scout").await?, 1);
        assert_eq!(chair("guide").await?, 2);
        assert_eq!(chair("scout").await?, 3);
        assert_eq!(chair("scout").await?, 3);
        Ok(())
    })
    .await;
}

/// The host closed the store while its Senate was still running.
#[tokio::test]
async fn every_call_says_so_when_the_store_was_closed() -> Result {
    let w = World::on(true).await?;
    let alice = w.host.local.as_ref().unwrap();
    let alice = || alice.identify(&w.host.requests);
    w.gate.inner.close().await?;
    let events = ReadEvents(at("ios"), Default::default());
    let events = w.call("alice", events).await.map(drop);
    let rooms = conference::list(w.host.requests.clone(), alice()?).await;
    let machine = Ok(serde_json::from_value(json!({"machine": "mbp"}))?);
    let run = orders::claim(w.host.requests.clone(), alice()?, machine).await;
    for told in [events, rooms.map(drop), run.map(drop)] {
        let told = told.unwrap_err();
        assert_eq!((told.status(), told.code()), (503, code::STOPPED), "{told}");
    }
    Ok(())
}
