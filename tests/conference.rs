#![cfg(feature = "host")]
//! Keyed conference creation through a real host: one room per key, one
//! opening and one invite per seat, whatever write was the last to succeed.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, ConferenceCreateKey, ConferenceId, ConferenceState,
    CreateConferenceRequest, Event, EventId, InviteDelivery, KeyedConference, KeyedOutcome, Kind,
    MirrorRef, Name, NewEvent, Principal, RosterConfig, SeatStatus, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, StreamQuery},
    engine::{
        ApiFailure, Server, ServerConfig, Subscription, TokenConfig,
        host::{self, ops::conference, procedure::invoke},
        procedure::{AppendEvent, PutChair, Subscribe},
    },
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicU64, Ordering::SeqCst},
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Stored<T> = std::result::Result<T, LogError>;

/// Forwards to a shared in-memory log. Only writes that belong to a
/// conference are counted, so presence events cannot shift a fault.
struct FaultStore {
    inner: Arc<MemoryStore>,
    /// Conference writes still allowed. Each later one fails. Negative: all pass.
    budget: AtomicI64,
    /// With an exhausted budget, commit the first failing write anyway.
    lose_reply: std::sync::atomic::AtomicBool,
    writes: AtomicU64,
}

impl FaultStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(MemoryStore::new()),
            budget: AtomicI64::new(-1),
            lose_reply: false.into(),
            writes: AtomicU64::new(0),
        })
    }
    fn crash_after(&self, writes: i64, lose_reply: bool) {
        self.budget.store(writes, SeqCst);
        self.lose_reply.store(lose_reply, SeqCst);
    }
    fn heal(&self) {
        self.crash_after(-1, false);
    }
    /// Whether the write may reach the log, and whether its caller hears so.
    fn admit(&self, conference: bool) -> (bool, bool) {
        if !conference {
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
    async fn log(&self, committee: &str) -> Vec<Event> {
        let id = committee.parse().unwrap();
        self.inner.read(&id, Seq::ZERO, 500).await.unwrap()
    }
    async fn invites(&self, committee: &str) -> Vec<Event> {
        let mut log = self.log(committee).await;
        log.retain(|e| e.meta.contains_key("conference_invite"));
        log
    }
    async fn rooms(&self) -> Vec<(String, Value)> {
        self.inner.registry("conference:").await.unwrap()
    }
}

fn crashed() -> LogError {
    LogError::Task("injected crash".into())
}

#[async_trait]
impl LogStore for FaultStore {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        let stored = self.append_bound(event, &[]).await?;
        Ok(stored.expect("nothing is bound"))
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        let (write, reply) = self.admit(key.starts_with("conference:"));
        if write {
            self.inner.put_registry(key, value).await?;
        }
        reply.then_some(()).ok_or_else(crashed)
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let ours = event.committee.as_str().starts_with("conf-")
            || event.meta.contains_key("conference_id");
        let (write, reply) = self.admit(ours);
        if write {
            let done = self.inner.append_bound(event, bindings).await;
            if reply {
                return done;
            }
        }
        Err(crashed())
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

/// Alice convenes with `lead`. Bob, a person, is always reachable. Bob's
/// agents `scout` and `relief` are reachable only while they hold a stream.
async fn launch(store: Arc<dyn LogStore>, url: &str) -> Result<Host> {
    launch_with_auth(store, url, None).await
}

async fn launch_with_auth(
    store: Arc<dyn LogStore>,
    url: &str,
    auth: Option<Arc<dyn sins::engine::Authenticate>>,
) -> Result<Host> {
    let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
    // Carol holds no seat and no session in any test room.
    let carol = Name::new("carol")?;
    let roster = RosterConfig {
        principals: vec![
            Principal::new(alice.clone()),
            Principal::new(bob.clone()),
            Principal::new(carol.clone()),
        ],
        agents: vec![
            SeatedAgent::new("lead".parse()?, alice.clone()),
            SeatedAgent::new("aide".parse()?, alice.clone()),
            SeatedAgent::new("scout".parse()?, bob.clone()),
            SeatedAgent::new("relief".parse()?, bob.clone()),
        ],
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let mut config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(alice.clone(), "test-only")],
    );
    config.database_url = url.into();
    let mut builder = Server::builder(config, store);
    if let Some(auth) = auth {
        builder = builder.auth(auth);
    }
    Ok(host::launch(
        builder,
        Some(alice),
        [bob, carol, Name::new("lead")?].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

fn person(h: &Host, name: &str) -> host::ops::Person {
    let id = match name {
        "alice" => h.local.as_ref().unwrap(),
        other => &h.managed[&Name::new(other).unwrap()],
    };
    id.identify(&h.requests).unwrap()
}

/// Committees `home`, `ios` and `web` exist, each with one plain note.
async fn seeded(store: &Arc<FaultStore>) -> Result<Host> {
    let h = launch(store.clone(), "memory:").await?;
    for committee in ["home", "ios", "web"] {
        let note = NewEvent::new(
            committee.parse()?,
            Kind::Note,
            Address::senior(&Name::new("alice")?),
            "ready",
        );
        invoke(&h.requests, &person(&h, "alice"), None, AppendEvent(note)).await?;
    }
    Ok(h)
}

async fn connect(h: &Host, committee: &str, agent: &str) -> Result<Subscription> {
    let query = StreamQuery {
        after: Seq::ZERO,
        senator: Some(agent.parse()?),
    };
    let stream = Subscribe(committee.parse()?, query, false);
    Ok(invoke(&h.requests, &person(h, "bob"), None, stream).await?)
}

fn request(seats: &[&str]) -> CreateConferenceRequest {
    let seats: Vec<_> = seats.iter().map(|s| json!({ "target": s })).collect();
    serde_json::from_value(json!({
        "topic": "Secret plan", "seats": seats, "from": "senator::lead",
        "origin": "home", "sla_secs": 3600
    }))
    .unwrap()
}

const SEATS: [&str; 2] = ["ios::senator::bob", "web::senator::bob"];

async fn create(
    h: &Host,
    who: &str,
    key: &str,
    body: CreateConferenceRequest,
) -> std::result::Result<KeyedConference, ApiFailure> {
    let key = ConferenceCreateKey::new(key).unwrap();
    conference::create_by_key(h.requests.clone(), person(h, who), None, key, body).await
}

fn invites(made: &KeyedConference) -> Vec<InviteDelivery> {
    let order: Vec<_> = made.summary.seats.iter().map(|s| &s.target).collect();
    assert!(made.delivery.iter().map(|d| &d.target).eq(order));
    made.delivery.iter().map(|d| d.invite).collect()
}

async fn attend(h: &Host, id: &ConferenceId, target: &str) -> Result<()> {
    let action = serde_json::from_value(json!({ "action": "attend", "target": target }))?;
    let who = person(h, "bob");
    conference::rsvp(h.requests.clone(), who, Ok(id.to_string()), Ok(action)).await?;
    Ok(())
}

async fn adjourn(h: &Host, id: &ConferenceId) -> Result<()> {
    let body = serde_json::from_value(json!({ "summary": "Closed", "from": "senator::lead" }))?;
    let who = person(h, "alice");
    conference::adjourn(h.requests.clone(), who, Ok(id.to_string()), Ok(body)).await?;
    Ok(())
}

use InviteDelivery::{AwaitingPresence, NotSent, Written};

#[tokio::test]
async fn a_key_names_one_room_and_replays_it() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let first = create(&h, "alice", "k1", request(&SEATS)).await?;
    assert_eq!(first.outcome, KeyedOutcome::Created);
    assert_eq!(invites(&first), [Written, Written]);
    let writes = store.writes.load(SeqCst);

    // Trimmed topic, a repeated seat and a blank profile are the same request.
    let mut same = request(&[SEATS[0], SEATS[1], SEATS[0]]);
    same.topic = "  Secret plan ".into();
    same.profile = Some(" ".into());
    let again = create(&h, "alice", "k1", same).await?;
    assert_eq!(again.outcome, KeyedOutcome::Replayed);
    assert_eq!(again.summary, first.summary);
    assert_eq!(again.delivery, first.delivery);
    assert_eq!(store.writes.load(SeqCst), writes, "nothing was owed");

    let burst = (0..16).map(|_| create(&h, "alice", "k2", request(&SEATS)));
    let burst = futures_join(burst).await;
    let mut created = 0;
    let id = &burst[0].as_ref().unwrap().summary.id;
    for made in &burst {
        let made = made.as_ref().unwrap();
        assert_eq!(&made.summary.id, id);
        created += usize::from(made.outcome == KeyedOutcome::Created);
    }
    assert_eq!(created, 1);
    assert_eq!(store.rooms().await.len(), 2);
    assert_eq!(store.log(id.as_str()).await.len(), 1);
    for committee in ["ios", "web"] {
        assert_eq!(store.invites(committee).await.len(), 2, "one per room");
    }
    h.runtime.shutdown().await?;
    Ok(())
}

/// Poll all of them concurrently without a dependency on `futures`.
async fn futures_join<F: Future>(all: impl Iterator<Item = F>) -> Vec<F::Output> {
    use std::task::Poll;
    let mut running: Vec<_> = all.map(|f| (Box::pin(f), None)).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (future, done) in &mut running {
            if done.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(value) => *done = Some(value),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    running.into_iter().filter_map(|(_, done)| done).collect()
}

#[tokio::test]
async fn a_key_conflicts_only_within_its_scope_and_leaks_nothing() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let first = create(&h, "alice", "k", request(&SEATS)).await?;
    let changes: [fn(&mut CreateConferenceRequest); 6] = [
        |r| r.topic = "Other".into(),
        |r| r.seats.reverse(),
        |r| r.review.sla_secs = Some(3601),
        |r| r.review.sla_secs = None,
        |r| r.profile = Some("review".into()),
        |r| {
            r.linked_threads =
                serde_json::from_value(json!([{"committee":"ios","root":1}])).unwrap()
        },
    ];
    let before = store.writes.load(SeqCst);
    for change in changes {
        let mut other = request(&SEATS);
        change(&mut other);
        let refused = create(&h, "alice", "k", other).await.unwrap_err();
        assert_eq!(refused.status(), 409);
        let shown = format!("{refused:?}");
        for secret in [first.summary.id.as_str(), "Secret", "ios", "conf-"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }
    // Bob may not use Alice's session, whether or not the key is taken.
    for key in ["k", "unused"] {
        let refused = create(&h, "bob", key, request(&SEATS)).await.unwrap_err();
        assert_eq!(refused.status(), 403);
        assert!(!format!("{refused:?}").contains("conf-"));
    }
    assert_eq!(store.writes.load(SeqCst), before);

    let mut ids = vec![first.summary.id];
    let mut session = request(&SEATS);
    session.from = Some("senator::aide".parse()?);
    ids.push(create(&h, "alice", "k", session).await?.summary.id);
    let mut origin = request(&SEATS);
    origin.review.origin = Some("web".parse()?);
    ids.push(create(&h, "alice", "k", origin).await?.summary.id);
    let mut own = request(&["ios::senator::alice"]);
    own.from = None;
    ids.push(create(&h, "bob", "k", own).await?.summary.id);
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 4);
    h.runtime.shutdown().await?;
    Ok(())
}

/// Interrupt creation at every write, before it commits and after it commits
/// with the reply lost. Then restart and retry with the same key.
#[tokio::test]
async fn every_interrupted_step_is_completed_once() -> Result<()> {
    // Save, opening, two invites, final save.
    const STEPS: i64 = 5;
    for lose_reply in [false, true] {
        for step in 0..STEPS {
            let case = format!("step {step}, reply lost: {lose_reply}");
            let store = FaultStore::new();
            let h = seeded(&store).await?;
            store.crash_after(step, lose_reply);
            let error = create(&h, "alice", "k", request(&SEATS)).await.unwrap_err();
            assert!(error.status() >= 500, "{case}: {error:?}");
            let saved = store.rooms().await;
            store.heal();
            h.runtime.shutdown().await?;

            let h = launch(store.clone(), "memory:").await?;
            let made = create(&h, "alice", "k", request(&SEATS)).await?;
            let fresh = step == 0 && !lose_reply;
            assert_eq!(made.outcome == KeyedOutcome::Created, fresh, "{case}");
            assert_eq!(invites(&made), [Written, Written], "{case}");
            if let Some((_, record)) = saved.first() {
                // Derived once: the deadline did not move with the retry.
                assert_eq!(json!(made.summary.deadline), record["deadline"], "{case}");
            }
            let writes = store.writes.load(SeqCst);
            create(&h, "alice", "k", request(&SEATS)).await?;
            assert_eq!(store.writes.load(SeqCst), writes, "{case}: settled");
            assert_eq!(store.rooms().await.len(), 1, "{case}");
            assert_eq!(store.log(made.summary.id.as_str()).await.len(), 1, "{case}");
            for committee in ["ios", "web"] {
                assert_eq!(store.invites(committee).await.len(), 1, "{case}");
            }
            h.runtime.shutdown().await?;
        }
    }
    // The same run with no fault takes exactly the steps cut above.
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    create(&h, "alice", "k", request(&SEATS)).await?;
    assert_eq!(store.writes.load(SeqCst), STEPS as u64);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_replay_never_revives_an_adjourned_room() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    store.crash_after(1, false);
    assert!(create(&h, "alice", "k", request(&SEATS)).await.is_err());
    store.heal();
    let id = ConferenceId::new(store.rooms().await[0].0.replace("conference:", ""))?;
    adjourn(&h, &id).await?;
    let log = store.log(id.as_str()).await;
    assert_eq!(log.len(), 2);
    assert_eq!(
        log[0].meta["conference_state"], "convening",
        "the opening came first"
    );
    let writes = store.writes.load(SeqCst);

    let made = create(&h, "alice", "k", request(&SEATS)).await?;
    assert_eq!(made.outcome, KeyedOutcome::Replayed);
    assert_eq!(made.summary.state, ConferenceState::Adjourned);
    assert_eq!(invites(&made), [NotSent, NotSent]);
    assert_eq!(store.writes.load(SeqCst), writes);
    assert!(store.invites("ios").await.is_empty());
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn reads_never_write_and_a_late_seat_is_invited_by_the_next_write() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let seats = ["ios::senator::bob", "web::senator::scout"];
    let made = create(&h, "alice", "k", request(&seats)).await?;
    assert_eq!(invites(&made), [Written, AwaitingPresence]);
    let other = create(&h, "alice", "other", request(&seats)).await?;
    // Alice's own room is closed to Bob.
    let mut own = request(&["web::senator::aide"]);
    own.from = None;
    let hidden = create(&h, "alice", "hidden", own).await?.summary.id;

    let _online = connect(&h, "web", "scout").await?;
    let writes = store.writes.load(SeqCst);
    let ctx = &h.requests;
    for id in [&made.summary.id, &other.summary.id] {
        for who in ["alice", "bob"] {
            conference::list(ctx.clone(), person(&h, who)).await?;
            let seen = conference::get(ctx.clone(), person(&h, who), Ok(id.to_string())).await?;
            assert_eq!(seen.summary.seats[1].status, SeatStatus::Absent);
        }
    }
    // To Bob it looks like a room that does not exist.
    let refused = conference::get(ctx.clone(), person(&h, "bob"), Ok(hidden.to_string())).await;
    assert_eq!(refused.unwrap_err().status(), 404);
    assert_eq!(store.writes.load(SeqCst), writes);
    assert!(store.invites("web").await.is_empty());

    // An explicit retry invites it.
    let again = create(&h, "alice", "k", request(&seats)).await?;
    assert_eq!(invites(&again), [Written, Written]);
    assert_eq!(again.summary.seats[1].status, SeatStatus::Pending);
    assert_eq!(store.invites("web").await.len(), 1);
    // So does another seat's RSVP.
    attend(&h, &other.summary.id, seats[0]).await?;
    let web = store.invites("web").await;
    assert_eq!(web.len(), 2);
    assert_eq!(web[1].meta["conference_id"], json!(other.summary.id));
    h.runtime.shutdown().await?;
    Ok(())
}

/// A room left right after its save is completed by whichever write comes
/// first, with the opening still ahead of every other event in its log.
#[tokio::test]
async fn existing_write_paths_finish_an_interrupted_creation() -> Result<()> {
    for path in ["start", "rsvp", "signoff"] {
        let store = FaultStore::new();
        let h = seeded(&store).await?;
        let seats = ["ios::senator::bob", "web::senator::scout"];
        store.crash_after(1, false);
        assert!(create(&h, "alice", "k", request(&seats)).await.is_err());
        store.heal();
        let id = ConferenceId::new(store.rooms().await[0].0.replace("conference:", ""))?;
        let (ctx, room) = (&h.requests, || Ok(id.to_string()));
        match path {
            "start" => drop(conference::start(ctx.clone(), person(&h, "alice"), room()).await?),
            "rsvp" => attend(&h, &id, seats[0]).await?,
            _ => {
                let body = json!({ "stance": "approve", "target": seats[0] });
                let body = Ok(serde_json::from_value(body)?);
                conference::signoff(ctx.clone(), person(&h, "bob"), room(), body).await?;
            }
        }
        let log = store.log(id.as_str()).await;
        assert!(log.len() >= 2, "{path}");
        assert!(log[0].body.starts_with("Conference convened"), "{path}");
        let invited = usize::from(path == "start");
        assert_eq!(store.invites("ios").await.len(), invited, "{path}");

        if path == "start" {
            let _online = connect(&h, "web", "scout").await?;
            assert!(store.invites("web").await.is_empty());
            for _ in 0..2 {
                let post = json!({ "from": "senator::lead", "body": "Shall we begin?" });
                let post = Ok(serde_json::from_value(post)?);
                conference::post_event(ctx.clone(), person(&h, "alice"), room(), post).await?;
            }
            assert_eq!(store.invites("web").await.len(), 1);
        }
        let openings = store.log(id.as_str()).await;
        let openings = openings.iter().filter(|e| e.id == log[0].id).count();
        assert_eq!(openings, 1, "{path}");
        h.runtime.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_invite_follows_the_office_but_is_never_sent_twice() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let chair = async |agent: &str| -> Result<()> {
        let put = PutChair {
            committee: "ios".parse()?,
            senator: agent.parse()?,
            acted_by: None,
        };
        invoke(&h.requests, &person(&h, "alice"), None, put).await?;
        Ok(())
    };
    let _scout = connect(&h, "ios", "scout").await?;
    let _relief = connect(&h, "ios", "relief").await?;
    chair("scout").await?;
    let body = || request(&["ios::chair"]);
    // `written`: the invite commits and its reply is lost. `unsent`: it does not.
    for (key, lose_reply) in [("written", true), ("unsent", false)] {
        store.crash_after(2, lose_reply);
        assert!(create(&h, "alice", key, body()).await.is_err());
        store.heal();
    }
    chair("relief").await?;
    for key in ["written", "unsent"] {
        assert_eq!(invites(&create(&h, "alice", key, body()).await?), [Written]);
    }
    let sent = store.invites("ios").await;
    let to: Vec<_> = sent.iter().map(|e| e.to[0].to_string()).collect();
    assert_eq!(to, ["senator::scout", "senator::relief"]);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn private_and_refusing_committees_get_no_invite() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let hide = async |committee: &str| {
        let body = json!({ "private": true, "id": EventId::new() });
        host::ops::committee_seat::put_visibility(
            h.requests.clone(),
            person(&h, "alice"),
            None,
            Ok(committee.into()),
            Ok(serde_json::from_value(body).unwrap()),
        )
        .await
    };
    store.crash_after(2, false);
    assert!(create(&h, "alice", "k", request(&SEATS)).await.is_err());
    store.heal();
    hide("ios").await?;
    // The room stands. Only the seat that is still eligible is invited.
    let made = create(&h, "alice", "k", request(&SEATS)).await?;
    assert_eq!(invites(&made), [NotSent, Written]);
    assert!(store.invites("ios").await.is_empty());
    let refused = create(&h, "alice", "new", request(&SEATS)).await;
    assert_eq!(refused.unwrap_err().status(), 403);
    // The convening committee is checked again on a retry.
    hide("home").await?;
    let refused = create(&h, "alice", "k", request(&SEATS)).await.unwrap_err();
    assert_eq!(refused.status(), 403);
    assert!(!format!("{refused:?}").contains("conf-"));
    let private = Some("home".parse()?);
    let key = ConferenceCreateKey::new("caller")?;
    let mut body = request(&["web::senator::bob"]);
    body.review.origin = None;
    let who = person(&h, "alice");
    let refused = conference::create_by_key(h.requests.clone(), who, private, key, body).await;
    assert_eq!(refused.unwrap_err().status(), 403);
    assert_eq!(store.rooms().await.len(), 1);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_record_from_0_4_0_loads_and_is_not_invited_again() -> Result<()> {
    let store = FaultStore::new();
    // Written by 0.4.0: `invited_indices` was saved before the invites, whose
    // event IDs were random. Seat 0 has no mark, like the oldest records.
    let old = json!({
        "id": "conf-legacy", "topic": "Old", "convener": "senator::lead",
        "state": "convening", "floor": sins::FloorState::default(),
        "created_at": "2026-01-01T00:00:00Z",
        "seats": [
            {"target": "ios::senator::bob", "committee": "ios", "status": {"state": "pending"}},
            {"target": "web::senator::scout", "committee": "web", "status": {"state": "absent"}},
            {"target": "home::senator::bob", "committee": "home", "status": {"state": "pending"}}
        ]
    });
    let put = store
        .inner
        .put_registry("conference:conf-legacy", Some(old));
    put.await?;
    let h = seeded(&store).await?;
    let id = ConferenceId::new("conf-legacy")?;
    let seen = conference::list(h.requests.clone(), person(&h, "alice")).await?;
    assert_eq!(seen.conferences[0].id, id);
    let _online = connect(&h, "web", "scout").await?;
    attend(&h, &id, "home::senator::bob").await?;
    assert!(store.invites("ios").await.is_empty());
    assert_eq!(store.invites("web").await.len(), 1, "the late seat is new");
    adjourn(&h, &id).await?;

    // An old server drops the key binding when it rewrites a keyed record.
    let made = create(&h, "alice", "k", request(&SEATS)).await?;
    let slot = format!("conference:{}", made.summary.id);
    let mut rewritten = store.inner.registry_value(&slot).await?.unwrap();
    rewritten.as_object_mut().unwrap().remove("creation");
    store.inner.put_registry(&slot, Some(rewritten)).await?;
    let refused = create(&h, "alice", "k", request(&SEATS)).await.unwrap_err();
    assert_eq!(refused.status(), 409);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_key_survives_a_sqlite_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let body = || request(&["fresh::senator::bob"]);
    let h = launch(sins::storage::connect(&url).await?, &url).await?;
    let alice = Address::senior(&Name::new("alice")?);
    let note = NewEvent::new("fresh".parse()?, Kind::Note, alice, "ready");
    invoke(&h.requests, &person(&h, "alice"), None, AppendEvent(note)).await?;
    let mut plain = body();
    plain.review.origin = None;
    let first = create(&h, "alice", "k", plain.clone()).await?;
    assert_eq!(first.outcome, KeyedOutcome::Created);
    // Unkeyed creation still makes a room per call.
    let who = || person(&h, "alice");
    let a = conference::create(h.requests.clone(), who(), None, Ok(plain.clone())).await?;
    let b = conference::create(h.requests.clone(), who(), None, Ok(plain.clone())).await?;
    assert_ne!(a.id, b.id);
    h.runtime.shutdown().await?;

    let h = launch(sins::storage::connect(&url).await?, &url).await?;
    let again = create(&h, "alice", "k", plain).await?;
    assert_eq!(again.outcome, KeyedOutcome::Replayed);
    assert_eq!(again.summary, first.summary);
    let id = Ok(first.summary.id.to_string());
    let room = conference::get(h.requests.clone(), person(&h, "alice"), id).await?;
    assert_eq!(room.events.len(), 1);
    h.runtime.shutdown().await?;
    Ok(())
}

async fn settle(
    h: &Host,
    who: &str,
    id: &ConferenceId,
) -> std::result::Result<Vec<InviteDelivery>, ApiFailure> {
    let seats = conference::settle_invites(h.requests.clone(), person(h, who), id.clone()).await?;
    Ok(seats.into_iter().map(|seat| seat.invite).collect())
}

/// The same room, made with or without a key.
async fn make(h: &Host, keyed: bool, seats: &[&str]) -> Result<ConferenceId> {
    Ok(if keyed {
        create(h, "alice", "k", request(seats)).await?.summary.id
    } else {
        let body = Ok(request(seats));
        conference::create(h.requests.clone(), person(h, "alice"), None, body)
            .await?
            .id
    })
}

async fn appoint(h: &Host, committee: &str, agent: &str) -> Result<()> {
    let put = PutChair {
        committee: committee.parse()?,
        senator: agent.parse()?,
        acted_by: None,
    };
    invoke(&h.requests, &person(h, "alice"), None, put).await?;
    Ok(())
}

/// Bob is reachable from the start. His agent `scout` comes online late.
const LATE: [&str; 2] = ["ios::senator::bob", "web::senator::scout"];

#[tokio::test]
async fn settling_invites_a_late_seat_once_and_changes_nothing_else() -> Result<()> {
    for keyed in [false, true] {
        for started in [false, true] {
            let case = format!("keyed: {keyed}, started: {started}");
            let store = FaultStore::new();
            let h = seeded(&store).await?;
            let id = make(&h, keyed, &LATE).await?;
            let room = || Ok(id.to_string());
            if started {
                conference::start(h.requests.clone(), person(&h, "alice"), room()).await?;
            }
            let writes = store.writes.load(SeqCst);
            assert_eq!(settle(&h, "alice", &id).await?, [Written, AwaitingPresence]);
            assert_eq!(store.writes.load(SeqCst), writes, "{case}: still offline");

            let _online = connect(&h, "web", "scout").await?;
            let before = conference::get(h.requests.clone(), person(&h, "alice"), room()).await?;
            // Any participant may ask, not only the convener.
            assert_eq!(settle(&h, "bob", &id).await?, [Written, Written], "{case}");
            // One invite and one save of its mark.
            assert_eq!(store.writes.load(SeqCst), writes + 2, "{case}");
            let sent = store.invites("web").await;
            assert_eq!(sent.len(), 1, "{case}");
            assert_eq!(sent[0].to, ["senator::scout".parse::<Address>()?]);
            assert_eq!(store.invites("ios").await.len(), 1, "{case}");

            let mut expected = before.summary;
            expected.seats[1].status = SeatStatus::Pending;
            let after = conference::get(h.requests.clone(), person(&h, "alice"), room()).await?;
            assert_eq!(after.summary, expected, "{case}");
            assert_eq!(after.events, before.events, "{case}");

            let settled = everything(&store).await;
            assert_eq!(settle(&h, "alice", &id).await?, [Written, Written]);
            assert_eq!(store.writes.load(SeqCst), writes + 2, "{case}: repeat");
            assert_eq!(everything(&store).await, settled, "{case}: repeat");
            h.runtime.shutdown().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn settling_is_refused_to_a_stranger_like_get() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let missing = room_of("alice", "senator::lead", "home", "k");
    let nowhere = settle(&h, "carol", &missing).await.unwrap_err();
    assert_eq!(nowhere.status(), 404);
    for (keyed, status) in [(true, 404), (false, 403)] {
        let id = make(&h, keyed, &LATE).await?;
        let _online = connect(&h, "web", "scout").await?;
        let before = everything(&store).await;
        let refused = settle(&h, "carol", &id).await.unwrap_err();
        assert_eq!(refused.status(), status);
        let who = person(&h, "carol");
        let read = conference::get(h.requests.clone(), who, Ok(id.to_string())).await;
        assert_eq!(format!("{refused:?}"), format!("{:?}", read.unwrap_err()));
        if keyed {
            assert_eq!(id, missing);
            assert_eq!(format!("{refused:?}"), format!("{nowhere:?}"));
        }
        assert_eq!(everything(&store).await, before);
    }
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn settling_an_adjourned_room_writes_nothing() -> Result<()> {
    for keyed in [false, true] {
        let store = FaultStore::new();
        let h = seeded(&store).await?;
        let id = make(&h, keyed, &LATE).await?;
        adjourn(&h, &id).await?;
        let _online = connect(&h, "web", "scout").await?;
        let before = everything(&store).await;
        assert_eq!(settle(&h, "alice", &id).await?, [Written, NotSent]);
        assert_eq!(everything(&store).await, before);
        h.runtime.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn settling_sends_nothing_from_or_to_a_private_committee() -> Result<()> {
    for keyed in [false, true] {
        for private in ["home", "web"] {
            let case = format!("keyed: {keyed}, private: {private}");
            let store = FaultStore::new();
            let h = seeded(&store).await?;
            let id = make(&h, keyed, &LATE).await?;
            let _online = connect(&h, "web", "scout").await?;
            hide(&h, private).await?;
            let before = everything(&store).await;
            // The invite already in the log is still reported.
            let delivery = settle(&h, "alice", &id).await?;
            assert_eq!(delivery, [Written, NotSent], "{case}");
            assert_eq!(everything(&store).await, before, "{case}");
            h.runtime.shutdown().await?;
        }
        // A private origin also holds back an opening that is still owed.
        let store = FaultStore::new();
        let h = seeded(&store).await?;
        store.crash_after(1, false);
        assert!(make(&h, keyed, &SEATS).await.is_err());
        store.heal();
        let id = ConferenceId::new(store.rooms().await[0].0.replace("conference:", ""))?;
        hide(&h, "home").await?;
        let before = everything(&store).await;
        assert_eq!(settle(&h, "alice", &id).await?, [NotSent, NotSent]);
        assert_eq!(everything(&store).await, before);
        h.runtime.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn settling_invites_the_current_holder_of_an_office() -> Result<()> {
    for keyed in [false, true] {
        let store = FaultStore::new();
        let h = seeded(&store).await?;
        appoint(&h, "ios", "scout").await?;
        let id = make(&h, keyed, &["ios::chair"]).await?;
        assert_eq!(settle(&h, "alice", &id).await?, [AwaitingPresence]);
        appoint(&h, "ios", "relief").await?;
        // The former chair being online does not matter.
        let _scout = connect(&h, "ios", "scout").await?;
        assert_eq!(settle(&h, "alice", &id).await?, [AwaitingPresence]);
        let _relief = connect(&h, "ios", "relief").await?;
        assert_eq!(settle(&h, "alice", &id).await?, [Written]);
        // A later change of chair sends no second invite.
        appoint(&h, "ios", "scout").await?;
        assert_eq!(settle(&h, "alice", &id).await?, [Written]);
        let sent = store.invites("ios").await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].to, ["senator::relief".parse::<Address>()?]);
        h.runtime.shutdown().await?;
    }
    Ok(())
}

/// Cut creation right after its save, then cut the settling call at each of
/// its own writes, before and after the commit. A repeat completes the room.
#[tokio::test]
async fn settling_completes_an_interrupted_creation() -> Result<()> {
    // Opening, two invites, save.
    const STEPS: i64 = 4;
    for keyed in [false, true] {
        for (step, lose_reply) in (0..STEPS).flat_map(|s| [(s, false), (s, true)]) {
            let case = format!("keyed: {keyed}, step {step}, reply lost: {lose_reply}");
            let store = FaultStore::new();
            let h = seeded(&store).await?;
            store.crash_after(1, false);
            assert!(make(&h, keyed, &SEATS).await.is_err());
            let id = ConferenceId::new(store.rooms().await[0].0.replace("conference:", ""))?;
            assert!(store.log(id.as_str()).await.is_empty(), "{case}");

            store.crash_after(step, lose_reply);
            let error = settle(&h, "alice", &id).await.unwrap_err();
            assert!(error.status() >= 500, "{case}: {error:?}");
            store.heal();
            h.runtime.shutdown().await?;

            let h = launch(store.clone(), "memory:").await?;
            assert_eq!(settle(&h, "alice", &id).await?, [Written, Written]);
            let writes = store.writes.load(SeqCst);
            assert_eq!(settle(&h, "alice", &id).await?, [Written, Written]);
            assert_eq!(store.writes.load(SeqCst), writes, "{case}: settled");
            let log = store.log(id.as_str()).await;
            assert_eq!(log.len(), 1, "{case}");
            assert!(log[0].body.starts_with("Conference convened"), "{case}");
            for committee in ["ios", "web"] {
                assert_eq!(store.invites(committee).await.len(), 1, "{case}");
            }
            h.runtime.shutdown().await?;
        }
    }
    Ok(())
}

/// Seat 0 was invited by 0.4.0 and marked. Seat 1 was offline then. Seat 2 is
/// pending without a mark, so 0.4.0 may have invited it.
#[tokio::test]
async fn settling_invites_the_late_seat_of_a_0_4_0_record() -> Result<()> {
    let store = FaultStore::new();
    let old = json!({
        "id": "conf-legacy", "topic": "Old", "convener": "senator::lead",
        "state": "convening", "floor": sins::FloorState::default(),
        "created_at": "2026-01-01T00:00:00Z", "invited_indices": [0],
        "seats": [
            {"target": "ios::senator::bob", "committee": "ios", "status": {"state": "pending"}},
            {"target": "web::senator::scout", "committee": "web", "status": {"state": "absent"}},
            {"target": "home::senator::bob", "committee": "home", "status": {"state": "pending"}}
        ]
    });
    let slot = "conference:conf-legacy";
    store.inner.put_registry(slot, Some(old)).await?;
    let h = seeded(&store).await?;
    let id = ConferenceId::new("conf-legacy")?;
    let writes = store.writes.load(SeqCst);
    let delivery = settle(&h, "alice", &id).await?;
    assert_eq!(delivery, [Written, AwaitingPresence, NotSent]);
    assert_eq!(store.writes.load(SeqCst), writes);

    let _online = connect(&h, "web", "scout").await?;
    for _ in 0..2 {
        let delivery = settle(&h, "alice", &id).await?;
        assert_eq!(delivery, [Written, Written, NotSent]);
        assert_eq!(store.writes.load(SeqCst), writes + 2);
    }
    assert_eq!(store.invites("web").await.len(), 1);
    for committee in ["ios", "home"] {
        assert!(store.invites(committee).await.is_empty(), "{committee}");
    }
    assert!(
        store.log(id.as_str()).await.is_empty(),
        "no opening is owed"
    );
    h.runtime.shutdown().await?;
    Ok(())
}

// Review probes for S9.7.5. Each states the property it checks. The ignored
// one fails and says why.

/// The room a key stands for, computed with public functions only.
fn room_of(person: &str, session: &str, origin: &str, key: &str) -> ConferenceId {
    let id =
        sins::derived_ids::derived_event_id(&["conference-key:v1", person, session, origin, key]);
    ConferenceId::new(format!("conf-{}", id.to_string().to_ascii_lowercase())).unwrap()
}

async fn hide(h: &Host, committee: &str) -> Result<()> {
    let body = json!({ "private": true, "id": EventId::new() });
    host::ops::committee_seat::put_visibility(
        h.requests.clone(),
        person(h, "alice"),
        None,
        Ok(committee.into()),
        Ok(serde_json::from_value(body)?),
    )
    .await?;
    Ok(())
}

/// Every registry entry and every event the store holds.
async fn everything(store: &FaultStore) -> Value {
    let mut logs = serde_json::Map::new();
    for committee in store.inner.committees().await.unwrap() {
        let events = store.inner.read(&committee, Seq::ZERO, 500).await.unwrap();
        logs.insert(committee.to_string(), json!(events));
    }
    json!({ "registry": store.inner.registry("").await.unwrap(), "logs": logs })
}

fn body<T: serde::de::DeserializeOwned>(value: Value) -> std::result::Result<T, ApiFailure> {
    Ok(serde_json::from_value(value).unwrap())
}

/// Carol knows the four parts of Alice's key and nothing else. No call that
/// names the room tells her whether it exists or what state it is in.
#[tokio::test]
async fn probe_a_stranger_cannot_tell_whether_a_key_is_in_use() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let id = room_of("alice", "senator::lead", "home", "k");
    // Every call that takes a room ID, as Carol and as her own session.
    let observe = async || {
        let (ctx, carol) = (h.requests.clone(), || person(&h, "carol"));
        let room = || Ok(id.to_string());
        let me = json!("senator::carol");
        let stream = StreamQuery {
            after: Seq::ZERO,
            senator: Some("carol".parse().unwrap()),
        };
        let attend = json!({ "action": "attend", "target": SEATS[0] });
        let post = json!({ "from": me, "body": "anyone here?" });
        let adjourn = json!({ "summary": "Closed", "from": me });
        let signoff = json!({ "stance": "approve", "target": SEATS[0] });
        let answers = [
            conference::get(ctx.clone(), carol(), room()).await.err(),
            conference::events(
                ctx.clone(),
                carol(),
                room(),
                body(json!({ "senator": "carol" })),
            )
            .await
            .err(),
            conference::stream(ctx.clone(), id.clone(), carol(), stream, Ok(None))
                .await
                .err(),
            conference::rsvp(ctx.clone(), carol(), room(), body(attend))
                .await
                .err(),
            conference::start(ctx.clone(), carol(), room()).await.err(),
            conference::post_event(ctx.clone(), carol(), room(), body(post))
                .await
                .err(),
            conference::adjourn(ctx.clone(), carol(), room(), body(adjourn))
                .await
                .err(),
            conference::signoff(ctx.clone(), carol(), room(), body(signoff))
                .await
                .err(),
            conference::escalate(ctx.clone(), carol(), room(), body(json!({ "from": me })))
                .await
                .err(),
            conference::settle_invites(ctx.clone(), carol(), id.clone())
                .await
                .err(),
        ];
        // The whole refusal, not only its status.
        answers.map(|refused| format!("{:?}", refused.expect("Carol is always refused")))
    };
    let missing = observe().await;
    assert!(
        missing
            .iter()
            .all(|refused| refused.contains("status: 404"))
    );

    let made = create(&h, "alice", "k", request(&SEATS)).await?;
    assert_eq!(made.summary.id, id, "the room ID is computable");
    let writes = store.writes.load(SeqCst);
    assert_eq!(observe().await, missing, "convening");
    let ctx = &h.requests;
    conference::start(ctx.clone(), person(&h, "alice"), Ok(id.to_string())).await?;
    let writes_started = store.writes.load(SeqCst);
    assert!(writes_started > writes);
    assert_eq!(observe().await, missing, "in session");
    adjourn(&h, &id).await?;
    let writes_closed = store.writes.load(SeqCst);
    assert_eq!(observe().await, missing, "adjourned");
    assert_eq!(
        store.writes.load(SeqCst),
        writes_closed,
        "Carol wrote nothing"
    );

    // Bob holds a seat, so he reads the room and is refused by name.
    conference::get(ctx.clone(), person(&h, "bob"), Ok(id.to_string())).await?;
    let refused = conference::start(ctx.clone(), person(&h, "bob"), Ok(id.to_string())).await;
    assert_eq!(refused.unwrap_err().status(), 403);
    // An unkeyed room has an unguessable ID and answers as it did in 0.4.0.
    let plain = conference::create(ctx.clone(), person(&h, "alice"), None, Ok(request(&SEATS)));
    let plain = Ok(plain.await?.id.to_string());
    let refused = conference::get(ctx.clone(), person(&h, "carol"), plain).await;
    assert_eq!(refused.unwrap_err().status(), 403);
    h.runtime.shutdown().await?;
    Ok(())
}

/// A private origin refuses a keyed retry. The invite that retry would have
/// written must not go out through another seat's RSVP either.
#[tokio::test]
async fn probe_a_private_origin_stops_late_invites_on_every_path() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let seats = ["ios::senator::bob", "web::senator::scout"];
    let made = create(&h, "alice", "k", request(&seats)).await?;
    assert_eq!(invites(&made), [Written, AwaitingPresence]);
    hide(&h, "home").await?;
    let _online = connect(&h, "web", "scout").await?;
    let refused = create(&h, "alice", "k", request(&seats)).await.unwrap_err();
    assert_eq!(refused.status(), 403);
    assert!(store.invites("web").await.is_empty());

    attend(&h, &made.summary.id, seats[0]).await?;
    let leaked = store.invites("web").await;
    assert!(leaked.is_empty(), "invited after the origin went private");
    h.runtime.shutdown().await?;
    Ok(())
}

/// Carol can write to `web` and knows Alice's key. An event of hers under the
/// invite's derived ID must not keep Bob from being invited.
#[tokio::test]
// An accepted limit, documented under "Keyed conferences" in
// docs/architecture.md. This probe records it and is expected to fail.
#[ignore = "accepted limit: the seat stays not_sent"]
async fn probe_a_squatted_invite_id_does_not_suppress_the_invite() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let room = room_of("alice", "senator::lead", "home", "k");
    let target = "web::senator::bob";
    let invite = sins::derived_ids::derived_event_id(&["conference-invite", room.as_str(), target]);
    let decoy = NewEvent::new(
        "web".parse()?,
        Kind::Note,
        Address::senior(&Name::new("carol")?),
        "nothing to see",
    )
    .with_id(invite);
    invoke(&h.requests, &person(&h, "carol"), None, AppendEvent(decoy)).await?;

    let made = create(&h, "alice", "k", request(&[target])).await?;
    assert_eq!(made.summary.id, room);
    assert_eq!(invites(&made), [Written]);
    assert_eq!(store.invites("web").await.len(), 1);
    h.runtime.shutdown().await?;
    Ok(())
}

/// list, get, events and stream leave every registry entry and every log as
/// they were, also for a room that still owes its opening and invites, and
/// for a caller who is refused.
#[tokio::test]
async fn probe_reads_leave_the_whole_store_untouched() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let seats = ["ios::senator::bob", "web::senator::scout"];
    store.crash_after(1, false);
    assert!(create(&h, "alice", "k", request(&seats)).await.is_err());
    store.heal();
    let id = ConferenceId::new(store.rooms().await[0].0.replace("conference:", ""))?;
    let _online = connect(&h, "web", "scout").await?;
    let before = everything(&store).await;
    assert_eq!(before["logs"].get(id.as_str()), None, "the opening is owed");

    let ctx = &h.requests;
    let room = || Ok(id.to_string());
    for who in ["alice", "bob", "carol"] {
        conference::list(ctx.clone(), person(&h, who)).await?;
        let seen = conference::get(ctx.clone(), person(&h, who), room()).await;
        assert_eq!(seen.is_ok(), who != "carol", "{who}");
        for agent in ["lead", "scout", "carol"] {
            let query = serde_json::from_value(json!({ "senator": agent }))?;
            let page = conference::events(ctx.clone(), person(&h, who), room(), Ok(query)).await;
            assert_eq!(
                page.is_ok(),
                (who, agent) == ("alice", "lead"),
                "{who} as {agent}"
            );
            let query = StreamQuery {
                after: Seq::ZERO,
                senator: Some(agent.parse()?),
            };
            let live =
                conference::stream(ctx.clone(), id.clone(), person(&h, who), query, Ok(None));
            assert_eq!(
                live.await.is_ok(),
                (who, agent) == ("alice", "lead"),
                "{who} as {agent}"
            );
        }
    }
    assert_eq!(everything(&store).await, before);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn recovery_includes_fully_seated_rooms() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    store.crash_after(1, false);
    assert!(make(&h, false, &["home::senator::lead"]).await.is_err());
    store.heal();
    let rooms = conference::list(h.requests.clone(), person(&h, "alice")).await?;
    let room = &rooms.conferences[0];
    assert!(store.log(room.id.as_str()).await.is_empty());
    assert!(
        room.seats
            .iter()
            .all(|s| matches!(s.status, SeatStatus::Seated { .. }))
    );
    if room.state != ConferenceState::Adjourned {
        settle(&h, "alice", &room.id).await?;
    }
    h.runtime.shutdown().await?;
    assert_eq!(store.log(room.id.as_str()).await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn settling_recognizes_a_legacy_invite_after_an_interrupted_refresh() -> Result<()> {
    let store = FaultStore::new();
    let id = ConferenceId::new("conf-legacy")?;
    let target = "web::senator::scout";
    let old = json!({
        "id": id, "topic": "Old", "convener": "senator::lead",
        "state": "convening", "floor": sins::FloorState::default(),
        "created_at": "2026-01-01T00:00:00Z", "invited_indices": [],
        "seats": [{"target": target, "committee": "web", "status": {"state": "absent"}}]
    });
    store
        .inner
        .put_registry("conference:conf-legacy", Some(old))
        .await?;
    let h = seeded(&store).await?;
    // 0.4 refresh appended this event, then crashed before saving the seat.
    let payload = json!({
        "conference_id": id, "topic": "Old", "convener": "senator::lead",
        "target": target, "linked_threads": []
    });
    let invite = NewEvent::new(
        "web".parse()?,
        Kind::Note,
        Address::Speaker,
        format!("Conference invited: Old ({target}) — senate://conference/{id}"),
    )
    .with_to(vec!["senator::scout".parse()?])
    .with_meta("conference_id", json!(id))
    .with_meta("conference_invite", payload);
    store.inner.append(invite).await?;
    let _online = connect(&h, "web", "scout").await?;
    assert_eq!(settle(&h, "alice", &id).await?, [Written]);
    h.runtime.shutdown().await?;
    assert_eq!(store.invites("web").await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn settling_rejects_a_managed_agent_name() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    let id = make(&h, true, &LATE).await?;
    let _online = connect(&h, "web", "scout").await?;
    let writes = store.writes.load(SeqCst);
    let result = settle(&h, "lead", &id).await;
    h.runtime.shutdown().await?;
    assert_eq!(result.unwrap_err().status(), 404);
    assert_eq!(store.writes.load(SeqCst), writes);
    Ok(())
}

#[tokio::test]
async fn settling_rechecks_a_bearer_before_recovering_the_opening() -> Result<()> {
    struct Once(AtomicU64);
    #[async_trait]
    impl sins::engine::Authenticate for Once {
        async fn authenticate(&self, _: &str) -> Option<Name> {
            (self.0.fetch_add(1, SeqCst) == 0).then(|| Name::new("alice").unwrap())
        }
    }
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    store.crash_after(1, false);
    assert!(make(&h, true, &SEATS).await.is_err());
    h.runtime.shutdown().await?;
    store.heal();
    let auth = Arc::new(Once(AtomicU64::new(0)));
    let h = launch_with_auth(store.clone(), "memory:", Some(auth.clone())).await?;
    let writes = store.writes.load(SeqCst);
    let id = room_of("alice", "senator::lead", "home", "k");
    let error = host::auth::request(async {
        let who = host::ops::identify(&h.requests, Some("synthetic"))
            .await
            .unwrap();
        conference::settle_invites(h.requests.clone(), who, id)
            .await
            .unwrap_err()
    })
    .await;
    assert_eq!(error.status(), 401);
    assert_eq!(auth.0.load(SeqCst), 2);
    assert_eq!(store.writes.load(SeqCst), writes);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn settlement_continues_past_a_private_or_refusing_first_seat() -> Result<()> {
    for private in [true, false] {
        let store = FaultStore::new();
        let h = seeded(&store).await?;
        store.crash_after(2, false);
        assert!(make(&h, true, &SEATS).await.is_err());
        store.heal();
        let id = room_of("alice", "senator::lead", "home", "k");
        if private {
            hide(&h, "ios").await?;
        } else {
            let occupied =
                sins::derived_ids::derived_event_id(&["conference-invite", id.as_str(), SEATS[0]]);
            let note = NewEvent::new(
                "ios".parse()?,
                Kind::Note,
                Address::senior(&Name::new("carol")?),
                "other note",
            )
            .with_id(occupied);
            invoke(&h.requests, &person(&h, "carol"), None, AppendEvent(note)).await?;
        }
        assert_eq!(settle(&h, "bob", &id).await?, [NotSent, Written]);
        assert!(store.invites("ios").await.is_empty());
        assert_eq!(store.invites("web").await.len(), 1);
        h.runtime.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn settlement_skips_a_missing_opening_after_adjournment() -> Result<()> {
    let store = FaultStore::new();
    let h = seeded(&store).await?;
    store.crash_after(1, false);
    assert!(make(&h, true, &SEATS).await.is_err());
    store.heal();
    let (slot, mut record) = store.rooms().await.pop().unwrap();
    assert!(record["opening"].is_object());
    record["state"] = json!("adjourned");
    store.inner.put_registry(&slot, Some(record)).await?;
    let id = room_of("alice", "senator::lead", "home", "k");
    let writes = store.writes.load(SeqCst);
    assert_eq!(settle(&h, "alice", &id).await?, [NotSent, NotSent]);
    assert_eq!(store.writes.load(SeqCst), writes);
    h.runtime.shutdown().await?;
    Ok(())
}
