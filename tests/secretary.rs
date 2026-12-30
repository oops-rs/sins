#![cfg(all(feature = "assembly", feature = "log"))]
//! Secretaries the Speaker appoints for named committees, and the requests
//! they and their chairs hand over. Synthetic identities; in-memory or
//! `tempfile` stores.
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sins::{
    Address, Admin, Administration, Appended, AppointmentBasis, CommitteeId, CommitteeSeatAction,
    DelegationPermit, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Handoff,
    HandoffBasis, HandoffLapse, Kind, MirrorRef, Name, NewEvent, Origin, Principal, RosterConfig,
    SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    api::{
        AppointChair, ChairInfo, HandoffDirection, HandoffEntry, HandoffInfo, Heartbeat,
        ScopeState, SecretaryScope, SetCommitteeArchive, SetCommitteeSeat, SetCommitteeVisibility,
        SetSecretaryScope, code,
    },
    engine::{
        ApiFailure, Authenticate, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::roles::{appoint_chair, list_secretary_scopes, set_secretary_scope},
            procedure::invoke,
        },
        procedure::{
            AcceptHandoff, AppendEvent, GetChair, PutChair, ReadDelegation, ReadEvents,
            ReadHandoff, ReadHandoffs, SendHeartbeat, SetArchive, SetSeat, SetVisibility,
        },
    },
    meta,
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use tokio::sync::Notify;

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

/// Refuses to append a secretary's appointment, its end or a copy from
/// elsewhere on some committees, or stores it and loses the reply.
struct Faulty {
    inner: Arc<dyn LogStore>,
    failing: Mutex<BTreeSet<CommitteeId>>,
    lose_reply: AtomicBool,
    /// Stop at the next one of these, until told to go on.
    hold: Mutex<Option<At>>,
    held: Notify,
    go_on: Notify,
    /// Stop once after this many more steps, counting down from here. A step
    /// is one read or write of a log or the registry, already done.
    steps: AtomicUsize,
    /// How often a log or the registry was read.
    reads: AtomicUsize,
    /// How often every mandate was read.
    mandate_scans: AtomicUsize,
    /// What becomes of the next writes that match.
    fault: Mutex<Option<Fault>>,
    /// No log can be read, though single events can.
    unreadable: AtomicBool,
    late: Arc<Late>,
    /// Decides about every write instead of the above.
    script: Option<late::model::Script>,
}

enum Write<'a> {
    Append(&'a NewEvent),
    Put(&'a str, Option<&'a serde_json::Value>),
}

struct Fault {
    hits: Box<dyn Fn(&Write<'_>) -> bool + Send>,
    act: Act,
    times: usize,
}

#[derive(Clone, Copy, Debug)]
enum Act {
    /// It is not stored.
    Fail,
    /// It is stored, and the caller gets an error.
    LoseReply,
    /// It is stored once released, also when its caller has gone away: SQLite
    /// finishes a write it began.
    Late,
    /// Its caller waits for the store until told to go on. Then it is stored.
    Hold,
    /// As [`Act::Late`], and the append panics, which ends the committee's
    /// writer while the write is on its way.
    Die,
    /// The writer gets an error, and it is stored once released.
    ErrorThenStore,
}

#[derive(Default)]
struct Late {
    release: Notify,
    stored: Notify,
}

fn injected<T>() -> Stored<T> {
    Err(LogError::Task("injected".into()))
}

#[derive(Clone, Copy, PartialEq)]
enum At {
    /// After reading one mandate.
    Mandate,
    /// Before storing a new mandate.
    NewMandate,
    /// Before storing which committees a secretary covers.
    Scope,
    /// Before writing a secretary's appointment to a log.
    Appointment,
    /// Before writing a standing order's run to a log.
    OrderRun,
    /// Before writing a standing order, or a change of its state, to a log.
    Order,
}

impl Faulty {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Self::scripted(inner, None)
    }

    fn scripted(inner: Arc<dyn LogStore>, script: Option<late::model::Script>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            failing: Default::default(),
            lose_reply: Default::default(),
            hold: Default::default(),
            held: Default::default(),
            go_on: Default::default(),
            steps: Default::default(),
            reads: Default::default(),
            mandate_scans: Default::default(),
            fault: Default::default(),
            unreadable: Default::default(),
            late: Default::default(),
            script,
        })
    }

    fn next(&self, times: usize, act: Act, hits: impl Fn(&Write<'_>) -> bool + Send + 'static) {
        let hits = Box::new(hits);
        *self.fault.lock().unwrap() = Some(Fault { hits, act, times });
    }

    fn fault(&self, write: Write<'_>) -> Option<Act> {
        let mut fault = self.fault.lock().unwrap();
        let hit = fault.as_mut().filter(|f| f.times > 0 && (f.hits)(&write))?;
        hit.times -= 1;
        Some(hit.act)
    }

    /// Every write [`Faulty::next`] named has come.
    fn spent(&self) -> bool {
        let fault = self.fault.lock().unwrap();
        fault.as_ref().is_none_or(|f| f.times == 0)
    }

    async fn pause(&self, at: At) {
        let hit = self.hold.lock().unwrap().take_if(|hold| *hold == at);
        if hit.is_some() {
            self.held.notify_one();
            self.go_on.notified().await;
        }
    }

    async fn step(&self) {
        let left = self
            .steps
            .try_update(Relaxed, Relaxed, |n| n.checked_sub(1));
        if left == Ok(1) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
    }

    fn fail(&self, committees: &[&str]) {
        *self.failing.lock().unwrap() = committees.iter().map(|c| at(c)).collect();
    }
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
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
        let bindings = bindings.to_vec();
        if let Some(script) = &self.script {
            return script.append(self.inner.as_ref(), event, &bindings).await;
        }
        match self.fault(Write::Append(&event)) {
            Some(Act::Fail) => return injected(),
            Some(Act::LoseReply) => {
                self.inner.append_bound(event, &bindings).await?;
                return injected();
            }
            Some(Act::Late) => unreachable!("only a registry write is late"),
            Some(Act::Hold) => {
                self.held.notify_one();
                self.go_on.notified().await;
            }
            Some(Act::ErrorThenStore) => {
                let (inner, late) = (self.inner.clone(), self.late.clone());
                tokio::spawn(async move {
                    late.release.notified().await;
                    let stored = inner.append_bound(event, &bindings).await;
                    late.stored.notify_one();
                    stored
                });
                return injected();
            }
            Some(Act::Die) => {
                let (inner, late) = (self.inner.clone(), self.late.clone());
                tokio::spawn(async move {
                    late.release.notified().await;
                    let stored = inner.append_bound(event, &bindings).await;
                    late.stored.notify_one();
                    stored
                });
                panic!("injected: the writer dies during an append");
            }
            None => {}
        }
        if event.meta.contains_key(meta::SECRETARY_APPOINTMENT) {
            self.pause(At::Appointment).await;
        }
        if event.meta.contains_key(meta::ORDER_RUN) {
            self.pause(At::OrderRun).await;
        }
        if event.meta.contains_key(meta::STANDING_ORDER) {
            self.pause(At::Order).await;
        }
        let hit = (event.meta.contains_key(meta::SECRETARY_APPOINTMENT)
            || event.meta.contains_key(meta::ORIGIN))
            && self.failing.lock().unwrap().contains(&event.committee);
        if !hit {
            let done = self.inner.append_bound(event, &bindings).await;
            self.step().await;
            return done;
        }
        if self.lose_reply.load(Relaxed) {
            self.inner.append_bound(event, &bindings).await?;
        }
        injected()
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.reads.fetch_add(1, Relaxed);
        if self.unreadable.load(Relaxed) || self.script.as_ref().is_some_and(|s| s.unreadable(c)) {
            return injected();
        }
        let page = self.inner.read(c, after, limit).await;
        self.step().await;
        page
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, n).await
    }
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, seq: Seq) -> Stored<()> {
        self.inner.set_cursor(c, o, n, seq).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.reads.fetch_add(1, Relaxed);
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.reads.fetch_add(1, Relaxed);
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
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, serde_json::Value)>> {
        self.reads.fetch_add(1, Relaxed);
        if "joint:".starts_with(prefix) {
            self.mandate_scans.fetch_add(1, Relaxed);
        }
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<serde_json::Value>> {
        self.reads.fetch_add(1, Relaxed);
        let found = self.inner.registry_value(key).await;
        self.step().await;
        if key.starts_with("joint:") {
            self.pause(At::Mandate).await;
        }
        found
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: serde_json::Value) -> Stored<bool> {
        if key.starts_with("joint:") {
            self.pause(At::NewMandate).await;
        }
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, serde_json::Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<serde_json::Value>) -> Stored<()> {
        if let Some(script) = &self.script {
            return script.put_registry(self.inner.as_ref(), key, value).await;
        }
        match self.fault(Write::Put(key, value.as_ref())) {
            Some(Act::Fail) => return injected(),
            Some(Act::LoseReply) => {
                self.inner.put_registry(key, value).await?;
                return injected();
            }
            Some(Act::Die | Act::Hold | Act::ErrorThenStore) => unreachable!("only for an append"),
            Some(Act::Late) => {
                self.held.notify_one();
                let (inner, late, key) = (self.inner.clone(), self.late.clone(), key.to_owned());
                let write = tokio::spawn(async move {
                    late.release.notified().await;
                    let stored = inner.put_registry(&key, value).await;
                    late.stored.notify_one();
                    stored
                });
                return write.await.unwrap();
            }
            None => {}
        }
        if key.starts_with("secretary-scope:") {
            self.pause(At::Scope).await;
        }
        let done = self.inner.put_registry(key, value).await;
        self.step().await;
        done
    }
}

struct Senate(Host, Arc<Admin>);

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn at(c: &str) -> CommitteeId {
    CommitteeId::new(c).unwrap()
}

fn request(committee: &str, from: &str, to: &str) -> NewEvent {
    let from = Address::senator(&seat(from));
    NewEvent::new(at(committee), Kind::Request, from, "build it").to(Address::senator(&seat(to)))
}

/// A request from `from` on one committee to the chair of another.
fn across(from_committee: &str, from: &str, to_committee: &str) -> NewEvent {
    let from = Address::senator(&seat(from));
    NewEvent::new(at(from_committee), Kind::Request, from, "build it")
        .with_meta(meta::INTENDED, format!("{to_committee}::chair").into())
}

fn appointing(by: Option<&str>, committee: &str, chair: &str) -> AppointChair {
    AppointChair {
        id: EventId::new(),
        committee: at(committee),
        senator: seat(chair),
        acted_by: by.map(seat),
        expected: None,
        unverified: false,
    }
}

fn memory() -> Arc<dyn LogStore> {
    Arc::new(MemoryStore::new())
}

const AGENTS: [&str; 7] = [
    "clerk",
    "ios-lead",
    "web-lead",
    "ops-lead",
    "next",
    "worker",
    "bob-agent",
];

impl Senate {
    async fn open(store: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        Self::open_with(store, speaker, None).await
    }

    /// As [`Senate::open`], with `auth` in place of the configured tokens.
    async fn open_with(
        store: Arc<dyn LogStore>,
        speaker: &str,
        auth: Option<Arc<dyn Authenticate>>,
    ) -> Result<Self> {
        let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
        let agents = AGENTS.map(|agent| {
            let owner = if agent == "bob-agent" { &bob } else { &alice };
            SeatedAgent::new(seat(agent), owner.clone())
        });
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
            agents: agents.into(),
            speaker: Some(format!("senator::{speaker}").parse()?),
            ..Default::default()
        };
        let mut config = ServerConfig::new(
            roster,
            vec![
                TokenConfig::with_token(alice.clone(), "alice-token"),
                TokenConfig::with_token(bob.clone(), "bob-token"),
            ],
        );
        config.owners = vec![alice.clone()];
        let local = if speaker == "bob" { &bob } else { &alice }.clone();
        let builder = Server::builder(config, store);
        let (hosted, admin) = assembly::launch(
            match auth {
                Some(auth) => builder.auth(auth),
                None => builder,
            },
            Administration::ServicesAndGovernance,
            Some(local),
            [alice, bob].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self(hosted, admin))
    }

    /// Three committees with every agent seated, and the switch on.
    async fn ready(store: Arc<dyn LogStore>) -> Result<Self> {
        Self::open(store, "alice").await?.seated().await
    }

    async fn seated(self) -> Result<Self> {
        for committee in ["ios", "web", "ops"] {
            self.join_all(committee).await?;
        }
        self.1.set_appointed_authority(true).await?;
        Ok(self)
    }

    /// `clerk` covers ios and web and has appointed a chair on each.
    async fn staffed(store: Arc<dyn LogStore>) -> Result<Self> {
        Self::ready(store).await?.with_chairs().await
    }

    async fn with_chairs(self) -> Result<Self> {
        self.cover(&["ios", "web"]).await?;
        self.appoint_as("clerk", "ios", "ios-lead").await?;
        self.appoint_as("clerk", "web", "web-lead").await?;
        Ok(self)
    }

    fn local(&self) -> host::ops::Person {
        let local = self.0.local.as_ref().unwrap();
        local.identify(&self.0.requests).unwrap()
    }

    fn remote(&self, who: &str) -> host::ops::Person {
        let managed = &self.0.managed[&Name::new(who).unwrap()];
        managed.identify(&self.0.requests).unwrap()
    }

    async fn join_all(&self, committee: &str) -> Result {
        for agent in AGENTS {
            let owner = if agent == "bob-agent" { "bob" } else { "alice" };
            let from = Address::senator(&seat(agent));
            let note = NewEvent::new(at(committee), Kind::Note, from, "ready");
            let ctx = &self.0.requests;
            Box::pin(invoke(ctx, &self.remote(owner), None, AppendEvent(note))).await?;
            self.beat(committee, agent, owner).await?;
        }
        Ok(())
    }

    async fn beat(&self, committee: &str, agent: &str, owner: &str) -> Result {
        self.heartbeat(committee, agent, owner, false).await
    }

    async fn heartbeat(&self, committee: &str, agent: &str, owner: &str, left: bool) -> Result {
        let beat = Heartbeat {
            agent: seat(agent),
            dir: None,
            branch: None,
            sessions: 1,
            cursor: Seq::ZERO,
            left,
            paused: false,
            hosted: None,
        };
        let beat = SendHeartbeat(at(committee), beat);
        Box::pin(invoke(&self.0.requests, &self.remote(owner), None, beat)).await?;
        Ok(())
    }

    async fn set(&self, id: &EventId, secretary: &str, to: &[&str]) -> Reply<SecretaryScope> {
        let change = SetSecretaryScope {
            id: id.clone(),
            secretary: seat(secretary),
            committees: to.iter().map(|c| at(c)).collect(),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        set_secretary_scope(&self.0.requests, &self.local(), change).await
    }

    async fn cover(&self, committees: &[&str]) -> Reply<SecretaryScope> {
        self.set(&EventId::new(), "clerk", committees).await
    }

    async fn appoint(&self, committee: &str, chair: &str) -> Reply<ChairInfo> {
        let change = appointing(None, committee, chair);
        Ok(appoint_chair(&self.0.requests, &self.local(), change)
            .await?
            .chair)
    }

    async fn appoint_as(&self, by: &str, committee: &str, chair: &str) -> Reply<ChairInfo> {
        let change = appointing(Some(by), committee, chair);
        Ok(appoint_chair(&self.0.requests, &self.local(), change)
            .await?
            .chair)
    }

    async fn info(&self, committee: &str) -> Result<ChairInfo> {
        let read = GetChair(at(committee));
        Ok(Box::pin(invoke(&self.0.requests, &self.remote("alice"), None, read)).await?)
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let append = AppendEvent(event);
        let sent = Box::pin(invoke(
            &self.0.requests,
            &self.remote("alice"),
            None,
            append,
        ))
        .await?;
        Ok(sent.event)
    }

    async fn accept(&self, root: &Event, chair: &str) -> Reply<Event> {
        let accept = AcceptHandoff {
            committee: root.committee.clone(),
            root: root.seq,
            chair: seat(chair),
        };
        let accepted = Box::pin(invoke(
            &self.0.requests,
            &self.remote("alice"),
            None,
            accept,
        ))
        .await?;
        Ok(accepted.event)
    }

    async fn state(&self, event: &Event) -> Reply<HandoffInfo> {
        let read = ReadHandoff(event.committee.clone(), event.seq);
        let alice = self.remote("alice");
        let read = Box::pin(invoke(&self.0.requests, &alice, None, read)).await?;
        Ok(read.expect("a handed request"))
    }

    async fn permit(&self, event: &Event) -> Reply<Option<DelegationPermit>> {
        let read = ReadDelegation(event.committee.clone(), event.seq);
        Box::pin(invoke(&self.0.requests, &self.remote("alice"), None, read)).await
    }

    async fn events(&self, committee: &str) -> Result<Vec<Event>> {
        let mut events: Vec<Event> = Vec::new();
        loop {
            let after = events.last().map_or(Seq::ZERO, |e| e.seq);
            let query = serde_json::from_value(serde_json::json!({"after": after}))?;
            let read = ReadEvents(at(committee), query);
            let page =
                Box::pin(invoke(&self.0.requests, &self.remote("alice"), None, read)).await?;
            events.extend(page.events);
            if !page.has_more {
                return Ok(events);
            }
        }
    }

    /// The copy of `sent` that `committee` received.
    async fn delivered(&self, committee: &str, sent: &Event) -> Result<Option<Event>> {
        Ok(self.events(committee).await?.into_iter().find(|e| {
            e.kind == sent.kind
                && Origin::of(e).is_some_and(|o| {
                    o.thread == sent.seq && o.locator.committee() == Some(&sent.committee)
                })
        }))
    }

    async fn seat_change(&self, committee: &str, who: &str, action: CommitteeSeatAction) -> Result {
        let change = SetCommitteeSeat {
            id: EventId::new(),
            senator: seat(who),
            action,
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        let change = SetSeat(at(committee), change);
        Box::pin(invoke(
            &self.0.requests,
            &self.remote("alice"),
            None,
            change,
        ))
        .await?;
        Ok(())
    }

    async fn stop(self) -> Result {
        Ok(self.0.runtime.shutdown().await?)
    }
}

fn senator(name: &str) -> Address {
    Address::senator(&seat(name))
}

/// The secretary's appointments a handed request rests on, here and there.
fn secretary_basis(event: &Event) -> (EventId, Option<EventId>) {
    match Handoff::of(event).expect("handed over").basis {
        HandoffBasis::Secretary {
            secretary,
            appointment,
            sending,
            ..
        } if secretary == seat("clerk") => (appointment, sending),
        other => panic!("{other:?}"),
    }
}

fn covered(scope: &SecretaryScope) -> Vec<&str> {
    scope.committees.iter().map(|(c, _)| c.as_str()).collect()
}

fn pending(scope: &SecretaryScope) -> Vec<(&str, bool)> {
    let pending = scope.pending.iter();
    pending.map(|p| (p.committee.as_str(), p.removal)).collect()
}

#[tokio::test]
async fn a_secretary_appoints_chairs_only_where_the_speaker_put_it() -> Result {
    let s = Senate::ready(memory()).await?;
    assert!(s.appoint_as("clerk", "ios", "ios-lead").await.is_err());
    let id = EventId::new();
    let scope = s.set(&id, "clerk", &["ios", "web"]).await?;
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ios", "web"], vec![])
    );
    assert!(
        scope
            .committees
            .iter()
            .all(|(_, a)| a.id == id && a.by == seat("alice"))
    );

    let info = s.appoint_as("clerk", "ios", "ios-lead").await?;
    let term = info.appointment().expect("appointed").clone();
    assert_eq!(term.by, seat("clerk"));
    let basis = AppointmentBasis::Secretary {
        secretary: seat("clerk"),
        appointment: id.clone(),
    };
    assert_eq!(term.basis, basis);
    // The chair then assigns work on its own authority.
    let work = s.send(request("ios", "ios-lead", "worker")).await?;
    let auth = ExecutionAuthPayload::of(&work).expect("authorized");
    assert!(
        matches!(auth.mode, ExecutionAuthMode::Appointed { appointment, .. } if appointment == term.id)
    );
    assert!(s.permit(&work).await?.is_some());

    // A secretary is not a chair's worker on its own committee.
    let back = s.send(request("ios", "ios-lead", "clerk")).await?;
    assert_eq!(ExecutionAuthPayload::of(&back), None);

    // Another person's secretary acts only at that person's machine.
    s.set(&EventId::new(), "bob-agent", &["ops"]).await?;
    assert!(s.appoint_as("bob-agent", "ops", "ops-lead").await.is_err());

    // Not elsewhere, not itself, and nobody passes for it.
    assert!(s.appoint_as("clerk", "ops", "ops-lead").await.is_err());
    assert!(s.appoint_as("clerk", "ios", "clerk").await.is_err());
    assert!(s.appoint_as("next", "ios", "next").await.is_err());
    assert!(s.appoint_as("ios-lead", "ios", "next").await.is_err());
    assert!(s.appoint_as("bob-agent", "ios", "next").await.is_err());
    let ctx = &s.0.requests;
    for who in ["alice", "bob"] {
        let person = s.remote(who);
        let ios = at("ios");
        for by in [None, Some("clerk")] {
            let change = appointing(by, "ios", "next");
            assert!(appoint_chair(ctx, &person, change).await.is_err());
        }
        let change = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat("next"),
            committees: vec![ios],
            acted_by: None,
            expected: None,
            unverified: false,
        };
        assert!(set_secretary_scope(ctx, &person, change).await.is_err());
        assert!(list_secretary_scopes(ctx, &person, None).await.is_err());
        let put = PutChair {
            committee: at("ios"),
            senator: seat("next"),
            acted_by: None,
        };
        assert!(invoke(ctx, &person, None, put).await.is_err());
    }
    assert_eq!(s.info("ios").await?.appointment(), Some(&term));

    // It may replace a chair the Speaker appointed.
    s.appoint("web", "next").await?;
    let info = s.appoint_as("clerk", "web", "web-lead").await?;
    assert_eq!(
        info.appointment().map(|a| &a.chair),
        Some(&seat("web-lead"))
    );
    Ok(())
}

#[tokio::test]
async fn nothing_is_appointed_or_handed_over_while_the_switch_is_off() -> Result {
    let s = Senate::staffed(memory()).await?;
    let held = s.send(request("ios", "clerk", "ios-lead")).await?;
    s.1.set_appointed_authority(false).await?;
    assert!(s.accept(&held, "ios-lead").await.is_err());
    assert!(s.cover(&["ios", "web", "ops"]).await.is_err());
    assert!(s.appoint_as("clerk", "ios", "next").await.is_err());
    let plain = s.send(request("ios", "clerk", "ios-lead")).await?;
    assert_eq!(Handoff::of(&plain), None);
    let crossing = s.send(across("ios", "ios-lead", "web")).await?;
    assert_eq!(crossing.to, [Address::Speaker]);
    // The refused change was not kept to take effect later.
    s.1.set_appointed_authority(true).await?;
    let scopes = list_secretary_scopes(&s.0.requests, &s.local(), None).await?;
    assert_eq!(
        (covered(&scopes[0]), pending(&scopes[0])),
        (vec!["ios", "web"], vec![])
    );
    // Taking authority away needs no switch.
    s.1.set_appointed_authority(false).await?;
    assert!(covered(&s.cover(&[]).await?).is_empty());
    Ok(())
}

#[tokio::test]
async fn a_chair_starts_on_a_secretarys_request_only_once_it_accepts() -> Result {
    let s = Senate::staffed(memory()).await?;
    let root = s.send(request("ios", "clerk", "ios-lead")).await?;
    let held = s
        .info("ios")
        .await?
        .secretary(&seat("clerk"))
        .unwrap()
        .id
        .clone();
    assert_eq!(secretary_basis(&root), (held.clone(), None));
    assert_eq!(
        ExecutionAuthPayload::of(&root),
        None,
        "nobody authorized it"
    );
    let people = sins::People::default();
    assert!(!sins::needs_triage(&root, &people), "no person is asked");
    assert_eq!(s.permit(&root).await?, None);

    for other in ["next", "clerk", "web-lead"] {
        assert!(s.accept(&root, other).await.is_err(), "{other} accepted it");
    }
    let accepted = s.accept(&root, "ios-lead").await?;
    assert_eq!(accepted.from, Address::senator(&seat("ios-lead")));
    assert_eq!(
        s.accept(&root, "ios-lead").await?,
        accepted,
        "twice is once"
    );
    let permit = s.permit(&root).await?.expect("may start");
    let may_start = (permit.event_id, permit.seat, permit.owner);
    let expected = (root.id.clone(), seat("ios-lead"), Name::new("alice")?);
    assert_eq!(may_start, expected);

    // A secretary works through the chair, and never past another person.
    let direct = s.send(request("ios", "clerk", "worker")).await?;
    assert_eq!(
        (Handoff::of(&direct), s.permit(&direct).await?),
        (None, None)
    );
    s.appoint_as("clerk", "ios", "bob-agent").await?;
    assert_eq!(
        s.permit(&root).await?,
        None,
        "the chair that accepted it left"
    );
    let foreign = s.send(request("ios", "clerk", "bob-agent")).await?;
    assert_eq!(Handoff::of(&foreign), None);
    // Nor on a committee it does not cover.
    s.appoint("ops", "ops-lead").await?;
    let outside = s.send(request("ops", "clerk", "ops-lead")).await?;
    assert_eq!(Handoff::of(&outside), None);

    // Nobody writes the marks themselves.
    let mark = Handoff::of(&root).unwrap().value();
    let forged = [
        request("ios", "clerk", "ios-lead").with_meta(meta::HANDOFF, mark),
        request("ios", "ios-lead", "worker")
            .with_meta(meta::HANDOFF_ACCEPTED, held.to_string().into()),
        request("ios", "ios-lead", "worker").with_meta(meta::SECRETARY_APPOINTMENT, true.into()),
    ];
    for event in forged {
        assert_eq!(s.send(event).await.unwrap_err().status(), 403);
    }
    Ok(())
}

#[tokio::test]
async fn removal_ends_what_was_not_accepted_and_keeps_the_rest() -> Result {
    let s = Senate::staffed(memory()).await?;
    let first = s.info("ios").await?.secretaries[0].id.clone();
    let taken = s.send(request("ios", "clerk", "ios-lead")).await?;
    let waiting = request("ios", "clerk", "ios-lead");
    let untaken = s.send(waiting.clone()).await?;
    s.accept(&taken, "ios-lead").await?;

    let scope = s.cover(&["web"]).await?;
    assert_eq!(covered(&scope), ["web"]);
    let [(committee, chair)] = scope.chairs.as_slice() else {
        panic!("the chair it leaves behind is listed: {scope:?}");
    };
    assert_eq!(
        (committee.as_str(), &chair.chair),
        ("ios", &seat("ios-lead"))
    );
    assert!(s.appoint_as("clerk", "ios", "next").await.is_err());
    assert!(s.accept(&untaken, "ios-lead").await.is_err());
    assert!(s.permit(&taken).await?.is_some(), "accepted work goes on");
    assert!(
        s.permit(&s.send(request("ios", "ios-lead", "worker")).await?)
            .await?
            .is_some()
    );
    let new = s.send(request("ios", "clerk", "ios-lead")).await?;
    assert_eq!(Handoff::of(&new), None);

    // Appointed again, it is a new appointment. The old request stays ended,
    // a retry of it included.
    s.cover(&["ios", "web"]).await?;
    let info = s.info("ios").await?;
    assert_ne!(info.secretary(&seat("clerk")).unwrap().id, first);
    assert!(info.secretaries[0].ended.is_some());
    assert_eq!(s.send(waiting).await?, untaken);
    assert!(s.accept(&untaken, "ios-lead").await.is_err());
    let fresh = s.send(request("ios", "clerk", "ios-lead")).await?;
    s.accept(&fresh, "ios-lead").await?;

    // Removing its seat ends the appointment there as well.
    s.seat_change("web", "clerk", CommitteeSeatAction::Unseat)
        .await?;
    assert_eq!(s.info("web").await?.secretary(&seat("clerk")), None);
    s.seat_change("web", "clerk", CommitteeSeatAction::Join)
        .await?;
    assert!(s.appoint_as("clerk", "web", "next").await.is_err());

    // A closed thread is not accepted.
    let closed = s.send(request("ios", "clerk", "ios-lead")).await?;
    let status = StatusPayload::new(StatusState::Archived);
    let done = NewEvent::new(at("ios"), Kind::Status, closed.from.clone(), "")
        .in_thread(closed.seq)
        .with_meta(meta::STATUS, serde_json::to_value(status)?);
    s.send(done).await?;
    assert!(s.accept(&closed, "ios-lead").await.is_err());
    Ok(())
}

#[tokio::test]
async fn chairs_one_secretary_covers_ask_each_other_directly() -> Result {
    let s = Senate::staffed(memory()).await?;
    let ask = across("ios", "ios-lead", "web");
    let sent = s.send(ask.clone()).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    assert_eq!(copy.from, Address::Committee, "never in the Speaker's name");
    assert_eq!(copy.on_behalf_of, Some(sent.from.clone()));
    let handoff = Handoff::of(&copy).expect("handed over");
    let web = s.info("web").await?;
    let ios = s.info("ios").await?;
    let here = web.secretary(&seat("clerk")).unwrap().id.clone();
    let there = ios.secretary(&seat("clerk")).unwrap().id.clone();
    assert_eq!(secretary_basis(&copy), (here, Some(there)));
    assert_eq!(handoff.term, web.appointment().unwrap().id);
    let source = handoff.source.expect("from elsewhere");
    assert_eq!((source.committee, source.sent), (at("ios"), sent.ts));
    assert_eq!(ExecutionAuthPayload::of(&copy), None);
    assert_eq!(s.permit(&copy).await?, None);

    // Only the receiving chair decides, and a retry adds nothing.
    assert!(s.accept(&copy, "ios-lead").await.is_err());
    s.accept(&copy, "web-lead").await?;
    assert!(s.permit(&copy).await?.is_some());
    assert_eq!(s.permit(&sent).await?, None, "the sender gets no permit");
    let before = s.events("web").await?.len();
    assert_eq!(s.send(ask).await?, sent);
    assert_eq!(s.events("web").await?.len(), before);
    // The answer goes back to where it was asked.
    let answer = NewEvent::new(at("web"), Kind::Answer, copy.to[0].clone(), "done");
    s.send(answer.in_thread(copy.seq)).await?;
    assert!(
        s.events("ios")
            .await?
            .iter()
            .any(|e| { e.kind == Kind::Answer && e.thread == Some(sent.seq) && e.body == "done" })
    );

    // No shared secretary, no appointment, or another person's chair: the
    // desk takes it, as before.
    s.appoint("ops", "ops-lead").await?;
    for (from, committee, to) in [
        ("ios-lead", "ios", "ops"),
        ("worker", "ios", "web"),
        ("ops-lead", "ops", "web"),
    ] {
        let sent = s.send(across(committee, from, to)).await?;
        assert_eq!(sent.to, [Address::Speaker], "{from} -> {to}");
        assert_eq!(s.delivered(to, &sent).await?, None);
    }
    s.appoint("web", "bob-agent").await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    assert_eq!(sent.to, [Address::Speaker]);
    Ok(())
}

#[tokio::test]
async fn a_private_committee_takes_no_part() -> Result {
    let s = Senate::staffed(memory()).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    let hide = SetCommitteeVisibility {
        private: true,
        members: None,
        id: EventId::new(),
    };
    let hide = SetVisibility(at("web"), hide);
    invoke(&s.0.requests, &s.local(), None, hide).await?;
    assert!(s.accept(&copy, "web-lead").await.is_err());
    // From outside it is a committee that is not there: the desk's to answer.
    let before = s.events("web").await?.len();
    for gone in ["web", "nowhere"] {
        let sent = s.send(across("ios", "ios-lead", gone)).await?;
        assert_eq!(sent.to, [Address::Speaker]);
        assert_eq!(Handoff::of(&sent), None);
    }
    assert_eq!(s.events("web").await?.len(), before);
    assert!(s.send(across("web", "web-lead", "ios")).await.is_err());
    // Its own secretary still works there.
    let inside = s.send(request("web", "clerk", "web-lead")).await?;
    s.accept(&inside, "web-lead").await?;
    Ok(())
}

/// Run `act` against a removal of the secretary, delayed a little longer each
/// round, and check both orders happen.
macro_rules! race {
    ($s:ident, $act:expr, $check:expr) => {{
        let mut seen = [0; 2];
        for round in 0..60 {
            $s.cover(&["ios", "web"]).await?;
            let removal = async {
                for _ in 0..round {
                    tokio::task::yield_now().await;
                }
                $s.cover(&[]).await
            };
            let (acted, scope) = tokio::join!($act, removal);
            assert!(covered(&scope?).is_empty());
            let first: bool = $check(acted).await?;
            seen[usize::from(first)] += 1;
        }
        assert!(
            seen.iter().all(|n| *n > 0),
            "one order never happened: {seen:?}"
        );
    }};
}

#[tokio::test]
async fn removal_and_every_use_of_it_are_decided_in_one_order() -> Result {
    let s = Senate::staffed(memory()).await?;
    let s = &s;
    let ended = |committee: &'static str| async move {
        let info = s.info(committee).await?;
        let last = info.secretaries.last().unwrap().ended.expect("ended");
        Result::Ok((info, last))
    };

    // Appointing a chair.
    race!(s, s.appoint_as("clerk", "ios", "next"), |acted: Reply<
        ChairInfo,
    >| async move {
        let (info, last) = ended("ios").await?;
        let term = info.appointments.last().unwrap().clone();
        let won = acted.is_ok();
        assert_eq!(won, term.chair == seat("next") && term.ended.is_none());
        assert!(!won || term.since < last, "appointed after the removal");
        s.appoint("ios", "ios-lead").await?;
        Result::Ok(won)
    });

    // Accepting its request.
    let accept = || async {
        let root = s.send(request("ios", "clerk", "ios-lead")).await?;
        if Handoff::of(&root).is_none() {
            return Ok(None);
        }
        Reply::Ok(Some((root.clone(), s.accept(&root, "ios-lead").await)))
    };
    race!(s, accept(), |acted: Reply<
        Option<(Event, Reply<Event>)>,
    >| async move {
        let (_, last) = ended("ios").await?;
        let Some((root, accepted)) = acted? else {
            return Result::Ok(false);
        };
        assert!(root.seq < last);
        assert_eq!(s.permit(&root).await?.is_some(), accepted.is_ok());
        Result::Ok(match accepted {
            Ok(event) => {
                assert!(event.seq < last, "accepted after the removal");
                true
            }
            Err(_) => false,
        })
    });

    // Asking another committee.
    s.appoint("web", "web-lead").await?;
    let ask = || async {
        let event = across("ios", "ios-lead", "web");
        (event.id.clone(), s.send(event).await)
    };
    race!(s, ask(), |(id, _): (EventId, Reply<Event>)| async move {
        let (_, last) = ended("web").await?;
        let sent = s.events("ios").await?.into_iter().find(|e| e.id == id);
        let copy = match &sent {
            Some(sent) => s.delivered("web", sent).await?,
            None => None,
        };
        if let Some(copy) = &copy {
            assert!(copy.seq < last, "delivered after the removal");
            assert!(s.accept(copy, "web-lead").await.is_err());
        }
        Result::Ok(copy.is_some())
    });
    Ok(())
}

#[tokio::test]
async fn an_interrupted_change_resumes_without_reviving_what_ended() -> Result {
    for lose_reply in [false, true] {
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite:{}", dir.path().join("log.db").display());
        let store = Faulty::over(storage::connect(&url).await?);
        store.lose_reply.store(lose_reply, Relaxed);
        let s = Senate::ready(store.clone()).await?;
        let first = EventId::new();
        s.set(&first, "clerk", &["ios", "web"]).await?;

        // ios is to go and ops to come. While ios has not recorded its end,
        // ops must not gain the secretary.
        let second = EventId::new();
        store.fail(&["ios"]);
        let scope = s.set(&second, "clerk", &["web", "ops"]).await?;
        if lose_reply {
            assert_eq!(pending(&scope), [("ops", false)]);
        } else {
            assert_eq!(pending(&scope), [("ios", true), ("ops", false)]);
            assert!(scope.pending[0].reason.is_some());
            assert_eq!(covered(&scope), ["ios", "web"]);
        }
        assert_eq!(s.info("ops").await?.secretaries, []);
        s.stop().await?;

        // Startup finishes the same change.
        let s = Senate::open(storage::connect(&url).await?, "alice").await?;
        let scope = list_secretary_scopes(&s.0.requests, &s.local(), None)
            .await?
            .remove(0);
        assert_eq!(
            (covered(&scope), pending(&scope)),
            (vec!["ops", "web"], vec![])
        );
        assert_eq!(scope.change, second);
        let web = s.info("web").await?.secretaries;
        assert_eq!(
            (web.len(), &web[0].id),
            (1, &first),
            "untouched where it stayed"
        );
        assert_eq!(s.info("ops").await?.secretaries[0].id, second);

        // Late retries: this one adds nothing, the one before is refused, and
        // an ID never names another change.
        let events = s.events("ops").await?.len();
        assert_eq!(s.set(&second, "clerk", &["web", "ops"]).await?, scope);
        assert_eq!(s.events("ops").await?.len(), events);
        assert!(s.set(&first, "clerk", &["ios", "web"]).await.is_err());
        assert!(s.set(&second, "clerk", &["ios"]).await.is_err());
        assert_eq!(s.info("ios").await?.secretary(&seat("clerk")), None);

        // An addition that cannot be written stays pending until a retry.
        s.seat_change("ios", "clerk", CommitteeSeatAction::Join)
            .await?;
        s.seat_change("ios", "clerk", CommitteeSeatAction::Unseat)
            .await?;
        let third = EventId::new();
        let all = ["ios", "web", "ops"];
        let scope = s.set(&third, "clerk", &all).await?;
        assert_eq!(pending(&scope), [("ios", false)]);
        s.seat_change("ios", "clerk", CommitteeSeatAction::Join)
            .await?;
        let scope = s.set(&third, "clerk", &all).await?;
        assert_eq!(
            (covered(&scope), pending(&scope)),
            (vec!["ios", "ops", "web"], vec![])
        );
        // Ended since, it stays ended: a done change is not applied again.
        s.seat_change("ios", "clerk", CommitteeSeatAction::Unseat)
            .await?;
        s.seat_change("ios", "clerk", CommitteeSeatAction::Join)
            .await?;
        assert_eq!(
            covered(&s.set(&third, "clerk", &all).await?),
            ["ops", "web"]
        );
        // Also where it held an earlier appointment that the change kept.
        for action in [CommitteeSeatAction::Unseat, CommitteeSeatAction::Join] {
            s.seat_change("web", "clerk", action).await?;
        }
        assert_eq!(covered(&s.set(&third, "clerk", &all).await?), ["ops"]);
        s.stop().await?;
    }
    Ok(())
}

/// Unseat and seat again, which ends the appointment `clerk` holds there.
async fn reseat(s: &Senate, committee: &str) -> Result {
    for action in [CommitteeSeatAction::Unseat, CommitteeSeatAction::Join] {
        s.seat_change(committee, "clerk", action).await?;
    }
    Ok(())
}

/// `clerk` covers ios. A change by `speaker` to ios and web is left pending on
/// web, and then the appointment on ios, which the change kept, ends.
async fn kept_and_ended(store: &Arc<Faulty>, speaker: &str) -> Result<(Senate, EventId)> {
    let s = Senate::ready(store.clone()).await?;
    s.cover(&["ios"]).await?;
    s.stop().await?;
    let s = Senate::open(store.clone(), speaker).await?;
    // Another Speaker confirms ios, which is held up like the rest.
    let failing: &[&str] = if speaker == "alice" {
        &["web"]
    } else {
        &["ios", "web"]
    };
    store.fail(failing);
    let change = EventId::new();
    let scope = s.set(&change, "clerk", &["ios", "web"]).await?;
    let waiting: Vec<_> = failing.iter().map(|c| (*c, false)).collect();
    assert_eq!((covered(&scope), pending(&scope)), (vec!["ios"], waiting));
    reseat(&s, "ios").await?;
    store.fail(&[]);
    Ok((s, change))
}

#[tokio::test]
async fn startup_does_not_revive_an_appointment_the_change_kept() -> Result {
    for speaker in ["alice", "bob"] {
        let store = Faulty::over(memory());
        let (s, change) = kept_and_ended(&store, speaker).await?;
        s.stop().await?;
        let s = Senate::open(store, speaker).await?;
        let scope = list_secretary_scopes(&s.0.requests, &s.local(), None)
            .await?
            .remove(0);
        assert_eq!((covered(&scope), pending(&scope)), (vec!["web"], vec![]));
        assert_eq!(s.info("web").await?.secretaries[0].id, change);
        assert_eq!(s.info("ios").await?.secretaries.len(), 1);
        s.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_retry_does_not_revive_an_appointment_the_change_kept() -> Result {
    for speaker in ["alice", "bob"] {
        let store = Faulty::over(memory());
        let (s, change) = kept_and_ended(&store, speaker).await?;
        for _ in 0..2 {
            let scope = s.set(&change, "clerk", &["ios", "web"]).await?;
            assert_eq!((covered(&scope), pending(&scope)), (vec!["web"], vec![]));
        }
        // A new decision appoints it there again.
        let scope = s.cover(&["ios", "web"]).await?;
        assert_eq!(covered(&scope), ["ios", "web"]);
        s.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_appointment_that_ends_while_the_change_is_made_stays_ended() -> Result {
    // Once before the change is stored, and once after web was found in
    // office, while Bob's confirmation is being written on ios.
    for (at, speaker) in [(At::Scope, "alice"), (At::Appointment, "bob")] {
        let store = Faulty::over(memory());
        let s = Senate::ready(store.clone()).await?;
        s.cover(&["ios", "web"]).await?;
        s.stop().await?;
        let s = Senate::open(store.clone(), speaker).await?;
        *store.hold.lock().unwrap() = Some(at);
        let change = EventId::new();
        let meanwhile = async {
            store.held.notified().await;
            let done = reseat(&s, "web").await;
            store.go_on.notify_one();
            done
        };
        let (scope, ended) =
            tokio::join!(s.set(&change, "clerk", &["ios", "web", "ops"]), meanwhile);
        ended?;
        let scope = scope?;
        assert_eq!(
            (covered(&scope), pending(&scope)),
            (vec!["ios", "ops"], vec![])
        );
        assert_eq!(s.info("web").await?.secretaries.len(), 1);
        s.stop().await?;
    }
    Ok(())
}

/// The appointment on web ends after each single step of a change that lists
/// it, from the check of `expected` to the last write. It is never made again:
/// not by the change, nor by a retry, nor by startup.
#[tokio::test]
async fn an_end_at_any_step_of_a_change_is_never_undone() -> Result {
    for speaker in ["alice", "bob"] {
        // Bob confirms what Alice made, so there the writer has work on web too.
        let (mut made, mut refused) = (0, 0);
        for step in 1.. {
            let store = Faulty::over(memory());
            let s = Senate::ready(store.clone()).await?;
            let shown = s.cover(&["ios", "web"]).await?;
            s.stop().await?;
            let s = Senate::open(store.clone(), speaker).await?;
            let (ctx, by) = (&s.0.requests, s.local());
            let mut change = covering(&["ios", "web", "ops"], shown.state());

            store.steps.store(step, Relaxed);
            let first = async {
                let reply = set_secretary_scope(ctx, &by, change.clone()).await;
                // Later steps are not part of the change.
                let stopped = store.steps.swap(0, Relaxed) == 0;
                if !stopped {
                    store.held.notify_one();
                }
                (reply, stopped)
            };
            let meanwhile = async {
                store.held.notified().await;
                let mut end = std::pin::pin!(reseat(&s, "web"));
                // It waits its turn when web's own writer is what stopped.
                let brief = std::time::Duration::from_millis(100);
                let early = tokio::time::timeout(brief, &mut end).await;
                store.go_on.notify_one();
                match early {
                    Ok(done) => done,
                    Err(_) => end.await,
                }
            };
            let ((reply, stopped), ended) = tokio::join!(first, meanwhile);
            ended?;
            if !stopped {
                reply?;
                s.stop().await?;
                break;
            }
            let events = s.events("ops").await?;
            let on_ops = events
                .iter()
                .any(|e| e.meta.contains_key(meta::SECRETARY_APPOINTMENT));
            let expected = if reply.is_ok() {
                made += 1;
                assert!(on_ops, "{speaker}, step {step}");
                vec!["ios", "ops"]
            } else {
                changed(reply);
                refused += 1;
                assert!(!on_ops, "{speaker}, step {step}: refused, yet written");
                changed(set_secretary_scope(ctx, &by, change.clone()).await);
                vec!["ios"]
            };
            if on_ops {
                change.expected = None;
                let again = set_secretary_scope(ctx, &by, change).await?;
                assert_eq!(covered(&again), expected, "{speaker}, step {step}");
            }
            // Startup resumes a change that is not marked done.
            let key = "secretary-scope:clerk";
            let mut record = store.registry_value(key).await?.unwrap();
            record["done"] = false.into();
            store.put_registry(key, Some(record)).await?;
            s.stop().await?;
            let s = Senate::open(store, speaker).await?;
            let scope = list_secretary_scopes(&s.0.requests, &s.local(), None)
                .await?
                .remove(0);
            assert_eq!(pending(&scope), [], "{speaker}, step {step}");
            assert_eq!(covered(&scope), expected, "{speaker}, step {step}");
            assert_eq!(s.info("web").await?.secretaries.len(), 1);
            s.stop().await?;
        }
        assert!(made > 3 && refused > 0, "{speaker}: {made}, {refused}");
    }
    Ok(())
}

/// Only the logs say where a secretary is in office and which chairs it
/// appointed, so a change reads every committee, but once.
#[tokio::test]
async fn a_change_reads_each_other_committee_once() -> Result {
    const OTHERS: usize = 100;
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    for n in 0..OTHERS {
        let note = NewEvent::new(at(&format!("other-{n}")), Kind::Note, senator("clerk"), "x");
        s.send(note).await?;
    }
    let reads = || store.reads.swap(0, Relaxed);
    reads();
    // A removal, an addition, and a chair left behind.
    let scope = s.cover(&["web", "ops"]).await?;
    let read = reads();
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ops", "web"], vec![])
    );
    assert_eq!(scope.chairs[0].0, at("ios"));
    assert!((OTHERS..2 * OTHERS).contains(&read), "{read} reads");

    // Startup reads them once for all the changes it resumes.
    store.fail(&["ios"]);
    for secretary in ["next", "worker"] {
        let scope = s.set(&EventId::new(), secretary, &["ios"]).await?;
        assert_eq!(pending(&scope), [("ios", false)]);
    }
    s.stop().await?;
    store.fail(&[]);
    reads();
    let s = Senate::open(store.clone(), "alice").await?;
    let resuming = reads();
    let scopes = list_secretary_scopes(&s.0.requests, &s.local(), None).await?;
    assert!(scopes.iter().all(|scope| scope.pending.is_empty()));
    s.stop().await?;
    reads();
    let s = Senate::open(store.clone(), "alice").await?;
    let more = resuming.saturating_sub(reads());
    assert!((OTHERS..2 * OTHERS).contains(&more), "{more} more reads");
    s.stop().await
}

#[tokio::test]
async fn a_change_stored_without_what_it_kept_appoints_nobody() -> Result {
    let key = "secretary-scope:clerk";
    let store = Faulty::over(memory());
    let (s, change) = kept_and_ended(&store, "alice").await?;
    s.stop().await?;
    let mut old = store.registry_value(key).await?.unwrap();
    old.as_object_mut().unwrap().remove("kept");
    store.put_registry(key, Some(old)).await?;

    let s = Senate::open(store, "alice").await?;
    let listed = list_secretary_scopes(&s.0.requests, &s.local(), None)
        .await?
        .remove(0);
    let again = s.set(&change, "clerk", &["ios", "web"]).await?;
    for scope in [listed, again] {
        let waiting = vec![("ios", false), ("web", false)];
        assert_eq!((covered(&scope), pending(&scope)), (vec![], waiting));
        let why = scope.pending[0].reason.as_deref();
        assert!(why.is_some_and(|why| why.contains("new change")), "{why:?}");
    }
    // Deciding again settles it.
    let scope = s.cover(&["ios", "web"]).await?;
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ios", "web"], vec![])
    );
    s.stop().await?;
    Ok(())
}

#[tokio::test]
async fn a_restart_and_a_new_speaker_keep_the_scope_and_only_the_new_one_adds() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let store = Faulty::over(storage::connect(&url).await?);
    let s = Senate::staffed(store.clone()).await?;
    let taken = s.send(request("ios", "clerk", "ios-lead")).await?;
    s.accept(&taken, "ios-lead").await?;
    let waiting = s.send(request("web", "clerk", "web-lead")).await?;
    // Alice's last change does not reach ops before Bob takes over.
    store.fail(&["ops"]);
    let scope = s.cover(&["ios", "web", "ops"]).await?;
    assert_eq!(pending(&scope), [("ops", false)]);
    s.stop().await?;

    let s = Senate::open(storage::connect(&url).await?, "bob").await?;
    for committee in ["ios", "web", "ops"] {
        for agent in ["ios-lead", "web-lead"] {
            s.beat(committee, agent, "alice").await?;
        }
    }
    let list = || async { list_secretary_scopes(&s.0.requests, &s.local(), None).await };
    let scope = list().await?.remove(0);
    assert_eq!(
        (covered(&scope), pending(&scope)),
        (vec!["ios", "web"], vec![("ops", false)])
    );
    assert!(
        scope.committees.iter().all(|(_, a)| a.by == seat("alice")),
        "to review"
    );
    assert!(s.permit(&taken).await?.is_some());
    s.accept(&waiting, "web-lead").await?;

    // Bob confirms part of it. What rests on the appointment still stands.
    let kept = s.info("web").await?.secretaries[0].id.clone();
    let scope = s.cover(&["web"]).await?;
    assert_eq!((covered(&scope), pending(&scope)), (vec!["web"], vec![]));
    assert_eq!(
        (&scope.committees[0].1.id, &scope.committees[0].1.by),
        (&kept, &seat("bob"))
    );
    assert!(s.permit(&waiting).await?.is_some());
    s.stop().await?;
    Ok(())
}

#[tokio::test]
async fn a_late_retry_and_a_stale_decision_never_appoint() -> Result {
    let s = Senate::ready(memory()).await?;
    let (ctx, alice) = (&s.0.requests, s.local());
    let state = |info: ChairInfo| Some(info.state());
    let mut never = appointing(None, "ios", "ios-lead");
    never.expected = state(s.info("ios").await?);
    let first = appoint_chair(ctx, &alice, never.clone()).await?;
    assert_eq!(first.appointment.id, never.id);
    // This one finds the chair appointed already and keeps it.
    let mut kept = appointing(None, "ios", "ios-lead");
    kept.expected = state(s.info("ios").await?);
    let again = appoint_chair(ctx, &alice, kept.clone()).await?;
    assert_eq!(again.appointment, first.appointment);

    // The Speaker has moved on. Neither retry brings the old chair back.
    s.appoint("ios", "next").await?;
    for change in [&never, &kept] {
        let late = appoint_chair(ctx, &alice, change.clone()).await?;
        assert_eq!(late.appointment.id, never.id);
        assert!(late.appointment.ended.is_some());
        assert_eq!(late.chair.chair, Some(seat("next")));
    }
    let mut other = never.clone();
    other.senator = seat("worker");
    assert!(
        appoint_chair(ctx, &alice, other).await.is_err(),
        "same ID, another chair"
    );

    // Decided on a state that is gone: never appointed, in force, ended.
    let current = s.info("ios").await?;
    let mut stale = appointing(None, "ios", "worker");
    for expected in [&never.expected, &kept.expected] {
        stale.expected = expected.clone();
        changed(appoint_chair(ctx, &alice, stale.clone()).await);
    }
    s.seat_change("ios", "next", CommitteeSeatAction::Unseat)
        .await?;
    stale.expected = state(current);
    assert!(
        appoint_chair(ctx, &alice, stale.clone()).await.is_err(),
        "ended since"
    );
    stale.expected = state(s.info("ios").await?);
    assert!(appoint_chair(ctx, &alice, stale).await.is_ok());
    Ok(())
}

/// A change of what `clerk` covers, decided on `expected`.
fn covering(to: &[&str], expected: ScopeState) -> SetSecretaryScope {
    SetSecretaryScope {
        id: EventId::new(),
        secretary: seat("clerk"),
        committees: to.iter().map(|c| at(c)).collect(),
        acted_by: None,
        expected: Some(expected),
        unverified: false,
    }
}

#[track_caller]
fn changed<T: std::fmt::Debug>(reply: Reply<T>) {
    let refused = reply.unwrap_err();
    assert_eq!(
        (refused.status(), refused.code()),
        (409, code::STATE_CHANGED)
    );
}

/// Whether the log of `committee` says, for each of `key`'s events, that no
/// person's presence was verified: as recorded, and as people read it.
async fn unverified(s: &Senate, committee: &str, key: &str) -> Result<Vec<bool>> {
    let events = s.events(committee).await?;
    let noted = events.iter().filter_map(|e| Some((e, e.meta.get(key)?)));
    Ok(noted
        .map(|(e, record)| {
            let said = record["basis"]["unverified"] == true;
            assert_eq!(e.body.contains("not verified"), said, "{}", e.body);
            said
        })
        .collect())
}

#[tokio::test]
async fn the_log_says_when_no_persons_presence_was_verified() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let store = Faulty::over(storage::connect(&url).await?);
    let s = Senate::ready(store.clone()).await?;
    let (ctx, alice) = (&s.0.requests, s.local());

    let mut chair = appointing(None, "ios", "ios-lead");
    chair.unverified = true;
    let made = appoint_chair(ctx, &alice, chair.clone()).await?;
    let basis = AppointmentBasis::Speaker {
        speaker: seat("alice"),
        session: false,
        unverified: true,
    };
    assert_eq!(made.appointment.basis, basis);
    // It is no part of what a retry must repeat, and a retry rewrites nothing.
    chair.unverified = false;
    assert_eq!(appoint_chair(ctx, &alice, chair).await?, made);
    // It changes no authority.
    let work = s.send(request("ios", "ios-lead", "worker")).await?;
    assert!(s.permit(&work).await?.is_some());
    s.appoint("ios", "next").await?;
    assert_eq!(unverified(&s, "ios", meta::CHAIR).await?, [true, false]);

    // A session's decision is never put down as a person's.
    s.cover(&["ios"]).await?;
    let mut by_session = appointing(Some("clerk"), "ios", "ios-lead");
    by_session.unverified = true;
    let refused = appoint_chair(ctx, &alice, by_session.clone()).await;
    assert_eq!(refused.unwrap_err().status(), 400);
    by_session.unverified = false;
    appoint_chair(ctx, &alice, by_session).await?;

    // One change, cut off on ops and finished after a restart.
    store.fail(&["ops"]);
    let mut change = covering(&["web", "ops"], ScopeState::default());
    (change.expected, change.unverified) = (None, true);
    let scope = set_secretary_scope(ctx, &alice, change.clone()).await?;
    assert_eq!(pending(&scope), [("ops", false)]);
    s.stop().await?;
    let s = Senate::open(storage::connect(&url).await?, "alice").await?;
    let (ctx, alice) = (&s.0.requests, s.local());
    change.unverified = false;
    let scope = set_secretary_scope(ctx, &alice, change).await?;
    assert_eq!(covered(&scope), ["ops", "web"]);
    assert!(scope.committees.iter().all(|(_, held)| held.unverified));

    // Removed from one after a check, from the other without.
    s.cover(&["ops"]).await?;
    let mut change = covering(&[], ScopeState::default());
    (change.expected, change.unverified) = (None, true);
    set_secretary_scope(ctx, &alice, change).await?;
    let key = meta::SECRETARY_APPOINTMENT;
    assert_eq!(unverified(&s, "web", key).await?, [true, false]);
    assert_eq!(unverified(&s, "ops", key).await?, [true, true]);
    s.stop().await
}

#[tokio::test]
async fn a_change_decided_on_an_older_scope_is_refused() -> Result {
    let s = Senate::ready(memory()).await?;
    let (ctx, alice) = (&s.0.requests, s.local());
    let set =
        async |change: &SetSecretaryScope| set_secretary_scope(ctx, &alice, change.clone()).await;
    let now = async || {
        let all = list_secretary_scopes(ctx, &alice, None).await?;
        Reply::Ok(all.into_iter().find(|s| s.secretary == seat("clerk")))
    };
    // Sent before anything was recorded, and lost on the way.
    let lost = covering(&["ops"], ScopeState::default());
    let first = covering(&["ios", "web"], ScopeState::default());
    let shown = set(&first).await?;
    changed(set(&lost).await);

    // A retry is answered by its ID, whatever has happened to its condition.
    assert_eq!(set(&first).await?, shown);
    let late = covering(&["ios", "web", "ops"], shown.state());
    let second = covering(&["web"], shown.state());
    let shown = set(&second).await?;
    assert_eq!(set(&second).await?, shown);
    // The removal of ios stands: a late first arrival and a late retry.
    changed(set(&late).await);
    changed(set(&first).await);
    assert_eq!(now().await?.as_ref(), Some(&shown), "nothing was written");
    let events = s.events("ops").await?;
    assert!(
        !events
            .iter()
            .any(|e| e.meta.contains_key(meta::SECRETARY_APPOINTMENT))
    );

    // Losing its seat ends an appointment without any change of the scope.
    let late = covering(&["web", "ios"], shown.state());
    s.seat_change("web", "clerk", CommitteeSeatAction::Unseat)
        .await?;
    changed(set(&late).await);
    let shown = now().await?.unwrap();
    assert_eq!(covered(&shown), Vec::<&str>::new());

    // Dismissed, then an old appointment arrives.
    let late = covering(&["ios"], shown.state());
    let none = set(&covering(&[], shown.state())).await?;
    changed(set(&late).await);
    // Not asked to compare, a change replaces whatever there is.
    let mut plain = late;
    plain.expected = None;
    assert_eq!(covered(&set(&plain).await?), ["ios"]);
    changed(set(&covering(&[], none.state())).await);
    Ok(())
}

#[tokio::test]
async fn of_two_changes_decided_on_one_scope_only_one_is_made() -> Result {
    let s = Senate::ready(memory()).await?;
    let (ctx, alice) = (&s.0.requests, s.local());
    let mut shown = ScopeState::default();
    for _ in 0..20 {
        let (a, b) = (covering(&["ios"], shown.clone()), covering(&["web"], shown));
        let (a, b) = tokio::join!(
            set_secretary_scope(ctx, &alice, a),
            set_secretary_scope(ctx, &alice, b)
        );
        let (made, refused) = if a.is_ok() { (a, b) } else { (b, a) };
        changed(refused);
        shown = made?.state();
    }
    Ok(())
}

#[tokio::test]
async fn work_prepared_in_one_term_is_never_stamped_with_another() -> Result {
    let s = Senate::ready(memory()).await?;
    let term = |info: ChairInfo| info.appointment().unwrap().id.clone();
    let first = term(s.appoint("ios", "ios-lead").await?);
    let under = |id: &EventId| {
        let id = id.to_string();
        request("ios", "ios-lead", "worker").with_meta(meta::EXPECTED_APPOINTMENT, id.into())
    };
    let done = under(&first);
    let sent = s.send(done.clone()).await?;
    assert!(s.permit(&sent).await?.is_some());
    let prepared = under(&first);

    s.appoint("ios", "next").await?;
    let second = term(s.appoint("ios", "ios-lead").await?);
    let before = s.events("ios").await?.len();
    assert!(s.send(prepared).await.is_err());
    // Nor is it kept as an ordinary request when nothing could stamp it.
    for (from, to) in [("ios-lead", "bob-agent"), ("next", "worker")] {
        let id = second.to_string();
        let event = request("ios", from, to).with_meta(meta::EXPECTED_APPOINTMENT, id.into());
        assert!(s.send(event).await.is_err(), "{from} -> {to}");
    }
    let id = serde_json::json!(second);
    let note = NewEvent::new(at("ios"), Kind::Note, sent.from.clone(), "build it");
    let desk = request("ios", "ios-lead", "worker").to(Address::Speaker);
    for event in [note, desk, across("ios", "ios-lead", "web")] {
        let event = event.with_meta(meta::EXPECTED_APPOINTMENT, id.clone());
        assert!(s.send(event).await.is_err());
    }
    assert_eq!(s.events("ios").await?.len(), before);
    assert_eq!(s.send(done).await?, sent, "a retry finds the first");
    assert!(s.permit(&s.send(under(&second)).await?).await?.is_some());
    s.1.set_appointed_authority(false).await?;
    assert!(s.send(under(&second)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_speaker_that_is_an_agent_decides_in_its_own_session() -> Result {
    let s = Senate::open(memory(), "clerk").await?;
    s.join_all("ios").await?;
    s.1.set_appointed_authority(true).await?;
    let (ctx, alice) = (&s.0.requests, s.local());
    // Neither its person nor a sibling passes for it.
    for by in [None, Some("next")] {
        let change = appointing(by, "ios", "ios-lead");
        assert!(appoint_chair(ctx, &alice, change).await.is_err());
    }
    let change = appointing(Some("clerk"), "ios", "ios-lead");
    let made = appoint_chair(ctx, &alice, change).await?.appointment;
    let basis = AppointmentBasis::Speaker {
        speaker: seat("clerk"),
        session: true,
        unverified: false,
    };
    assert_eq!(made.basis, basis);
    let mut scope = SetSecretaryScope {
        id: EventId::new(),
        secretary: seat("next"),
        committees: vec![at("ios")],
        acted_by: None,
        expected: None,
        unverified: false,
    };
    assert!(
        set_secretary_scope(ctx, &alice, scope.clone())
            .await
            .is_err()
    );
    scope.acted_by = Some(seat("clerk"));
    let scope = set_secretary_scope(ctx, &alice, scope).await?;
    assert_eq!(
        (covered(&scope), &scope.committees[0].1.by),
        (vec!["ios"], &seat("clerk"))
    );
    assert!(list_secretary_scopes(ctx, &alice, None).await.is_err());
    assert_eq!(
        list_secretary_scopes(ctx, &alice, Some(&seat("clerk"))).await?,
        [scope]
    );
    Ok(())
}

#[tokio::test]
async fn a_delivery_cut_off_is_finished_only_under_the_same_appointments() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let ask = across("ios", "ios-lead", "web");
    let cut_off = |ask: NewEvent| {
        let (s, store) = (&s, &store);
        async move {
            store.fail(&["web"]);
            assert!(s.send(ask.clone()).await.is_err());
            store.fail(&[]);
            let sent = s.events("ios").await?.into_iter().find(|e| e.id == ask.id);
            let sent = sent.expect("recorded where it was asked");
            assert_eq!(s.delivered("web", &sent).await?, None);
            Result::Ok(sent)
        }
    };
    let sent = cut_off(ask.clone()).await?;
    assert_eq!(s.send(ask).await?, sent);
    let copy = s
        .delivered("web", &sent)
        .await?
        .expect("finished by the retry");
    s.accept(&copy, "web-lead").await?;

    // The secretary leaves either side and comes back: a new appointment.
    for kept in ["ios", "web"] {
        let late = across("ios", "ios-lead", "web");
        let sent = cut_off(late.clone()).await?;
        s.cover(&[kept]).await?;
        assert!(s.send(late.clone()).await.is_err());
        s.cover(&["ios", "web"]).await?;
        assert!(
            s.send(late).await.is_err(),
            "{kept} kept, the other renewed"
        );
        // Following up on it does not deliver it either.
        let more = NewEvent::new(at("ios"), Kind::Note, sent.from.clone(), "still there?");
        assert!(s.send(more.in_thread(sent.seq)).await.is_err());
        assert_eq!(s.delivered("web", &sent).await?, None);
    }
    let fresh = s.send(across("ios", "ios-lead", "web")).await?;
    assert!(s.delivered("web", &fresh).await?.is_some());
    Ok(())
}

/// Open a standing mandate between ios and web.
async fn mandate(s: &Senate, name: &str, more: serde_json::Value) -> Result {
    let mut mandate = serde_json::json!({"name": name, "committees": ["ios", "web"]});
    let more = more.as_object().unwrap().clone();
    mandate.as_object_mut().unwrap().extend(more);
    let mandate = serde_json::from_value(mandate)?;
    host::ops::mandates::open(s.0.requests.clone(), s.local(), mandate).await?;
    Ok(())
}

async fn dissolve(s: &Senate, name: &str) -> Result {
    let ctx = s.0.requests.clone();
    host::ops::mandates::dissolve(ctx, s.local(), at(name), None).await?;
    Ok(())
}

/// Chairs the Speaker appointed on ios and web, and no secretary.
async fn chaired(store: Arc<dyn LogStore>) -> Result<Senate> {
    let s = Senate::ready(store).await?;
    s.appoint("ios", "ios-lead").await?;
    s.appoint("web", "web-lead").await?;
    Ok(s)
}

#[tokio::test]
async fn under_a_standing_mandate_the_receiving_chair_decides() -> Result {
    let s = chaired(memory()).await?;
    let none = serde_json::json!({});
    mandate(&s, "chairs", none.clone()).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    assert_eq!(
        (&copy.from, &copy.to[..]),
        (&Address::Committee, &[senator("web-lead")][..])
    );
    let basis = HandoffBasis::Joint { name: at("chairs") };
    assert_eq!(Handoff::of(&copy).unwrap().basis, basis);
    assert_eq!(
        (ExecutionAuthPayload::of(&copy), s.permit(&copy).await?),
        (None, None)
    );
    assert!(!copy.meta.contains_key(meta::JOINT));
    let waiting = s.state(&sent).await?;
    assert_eq!(
        (waiting.delivered, waiting.accepted, waiting.lapsed),
        (true, None, None)
    );
    let done = s.accept(&copy, "web-lead").await?;
    assert!(s.permit(&copy).await?.is_some());
    for event in [&sent, &copy] {
        assert_eq!(s.state(event).await?.accepted, Some(done.ts));
    }

    // Only the chair asks under this one, and only about these committees.
    s.appoint("ops", "ops-lead").await?;
    for (from, to) in [("worker", "web"), ("ios-lead", "ops")] {
        let sent = s.send(across("ios", from, to)).await?;
        assert_eq!(sent.to, [Address::Speaker], "{from} -> {to}");
    }

    // Everybody may ask under this one. Whom they name, the chair decides.
    mandate(&s, "all", serde_json::json!({"participants": "all"})).await?;
    let named = NewEvent::new(at("ios"), Kind::Request, senator("worker"), "build it")
        .with_meta(meta::INTENDED, "web::senator::next".into());
    let sent = s.send(named.clone()).await?;
    let member = s.delivered("web", &sent).await?.expect("delivered");
    assert_eq!(member.to, [senator("web-lead")]);
    assert_eq!(Handoff::of(&member).unwrap().asked_for, Some(seat("next")));
    assert!(s.accept(&member, "next").await.is_err());
    assert_eq!(s.send(named).await?, sent, "a retry finds the first");
    // The answer finds its way back all the same.
    let answer = NewEvent::new(at("web"), Kind::Answer, senator("web-lead"), "later");
    s.send(answer.in_thread(member.seq)).await?;
    let back = s.events("ios").await?;
    assert!(
        back.iter()
            .any(|e| e.thread == Some(sent.seq) && e.body == "later")
    );

    // Its end takes back what was not accepted, and only that.
    let kept = s.send(across("ios", "ios-lead", "web")).await?;
    dissolve(&s, "chairs").await?;
    dissolve(&s, "all").await?;
    for sent in [&sent, &kept] {
        assert_eq!(s.state(sent).await?.lapsed, Some(HandoffLapse::JointEnded));
    }
    assert!(s.accept(&member, "web-lead").await.is_err());
    assert!(s.permit(&copy).await?.is_some());
    mandate(&s, "short", serde_json::json!({"ttl_secs": 1})).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert!(s.accept(&copy, "web-lead").await.is_err(), "expired");

    // Without an appointed chair of the same person, the desk takes it.
    mandate(&s, "last", none).await?;
    s.appoint("web", "bob-agent").await?;
    let foreign = s.send(across("ios", "ios-lead", "web")).await?;
    s.seat_change("web", "bob-agent", CommitteeSeatAction::Unseat)
        .await?;
    let nobody = s.send(across("ios", "ios-lead", "web")).await?;
    for sent in [foreign, nobody] {
        assert_eq!(sent.to, [Address::Speaker]);
        assert_eq!(s.delivered("web", &sent).await?, None);
    }
    Ok(())
}

#[tokio::test]
async fn a_mandate_keeps_its_old_rule_while_the_switch_is_off() -> Result {
    let store = Faulty::over(memory());
    let s = chaired(store.clone()).await?;
    mandate(&s, "apps", serde_json::json!({"participants": "all"})).await?;
    s.1.set_appointed_authority(false).await?;
    let ask = |to: &str| {
        NewEvent::new(at("ios"), Kind::Request, senator("worker"), "build it")
            .with_meta(meta::INTENDED, format!("web::{to}").into())
    };
    let direct = ask("senator::next");
    let sent = s.send(direct.clone()).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    assert_eq!(
        (&copy.from, &copy.to[..]),
        (&Address::Speaker, &[senator("next")][..])
    );
    let auth = ExecutionAuthPayload::of(&copy).expect("authorized");
    assert!(matches!(auth.mode, ExecutionAuthMode::Joint { name } if name == at("apps")));
    let cut_off = ask("chair");
    store.fail(&["web"]);
    assert!(s.send(cut_off.clone()).await.is_err());
    store.fail(&[]);

    // What was delivered stands. What was not gets no authority any more.
    s.1.set_appointed_authority(true).await?;
    assert_eq!(s.send(direct).await?, sent);
    assert_eq!(s.delivered("web", &sent).await?, Some(copy));
    let before = s.events("web").await?.len();
    assert!(s.send(cut_off).await.is_err());
    assert_eq!(s.events("web").await?.len(), before);
    // Questions go as they did.
    let mut question = ask("senator::next");
    question.kind = Kind::Question;
    s.send(question).await?;
    let asked = s.events("web").await?.pop().unwrap();
    assert_eq!(
        (&asked.from, &asked.to[..]),
        (&Address::Speaker, &[senator("next")][..])
    );
    // A handed request is not sent again under the old rule either.
    let handed = ask("chair");
    let sent = s.send(handed.clone()).await?;
    s.1.set_appointed_authority(false).await?;
    assert_eq!(
        s.state(&sent).await?.lapsed,
        Some(HandoffLapse::SwitchedOff)
    );
    let before = s.events("web").await?.len();
    assert_eq!(s.send(handed).await?, sent);
    assert_eq!(s.events("web").await?.len(), before);
    Ok(())
}

fn all() -> serde_json::Value {
    serde_json::json!({"participants": "all"})
}

/// Goes to the desk unless a mandate for all members covers it.
fn asking(kind: Kind) -> NewEvent {
    NewEvent::new(at("ios"), kind, senator("worker"), "what now?")
        .with_meta(meta::INTENDED, "web::senator::next".into())
}

#[tokio::test]
async fn ended_mandates_are_not_read_for_each_message() -> Result {
    let store = Faulty::over(memory());
    let s = chaired(store.clone()).await?;
    for n in 0..20 {
        mandate(&s, &format!("a{n}"), all()).await?;
        dissolve(&s, &format!("a{n}")).await?;
    }
    mandate(&s, "open", all()).await?;
    let first = s.send(asking(Kind::Question)).await?;
    assert!(s.delivered("web", &first).await?.is_some());
    store.mandate_scans.store(0, Relaxed);
    for on in [true, false] {
        s.1.set_appointed_authority(on).await?;
        for kind in [Kind::Question, Kind::Note, Kind::Request] {
            let sent = s.send(asking(kind)).await?;
            assert!(s.delivered("web", &sent).await?.is_some());
        }
    }
    assert_eq!(store.mandate_scans.load(Relaxed), 0);

    // A change counts at once, and what was delivered can still be repeated.
    let question = asking(Kind::Question);
    let sent = s.send(question.clone()).await?;
    dissolve(&s, "open").await?;
    let before = s.events("web").await?.len();
    assert_eq!(s.send(question).await?, sent);
    assert_eq!(s.send(asking(Kind::Note)).await?.to, [Address::Speaker]);
    assert_eq!(s.events("web").await?.len(), before);
    mandate(&s, "again", all()).await?;
    let sent = s.send(asking(Kind::Note)).await?;
    assert!(s.delivered("web", &sent).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn an_end_written_to_the_store_itself_counts_too() -> Result {
    let store = memory();
    let s = chaired(store.clone()).await?;
    for name in ["m1", "m2"] {
        mandate(&s, name, all()).await?;
    }
    for (on, kind) in [
        (true, Kind::Request),
        (false, Kind::Request),
        (true, Kind::Note),
    ] {
        s.1.set_appointed_authority(on).await?;
        let sent = s.send(asking(kind)).await?;
        assert!(s.delivered("web", &sent).await?.is_some());
    }
    for name in ["m1", "m2"] {
        let key = format!("joint:{name}");
        let mut row = store.registry_value(&key).await?.unwrap();
        row["expires_at"] = serde_json::json!(Utc::now());
        store.put_registry(&key, Some(row)).await?;
        for (on, kind) in [
            (true, Kind::Request),
            (false, Kind::Request),
            (true, Kind::Note),
        ] {
            s.1.set_appointed_authority(on).await?;
            let sent = s.send(asking(kind)).await?;
            let copy = s.delivered("web", &sent).await?;
            assert_eq!(copy.is_some(), name == "m1", "after {name}, on: {on}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_mandate_whose_caller_went_away_is_still_seen() -> Result {
    let store = Faulty::over(memory());
    let s = chaired(store.clone()).await?;
    let none = s.send(asking(Kind::Note)).await?;
    assert_eq!(none.to, [Address::Speaker]);
    *store.hold.lock().unwrap() = Some(At::NewMandate);
    tokio::select! {
        opened = mandate(&s, "late", all()) => panic!("not held: {opened:?}"),
        () = store.held.notified() => {}
    }
    // The write is under way. A message now waits for it.
    let release = async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        store.go_on.notify_one();
    };
    let (sent, ()) = tokio::join!(s.send(asking(Kind::Note)), release);
    assert!(s.delivered("web", &sent?).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn the_end_of_a_mandate_and_an_acceptance_are_decided_in_one_order() -> Result {
    let s = chaired(memory()).await?;
    let mut seen = [0; 2];
    for round in 0..60 {
        let name = format!("m{round}");
        mandate(&s, &name, serde_json::json!({})).await?;
        let sent = s.send(across("ios", "ios-lead", "web")).await?;
        let copy = s.delivered("web", &sent).await?.expect("delivered");
        let end = async {
            for _ in 0..round {
                tokio::task::yield_now().await;
            }
            dissolve(&s, &name).await
        };
        let (accepted, ended) = tokio::join!(s.accept(&copy, "web-lead"), end);
        ended?;
        let lapsed = s.state(&sent).await?.lapsed;
        let want = accepted.is_err().then_some(HandoffLapse::JointEnded);
        assert_eq!(lapsed, want);
        assert_eq!(s.permit(&copy).await?.is_some(), accepted.is_ok());
        seen[usize::from(accepted.is_ok())] += 1;
    }
    assert!(
        seen.iter().all(|n| *n > 0),
        "one order never happened: {seen:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_mandate_does_not_end_while_an_acceptance_rests_on_it() -> Result {
    let store = Faulty::over(memory());
    let s = chaired(store.clone()).await?;
    mandate(&s, "apps", serde_json::json!({})).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.expect("delivered");
    *store.hold.lock().unwrap() = Some(At::Mandate);
    let end = async {
        store.held.notified().await;
        let mut end = std::pin::pin!(dissolve(&s, "apps"));
        // The writer has read the mandate and not written the acceptance.
        let early = std::time::Duration::from_millis(100);
        let _ = tokio::time::timeout(early, &mut end).await;
        let stored = store.inner.registry_value("joint:apps").await?.unwrap();
        let waits = stored["dissolved_at"].is_null();
        store.go_on.notify_one();
        end.await?;
        Result::Ok(waits)
    };
    let (accepted, waits) = tokio::join!(s.accept(&copy, "web-lead"), end);
    assert!(waits?, "ended between the check and the acceptance");
    accepted?;
    Ok(())
}

#[tokio::test]
async fn the_sender_can_tell_why_a_request_lapsed() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let local = s.send(request("web", "clerk", "web-lead")).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let taken = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &taken).await?.expect("delivered");
    let done = s.accept(&copy, "web-lead").await?;
    let state = s.state(&sent).await?;
    assert_eq!((state.chair, state.lapsed), (seat("web-lead"), None));

    // The chair leaves and returns: a new term, which revives nothing.
    s.appoint("web", "next").await?;
    for back in [false, true] {
        if back {
            s.appoint("web", "web-lead").await?;
        }
        for event in [&local, &sent, &taken] {
            let state = s.state(event).await?;
            assert_eq!(state.lapsed, Some(HandoffLapse::ChairReplaced));
            assert_eq!(state.accepted.is_some(), event.id == taken.id);
        }
    }
    assert!(s.accept(&local, "web-lead").await.is_err());
    assert_eq!(s.permit(&copy).await?, None);
    assert_eq!(s.state(&taken).await?.accepted, Some(done.ts));

    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let late = across("ios", "ios-lead", "web");
    store.fail(&["web"]);
    assert!(s.send(late.clone()).await.is_err());
    store.fail(&[]);
    let receipt = s.events("ios").await?.into_iter().find(|e| e.id == late.id);
    let undelivered = s.state(&receipt.unwrap()).await?;
    assert_eq!((undelivered.delivered, undelivered.lapsed), (false, None));
    s.cover(&["ios"]).await?;
    assert_eq!(
        s.state(&sent).await?.lapsed,
        Some(HandoffLapse::SecretaryRemoved)
    );
    // Any other event is no such request, and outsiders are not told.
    let read = ReadHandoff(at("web"), done.seq);
    assert_eq!(
        invoke(&s.0.requests, &s.remote("alice"), None, read).await?,
        None
    );
    let hide = SetCommitteeVisibility {
        private: true,
        members: None,
        id: EventId::new(),
    };
    invoke(
        &s.0.requests,
        &s.local(),
        None,
        SetVisibility(at("ios"), hide),
    )
    .await?;
    let read = ReadHandoff(at("ios"), sent.seq);
    assert!(
        invoke(&s.0.requests, &s.remote("bob"), None, read)
            .await
            .is_err()
    );
    Ok(())
}

/// What a listing says of each request, by root.
type Seen = (Seq, bool, Option<HandoffLapse>, Option<DateTime<Utc>>);

fn seen(entries: &[HandoffEntry]) -> Vec<Seen> {
    let all = entries.iter();
    all.map(|e| (e.root, e.info.accepted.is_some(), e.info.lapsed, e.settled))
        .collect()
}

impl Senate {
    async fn list(&self, committee: &str, since: DateTime<Utc>) -> Reply<Vec<HandoffEntry>> {
        let read = ReadHandoffs {
            committee: at(committee),
            since,
        };
        let alice = self.remote("alice");
        let listed = Box::pin(invoke(&self.0.requests, &alice, None, read)).await?;
        // It never says anything else than the read of one.
        for entry in &listed {
            let one = ReadHandoff(at(committee), entry.root);
            let one = Box::pin(invoke(&self.0.requests, &alice, None, one)).await?;
            assert_eq!(one.as_ref(), Some(&entry.info));
        }
        Ok(listed)
    }

    async fn close(&self, root: &Event, by: &str) -> Reply<Event> {
        let status = StatusPayload::new(StatusState::Archived);
        let close = NewEvent::new(root.committee.clone(), Kind::Status, senator(by), "")
            .in_thread(root.seq)
            .with_meta(meta::STATUS, serde_json::json!(status));
        self.send(close).await
    }

    async fn last(&self, committee: &str) -> Result<DateTime<Utc>> {
        Ok(self.events(committee).await?.last().unwrap().ts)
    }
}

const ALWAYS: DateTime<Utc> = DateTime::<Utc>::MIN_UTC;

#[tokio::test]
async fn a_listing_shows_both_directions_and_every_outcome_with_its_time() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let store = Faulty::over(storage::connect(&url).await?);
    let s = Senate::staffed(store.clone()).await?;
    let ask = || async {
        let mut ask = across("ios", "ios-lead", "web");
        ask.body = "ship the build\nwith notes".into();
        let sent = s.send(ask).await?;
        let copy = s.delivered("web", &sent).await?.expect("delivered");
        Result::Ok((sent, copy))
    };
    let local = s.send(request("web", "clerk", "web-lead")).await?;
    let waiting = ask().await?;
    let taken = ask().await?;
    let accepted = s.accept(&taken.1, "web-lead").await?.ts;
    let refused = ask().await?;
    let closed = s.close(&refused.1, "web-lead").await?.ts;
    // Accepted and closed since: the end counts, and only the first one.
    let finished = ask().await?;
    s.accept(&finished.1, "web-lead").await?;
    let done = s.close(&finished.1, "web-lead").await?.ts;
    s.close(&finished.1, "web-lead").await?;
    let cut_off = across("ios", "ios-lead", "web");
    store.fail(&["web"]);
    assert!(s.send(cut_off.clone()).await.is_err());
    store.fail(&[]);
    let events = s.events("ios").await?;
    let cut_off = events.iter().find(|e| e.id == cut_off.id).unwrap();

    let (gone, shut) = (HandoffLapse::ChairReplaced, HandoffLapse::Closed);
    let web = s.list("web", ALWAYS).await?;
    assert_eq!(
        seen(&web),
        [
            (local.seq, false, None, None),
            (waiting.1.seq, false, None, None),
            (taken.1.seq, true, None, Some(accepted)),
            (refused.1.seq, false, Some(shut), Some(closed)),
            (finished.1.seq, true, Some(shut), Some(done)),
        ]
    );
    let ios = s.list("ios", ALWAYS).await?;
    assert_eq!(
        seen(&ios),
        [
            (waiting.0.seq, false, None, None),
            (taken.0.seq, true, None, Some(accepted)),
            (refused.0.seq, false, Some(shut), Some(closed)),
            (finished.0.seq, true, Some(shut), Some(done)),
            (cut_off.seq, false, None, None),
        ]
    );
    let delivered: Vec<_> = ios.iter().map(|e| e.info.delivered).collect();
    assert_eq!(delivered, [true, true, true, true, false]);
    let about = |e: &HandoffEntry| (e.direction, e.peer.clone(), e.from.clone(), e.title.clone());
    let ship = || "ship the build".to_owned();
    use HandoffDirection::{Received, Sent};
    assert_eq!(
        about(&web[0]),
        (Received, None, seat("clerk"), "build it".into())
    );
    assert_eq!(
        about(&web[1]),
        (Received, Some(at("ios")), seat("ios-lead"), ship())
    );
    assert_eq!(
        about(&ios[0]),
        (Sent, Some(at("web")), seat("ios-lead"), ship())
    );
    assert_eq!(
        serde_json::from_value::<Vec<HandoffEntry>>(serde_json::to_value(&ios)?)?,
        ios
    );

    // Strictly after `since`. What waits is always there.
    let roots = |listed: Vec<HandoffEntry>| listed.iter().map(|e| e.root).collect::<Vec<_>>();
    let open = [waiting.0.seq, cut_off.seq];
    let just_before = closed - chrono::TimeDelta::nanoseconds(1);
    assert!(roots(s.list("ios", just_before).await?).contains(&refused.0.seq));
    assert!(!roots(s.list("ios", closed).await?).contains(&refused.0.seq));
    assert_eq!(roots(s.list("ios", done).await?), open);

    // A new chair ends what is left. What had ended keeps its time.
    s.appoint("web", "next").await?;
    let moved = s.last("web").await?;
    let web = s.list("web", ALWAYS).await?;
    let ends = [moved, moved, moved, closed, done];
    assert!(web.iter().all(|e| e.info.lapsed == Some(gone)));
    assert_eq!(
        web.iter().map(|e| e.settled.unwrap()).collect::<Vec<_>>(),
        ends
    );
    assert_eq!(s.list("web", done).await?.len(), 3);

    // The log alone says all this.
    let ios = s.list("ios", ALWAYS).await?;
    s.stop().await?;
    let s = Senate::open(storage::connect(&url).await?, "alice").await?;
    for agent in ["ios-lead", "next"] {
        s.beat("web", agent, "alice").await?;
    }
    assert_eq!(s.list("web", ALWAYS).await?, web);
    assert_eq!(s.list("ios", ALWAYS).await?, ios);
    s.stop().await?;
    Ok(())
}

#[tokio::test]
async fn a_listing_dates_each_lapse_or_says_that_it_cannot() -> Result {
    let store = memory();
    let s = chaired(store.clone()).await?;
    let lapse = |listed: &[HandoffEntry], root: Seq| {
        let entry = listed.iter().find(|e| e.root == root)?;
        Some((entry.info.lapsed, entry.settled))
    };
    // Mandates: dissolved, and expired. Neither end is in the log.
    mandate(&s, "first", serde_json::json!({})).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    dissolve(&s, "first").await?;
    let ended = async |name: &str| -> Result<sins::joint::JointCommittee> {
        let row = store.registry_value(&format!("joint:{name}")).await?;
        Ok(serde_json::from_value(row.unwrap())?)
    };
    let at_first = ended("first").await?.dissolved_at.unwrap();
    mandate(&s, "second", serde_json::json!({"ttl_secs": 1})).await?;
    let brief = s.send(across("ios", "ios-lead", "web")).await?;
    let expires = ended("second").await?.expires_at.expect("a limit");
    let wait = (expires - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(wait + std::time::Duration::from_millis(5)).await;
    let joint = Some(HandoffLapse::JointEnded);
    let copy = s.delivered("web", &sent).await?.unwrap();
    // Closed later: the mandate had ended before.
    s.close(&copy, "web-lead").await?;
    for _ in 0..2 {
        let listed = s.list("ios", ALWAYS).await?;
        assert_eq!(lapse(&listed, sent.seq), Some((joint, Some(at_first))));
        assert_eq!(lapse(&listed, brief.seq), Some((joint, Some(expires))));
    }
    assert!(s.list("ios", expires).await?.is_empty());

    // A secretary who is removed.
    s.cover(&["ios", "web"]).await?;
    let local = s.send(request("web", "clerk", "web-lead")).await?;
    let taken = s.send(request("web", "clerk", "web-lead")).await?;
    let accepted = s.accept(&taken, "web-lead").await?.ts;
    s.cover(&["ios"]).await?;
    let removed = s.last("web").await?;
    let listed = s.list("web", ALWAYS).await?;
    let secretary = Some(HandoffLapse::SecretaryRemoved);
    assert_eq!(lapse(&listed, local.seq), Some((secretary, Some(removed))));
    assert_eq!(lapse(&listed, taken.seq), Some((None, Some(accepted))));

    // These may pass, and then the request waits again. Until then one with a
    // known time obeys `since`, and one without is always there.
    s.cover(&["ios", "web"]).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.unwrap();
    let now = Utc::now;
    let archive = async |archived| -> Result {
        // Only a committee without sessions can be archived.
        let present = async |left| -> Result {
            for agent in AGENTS {
                let owner = if agent == "bob-agent" { "bob" } else { "alice" };
                s.heartbeat("web", agent, owner, left).await?;
            }
            Ok(())
        };
        if archived {
            present(true).await?;
        }
        let change = SetCommitteeArchive {
            archived,
            id: EventId::new(),
        };
        let change = SetArchive(at("web"), change);
        Box::pin(invoke(&s.0.requests, &s.local(), None, change)).await?;
        if !archived {
            present(false).await?;
        }
        Ok(())
    };
    archive(true).await?;
    let shut = s.last("web").await?;
    let archived = Some((Some(HandoffLapse::Archived), Some(shut)));
    assert_eq!(lapse(&s.list("web", ALWAYS).await?, copy.seq), archived);
    assert_eq!(lapse(&s.list("ios", ALWAYS).await?, sent.seq), archived);
    assert_eq!(lapse(&s.list("web", shut).await?, copy.seq), None);
    archive(false).await?;
    assert_eq!(
        lapse(&s.list("web", now()).await?, copy.seq),
        Some((None, None))
    );

    s.1.set_appointed_authority(false).await?;
    let off = Some((Some(HandoffLapse::SwitchedOff), None));
    assert_eq!(lapse(&s.list("web", now()).await?, copy.seq), off);
    s.1.set_appointed_authority(true).await?;
    let hide = SetCommitteeVisibility {
        private: true,
        members: None,
        id: EventId::new(),
    };
    Box::pin(invoke(
        &s.0.requests,
        &s.local(),
        None,
        SetVisibility(at("web"), hide),
    ))
    .await?;
    let private = Some((Some(HandoffLapse::Private), None));
    assert_eq!(lapse(&s.list("web", now()).await?, copy.seq), private);

    // Whoever may not read the committee is told nothing.
    for committee in ["web", "nowhere"] {
        let read = ReadHandoffs {
            committee: at(committee),
            since: ALWAYS,
        };
        let bob = Box::pin(invoke(&s.0.requests, &s.remote("bob"), None, read)).await;
        let one = ReadHandoff(at(committee), copy.seq);
        let one = Box::pin(invoke(&s.0.requests, &s.remote("bob"), None, one)).await;
        match (bob, one) {
            (Err(all), Err(one)) => assert_eq!(all.to_string(), one.to_string()),
            (Ok(all), Ok(None)) => assert!(all.is_empty() && committee == "nowhere"),
            other => panic!("{other:?}"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_listing_reads_no_more_after_thousands_of_requests() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let mut counts = Vec::new();
    for many in [5, 3000] {
        for _ in 0..many {
            let sent = s.send(across("ios", "ios-lead", "web")).await?;
            let head = store.head(&at("web")).await?;
            let copy = store.get(&at("web"), head).await?.expect("delivered");
            assert_eq!(Origin::of(&copy).map(|o| o.thread), Some(sent.seq));
            s.close(&copy, "web-lead").await?;
        }
        let since = s.last("web").await?;
        s.send(across("ios", "ios-lead", "web")).await?;
        for committee in ["ios", "web"] {
            let read = ReadHandoffs {
                committee: at(committee),
                since,
            };
            store.reads.store(0, Relaxed);
            let alice = s.remote("alice");
            let listed = Box::pin(invoke(&s.0.requests, &alice, None, read)).await?;
            counts.push((listed.len(), store.reads.load(Relaxed)));
        }
    }
    let (few, many) = counts.split_at(2);
    assert_eq!((few[0].0, many[0].0), (1, 2), "only what waits");
    println!("reads after 5 and after 3000: {few:?} {many:?}");
    for (few, many) in few.iter().zip(many) {
        assert_eq!(few.1, many.1);
    }
    Ok(())
}

#[tokio::test]
async fn the_stored_shape_is_fixed() -> Result {
    let s = Senate::staffed(memory()).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    let copy = s.delivered("web", &sent).await?.unwrap();
    let done = s.accept(&copy, "web-lead").await?;
    let web = s.info("web").await?;
    let (held, term) = (web.secretaries[0].id.clone(), web.appointment().unwrap());
    s.cover(&["ios"]).await?;
    let events = s.events("web").await?;
    let notes: Vec<_> = events
        .iter()
        .filter_map(|e| e.meta.get(meta::SECRETARY_APPOINTMENT))
        .collect();
    assert_eq!(
        serde_json::json!(notes),
        serde_json::json!([
            {"id": held, "secretary": "clerk", "action": "appoint",
             "basis": {"kind": "speaker", "speaker": "alice"}},
            {"id": held, "secretary": "clerk", "action": "end",
             "basis": {"kind": "speaker", "speaker": "alice"}},
        ])
    );
    let chair = events.iter().find(|e| e.id == term.id).unwrap();
    assert_eq!(
        chair.meta["chair"]["basis"],
        serde_json::json!({"kind": "secretary", "secretary": "clerk", "appointment": held})
    );
    let mut mark = serde_json::json!({
        "basis": {"kind": "secretary", "secretary": "clerk", "appointment": held, "sending": held},
        "term": term.id,
    });
    assert_eq!(sent.meta[meta::HANDOFF], mark);
    mark["source"] = serde_json::json!({"committee": "ios", "sent": sent.ts});
    assert_eq!(copy.meta[meta::HANDOFF], mark);
    assert_eq!(
        done.meta[meta::HANDOFF_ACCEPTED],
        serde_json::json!(term.id)
    );
    Ok(())
}

#[cfg(feature = "fixture")]
mod tasks {
    //! The committee's automatic tasks, which its appointed secretary may do.
    use sins::{
        TriageVerdict,
        engine::host::{NewIntelligentTask, ops::secretary_work::work},
        secretary_work::{
            IntelligentTaskGrant, IntelligentTaskItem, IntelligentTaskKind as Task,
            IntelligentTaskState, IntelligentTaskSubmission as Submission, SecretaryWorkOp,
            SecretaryWorkReply, SecretaryWorkRequest,
        },
    };

    use super::*;

    const KINDS: [Task; 6] = [
        Task::RouteSelection,
        Task::MemoryDigest,
        Task::BriefTop,
        Task::AgreementCheck,
        Task::SemanticTriage,
        Task::OfflineCover,
    ];

    fn offices_own(kind: Task) -> bool {
        matches!(kind, Task::SemanticTriage | Task::OfflineCover)
    }

    impl Senate {
        /// A task as Senate would queue it, about a question put to nobody.
        async fn task(&self, committee: &str, kind: Task) -> Result<IntelligentTaskItem> {
            let from = Address::senator(&seat("worker"));
            let ask = NewEvent::new(at(committee), Kind::Question, from, "which one?");
            let root = self.send(ask.to(Address::Committee)).await?.seq;
            let spec = NewIntelligentTask {
                id: EventId::new(),
                dedup_key: None,
                supersede_prefix: None,
                kind,
                committee: at(committee),
                thread: Some(root),
                input_revision: Seq::ZERO,
                from_seq: root,
                through_seq: root,
                input_refs: vec![root],
                payload: serde_json::Value::Null,
            };
            Ok(self.1.enqueue_intelligent_task(spec).await?.0)
        }

        async fn work(&self, actor: &str, operation: SecretaryWorkOp) -> Reply<SecretaryWorkReply> {
            let request = SecretaryWorkRequest {
                actor: seat(actor),
                principal: None,
                operation,
            };
            let ctx = self.0.requests.clone();
            Box::pin(work(ctx, self.remote("alice"), Ok(request))).await
        }

        async fn claim(
            &self,
            actor: &str,
            task: &IntelligentTaskItem,
            id: &EventId,
        ) -> Reply<IntelligentTaskItem> {
            let claim = SecretaryWorkOp::ClaimIntelligentTask {
                task: task.id.clone(),
                id: id.clone(),
                lease_secs: None,
            };
            Ok(saved(self.work(actor, claim).await?))
        }

        async fn submit(
            &self,
            actor: &str,
            claimed: &IntelligentTaskItem,
        ) -> Reply<IntelligentTaskItem> {
            let submit = SecretaryWorkOp::SubmitIntelligentTask {
                task: claimed.id.clone(),
                id: EventId::new(),
                attempt: claimed.attempts,
                submission: result(claimed),
            };
            Ok(saved(self.work(actor, submit).await?))
        }

        async fn listed(&self, actor: &str, committee: Option<&str>) -> Reply<Vec<EventId>> {
            let list = SecretaryWorkOp::ListIntelligentTasks {
                committee: committee.map(at),
                kind: None,
                include_closed: false,
            };
            match self.work(actor, list).await? {
                SecretaryWorkReply::IntelligentTasks { tasks } => {
                    Ok(tasks.into_iter().map(|t| t.id).collect())
                }
                other => panic!("{other:?}"),
            }
        }

        async fn grant_tasks(
            &self,
            worker: &str,
            grant: Option<IntelligentTaskGrant>,
        ) -> Reply<()> {
            let worker = seat(worker);
            let set = SecretaryWorkOp::SetIntelligentGrant { worker, grant };
            self.work("alice", set).await.map(drop)
        }
    }

    fn saved(reply: SecretaryWorkReply) -> IntelligentTaskItem {
        match reply {
            SecretaryWorkReply::IntelligentTaskSaved { task, .. } => task,
            other => panic!("{other:?}"),
        }
    }

    fn result(task: &IntelligentTaskItem) -> Submission {
        match task.kind {
            Task::RouteSelection => Submission::RouteSelection {
                targets: vec![seat("worker")],
                reason: "it knows".into(),
            },
            Task::MemoryDigest => Submission::MemoryDigest {
                points: vec![],
                memory: vec![],
            },
            Task::BriefTop => Submission::BriefTop {
                text: "one line".into(),
            },
            Task::AgreementCheck => Submission::AgreementCheck {
                summary: Some("agreed".into()),
                refs: task.input_refs.clone(),
            },
            Task::SemanticTriage => Submission::SemanticTriage {
                verdict: TriageVerdict::Agent,
                reason: "plain".into(),
            },
            Task::OfflineCover => Submission::OfflineCover {
                answer: Some("later".into()),
            },
        }
    }

    #[tokio::test]
    async fn a_secretary_does_four_kinds_of_task_and_only_where_it_is_appointed() -> Result {
        let s = Senate::staffed(memory()).await?;
        for kind in KINDS {
            let here = s.task("ios", kind).await?;
            let elsewhere = s.task("ops", kind).await?;
            let claimed = s.claim("clerk", &here, &EventId::new()).await;
            assert_eq!(claimed.is_ok(), !offices_own(kind), "{kind:?}");
            let denied = s.claim("clerk", &elsewhere, &EventId::new()).await;
            assert_eq!(denied.unwrap_err().status(), 403, "{kind:?} on ops");
            // An appointment as chair, or none, does not do.
            for other in ["ios-lead", "worker"] {
                let denied = s.claim(other, &here, &EventId::new()).await;
                assert_eq!(denied.unwrap_err().status(), 403, "{kind:?} by {other}");
            }
            if let Ok(claimed) = claimed {
                let done = s.submit("clerk", &claimed).await?;
                assert_eq!(done.state, IntelligentTaskState::Completed, "{kind:?}");
                assert_eq!(done.completed_by, Some(seat("clerk")));
            }
        }
        let shown = [
            s.task("ios", Task::RouteSelection).await?,
            s.task("web", Task::BriefTop).await?,
        ];
        let hidden = [
            s.task("ios", Task::SemanticTriage).await?,
            s.task("ops", Task::RouteSelection).await?,
        ];
        let listed = s.listed("clerk", None).await?;
        assert!(shown.iter().all(|t| listed.contains(&t.id)));
        assert!(!hidden.iter().any(|t| listed.contains(&t.id)));
        assert_eq!(
            s.listed("clerk", Some("ops")).await.unwrap_err().status(),
            403
        );
        // The Speaker's office keeps what it had.
        let triage = s.task("ops", Task::SemanticTriage).await?;
        s.claim("alice", &triage, &EventId::new()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn an_appointment_opens_no_task_while_the_switch_is_off() -> Result {
        let s = Senate::staffed(memory()).await?;
        let task = s.task("ios", Task::RouteSelection).await?;
        let claimed = s.claim("clerk", &task, &EventId::new()).await?;
        s.1.set_appointed_authority(false).await?;
        assert_eq!(s.submit("clerk", &claimed).await.unwrap_err().status(), 403);
        let other = s.task("ios", Task::RouteSelection).await?;
        let denied = s.claim("clerk", &other, &EventId::new()).await;
        assert_eq!(denied.unwrap_err().status(), 403);
        assert!(s.listed("clerk", None).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn a_claim_ends_with_the_appointment_it_was_made_under() -> Result {
        let s = Senate::staffed(memory()).await?;
        let task = s.task("ios", Task::RouteSelection).await?;
        let op = EventId::new();
        let old = s.claim("clerk", &task, &op).await?;
        // Out of ios, still on web.
        s.cover(&["web"]).await?;
        assert_eq!(s.submit("clerk", &old).await.unwrap_err().status(), 403);
        let web = s.task("web", Task::RouteSelection).await?;
        s.claim("clerk", &web, &EventId::new()).await?;

        // Appointed again: neither the old claim nor its retry comes back.
        s.cover(&["ios", "web"]).await?;
        assert_eq!(s.submit("clerk", &old).await.unwrap_err().status(), 409);
        assert_eq!(
            s.claim("clerk", &task, &op).await.unwrap_err().status(),
            409
        );
        let fail = SecretaryWorkOp::FailIntelligentTask {
            task: task.id.clone(),
            id: EventId::new(),
            attempt: old.attempts,
            error: "late".into(),
        };
        assert_eq!(s.work("clerk", fail).await.unwrap_err().status(), 409);

        // A new claim is another attempt, and the old one stays dead.
        let new = s.claim("clerk", &task, &EventId::new()).await?;
        assert_eq!(new.attempts, old.attempts + 1);
        assert_eq!(s.submit("clerk", &old).await.unwrap_err().status(), 409);
        s.submit("clerk", &new).await?;
        Ok(())
    }

    #[tokio::test]
    async fn work_that_rests_on_a_task_grant_does_not_depend_on_the_appointment() -> Result {
        // As an earlier version stored it. No call issues one.
        let grant = IntelligentTaskGrant {
            kinds: [Task::RouteSelection].into(),
            committees: Some([at("ios")].into()),
        };
        let store = memory();
        store
            .put_registry("intelligent-grant:clerk", Some(serde_json::json!(grant)))
            .await?;
        let s = Senate::ready(store).await?;
        let task = s.task("ios", Task::RouteSelection).await?;
        let claimed = s.claim("clerk", &task, &EventId::new()).await?;
        // The appointment adds to the grant, and its end takes nothing from it.
        s.cover(&["ios"]).await?;
        let digest = s.task("ios", Task::MemoryDigest).await?;
        s.claim("clerk", &digest, &EventId::new()).await?;
        s.cover(&[]).await?;
        s.submit("clerk", &claimed).await?;

        let task = s.task("ios", Task::RouteSelection).await?;
        let claimed = s.claim("clerk", &task, &EventId::new()).await?;
        s.grant_tasks("clerk", None).await?;
        assert_eq!(s.submit("clerk", &claimed).await.unwrap_err().status(), 403);
        Ok(())
    }

    #[tokio::test]
    async fn a_task_grant_can_only_shrink() -> Result {
        let grant = |kinds: &[Task], committees: Option<&str>| IntelligentTaskGrant {
            kinds: kinds.iter().copied().collect(),
            committees: committees.map(|c| [at(c)].into()),
        };
        let held = grant(&[Task::RouteSelection, Task::BriefTop], Some("ios"));
        let less = grant(&[Task::RouteSelection], Some("ios"));
        for on in [false, true] {
            // As an earlier version stored it.
            let store = memory();
            store
                .put_registry("intelligent-grant:clerk", Some(serde_json::json!(held)))
                .await?;
            let s = Senate::ready(store).await?;
            s.1.set_appointed_authority(on).await?;
            let refused = async |wanted: &IntelligentTaskGrant| {
                let refused = s.grant_tasks("clerk", Some(wanted.clone())).await;
                let refused = refused.unwrap_err();
                assert_eq!(refused.status(), 403, "{refused}");
                assert!(refused.message().contains("no longer issued"), "{refused}");
            };
            s.grant_tasks("clerk", Some(held.clone())).await?;
            let more = [Task::RouteSelection, Task::BriefTop, Task::MemoryDigest];
            refused(&grant(&more, Some("ios"))).await;
            refused(&grant(&[Task::RouteSelection], None)).await;
            s.grant_tasks("clerk", Some(less.clone())).await?;
            refused(&held).await;
            s.grant_tasks("clerk", None).await?;
            refused(&less).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_result_and_the_end_of_the_appointment_are_decided_in_one_order() -> Result {
        let s = Senate::staffed(memory()).await?;
        let s = &s;
        let submit = || async {
            let task = s.task("ios", Task::RouteSelection).await.ok()?;
            let claimed = s.claim("clerk", &task, &EventId::new()).await.ok()?;
            s.submit("clerk", &claimed).await.ok()?.result_seq
        };
        race!(s, submit(), |done: Option<Seq>| async move {
            let last = s.info("ios").await?.secretaries.last().unwrap().ended;
            if let Some(result) = done {
                assert!(result < last.expect("ended"), "stored after the removal");
            }
            Result::Ok(done.is_some())
        });
        Ok(())
    }
}

#[path = "secretary/recovery.rs"]
mod recovery;

#[path = "secretary/order_runs.rs"]
mod order_runs;

#[path = "secretary/late.rs"]
mod late;
