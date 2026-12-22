#![cfg(all(feature = "assembly", feature = "log"))]
//! Secretaries the Speaker appoints for named committees, and the requests
//! they and their chairs hand over. Synthetic identities; in-memory or
//! `tempfile` stores.
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sins::{
    Address, Admin, Administration, Appended, AppointmentBasis, CommitteeId, CommitteeSeatAction,
    DelegationPermit, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Handoff, Kind,
    MirrorRef, Name, NewEvent, Origin, Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    StatusPayload, StatusState,
    api::{
        AppointChair, ChairInfo, Heartbeat, SecretaryScope, SetCommitteeSeat,
        SetCommitteeVisibility, SetSecretaryScope,
    },
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::roles::{appoint_chair, list_secretary_scopes, set_secretary_scope},
            procedure::invoke,
        },
        procedure::{
            AcceptHandoff, AppendEvent, GetChair, PutChair, ReadDelegation, ReadEvents,
            SendHeartbeat, SetSeat, SetVisibility,
        },
    },
    meta,
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

/// Refuses to append a secretary's appointment, its end or a request handed
/// over on some committees, or stores it and loses the reply.
struct Faulty {
    inner: Arc<dyn LogStore>,
    failing: Mutex<BTreeSet<CommitteeId>>,
    lose_reply: AtomicBool,
}

impl Faulty {
    fn over(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            failing: Default::default(),
            lose_reply: Default::default(),
        })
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
        let hit = (event.meta.contains_key(meta::SECRETARY_APPOINTMENT)
            || event.meta.contains_key(meta::HANDOFF))
            && self.failing.lock().unwrap().contains(&event.committee);
        if !hit {
            return self.inner.append(event).await;
        }
        if self.lose_reply.load(Relaxed) {
            self.inner.append(event).await?;
        }
        Err(LogError::Task("injected".into()))
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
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
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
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
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, serde_json::Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<serde_json::Value>> {
        self.inner.registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: serde_json::Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, serde_json::Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<serde_json::Value>) -> Stored<()> {
        self.inner.put_registry(key, value).await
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
        let (hosted, admin) = assembly::launch(
            Server::builder(config, store),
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
        let senate = Self::open(store, "alice").await?;
        for committee in ["ios", "web", "ops"] {
            senate.join_all(committee).await?;
        }
        senate.1.set_appointed_authority(true).await?;
        Ok(senate)
    }

    /// `clerk` covers ios and web and has appointed a chair on each.
    async fn staffed(store: Arc<dyn LogStore>) -> Result<Self> {
        let s = Self::ready(store).await?;
        s.cover(&["ios", "web"]).await?;
        s.appoint_as("clerk", "ios", "ios-lead").await?;
        s.appoint_as("clerk", "web", "web-lead").await?;
        Ok(s)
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
            e.kind == Kind::Request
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
    assert_eq!(Handoff::of(&root).expect("handed over").appointment, held);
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
    let alice = Name::new("alice")?;
    assert!(permit.allows(&root, &seat("ios-lead"), &alice, Utc::now()));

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
    let source = handoff.source.expect("from elsewhere");
    let ios = s
        .info("ios")
        .await?
        .secretary(&seat("clerk"))
        .unwrap()
        .id
        .clone();
    assert_eq!(
        (source.committee, source.appointment, source.sent),
        (at("ios"), ios, sent.ts)
    );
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
    assert!(s.send(across("ios", "ios-lead", "web")).await.is_err());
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
        assert!(appoint_chair(ctx, &alice, stale.clone()).await.is_err());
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
    };
    assert_eq!(made.basis, basis);
    let mut scope = SetSecretaryScope {
        id: EventId::new(),
        secretary: seat("next"),
        committees: vec![at("ios")],
        acted_by: None,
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

#[tokio::test]
async fn a_standing_mandate_still_comes_first() -> Result {
    let s = Senate::staffed(memory()).await?;
    let mandate = serde_json::from_value(serde_json::json!({
        "name": "apps", "committees": ["ios", "web"],
    }))?;
    host::ops::mandates::open(s.0.requests.clone(), s.local(), mandate).await?;
    let sent = s.send(across("ios", "ios-lead", "web")).await?;
    assert_eq!(Handoff::of(&sent), None);
    let copies = s.events("web").await?;
    let copy = copies.iter().find(|e| e.kind == Kind::Request).unwrap();
    assert!(copy.meta.contains_key(meta::JOINT));
    assert_eq!(Handoff::of(copy), None);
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
            {"id": held, "secretary": "clerk", "action": "end"},
        ])
    );
    let chair = events.iter().find(|e| e.id == term.id).unwrap();
    assert_eq!(
        chair.meta["chair"]["basis"],
        serde_json::json!({"kind": "secretary", "secretary": "clerk", "appointment": held})
    );
    assert_eq!(
        sent.meta[meta::HANDOFF],
        serde_json::json!({"secretary": "clerk", "appointment": held, "receiving": held})
    );
    assert_eq!(
        copy.meta[meta::HANDOFF],
        serde_json::json!({"secretary": "clerk", "appointment": held,
            "source": {"committee": "ios", "appointment": held, "sent": sent.ts}})
    );
    assert_eq!(
        done.meta[meta::HANDOFF_ACCEPTED],
        serde_json::json!(term.id)
    );
    Ok(())
}
