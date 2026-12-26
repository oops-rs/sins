#![cfg(all(feature = "assembly", feature = "log"))]
//! The older kinds of authorization, on a log that SINS 0.5.0 wrote
//! (`tests/issued`, made by `verification/tenure`). None is issued or widened
//! any more, with appointed authority off or on. What the log holds keeps its
//! terms until it runs out, is revoked or loses its Chair. Synthetic
//! identities; every test opens its own copy.
use std::{
    fmt::Debug,
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use serde::de::DeserializeOwned;
use sins::{
    Address, Admin, Administration, Appended, ChairSource, CommitteeId, CommitteeSeatAction,
    CommitteeSeatPolicy, DelegationPermit, DuplicateDutyPolicy, DutyPayload, Event, EventId,
    ExecutionAuthMode, ExecutionAuthPayload, Kind, Locator, MirrorRef, Name, NewEvent, Origin,
    Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{
        AppendResponse, ExecutionProxyGrant, Heartbeat, SetCommitteeSeat, SetCommitteeSeatPolicy,
        SetSecretaries, ThreadOperation,
    },
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::secretary_work::{list_grants, put_session, revoke_grant, work},
            procedure::invoke,
        },
        procedure::{
            AppendEvent, GetChair, Procedure, PutChair, ReadDelegation, ReadEvents,
            ReplaceSecretaries, SendHeartbeat, SetSeat, SetSeatPolicy, TaskCommand,
        },
    },
    meta,
    secretary_work::{
        IntelligentTaskGrant, IntelligentTaskKind, SecretaryGrant, SecretaryWorkOp,
        SecretaryWorkRequest, SetSecretarySession,
    },
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
};
use tokio::sync::oneshot;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Called<T> = std::result::Result<T, ApiFailure>;

const LOG: &str = include_str!("issued/0.5.0.sql");
const NOTES: &str = include_str!("issued/0.5.0.json");

/// What the writer of the log noted: grants by name and events by sequence.
fn noted<T: DeserializeOwned>(what: &str) -> T {
    let notes: serde_json::Value = serde_json::from_str(NOTES).unwrap();
    serde_json::from_value(notes[what].clone()).unwrap()
}

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

enum Fault {
    /// The write never happens.
    Before,
    /// The write is durable and only its acknowledgement is lost.
    After,
    /// The writer that asks for the operation fails with it.
    Panic,
    /// Stop just before the operation until released.
    Pause(oneshot::Sender<()>, oneshot::Receiver<()>),
}

/// Records operations by label and applies one-shot faults by label prefix.
struct Probe {
    inner: Arc<dyn LogStore>,
    faults: Mutex<Vec<(String, Fault)>>,
    done: Mutex<Vec<String>>,
    /// While set, the events of this committee cannot be read.
    unreadable: Mutex<Option<CommitteeId>>,
    /// Becomes unreadable with the next fault.
    then_unreadable: Mutex<Option<CommitteeId>>,
}

struct Paused {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Probe {
    fn new(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            faults: Mutex::default(),
            done: Mutex::default(),
            unreadable: Mutex::default(),
            then_unreadable: Mutex::default(),
        })
    }

    fn fail(&self, label: impl Into<String>, fault: Fault) {
        self.faults.lock().unwrap().push((label.into(), fault));
    }

    fn pause(&self, label: impl Into<String>) -> Paused {
        let (reached, at) = oneshot::channel();
        let (release, go) = oneshot::channel();
        self.fail(label, Fault::Pause(reached, go));
        Paused {
            reached: at,
            release,
        }
    }

    /// Operations finished since the last call.
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.done.lock().unwrap())
    }

    async fn run<T>(
        &self,
        label: String,
        op: impl Future<Output = std::result::Result<T, LogError>>,
    ) -> std::result::Result<T, LogError> {
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let at = faults.iter().position(|(p, _)| label.starts_with(p));
            at.map(|i| faults.remove(i).1)
        };
        if fault.is_some()
            && let Some(committee) = self.then_unreadable.lock().unwrap().take()
        {
            *self.unreadable.lock().unwrap() = Some(committee);
        }
        let lost = || LogError::Task("injected".into());
        match fault {
            Some(Fault::Before) => return Err(lost()),
            Some(Fault::Panic) => panic!("injected"),
            Some(Fault::After) => {
                op.await?;
                self.done.lock().unwrap().push(label);
                return Err(lost());
            }
            Some(Fault::Pause(reached, go)) => {
                let _ = reached.send(());
                let _ = go.await;
            }
            None => {}
        }
        let out = op.await;
        self.done.lock().unwrap().push(label);
        out
    }
}

fn label(event: &NewEvent) -> String {
    let kind = [
        (sins::meta::CHAIR, "chair"),
        (sins::meta::DELEGATION_USAGE, "usage"),
        (sins::meta::DELEGATION_BUDGET, "root"),
        (sins::meta::EXECUTION_AUTH, "child"),
        (sins::meta::DELEGATION_REVOKED, "end"),
    ]
    .into_iter()
    .find(|(key, _)| event.meta.contains_key(*key))
    .map_or("other", |(_, name)| name);
    format!("append {kind}")
}

type Stored<T> = std::result::Result<T, LogError>;

#[async_trait]
impl LogStore for Probe {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn close(&self) -> Stored<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.run(label(&event), self.inner.append(event)).await
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Stored<Option<Appended>> {
        self.run(label(&event), self.inner.append_bound(event, bindings))
            .await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        if self.unreadable.lock().unwrap().as_ref() == Some(c) {
            return Err(LogError::Task("unreadable".into()));
        }
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.run("get".into(), self.inner.get(c, seq)).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.run("get_by_id".into(), self.inner.get_by_id(c, id))
            .await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.run("head".into(), self.inner.head(c)).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.run("committees".into(), self.inner.committees()).await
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
        self.run("thread".into(), self.inner.thread(c, root)).await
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
        self.run(format!("scan {prefix}"), self.inner.registry(prefix))
            .await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<serde_json::Value>> {
        self.run(format!("read {key}"), self.inner.registry_value(key))
            .await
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
        self.run(format!("put {key}"), self.inner.put_registry(key, value))
            .await
    }
}

/// This test's own copy of the log.
struct Disk {
    url: String,
    /// Installs faults and reads rows, besides the engine's connection.
    side: rusqlite::Connection,
    _dir: tempfile::TempDir,
}

impl Disk {
    fn new() -> Self {
        Self::from(LOG)
    }

    fn from(sql: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.db");
        let side = rusqlite::Connection::open(&path).unwrap();
        side.execute_batch(sql).unwrap();
        Self {
            url: format!("sqlite:{}", path.display()),
            side,
            _dir: dir,
        }
    }

    async fn store(&self) -> Result<Arc<dyn LogStore>> {
        Ok(sins::storage::connect(&self.url).await?)
    }

    async fn open(&self) -> Result<Desk> {
        Desk::open(self.store().await?).await
    }

    async fn probed(&self) -> Result<(Arc<Probe>, Desk)> {
        let probe = Probe::new(self.store().await?);
        Ok((probe.clone(), Desk::open(probe).await?))
    }

    async fn restart(&self, desk: Desk) -> Result<Desk> {
        desk.close().await?;
        self.open().await
    }

    /// Whether a second server could take this log now.
    async fn free(&self) -> Result<bool> {
        let other = self.store().await?;
        let free = match other.acquire_engine().await {
            Ok(lease) => {
                lease.expect("SQLite always has a lease").release().await;
                true
            }
            Err(LogError::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) => return Err(e.into()),
        };
        other.close().await?;
        Ok(free)
    }
}

/// Alice at her own machine. She is the Speaker and runs every agent.
struct Desk(host::Hosted<(), ()>, Arc<Admin>);

impl Desk {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        let alice = Name::new("alice")?;
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone())],
            agents: ["lead", "worker", "asker", "desk", "codex-assistant"]
                .map(|a| SeatedAgent::new(seat(a), alice.clone()))
                .into(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let tokens = vec![TokenConfig::with_token(alice.clone(), "test-only")];
        let mut config = ServerConfig::new(roster, tokens);
        config.owners = vec![alice.clone()];
        let (hosted, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(alice.clone()),
            [alice].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self(hosted, admin))
    }

    async fn close(self) -> Result {
        Ok(self.0.runtime.shutdown().await?)
    }

    fn alice(&self) -> host::ops::Person {
        let local = self.0.local.as_ref().unwrap();
        local.identify(&self.0.requests).unwrap()
    }

    async fn call<P: Procedure>(&self, input: P) -> Called<P::Output> {
        Box::pin(invoke(&self.0.requests, &self.alice(), None, input)).await
    }

    async fn send(&self, event: NewEvent) -> Called<Event> {
        Ok(self.call(AppendEvent(event)).await?.event)
    }

    /// A request that waits for somebody's approval.
    async fn ask(&self, to: &str) -> Called<Seq> {
        let ask = NewEvent::new(
            ios(),
            Kind::Request,
            Address::senator(&seat("asker")),
            "build it",
        );
        let ask = ask.to(Address::senator(&seat(to)));
        Ok(self.send(ask).await?.seq)
    }

    async fn act(&self, by: &str, root: Seq, operation: ThreadOperation) -> Called<Event> {
        Ok(self.call(command(by, root, operation)).await?.event)
    }

    async fn approve(&self, by: &str, root: Seq) -> Called<Event> {
        self.act(by, root, ThreadOperation::Authorize { refuse: false })
            .await
    }

    async fn permit(&self, seq: Seq) -> Called<Option<DelegationPermit>> {
        self.call(ReadDelegation(ios(), seq)).await
    }

    /// Which of the named events may be worked on now.
    async fn live(&self, names: &[&str]) -> Result<Vec<bool>> {
        let mut out = Vec::new();
        for name in names {
            out.push(self.permit(noted(name)).await?.is_some());
        }
        Ok(out)
    }

    async fn listed(&self) -> Called<Vec<SecretaryGrant>> {
        list_grants(&self.0.requests, &self.alice()).await
    }

    async fn revoke(&self, grant: &str) -> Called<()> {
        let g: SecretaryGrant = noted(grant);
        revoke_grant(&self.0.requests, &self.alice(), &g.id).await
    }

    async fn member(&self, appointed: bool) -> Called<()> {
        let senator = seat("codex-assistant");
        let session = SetSecretarySession { senator, appointed };
        let (ctx, owner) = (self.0.requests.clone(), Ok("alice".to_string()));
        Box::pin(put_session(ctx, self.alice(), owner, Ok(session)))
            .await
            .map(drop)
    }

    async fn seat_chair(&self, chair: &str) -> Called<()> {
        let put = PutChair {
            committee: ios(),
            senator: seat(chair),
            acted_by: None,
        };
        self.call(put).await.map(drop)
    }

    async fn chair(&self) -> Called<(Option<SenatorName>, Option<ChairSource>)> {
        let info = self.call(GetChair(ios())).await?;
        Ok((info.chair, info.source))
    }

    async fn log(&self) -> Result<Vec<Event>> {
        let page = self.call(ReadEvents(ios(), Default::default())).await?;
        assert!(!page.has_more);
        Ok(page.events)
    }

    async fn proxies(&self, proxies: Option<Vec<ExecutionProxyGrant>>) -> Called<()> {
        let set = SetSecretaries {
            secretaries: vec![seat("desk")],
            execution_proxies: proxies,
            acted_by: None,
        };
        self.call(ReplaceSecretaries(seat("alice"), set))
            .await
            .map(drop)
    }

    async fn tasks(&self, grant: Option<IntelligentTaskGrant>) -> Called<()> {
        let request = SecretaryWorkRequest {
            actor: seat("alice"),
            principal: None,
            operation: SecretaryWorkOp::SetIntelligentGrant {
                worker: seat("worker"),
                grant,
            },
        };
        work(self.0.requests.clone(), self.alice(), Ok(request))
            .await
            .map(drop)
    }
}

fn command(by: &str, root: Seq, operation: ThreadOperation) -> TaskCommand {
    TaskCommand {
        id: EventId::new(),
        committee: ios(),
        from: Address::senator(&seat(by)),
        root,
        operation,
    }
}

fn delegate() -> ThreadOperation {
    ThreadOperation::Delegate {
        worker: seat("worker"),
        body: "check".into(),
    }
}

fn child_of(root: &str) -> TaskCommand {
    command("lead", noted(root), delegate())
}

#[track_caller]
fn refused<T: Debug>(reply: Called<T>) -> u16 {
    reply.unwrap_err().status()
}

/// Refused because this kind of authorization is no longer issued.
#[track_caller]
fn retired<T: Debug>(reply: Called<T>) {
    let refused = reply.unwrap_err();
    assert_eq!(refused.status(), 403, "{refused:?}");
    assert!(
        refused.message().contains("no longer issued"),
        "{refused:?}"
    );
}

const PERSONAL: [&str; 3] = ["root", "child", "plain_root"];
const LIVE: [&str; 4] = ["root", "child", "plain_root", "approved_child"];

#[tokio::test]
async fn what_was_issued_keeps_its_terms_with_the_switch_off_or_on() -> Result {
    for on in [false, true] {
        let disk = Disk::new();
        let d = disk.open().await?;
        d.1.set_appointed_authority(on).await?;
        assert_eq!(d.live(&LIVE).await?, [true; 4]);
        assert_eq!(d.live(&["revoked_root", "waiting"]).await?, [false; 2]);
        let mut held: Vec<SecretaryGrant> = vec![noted("bound"), noted("plain")];
        let mut listed = d.listed().await?;
        for list in [&mut held, &mut listed] {
            list.sort_by(|a, b| a.id.cmp(&b.id));
        }
        assert_eq!(listed, held);

        // A session that holds a personal grant is no worker, least of all under
        // that grant.
        let to_secretary = ThreadOperation::Delegate {
            worker: seat("codex-assistant"),
            body: "check".into(),
        };
        let own = d.act("lead", noted("plain_root"), to_secretary.clone());
        assert_eq!(refused(own.await), 403);
        let held = d.act("lead", noted("approved"), to_secretary).await?;
        assert_eq!(d.permit(held.seq).await?, None);

        // Two children for the grant and eight for the approval, one used each.
        for (root, left) in [("root", 1), ("approved", 7)] {
            for _ in 0..left {
                let child = d.call(child_of(root)).await?.event;
                assert!(d.permit(child.seq).await?.is_some(), "{root}");
            }
            let more = d.call(child_of(root)).await?.event;
            assert_eq!(d.permit(more.seq).await?, None, "{root}");
        }
        // Asking again for a decision that is in the log gets that decision.
        let log = d.log().await?;
        let stored = |name: &str| {
            let seq: Seq = noted(name);
            log.iter().find(|e| e.seq == seq).unwrap()
        };
        let again = d.approve("alice", noted("approved")).await?;
        assert_eq!(&again, stored("approval"));
        assert!(again.meta.contains_key(meta::DELEGATION_BUDGET));
        // The proxy that made one cannot repeat it, and hears that it stands.
        let repeat = d.approve("desk", noted("proxied")).await.unwrap_err();
        assert_eq!(repeat.status(), 409);
        assert!(repeat.message().contains("already has"), "{repeat:?}");
        assert_eq!(refused(d.approve("alice", noted("proxied")).await), 409);
        let auth = ExecutionAuthPayload::of(stored("proxy_approval")).unwrap();
        assert!(matches!(
            auth.mode,
            ExecutionAuthMode::SecretaryProxy { .. }
        ));
        assert_eq!(d.log().await?, log);

        let d = disk.restart(d).await?;
        assert_eq!(d.live(&LIVE).await?, [true; 4]);
        for grant in ["bound", "plain", "revoked"] {
            d.revoke(grant).await?;
        }
        d.act(
            "alice",
            noted("approved"),
            ThreadOperation::RevokeDelegation,
        )
        .await?;
        assert!(d.listed().await?.is_empty());
        let d = disk.restart(d).await?;
        assert_eq!(d.live(&LIVE).await?, [false; 4]);
        for root in ["root", "plain_root", "approved"] {
            assert_eq!(refused(d.call(child_of(root)).await), 403, "{root}");
        }
        d.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn what_was_issued_runs_out() -> Result {
    // The same log, with every authorization over. The approval's end is the
    // farthest a budget could be set.
    let year = LOG.split(r#""expires_at":""#).filter_map(|s| s.get(..5));
    let mut past = LOG.to_string();
    for year in year {
        past = past.replace(
            &format!(r#""expires_at":"{year}"#),
            r#""expires_at":"2020-"#,
        );
    }
    let d = Disk::from(&past).open().await?;
    assert!(d.listed().await?.is_empty());
    assert_eq!(d.live(&LIVE).await?, [false; 4]);
    for root in ["root", "plain_root", "approved"] {
        assert_eq!(refused(d.call(child_of(root)).await), 403, "{root}");
    }
    d.close().await
}

/// An approval by the desk's proxy, stamped on the request as it is written.
fn stamped(mode: serde_json::Value) -> NewEvent {
    let origin = Origin {
        locator: Locator::on(ios(), Address::senator(&seat("asker"))),
        thread: noted("waiting"),
    };
    NewEvent::new(
        CommitteeId::new("web").unwrap(),
        Kind::Request,
        Address::Speaker,
        "build it",
    )
    .to(Address::senator(&seat("worker")))
    .with_meta(meta::ORIGIN, origin.value())
    .with_meta(meta::ACTED_BY, "desk".into())
    .with_meta(
        meta::EXECUTION_AUTH,
        serde_json::json!({"authorized_by": "alice", "mode": mode}),
    )
}

#[tokio::test]
async fn nothing_of_the_older_kinds_is_issued_with_the_switch_off_or_on() -> Result {
    for on in [false, true] {
        let d = Disk::new().open().await?;
        d.1.set_appointed_authority(on).await?;

        // A person's approval stands alone.
        let root = d.ask("lead").await?;
        let approval = d.approve("alice", root).await?;
        let auth = ExecutionAuthPayload::of(&approval).unwrap();
        assert_eq!(auth.mode, ExecutionAuthMode::Direct);
        assert!(!approval.meta.contains_key(meta::DELEGATION_BUDGET));
        assert_eq!(refused(d.act("lead", root, delegate()).await), 403);
        assert_eq!(d.approve("alice", root).await?, approval, "a retry");
        let mut budget = NewEvent::new(ios(), Kind::Note, Address::senator(&seat("alice")), "yes")
            .in_thread(noted("waiting"));
        budget.meta = d.log().await?[noted::<Seq>("approval").0 as usize - 1]
            .meta
            .clone();
        assert!(d.send(budget).await.is_err());

        // The proxy decides nothing, whatever its grant says.
        let waiting: Seq = noted("waiting");
        let before = d.log().await?;
        assert_eq!(refused(d.approve("desk", waiting).await), 403);
        let refuse = ThreadOperation::Authorize { refuse: true };
        assert_eq!(refused(d.act("desk", waiting, refuse).await), 403);
        let forward = ThreadOperation::Forward {
            to: "web::senator::worker".parse()?,
            note: None,
            authorize: true,
        };
        assert_eq!(refused(d.act("desk", waiting, forward).await), 403);
        retired(
            d.send(stamped(
                serde_json::json!({"kind": "secretary_proxy", "secretary": "desk"}),
            ))
            .await,
        );
        let g: SecretaryGrant = noted("plain");
        retired(
            d.send(stamped(serde_json::json!({
                "kind": "personal_secretary", "secretary": g.secretary,
                "grant_id": g.id, "slot": 1,
            })))
            .await,
        );
        // A trusted host's own append is held to the same.
        let approval = &before[noted::<Seq>("approval").0 as usize - 1];
        let mut budget = NewEvent::new(ios(), Kind::Note, Address::senator(&seat("alice")), "yes")
            .in_thread(waiting);
        let stamp = approval.meta[meta::DELEGATION_BUDGET].clone();
        budget.meta.insert(meta::DELEGATION_BUDGET.into(), stamp);
        let proxied = stamped(serde_json::json!({"kind": "secretary_proxy", "secretary": "desk"}));
        for event in [budget, proxied] {
            let refused = Box::pin(d.1.append(event)).await.unwrap_err();
            assert!(
                refused.to_string().contains("no longer issued"),
                "{refused}"
            );
        }
        assert_eq!(d.log().await?, before);
        d.approve("alice", waiting).await?;
        d.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn proxies_and_task_grants_only_shrink() -> Result {
    use IntelligentTaskKind::{BriefTop, MemoryDigest, RouteSelection};
    let proxy = |minutes: Option<i64>| ExecutionProxyGrant {
        secretary: seat("desk"),
        expires_at: minutes.map(|m| Utc::now() + TimeDelta::minutes(m)),
    };
    let to = |kinds: &[IntelligentTaskKind], committees: Option<&[&str]>| {
        let at = |c: &&str| CommitteeId::new(*c).unwrap();
        Some(IntelligentTaskGrant {
            kinds: kinds.iter().copied().collect(),
            committees: committees.map(|list| list.iter().map(at).collect()),
        })
    };
    for on in [false, true] {
        let d = Disk::new().open().await?;
        d.1.set_appointed_authority(on).await?;
        // The stored one ends in 2100. Unmentioned, it stays.
        d.proxies(None).await?;
        retired(d.proxies(Some(vec![proxy(None)])).await);
        let held = proxy(Some(30));
        d.proxies(Some(vec![held.clone()])).await?;
        d.proxies(Some(vec![held.clone()])).await?;
        retired(d.proxies(Some(vec![proxy(Some(60))])).await);
        d.proxies(Some(vec![proxy(Some(10))])).await?;
        d.proxies(Some(vec![])).await?;
        retired(d.proxies(Some(vec![held])).await);

        let held: IntelligentTaskGrant = noted("task_grant");
        d.tasks(Some(held.clone())).await?;
        retired(
            d.tasks(to(
                &[RouteSelection, BriefTop, MemoryDigest],
                Some(&["ios"]),
            ))
            .await,
        );
        retired(d.tasks(to(&[RouteSelection], None)).await);
        d.tasks(to(&[RouteSelection], Some(&["ios"]))).await?;
        retired(d.tasks(Some(held)).await);
        d.tasks(None).await?;
        retired(d.tasks(to(&[RouteSelection], Some(&["ios"]))).await);
        d.close().await?;
    }
    Ok(())
}

/// How the Chair leaves office before the same agent is appointed again.
#[derive(Clone, Copy, PartialEq)]
enum Leave {
    /// Another agent is appointed.
    Replaced,
    /// The Chair's seat is removed and the first seated agent succeeds it.
    Unseated,
    /// An agent of the same owner takes the offline Chair's duty.
    DutyReplaced,
}

impl Desk {
    async fn seat(&self, action: CommitteeSeatAction) -> Called<()> {
        let change = SetCommitteeSeat {
            senator: seat("lead"),
            action,
            id: EventId::new(),
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        self.call(SetSeat(ios(), change)).await.map(drop)
    }

    async fn beat(&self, agent: &str, left: bool) -> Called<()> {
        let beat = Heartbeat {
            agent: seat(agent),
            dir: None,
            branch: None,
            sessions: u32::from(!left),
            cursor: Seq::ZERO,
            left,
            paused: false,
            hosted: None,
        };
        self.call(SendHeartbeat(ios(), beat)).await.map(drop)
    }

    async fn duty(&self, agent: &str, duty: &str) -> Called<()> {
        let payload = DutyPayload {
            senator: seat(agent),
            duty: duty.into(),
        };
        let from = Address::senator(&seat(agent));
        let note = NewEvent::new(ios(), Kind::Note, from, "ready");
        self.send(note.with_meta(meta::DUTY, payload.value()))
            .await
            .map(drop)
    }
}

/// What was issued under a tenure ends with it. The same agent's return
/// revives none of it, bound to the tenure or not, also after a restart.
async fn tenure(leave: Leave) -> Result {
    const RELEASE: &str = "Review the release checklist for the iOS client";
    let disk = Disk::new();
    let d = disk.open().await?;
    if leave == Leave::DutyReplaced {
        for agent in ["asker", "desk", "codex-assistant"] {
            d.beat(agent, true).await?;
        }
        let policy = CommitteeSeatPolicy {
            duplicate_duty: Some(DuplicateDutyPolicy::ReplaceOwn),
            ..Default::default()
        };
        let change = SetCommitteeSeatPolicy {
            policy: Some(policy),
            id: EventId::new(),
        };
        d.call(SetSeatPolicy(ios(), change)).await?;
        d.duty("lead", RELEASE).await?;
    }
    // Naming the sitting Chair again is the same tenure.
    d.seat_chair("lead").await?;
    let d = disk.restart(d).await?;
    assert_eq!(d.live(&LIVE).await?, [true; 4]);

    match leave {
        Leave::Replaced => d.seat_chair("worker").await?,
        Leave::Unseated => d.seat(CommitteeSeatAction::Unseat).await?,
        Leave::DutyReplaced => {
            d.beat("lead", true).await?;
            d.duty("worker", RELEASE).await?;
        }
    }
    let source = match leave {
        Leave::Replaced => ChairSource::Set,
        _ => ChairSource::FirstAgent,
    };
    let (chair, how) = d.chair().await?;
    assert_ne!(chair, Some(seat("lead")));
    assert_eq!(how, Some(source));
    assert_eq!(d.live(&LIVE).await?, [false; 4]);

    if leave == Leave::DutyReplaced {
        d.duty("worker", "Triage crash reports for the iOS client")
            .await?;
    }
    if leave != Leave::Replaced {
        d.seat(CommitteeSeatAction::Join).await?;
        d.beat("lead", false).await?;
    }
    d.seat_chair("lead").await?;
    let mut d = d;
    for _ in [false, true] {
        assert_eq!(
            d.chair().await?,
            (Some(seat("lead")), Some(ChairSource::Set))
        );
        assert_eq!(d.live(&LIVE).await?, [false; 4]);
        for root in ["root", "plain_root", "approved"] {
            assert_eq!(refused(d.call(child_of(root)).await), 403, "{root}");
        }
        // The terms stay registered until they expire or are revoked.
        assert_eq!(d.listed().await?.len(), 2);
        d = disk.restart(d).await?;
    }
    d.close().await
}

#[tokio::test]
async fn it_ends_when_another_chair_is_appointed() -> Result {
    Box::pin(tenure(Leave::Replaced)).await
}

#[tokio::test]
async fn it_ends_when_the_chair_is_unseated() -> Result {
    Box::pin(tenure(Leave::Unseated)).await
}

#[tokio::test]
async fn it_ends_when_a_duplicate_duty_replaces_the_chair() -> Result {
    Box::pin(tenure(Leave::DutyReplaced)).await
}

#[tokio::test]
async fn only_the_person_at_the_machine_lists_and_revokes() -> Result {
    let (disk, other) = (Disk::new(), Disk::new());
    let (d, elsewhere) = (disk.open().await?, other.open().await?);
    let ctx = &d.0.requests;
    let g: SecretaryGrant = noted("plain");
    let managed = d.0.managed[&g.principal].identify(ctx)?;
    assert_eq!(refused(list_grants(ctx, &managed).await), 403);
    assert_eq!(refused(revoke_grant(ctx, &managed, &g.id).await), 403);
    assert_eq!(refused(list_grants(ctx, &elsewhere.alice()).await), 401);
    let unknown = revoke_grant(ctx, &d.alice(), &EventId::new()).await;
    assert_eq!(refused(unknown), 400);

    // Dismissing the session retires its grants. Its return restores none.
    d.member(false).await?;
    assert!(d.listed().await?.is_empty());
    d.member(true).await?;
    assert!(d.listed().await?.is_empty());
    assert_eq!(d.live(&LIVE).await?, [false, false, false, true]);
    elsewhere.close().await?;
    d.close().await
}

/// The binding of a grant to a tenure is never read as none.
#[tokio::test]
async fn an_unreadable_binding_gives_no_permit() -> Result {
    let disk = Disk::new();
    let g: SecretaryGrant = noted("bound");
    let changed = disk.side.execute(
        "UPDATE registry SET value = replace(value, '\"head\":', '\"v\":2,\"head\":') WHERE key = ?1",
        [format!("personal-id:{}", g.id)],
    )?;
    assert_eq!(changed, 1);
    let d = disk.open().await?;
    assert_eq!(refused(d.permit(noted("root")).await), 500);
    assert_eq!(refused(d.call(child_of("root")).await), 500);
    assert_eq!(d.live(&["plain_root", "approved_child"]).await?, [true; 2]);
    d.close().await
}

/// A writer that rebuilds after an uncertain commit can refuse a call with
/// 503. Every call repeated here is a read or keeps its ID, so it is safe
/// whether or not the refused one took effect.
async fn settled<T, F: Future<Output = std::result::Result<T, ApiFailure>>>(
    call: impl Fn() -> F,
) -> std::result::Result<T, ApiFailure> {
    for _ in 0..100 {
        match call().await {
            Err(e) if e.status() == 503 => tokio::task::yield_now().await,
            other => return other,
        }
    }
    panic!("the writer never came back");
}

/// Drive `call` and everything behind it until all of it is blocked on the
/// paused operation. A call that is not really blocked finishes in here.
async fn stays_pending<F: Future>(call: &mut Pin<Box<F>>) {
    for _ in 0..200 {
        let pending = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx).is_pending())).await;
        assert!(pending, "finished ahead of the operation it must follow");
        tokio::task::yield_now().await;
    }
}

fn children(log: &[Event]) -> usize {
    let child = |e: &&Event| {
        ExecutionAuthPayload::of(e)
            .is_some_and(|auth| matches!(auth.mode, ExecutionAuthMode::Delegated { .. }))
    };
    log.iter().filter(child).count()
}

fn position(ops: &[String], label: &str) -> usize {
    let found = ops.iter().position(|op| op.starts_with(label));
    found.unwrap_or_else(|| panic!("no {label} in {ops:?}"))
}

#[tokio::test]
async fn admission_and_permits_wait_for_a_revocation_in_flight() -> Result {
    let disk = Disk::new();
    let (store, d) = disk.probed().await?;
    let before = d.log().await?;
    let p = store.pause("put personal-grants:");
    let (revoked, (child, permit)) = tokio::join!(d.revoke("bound"), async {
        p.reached.await.unwrap();
        let mut child = Box::pin(d.call(child_of("root")));
        let mut permit = Box::pin(d.permit(noted("root")));
        stays_pending(&mut child).await;
        stays_pending(&mut permit).await;
        p.release.send(()).unwrap();
        tokio::join!(child, permit)
    });
    revoked?;
    assert_eq!(refused(child), 403);
    assert!(permit?.is_none());
    assert_eq!(d.log().await?, before);
    d.close().await
}

#[tokio::test]
async fn a_revocation_waits_for_admissions_and_permits_ahead_of_it() -> Result {
    for step in ["append child", "append usage", "permit"] {
        let disk = Disk::new();
        let (store, d) = disk.probed().await?;
        store.take();
        let read = step == "permit";
        let label = if read { "read personal-grants:" } else { step };
        let p = store.pause(label);
        let (seq, revoked) = tokio::join!(
            async {
                if read {
                    let permit = d.permit(noted("root")).await?;
                    return Ok(permit.map(|_| noted::<Seq>("root")).unwrap());
                }
                d.call(child_of("root")).await.map(|a| a.event.seq)
            },
            async {
                p.reached.await.unwrap();
                let mut revoke = Box::pin(d.revoke("bound"));
                stays_pending(&mut revoke).await;
                p.release.send(()).unwrap();
                revoke.await
            }
        );
        revoked?;
        let seq = Called::<Seq>::from(seq)?;
        let ops = store.take();
        assert!(position(&ops, label) < position(&ops, "put personal-grants:"));
        // The work was admitted first and is dead once revocation returns.
        assert!(d.permit(seq).await?.is_none(), "{step}");
        assert_eq!(d.live(&["root"]).await?, [false], "{step}");
        d.close().await?;
    }
    Ok(())
}

/// The write outlives its caller and keeps the gate until it is durable.
#[tokio::test]
async fn a_cancelled_revocation_cannot_release_the_gate_early() -> Result {
    let disk = Disk::new();
    let (store, d) = disk.probed().await?;
    let p = store.pause("put personal-grants:");
    let mut call = Box::pin(d.revoke("bound"));
    tokio::select! { biased; _ = &mut call => panic!("not paused"), r = p.reached => r? }
    drop(call);
    let mut child = Box::pin(d.call(child_of("root")));
    let mut listed = Box::pin(d.listed());
    stays_pending(&mut child).await;
    stays_pending(&mut listed).await;
    p.release.send(()).unwrap();
    assert_eq!(refused(child.await), 403);
    assert_eq!(listed.await?, [noted::<SecretaryGrant>("plain")]);
    d.close().await
}

/// A storage error leaves the outcome open. The same call settles it.
#[tokio::test]
async fn a_retry_settles_an_uncertain_revocation() -> Result {
    for (fault, live) in [(Fault::Before, true), (Fault::After, false)] {
        let disk = Disk::new();
        let (store, d) = disk.probed().await?;
        store.fail("put personal-grants:", fault);
        assert_eq!(refused(d.revoke("bound").await), 500);
        assert_eq!(d.live(&["root"]).await?, [live]);
        assert_eq!(d.listed().await?.len(), 1 + usize::from(live));
        d.revoke("bound").await?;
        assert_eq!(d.live(&["root", "plain_root"]).await?, [false, true]);
        d.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_lost_child_reply_never_spends_a_second_slot() -> Result {
    // The child's own reply is lost, or its usage note is not written.
    for (step, fault) in [
        ("append child", Fault::After),
        ("append usage", Fault::Before),
    ] {
        let disk = Disk::new();
        let (store, d) = disk.probed().await?;
        let used = children(&d.log().await?);
        let command = child_of("root");
        store.fail(step, fault);
        assert_eq!(refused(d.call(command.clone()).await), 500);
        let retry: AppendResponse = settled(|| d.call(command.clone())).await?;
        assert!(retry.duplicate);
        assert!(d.permit(retry.event.seq).await?.is_some());
        let log = d.log().await?;
        assert_eq!(children(&log), used + 1);
        let notes = log
            .iter()
            .filter(|e| e.meta.contains_key(meta::DELEGATION_USAGE));
        assert_eq!(notes.count(), used + 1);
        let held = d.call(child_of("root")).await?.event;
        assert!(d.permit(held.seq).await?.is_none());
        assert_eq!(children(&d.log().await?), used + 1);
        d.close().await?;
    }
    Ok(())
}

/// Grants go first, membership second, so a half-done dismissal only removes
/// authority. The dismissal can be repeated.
#[tokio::test]
async fn an_interrupted_dismissal_retires_grants_before_membership() -> Result {
    let disk = Disk::new();
    let (store, d) = disk.probed().await?;
    store.fail("put personal-grants:", Fault::Before);
    assert_eq!(refused(d.member(false).await), 500);
    assert_eq!(d.live(&PERSONAL).await?, [true; 3]);
    store.fail("put secretary-team:", Fault::Before);
    assert_eq!(refused(d.member(false).await), 500);
    assert_eq!(d.live(&PERSONAL).await?, [false; 3]);
    d.member(false).await?;
    assert_eq!(d.live(&PERSONAL).await?, [false; 3]);
    d.close().await
}

/// Storage operations per public call: reads of the reservation, grant list
/// and team, registry writes, append calls, thread reads.
#[tokio::test]
async fn each_call_reads_grant_state_once_per_admission() -> Result {
    let disk = Disk::new();
    let (store, d) = disk.probed().await?;
    let count = || {
        let ops = store.take();
        [
            "read personal-id:",
            "read personal-grants:",
            "read secretary-team:",
            "put ",
            "append ",
            "thread",
        ]
        .map(|label| ops.iter().filter(|op| op.starts_with(label)).count())
    };
    // The writer starts with the first call.
    d.permit(noted("root")).await?;
    count();
    d.permit(noted("root")).await?;
    assert_eq!(count(), [1, 1, 1, 0, 0, 1], "root permit");
    d.permit(noted("child")).await?;
    assert_eq!(count(), [1, 1, 1, 0, 0, 1], "child permit");
    d.call(child_of("root")).await?;
    // The child and its usage note.
    assert_eq!(count(), [1, 1, 1, 0, 2, 2], "delegate");
    d.revoke("bound").await?;
    assert_eq!(count(), [1, 1, 0, 1, 0, 0], "revoke");
    d.revoke("bound").await?;
    assert_eq!(count(), [1, 1, 0, 0, 0, 0], "revoke again");
    d.close().await
}

/// Revocation writes no event. A cached permit and a host that waits for a
/// log change both miss it. A fresh permit read does not.
#[tokio::test]
async fn only_a_live_read_sees_a_revocation() -> Result {
    let disk = Disk::new();
    let d = disk.open().await?;
    let cached = d.permit(noted("root")).await?.unwrap();
    let before = d.log().await?;
    let root = before[noted::<Seq>("root").0 as usize - 1].clone();
    d.revoke("bound").await?;
    assert_eq!(d.log().await?, before);
    let g: SecretaryGrant = noted("bound");
    assert!(cached.allows(&root, &g.chair, &g.principal, Utc::now()));
    assert!(!cached.allows(&root, &g.secretary, &g.principal, Utc::now()));
    assert!(!cached.allows(&root, &g.chair, &g.principal, cached.expires_at.unwrap()));
    assert!(d.permit(root.seq).await?.is_none());
    d.close().await
}

/// The chair event is durable, its reply is lost, and another caller waits in
/// the mailbox. A permit read must follow the log, not the previous fold.
#[tokio::test]
async fn a_lost_chair_reply_must_not_keep_the_old_tenure_alive() -> Result {
    let disk = Disk::new();
    let inner = Probe::new(disk.store().await?);
    let outer = Probe::new(inner.clone());
    let d = Desk::open(outer.clone()).await?;
    assert_eq!(d.live(&["root"]).await?, [true]);
    outer.fail("append chair", Fault::After);
    let p = inner.pause("append chair");
    let (changed, read) = tokio::join!(d.seat_chair("worker"), async {
        p.reached.await.unwrap();
        let mut read = Box::pin(d.permit(noted("root")));
        stays_pending(&mut read).await;
        p.release.send(()).unwrap();
        read.await
    });
    assert_eq!(refused(changed), 500);
    assert!(read?.is_none());
    let chair = settled(|| d.chair()).await?;
    assert_eq!(chair, (Some(seat("worker")), Some(ChairSource::Set)));
    assert!(settled(|| d.permit(noted("root"))).await?.is_none());
    d.close().await
}

/// A failed write of the terms must not change who owns the log.
#[tokio::test]
async fn a_host_owns_the_log_until_shutdown_even_with_a_fault() -> Result {
    let disk = Disk::new();
    assert!(disk.free().await?);
    let d = disk.open().await?;
    disk.side.execute_batch(
        "CREATE TRIGGER fault BEFORE INSERT ON registry
         WHEN NEW.key LIKE 'personal-grants:%'
         BEGIN SELECT RAISE(ABORT, 'injected'); END",
    )?;
    assert_eq!(refused(d.revoke("bound").await), 500);
    assert_eq!(d.listed().await?.len(), 2);
    assert!(!disk.free().await?);
    disk.side.execute_batch("DROP TRIGGER fault")?;
    d.revoke("bound").await?;
    d.close().await?;
    assert!(disk.free().await?);
    Ok(())
}

#[path = "issued/roster_changes.rs"]
mod roster_changes;
