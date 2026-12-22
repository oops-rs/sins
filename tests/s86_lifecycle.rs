#![cfg(feature = "host")]
//! Personal authorization under races, lost replies and interrupted writes.
//! A store wrapper pauses or fails one named operation, so every ordering is
//! chosen by the test. Nothing here waits on a clock.
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use sins::{
    Address, Appended, CommitteeId, DelegationPermit, Event, EventId, Kind, MirrorRef, Name,
    NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{AppendResponse, Heartbeat, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{dispatch, issue_grant, put_session, revoke_grant},
            procedure::invoke,
        },
        procedure::{
            AppendEvent, GetChair, PutChair, ReadDelegation, ReadEvents, SendHeartbeat, TaskCommand,
        },
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};
use tokio::sync::oneshot;

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

enum Fault {
    /// The write never happens.
    Before,
    /// The write is durable and only its acknowledgement is lost.
    After,
    /// Stop just before the operation until released.
    Pause(oneshot::Sender<()>, oneshot::Receiver<()>),
}

/// Records operations by label and applies one-shot faults by label prefix.
/// Memory only. A wrapped SQLite store would run without its engine lease,
/// so SQLite tests launch the plain store and fail writes with [`Disk`].
struct Probe {
    inner: MemoryStore,
    faults: Mutex<Vec<(String, Fault)>>,
    done: Mutex<Vec<String>>,
}

struct Paused {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Probe {
    fn memory() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(),
            faults: Mutex::default(),
            done: Mutex::default(),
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
        let lost = || LogError::Task("injected".into());
        match fault {
            Some(Fault::Before) => return Err(lost()),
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

/// A temporary SQLite log. The engine opens it directly and holds its lease.
struct Disk {
    url: String,
    /// Installs faults and reads rows. It never writes one.
    side: rusqlite::Connection,
    _dir: tempfile::TempDir,
}

impl Disk {
    async fn new() -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("history.db");
        let url = format!("sqlite:{}", path.display());
        // Create the schema before the side connection looks at it.
        sins::storage::connect(&url).await?.close().await?;
        Ok(Self {
            url,
            side: rusqlite::Connection::open(path)?,
            _dir: dir,
        })
    }

    async fn store(&self) -> Result<Arc<dyn LogStore>> {
        Ok(sins::storage::connect(&self.url).await?)
    }

    /// Abort every write of grant terms until healed.
    fn break_terms(&self) -> Result<()> {
        Ok(self.side.execute_batch(
            "CREATE TRIGGER fault BEFORE INSERT ON registry
             WHEN NEW.key LIKE 'personal-grants:%'
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
        )?)
    }

    fn heal(&self) -> Result<()> {
        Ok(self.side.execute_batch("DROP TRIGGER fault")?)
    }

    fn registry(&self) -> Result<Vec<(String, String)>> {
        let mut rows = self
            .side
            .prepare("SELECT key, value FROM registry ORDER BY key")?;
        let rows = rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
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

async fn open(store: Arc<dyn LogStore>) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["codex-assistant", "lead", "worker"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
        ..Default::default()
    };
    let config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(owner.clone(), "test-only")],
    );
    Ok(host::launch(
        Server::builder(config, store),
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

fn grant() -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new("alice").unwrap(),
        secretary: "codex-assistant".parse().unwrap(),
        committee: CommitteeId::new("ios").unwrap(),
        chair: "lead".parse().unwrap(),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests: 2,
        max_children: 2,
    }
}

/// The public calls a trusted local adapter makes, as the local person.
struct Desk<'a> {
    h: &'a Host,
    g: SecretaryGrant,
}

impl<'a> Desk<'a> {
    fn new(h: &'a Host, g: &SecretaryGrant) -> Self {
        Self { h, g: g.clone() }
    }
    fn person(&self) -> host::ops::Person {
        let local = self.h.local.as_ref().unwrap();
        local.identify(&self.h.requests).unwrap()
    }
    async fn issue(&self) -> std::result::Result<(), ApiFailure> {
        issue_grant(&self.h.requests, &self.person(), self.g.clone()).await
    }
    async fn revoke(&self) -> std::result::Result<(), ApiFailure> {
        revoke_grant(&self.h.requests, &self.person(), &self.g.id).await
    }
    async fn dispatch(&self, slot: u32) -> std::result::Result<Event, ApiFailure> {
        let (g, body) = (&self.g, "review".to_string());
        dispatch(
            &self.h.requests,
            &self.person(),
            &g.secretary,
            &g.id,
            slot,
            body,
        )
        .await
    }
    fn child(&self, root: Seq) -> TaskCommand {
        TaskCommand {
            id: EventId::new(),
            committee: self.g.committee.clone(),
            from: Address::senator(&self.g.chair),
            root,
            operation: ThreadOperation::Delegate {
                worker: "worker".parse().unwrap(),
                body: "check".into(),
            },
        }
    }
    async fn delegate(
        &self,
        command: &TaskCommand,
    ) -> std::result::Result<AppendResponse, ApiFailure> {
        invoke(&self.h.requests, &self.person(), None, command.clone()).await
    }
    async fn permit(&self, seq: Seq) -> std::result::Result<Option<DelegationPermit>, ApiFailure> {
        let read = ReadDelegation(self.g.committee.clone(), seq);
        invoke(&self.h.requests, &self.person(), None, read).await
    }
    async fn seat_chair(&self, chair: &str) -> std::result::Result<(), ApiFailure> {
        let put = PutChair {
            committee: self.g.committee.clone(),
            senator: chair.parse().unwrap(),
            acted_by: None,
        };
        invoke(&self.h.requests, &self.person(), None, put)
            .await
            .map(|_| ())
    }
    async fn appoint(&self, appointed: bool) -> std::result::Result<(), ApiFailure> {
        put_session(
            self.h.requests.clone(),
            self.person(),
            Ok(self.g.principal.to_string()),
            Ok(SetSecretarySession {
                senator: self.g.secretary.clone(),
                appointed,
            }),
        )
        .await
        .map(|_| ())
    }
    async fn log(&self) -> Result<Vec<Event>> {
        let read = ReadEvents(self.g.committee.clone(), Default::default());
        let page = invoke(&self.h.requests, &self.person(), None, read).await?;
        assert!(!page.has_more);
        Ok(page.events)
    }
    async fn prepare(&self) -> Result<()> {
        for name in ["lead", "worker", "codex-assistant"] {
            let agent: SenatorName = name.parse()?;
            let note = NewEvent::new(
                self.g.committee.clone(),
                Kind::Note,
                Address::senator(&agent),
                "ready",
            );
            let ctx = &self.h.requests;
            invoke(ctx, &self.person(), None, AppendEvent(note)).await?;
            let beat = Heartbeat {
                agent,
                dir: None,
                branch: None,
                sessions: 1,
                cursor: Seq::ZERO,
                left: false,
                paused: false,
                hosted: None,
            };
            let beat = SendHeartbeat(self.g.committee.clone(), beat);
            invoke(ctx, &self.person(), None, beat).await?;
        }
        self.seat_chair("lead").await?;
        Ok(self.appoint(true).await?)
    }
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

fn roots(log: &[Event]) -> usize {
    let root = |e: &&Event| e.meta.contains_key(sins::meta::DELEGATION_BUDGET);
    log.iter().filter(root).count()
}

fn children(log: &[Event]) -> usize {
    log.iter()
        .filter(|e| {
            e.meta.contains_key(sins::meta::EXECUTION_AUTH)
                && !e.meta.contains_key(sins::meta::DELEGATION_BUDGET)
        })
        .count()
}

fn position(ops: &[String], label: &str) -> usize {
    let found = ops.iter().position(|op| op.starts_with(label));
    found.unwrap_or_else(|| panic!("no {label} in {ops:?}"))
}

/// Issuance reads the chair before it takes the gate, and a chair change
/// never takes the gate. The late grant is stored but confers nothing until
/// its named chair returns, exactly as if it had been issued first.
#[tokio::test]
async fn a_chair_change_can_overtake_an_issue_but_gains_no_authority() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    let p = store.pause("put personal-id:");
    let (issued, moved) = tokio::join!(d.issue(), async {
        p.reached.await.unwrap();
        let moved = d.seat_chair("worker").await;
        p.release.send(()).unwrap();
        moved
    });
    moved?;
    issued?;
    assert_eq!(d.dispatch(0).await.unwrap_err().status(), 403);
    assert_eq!(roots(&d.log().await?), 0);
    // A change that finished first is seen: no grant for a former chair.
    let late = Desk::new(&h, &grant());
    assert_eq!(late.issue().await.unwrap_err().status(), 403);
    d.seat_chair("lead").await?;
    let root = d.dispatch(0).await?;
    assert!(d.permit(root.seq).await?.is_some());
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn admission_and_permits_wait_for_a_revocation_in_flight() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    let before = d.log().await?;
    let command = d.child(root.seq);
    let p = store.pause("put personal-grants:");
    let (revoked, (sent, child, permit)) = tokio::join!(d.revoke(), async {
        p.reached.await.unwrap();
        let mut sent = Box::pin(d.dispatch(1));
        let mut child = Box::pin(d.delegate(&command));
        let mut permit = Box::pin(d.permit(root.seq));
        stays_pending(&mut sent).await;
        stays_pending(&mut child).await;
        stays_pending(&mut permit).await;
        p.release.send(()).unwrap();
        tokio::join!(sent, child, permit)
    });
    revoked?;
    assert_eq!(sent.unwrap_err().status(), 403);
    assert_eq!(child.unwrap_err().status(), 403);
    assert!(permit?.is_none());
    assert_eq!(d.log().await?, before);
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_revocation_waits_for_admissions_and_permits_ahead_of_it() -> Result<()> {
    for step in ["append root", "append child", "append usage", "permit"] {
        let store = Probe::memory();
        let h = open(store.clone()).await?;
        let d = Desk::new(&h, &grant());
        d.prepare().await?;
        d.issue().await?;
        let root = d.dispatch(0).await?;
        let command = d.child(root.seq);
        store.take();
        let read = step == "permit";
        let label = if read { "read personal-grants:" } else { step };
        let p = store.pause(label);
        let (seq, revoked) = tokio::join!(
            async {
                match step {
                    "append root" => d.dispatch(1).await.map(|e| e.seq),
                    "permit" => d
                        .permit(root.seq)
                        .await
                        .map(|p| p.map(|_| root.seq).unwrap()),
                    _ => d.delegate(&command).await.map(|a| a.event.seq),
                }
            },
            async {
                p.reached.await.unwrap();
                let mut revoke = Box::pin(d.revoke());
                stays_pending(&mut revoke).await;
                p.release.send(()).unwrap();
                revoke.await
            }
        );
        revoked?;
        let seq = seq?;
        let ops = store.take();
        assert!(position(&ops, label) < position(&ops, "put personal-grants:"));
        // The work was admitted first and is dead once revocation returns.
        assert!(d.permit(seq).await?.is_none(), "{step}");
        assert!(d.permit(root.seq).await?.is_none(), "{step}");
        h.runtime.shutdown().await?;
    }
    Ok(())
}

/// The write outlives its caller and keeps the gate until it is durable.
#[tokio::test]
async fn a_cancelled_caller_cannot_release_the_gate_early() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;

    // Cancel between the reservation and the terms.
    let p = store.pause("put personal-grants:");
    let mut call = Box::pin(d.issue());
    tokio::select! { biased; _ = &mut call => panic!("not paused"), r = p.reached => r? }
    drop(call);
    let mut retry = Box::pin(d.issue());
    stays_pending(&mut retry).await;
    p.release.send(()).unwrap();
    retry.await?;
    let root = d.dispatch(0).await?;

    let p = store.pause("put personal-grants:");
    let mut call = Box::pin(d.revoke());
    tokio::select! { biased; _ = &mut call => panic!("not paused"), r = p.reached => r? }
    drop(call);
    let mut sent = Box::pin(d.dispatch(1));
    stays_pending(&mut sent).await;
    p.release.send(()).unwrap();
    assert_eq!(sent.await.unwrap_err().status(), 403);
    assert!(d.permit(root.seq).await?.is_none());
    h.runtime.shutdown().await?;
    Ok(())
}

/// The ID is reserved and the terms are not. Nothing revives them later.
async fn check_reserved_without_terms(h: &Host, kept: &SecretaryGrant, broken: &SecretaryGrant) {
    let d = Desk::new(h, broken);
    let retry = d.issue().await.unwrap_err();
    assert_eq!(retry.status(), 400);
    assert_eq!(d.dispatch(0).await.unwrap_err().status(), 403);
    d.revoke().await.unwrap();
    // Reusing an ID for other terms, and reissuing a revoked grant, answer
    // the same way. The error does not say which of the three it was.
    let mut other = Desk::new(h, kept);
    other.g.max_requests += 1;
    let conflict = other.issue().await.unwrap_err();
    let k = Desk::new(h, kept);
    k.dispatch(0).await.unwrap();
    k.revoke().await.unwrap();
    let revoked = k.issue().await.unwrap_err();
    for error in [&conflict, &revoked] {
        assert_eq!(
            (error.status(), error.message()),
            (retry.status(), retry.message())
        );
    }
    let fresh = Desk::new(h, &grant());
    fresh.issue().await.unwrap();
    fresh.dispatch(0).await.unwrap();
}

#[tokio::test]
async fn a_reserved_id_without_terms_is_inert_in_memory() -> Result<()> {
    let store = Probe::memory();
    let (kept, broken) = (grant(), grant());
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &kept);
    d.prepare().await?;
    d.issue().await?;
    store.fail("put personal-grants:", Fault::Before);
    let b = Desk::new(&h, &broken);
    assert_eq!(b.issue().await.unwrap_err().status(), 500);
    h.runtime.shutdown().await?;
    let h = open(store.clone()).await?;
    store.take();
    let b = Desk::new(&h, &broken);
    assert_eq!(b.issue().await.unwrap_err().status(), 400);
    b.revoke().await?;
    assert!(!store.take().iter().any(|op| op.starts_with("put ")));
    check_reserved_without_terms(&h, &kept, &broken).await;
    h.runtime.shutdown().await?;
    Ok(())
}

/// The same interruption on the path a real host takes: SQLite aborts the
/// second write, the engine owns the log, and a restart takes it over.
#[tokio::test]
async fn a_reserved_id_without_terms_is_inert_after_a_sqlite_restart() -> Result<()> {
    let disk = Disk::new().await?;
    let (kept, broken) = (grant(), grant());
    let h = open(disk.store().await?).await?;
    let d = Desk::new(&h, &kept);
    d.prepare().await?;
    d.issue().await?;
    let before = disk.registry()?;
    disk.break_terms()?;
    let b = Desk::new(&h, &broken);
    assert_eq!(b.issue().await.unwrap_err().status(), 500);
    disk.heal()?;
    let after = disk.registry()?;
    let added: Vec<_> = after.iter().filter(|row| !before.contains(row)).collect();
    assert_eq!(added.len(), 1);
    assert_eq!(added[0].0, format!("personal-id:{}", broken.id));
    assert_eq!(after.len(), before.len() + 1);
    assert!(!disk.free().await?);
    h.runtime.shutdown().await?;
    assert!(disk.free().await?);

    let h = open(disk.store().await?).await?;
    assert!(!disk.free().await?);
    let b = Desk::new(&h, &broken);
    assert_eq!(b.issue().await.unwrap_err().status(), 400);
    b.revoke().await?;
    assert_eq!(disk.registry()?, after);
    check_reserved_without_terms(&h, &kept, &broken).await;
    h.runtime.shutdown().await?;
    assert!(disk.free().await?);
    Ok(())
}

/// A storage error leaves the outcome open. The same call settles it, except
/// when only the reservation landed.
#[tokio::test]
async fn retries_settle_an_uncertain_issue_or_revocation() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    Desk::new(&h, &grant()).prepare().await?;
    let status = |e: ApiFailure| e.status();
    let refused = |code: u16| Err::<(), _>(code);
    for (key, fault, sent, retry) in [
        ("put personal-id:", Fault::Before, refused(403), Ok(())),
        ("put personal-id:", Fault::After, refused(403), refused(400)),
        (
            "put personal-grants:",
            Fault::Before,
            refused(403),
            refused(400),
        ),
        ("put personal-grants:", Fault::After, Ok(()), Ok(())),
    ] {
        let d = Desk::new(&h, &grant());
        store.fail(key, fault);
        assert_eq!(d.issue().await.unwrap_err().status(), 500);
        assert_eq!(d.dispatch(0).await.map(drop).map_err(status), sent);
        assert_eq!(d.issue().await.map_err(status), retry);
        d.revoke().await?;
    }
    for (fault, live) in [(Fault::Before, true), (Fault::After, false)] {
        let d = Desk::new(&h, &grant());
        d.issue().await?;
        let root = d.dispatch(0).await?;
        store.fail("put personal-grants:", fault);
        assert_eq!(d.revoke().await.unwrap_err().status(), 500);
        assert_eq!(d.permit(root.seq).await?.is_some(), live);
        d.revoke().await?;
        assert!(d.permit(root.seq).await?.is_none());
    }
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_lost_root_reply_uses_one_slot_and_a_refused_retry_proves_nothing() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    store.fail("append root", Fault::Before);
    assert_eq!(d.dispatch(0).await.unwrap_err().status(), 500);
    assert_eq!(roots(&d.log().await?), 0);
    store.fail("append root", Fault::After);
    assert_eq!(settled(|| d.dispatch(0)).await.unwrap_err().status(), 500);
    let root = settled(|| d.dispatch(0)).await?;
    assert_eq!(roots(&d.log().await?), 1);
    assert!(d.permit(root.seq).await?.is_some());

    store.fail("append root", Fault::After);
    assert_eq!(d.dispatch(1).await.unwrap_err().status(), 500);
    d.revoke().await?;
    // The slot is refused, yet its root is in the log. Only a read tells.
    let refused = settled(|| d.dispatch(1)).await.unwrap_err();
    assert_eq!(refused.status(), 403);
    let log = d.log().await?;
    assert_eq!(roots(&log), 2);
    for e in &log {
        assert!(d.permit(e.seq).await?.is_none());
    }
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_lost_child_reply_never_spends_a_second_slot() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    // First the child's own reply is lost, then the usage note is not written.
    for (used, step, fault) in [
        (1, "append child", Fault::After),
        (2, "append usage", Fault::Before),
    ] {
        let command = d.child(root.seq);
        store.fail(step, fault);
        assert_eq!(d.delegate(&command).await.unwrap_err().status(), 500);
        assert_eq!(children(&d.log().await?), used);
        let retry = settled(|| d.delegate(&command)).await?;
        assert!(retry.duplicate);
        assert!(d.permit(retry.event.seq).await?.is_some());
        let log = d.log().await?;
        assert_eq!(children(&log), used);
        let notes = log
            .iter()
            .filter(|e| e.meta.contains_key(sins::meta::DELEGATION_USAGE));
        assert_eq!(notes.count(), used);
    }
    let held = d.delegate(&d.child(root.seq)).await?.event;
    assert!(d.permit(held.seq).await?.is_none());
    assert_eq!(children(&d.log().await?), 2);
    h.runtime.shutdown().await?;
    Ok(())
}

/// Grants go first, membership second, so a half-done dismissal only removes
/// authority. The dismissal can be repeated.
#[tokio::test]
async fn an_interrupted_dismissal_retires_grants_before_membership() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    store.fail("put personal-grants:", Fault::Before);
    assert_eq!(d.appoint(false).await.unwrap_err().status(), 500);
    assert!(d.permit(root.seq).await?.is_some());
    store.fail("put secretary-team:", Fault::Before);
    assert_eq!(d.appoint(false).await.unwrap_err().status(), 500);
    assert!(d.permit(root.seq).await?.is_none());
    assert_eq!(d.issue().await.unwrap_err().status(), 400);
    // Still a member, so the person can issue a new grant.
    let next = Desk::new(&h, &grant());
    next.issue().await?;
    // Removed, with only the reply lost. The next call reads the store.
    store.fail("put secretary-team:", Fault::After);
    assert_eq!(next.appoint(false).await.unwrap_err().status(), 500);
    assert_eq!(next.dispatch(0).await.unwrap_err().status(), 403);
    let after = Desk::new(&h, &grant());
    assert_eq!(after.issue().await.unwrap_err().status(), 400);
    next.appoint(false).await?;
    h.runtime.shutdown().await?;
    Ok(())
}

/// Storage operations per public call on v0.4.0: reads of the reservation,
/// grant list and team, registry writes, append calls, thread reads.
#[tokio::test]
async fn each_call_reads_grant_state_once_per_admission() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    store.take();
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
    d.issue().await?;
    assert_eq!(count(), [1, 1, 1, 2, 0, 0], "issue");
    d.issue().await?;
    assert_eq!(count(), [1, 1, 1, 0, 0, 0], "issue again");
    let root = d.dispatch(0).await?;
    // The second list read is the writer's own check. The first only routes.
    assert_eq!(count(), [1, 2, 1, 0, 1, 0], "dispatch");
    d.dispatch(0).await?;
    // The store answers the repeated append as a duplicate.
    assert_eq!(count(), [1, 2, 1, 0, 1, 1], "dispatch again");
    assert_eq!(roots(&d.log().await?), 1);
    store.take();
    d.permit(root.seq).await?;
    assert_eq!(count(), [1, 1, 1, 0, 0, 1], "root permit");
    let command = d.child(root.seq);
    let child = d.delegate(&command).await?.event;
    // The child and its usage note.
    assert_eq!(count(), [1, 1, 1, 0, 2, 2], "delegate");
    d.permit(child.seq).await?;
    assert_eq!(count(), [1, 1, 1, 0, 0, 1], "child permit");
    d.appoint(true).await?;
    assert_eq!(count(), [0, 0, 1, 1, 0, 0], "appoint again");
    d.revoke().await?;
    assert_eq!(count(), [1, 1, 0, 1, 0, 0], "revoke");
    d.revoke().await?;
    assert_eq!(count(), [1, 1, 0, 0, 0, 0], "revoke again");
    h.runtime.shutdown().await?;
    Ok(())
}

/// Revocation writes no event. A cached permit and a host that waits for a
/// log change both miss it. A fresh permit read does not.
#[tokio::test]
async fn only_a_live_read_sees_a_revocation() -> Result<()> {
    let h = open(Probe::memory()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    let cached = d.permit(root.seq).await?.unwrap();
    let before = d.log().await?;
    d.revoke().await?;
    assert_eq!(d.log().await?, before);
    assert!(cached.allows(&root, &d.g.chair, &d.g.principal, Utc::now()));
    assert!(d.permit(root.seq).await?.is_none());
    h.runtime.shutdown().await?;
    Ok(())
}

/// A host that owns both the start of work and the revocation call. One lock
/// closes the gap between reading a permit and starting on it.
struct Starter<'a> {
    desk: Desk<'a>,
    gate: tokio::sync::RwLock<()>,
    started: Mutex<Vec<Seq>>,
}

impl Starter<'_> {
    async fn start(&self, event: &Event) -> std::result::Result<bool, ApiFailure> {
        let _gate = self.gate.read().await;
        let g = &self.desk.g;
        let live = self.desk.permit(event.seq).await?;
        let allowed = live.is_some_and(|p| p.allows(event, &g.chair, &g.principal, Utc::now()));
        if allowed {
            self.started.lock().unwrap().push(event.seq);
        }
        Ok(allowed)
    }

    async fn revoke(&self) -> std::result::Result<Vec<Seq>, ApiFailure> {
        let _gate = self.gate.write().await;
        self.desk.revoke().await?;
        Ok(self.started.lock().unwrap().clone())
    }
}

#[tokio::test]
async fn a_host_start_gate_leaves_nothing_to_start_after_revocation() -> Result<()> {
    for start_first in [true, false] {
        let store = Probe::memory();
        let h = open(store.clone()).await?;
        let d = Desk::new(&h, &grant());
        d.prepare().await?;
        d.issue().await?;
        let (first, queued) = (d.dispatch(0).await?, d.dispatch(1).await?);
        let host = Starter {
            desk: d,
            gate: Default::default(),
            started: Mutex::default(),
        };
        let p = store.pause(match start_first {
            true => "read personal-grants:",
            false => "put personal-grants:",
        });
        let (started, stopped) = if start_first {
            tokio::join!(host.start(&first), async {
                p.reached.await.unwrap();
                let mut stop = Box::pin(host.revoke());
                stays_pending(&mut stop).await;
                p.release.send(()).unwrap();
                stop.await
            })
        } else {
            let (stopped, started) = tokio::join!(host.revoke(), async {
                p.reached.await.unwrap();
                let mut start = Box::pin(host.start(&first));
                stays_pending(&mut start).await;
                p.release.send(()).unwrap();
                start.await
            });
            (started, stopped)
        };
        assert_eq!(started?, start_first);
        // What revocation reported as started is all that ever starts.
        let settled = stopped?;
        assert_eq!(settled.len(), usize::from(start_first));
        assert!(!host.start(&first).await? && !host.start(&queued).await?);
        assert_eq!(*host.started.lock().unwrap(), settled);
        h.runtime.shutdown().await?;
    }
    Ok(())
}

/// The chair event is durable but its reply is lost, and nobody retries.
/// A permit read must follow the log, not the writer's previous fold.
#[tokio::test]
async fn a_lost_chair_reply_must_not_keep_the_old_tenure_alive() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    assert!(d.permit(root.seq).await?.is_some());
    store.fail("append chair", Fault::After);
    assert_eq!(d.seat_chair("worker").await.unwrap_err().status(), 500);
    let chair = invoke(
        &h.requests,
        &d.person(),
        None,
        GetChair(d.g.committee.clone()),
    )
    .await?;
    assert_eq!(chair.chair, Some("worker".parse()?));
    let live = settled(|| d.permit(root.seq)).await?.is_some();
    let sent = settled(|| d.dispatch(1)).await.map(drop);
    assert_eq!(
        (live, sent.map_err(|e| e.status())),
        (false, Err(403)),
        "(old permit, new root)"
    );
    h.runtime.shutdown().await?;
    Ok(())
}

/// Adapted from the independent review, which found the earlier SQLite case
/// running on an unclaimed log. Injecting a fault must not change ownership.
#[tokio::test]
async fn a_sqlite_host_owns_the_log_until_shutdown_even_with_a_fault() -> Result<()> {
    let disk = Disk::new().await?;
    assert!(disk.free().await?);
    for faulty in [false, true] {
        let h = open(disk.store().await?).await?;
        if faulty {
            disk.break_terms()?;
        }
        assert!(!disk.free().await?);
        h.runtime.shutdown().await?;
        assert!(disk.free().await?);
    }
    Ok(())
}
