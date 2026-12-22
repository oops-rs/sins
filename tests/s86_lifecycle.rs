#![cfg(feature = "host")]
//! Personal authorization under races, lost replies and interrupted writes.
//! A store wrapper pauses or fails one named operation, so every ordering is
//! chosen by the test. Nothing here waits on a clock.
#![allow(dead_code)]
use std::{
    future::Future,
    sync::{Arc, Mutex},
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
struct Probe {
    inner: Arc<dyn LogStore>,
    faults: Mutex<Vec<(String, Fault)>>,
    done: Mutex<Vec<String>>,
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
        })
    }

    fn memory() -> Arc<Self> {
        Self::new(Arc::new(MemoryStore::new()))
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

/// A writer that rebuilds after an uncertain commit can refuse one call with
/// 503. That call had no effect, so repeat it. Any other result is final.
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

/// The chair event is durable but its reply is lost, and nobody retries.
/// A permit read must follow the log, not the writer's previous fold.
#[tokio::test]
#[ignore = "v0.4.0 defect: SetChair keeps its fold after an uncertain commit"]
async fn a_lost_chair_reply_must_not_keep_the_old_tenure_alive() -> Result<()> {
    let store = Probe::memory();
    let h = open(store.clone()).await?;
    let d = Desk::new(&h, &grant());
    d.prepare().await?;
    d.issue().await?;
    let root = d.dispatch(0).await?;
    assert!(d.permit(root.seq).await?.is_some());
    store.fail("append chair", Fault::After);
    assert!(d.seat_chair("worker").await.is_err());
    let chair = invoke(
        &h.requests,
        &d.person(),
        None,
        GetChair(d.g.committee.clone()),
    )
    .await?;
    assert_eq!(chair.chair, Some("worker".parse()?));
    let live = settled(|| d.permit(root.seq)).await?.is_some();
    let admitted = settled(|| d.dispatch(1)).await.is_ok();
    assert_eq!((live, admitted), (false, false), "(old permit, new root)");
    h.runtime.shutdown().await?;
    Ok(())
}
