#![cfg(all(feature = "fixture", feature = "log"))]
//! Tasks Senate hands to its workers: what a digest stores when it is sent
//! again, and what a list keeps and costs. Synthetic identities; in-memory
//! and `tempfile` stores.
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sins::{
    Address, Admin, Administration, Appended, CommitteeId, Event, EventId, Kind, MemoryPayload,
    MirrorRef, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::Heartbeat,
    derived_event_id,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, NewIntelligentTask, ops::secretary_work::work},
    },
    memory::MAX_NEW_POINTS,
    meta,
    secretary_work::{
        IntelligentTaskItem, IntelligentTaskKind as Task, IntelligentTaskState as State,
        SecretaryWorkReply, SecretaryWorkRequest,
    },
    storage::{self, CursorOwner, HeartbeatRecord, LogError, LogStore, MemoryStore},
};

#[path = "intelligent_tasks/digests.rs"]
mod digests;
#[path = "intelligent_tasks/lists.rs"]
mod lists;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

const TASKS: &str = "intelligent-task:";

/// Counts its calls, and refuses the next write that is named.
struct Watched {
    inner: Arc<dyn LogStore>,
    calls: AtomicUsize,
    /// The text of an event, or the prefix of a registry key.
    refuse: Mutex<Option<String>>,
}

impl Watched {
    fn refuse(&self, write: &str) {
        *self.refuse.lock().unwrap() = Some(write.into());
    }

    fn check(&self, hit: impl Fn(&str) -> bool) -> Stored<()> {
        match self.refuse.lock().unwrap().take_if(|write| hit(write)) {
            Some(_) => Err(LogError::Task("injected".into())),
            None => Ok(()),
        }
    }

    fn inner(&self) -> &dyn LogStore {
        self.calls.fetch_add(1, Relaxed);
        self.inner.as_ref()
    }

    async fn tasks(&self) -> Result<Vec<Value>> {
        let rows = self.inner.registry(TASKS).await?;
        Ok(rows.into_iter().map(|(_, value)| value).collect())
    }
}

#[async_trait]
impl LogStore for Watched {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        let stored = self.append_bound(event, &[]).await?;
        Ok(stored.expect("nothing is bound"))
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        self.check(|text| text == event.body)?;
        self.inner().append_bound(event, bindings).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.inner().read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.inner().get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner().get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.inner().head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.inner().committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str) -> Stored<Option<Seq>> {
        self.inner().cursor(c, o, n).await
    }
    async fn set_cursor(&self, c: &CommitteeId, o: &CursorOwner, n: &str, seq: Seq) -> Stored<()> {
        self.inner().set_cursor(c, o, n, seq).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner().epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.inner().thread(c, root).await
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.inner().bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.inner().search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.inner().put_mirror(mirror).await
    }
    async fn mirrors_of_seq(&self, c: &CommitteeId, s: Seq, p: &str) -> Stored<Vec<MirrorRef>> {
        self.inner().mirrors_of_seq(c, s, p).await
    }
    async fn mirror_of_message(&self, p: &str, m: &str) -> Stored<Option<MirrorRef>> {
        self.inner().mirror_of_message(p, m).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner().record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner().heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &sins::SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner().last_heartbeat(c, agent).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.inner().registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.inner().registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Stored<Vec<u8>> {
        self.inner().registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner().insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner().bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        self.check(|prefix| key.starts_with(prefix))?;
        self.inner().put_registry(key, value).await
    }
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn senator(name: &str) -> Address {
    Address::senator(&name.parse().unwrap())
}

fn note(from: Address, body: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Note, from, body)
}

/// Run `test` on an in-memory store and on a SQLite one.
async fn on_both(test: impl AsyncFn(Arc<Watched>) -> Result) -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let stores: [Arc<dyn LogStore>; 2] =
        [Arc::new(MemoryStore::new()), storage::connect(&url).await?];
    for (name, inner) in ["memory", "sqlite"].into_iter().zip(stores) {
        let store = Arc::new(Watched {
            inner: inner.clone(),
            calls: AtomicUsize::new(0),
            refuse: Mutex::default(),
        });
        let done = test(store).await;
        inner.close().await?;
        done.map_err(|e| format!("{name}: {e}"))?;
    }
    Ok(())
}

struct Senate(host::Hosted<(), ()>, Arc<Admin>);

impl Senate {
    /// alice holds the Speaker's office. `worker` is an agent of hers.
    async fn open(store: Arc<Watched>) -> Result<Self> {
        let (alice, bob) = (Name::new("alice")?, Name::new("bob")?);
        let roster = RosterConfig {
            principals: vec![Principal::new(alice.clone()), Principal::new(bob.clone())],
            agents: vec![SeatedAgent::new("worker".parse()?, alice.clone())],
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let token = TokenConfig::with_token(alice.clone(), "synthetic");
        let mut config = ServerConfig::new(roster, vec![token]);
        config.owners = vec![alice.clone()];
        let (hosted, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(alice.clone()),
            [alice, bob].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self(hosted, admin))
    }

    async fn stop(self) -> Result {
        self.0.runtime.shutdown().await?;
        Ok(())
    }

    /// What alice is answered, who acts as herself if no `actor` is named.
    async fn work(&self, mut operation: Value) -> Reply<SecretaryWorkReply> {
        if operation["actor"].is_null() {
            operation["actor"] = "alice".into();
        }
        let request: SecretaryWorkRequest = serde_json::from_value(operation).unwrap();
        let ctx = self.0.requests.clone();
        let alice = self.0.local.as_ref().unwrap().identify(&ctx)?;
        Box::pin(work(ctx, alice, Ok(request))).await
    }

    async fn change(&self, operation: Value) -> Reply<IntelligentTaskItem> {
        match self.work(operation).await? {
            SecretaryWorkReply::IntelligentTaskSaved { task, .. } => Ok(task),
            other => panic!("{other:?}"),
        }
    }

    async fn claim(&self, task: &EventId) -> Reply<IntelligentTaskItem> {
        self.change(json!({
            "action": "claim_intelligent_task", "task": task, "id": EventId::new(),
        }))
        .await
    }

    async fn submit(
        &self,
        claimed: &IntelligentTaskItem,
        submission: &Value,
    ) -> Reply<IntelligentTaskItem> {
        self.change(json!({
            "action": "submit_intelligent_task", "task": claimed.id, "id": EventId::new(),
            "attempt": claimed.attempts, "submission": submission,
        }))
        .await
    }

    async fn list(&self, kind: Task, closed: bool) -> Result<Vec<IntelligentTaskItem>> {
        let list = json!({
            "action": "list_intelligent_tasks", "kind": kind, "include_closed": closed,
        });
        match self.work(list).await? {
            SecretaryWorkReply::IntelligentTasks { tasks } => Ok(tasks),
            other => panic!("{other:?}"),
        }
    }
}
