//! A store for tests that hold a writer, make it fail, or count what is read.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sins::{
    Appended, CommitteeId, Event, EventId, MirrorRef, NewEvent, SenatorName, Seq,
    api::Heartbeat,
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use tokio::sync::Notify;

type Stored<T> = std::result::Result<T, LogError>;

/// Forwards to a store. It can stop the next append until it is told to go on,
/// before or after the event is stored.
pub struct Gate {
    pub inner: Arc<dyn LogStore>,
    pub hold: AtomicBool,
    pub hold_stored: AtomicBool,
    pub held: Notify,
    pub go_on: Notify,
    /// The next append on this committee fails and stores nothing.
    pub fail: Mutex<Option<CommitteeId>>,
    /// It leaves its bindings, as in an earlier version, which stored them first.
    pub leave_bound: AtomicBool,
    /// The next lookup by ID on this committee waits.
    pub hold_lookup: Mutex<Option<CommitteeId>>,
    /// The next lookup by number on this committee waits.
    pub hold_get: Mutex<Option<CommitteeId>>,
    /// How often the head of a log was read.
    pub heads: AtomicUsize,
    /// How often the store was asked which log it holds.
    pub epochs: AtomicUsize,
}

impl Gate {
    pub fn on(inner: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hold: false.into(),
            hold_stored: false.into(),
            held: Notify::new(),
            go_on: Notify::new(),
            fail: Mutex::default(),
            leave_bound: false.into(),
            hold_lookup: Mutex::default(),
            hold_get: Mutex::default(),
            heads: 0.into(),
            epochs: 0.into(),
        })
    }
}

#[async_trait]
impl LogStore for Gate {
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        let stored = self.append_bound(event, &[]).await?;
        Ok(stored.expect("nothing is bound"))
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        let head = self.inner.head(c).await;
        self.heads.fetch_add(1, SeqCst);
        head
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        self.inner.put_registry(key, value).await
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let failed = (self.fail.lock().unwrap()).take_if(|c| *c == event.committee);
        if failed.is_some() {
            if self.leave_bound.load(SeqCst) {
                self.inner.bind_registry(bindings).await?;
            }
            return Err(LogError::Task("injected".into()));
        }
        if self.hold.swap(false, SeqCst) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
        let done = self.inner.append_bound(event, bindings).await;
        if self.hold_stored.swap(false, SeqCst) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
        done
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
        let held = (self.hold_get.lock().unwrap()).take_if(|held| held == c);
        if held.is_some() {
            self.held.notify_one();
            self.go_on.notified().await;
        }
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        let held = (self.hold_lookup.lock().unwrap()).take_if(|held| held == c);
        if held.is_some() {
            self.held.notify_one();
            self.go_on.notified().await;
        }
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
        self.epochs.fetch_add(1, SeqCst);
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
