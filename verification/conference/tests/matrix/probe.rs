//! Observe committed writes, never fabricate a successful append. Like the
//! S8.6 probe, hold SQLite's lease outside the single wrapped engine.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sins::{
    Appended, CommitteeId, Event, EventId, MirrorRef, NewEvent, SenatorName, Seq,
    api::Heartbeat,
    meta,
    storage::{CursorOwner, EngineLease, HeartbeatRecord, LogError, LogStore},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;

type Value = serde_json::Value;
type Result<T> = std::result::Result<T, LogError>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Point {
    Room,
    Opening,
    Invite,
    BeforeBetaAppend,
}

#[derive(Clone, Copy, Debug)]
pub enum Action {
    LoseAck,
    Pause,
    Exit,
}

pub struct Probe {
    inner: Arc<dyn LogStore>,
    fault: Mutex<Option<(Point, Action)>>,
    writes: AtomicUsize,
    pub reached: Notify,
    pub resume: Notify,
}

impl Probe {
    pub async fn open(url: &str) -> Result<(Arc<Self>, Option<EngineLease>)> {
        let store = sins::storage::connect(url).await?;
        let lease = store.acquire_engine().await?;
        Ok((
            Arc::new(Self {
                inner: lease.as_ref().map_or(store, EngineLease::store),
                fault: Mutex::new(None),
                writes: AtomicUsize::new(0),
                reached: Notify::new(),
                resume: Notify::new(),
            }),
            lease,
        ))
    }

    pub fn arm(&self, point: Point, action: Action) {
        assert!(
            self.fault
                .lock()
                .unwrap()
                .replace((point, action))
                .is_none()
        );
    }

    pub fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    fn writing(&self) {
        self.writes.fetch_add(1, Ordering::SeqCst);
    }

    async fn boundary(&self, point: Point) -> Result<()> {
        let fault = self.fault.lock().unwrap().take_if(|(p, _)| *p == point);
        match fault {
            Some((_, Action::LoseAck)) => {
                return Err(LogError::Task(format!("lost {point:?} ack")));
            }
            Some((_, Action::Exit)) => std::process::exit(73),
            Some((_, Action::Pause)) => {
                self.reached.notify_one();
                self.resume.notified().await;
            }
            None => {}
        }
        Ok(())
    }

    async fn before_append(&self, event: &NewEvent) -> Result<()> {
        if event.committee.as_str() == "beta" && event.meta.contains_key(meta::CONFERENCE_INVITE) {
            self.boundary(Point::BeforeBetaAppend).await?;
        }
        Ok(())
    }

    async fn appended(&self, done: &Appended) -> Result<()> {
        let meta = &done.event.meta;
        if meta.contains_key(meta::CONFERENCE_INVITE) {
            self.boundary(Point::Invite).await?;
        } else if meta.contains_key(meta::CONFERENCE_STATE) {
            self.boundary(Point::Opening).await?;
        }
        Ok(())
    }

    async fn saved(&self, key: &str) -> Result<()> {
        if key.starts_with("conference:conf-") {
            self.boundary(Point::Room).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl LogStore for Probe {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn acquire_engine(&self) -> Result<Option<EngineLease>> {
        // Probe::open already acquired it. Returning it would bypass us.
        Ok(None)
    }
    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Result<Appended> {
        self.writing();
        self.before_append(&event).await?;
        let done = self.inner.append(event).await?;
        self.appended(&done).await?;
        Ok(done)
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Result<Option<Appended>> {
        self.writing();
        self.before_append(&event).await?;
        let done = self.inner.append_bound(event, bindings).await?;
        if let Some(result) = &done {
            self.appended(result).await?;
        }
        Ok(done)
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Result<Vec<Event>> {
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Result<Option<Event>> {
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Result<Option<Event>> {
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Result<Seq> {
        self.inner.head(c).await
    }
    async fn committees(&self) -> Result<Vec<CommitteeId>> {
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, name: &str) -> Result<Option<Seq>> {
        self.inner.cursor(c, o, name).await
    }
    async fn set_cursor(
        &self,
        c: &CommitteeId,
        o: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Result<()> {
        self.writing();
        self.inner.set_cursor(c, o, name, seq).await
    }
    async fn epoch(&self) -> Result<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Result<Vec<Event>> {
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Result<Vec<Event>> {
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Result<Vec<Event>> {
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Result<()> {
        self.writing();
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(
        &self,
        c: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Result<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, seq, platform).await
    }
    async fn mirror_of_message(&self, platform: &str, message: &str) -> Result<Option<MirrorRef>> {
        self.inner.mirror_of_message(platform, message).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Result<()> {
        self.writing();
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Result<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, agent).await
    }
    async fn registry(&self, prefix: &str) -> Result<Vec<(String, Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Result<Option<Value>> {
        self.inner.registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Result<Vec<u8>> {
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Result<bool> {
        self.writing();
        let inserted = self.inner.insert_registry(key, value).await?;
        if inserted {
            self.saved(key).await?;
        }
        Ok(inserted)
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Result<bool> {
        self.writing();
        let bound = self.inner.bind_registry(entries).await?;
        if bound {
            for (key, _) in entries {
                self.saved(key).await?;
            }
        }
        Ok(bound)
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Result<()> {
        self.writing();
        self.inner.put_registry(key, value).await?;
        self.saved(key).await
    }
}
