//! A `LogStore` wrapper that counts calls and can pause or fail one write.
//! It forwards every method. A method missing here would silently use the
//! trait default, so the runner compares this list with each variant's trait.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sins::{
    Appended, CommitteeId, Event, EventId, MirrorRef, NewEvent, SenatorName, Seq,
    api::Heartbeat,
    storage::{CursorOwner, EngineLease, HeartbeatRecord, LogError, LogStore},
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Notify, Semaphore};

type Value = serde_json::Value;
type Result<T> = std::result::Result<T, LogError>;

pub struct Probe {
    inner: Arc<dyn LogStore>,
    // The engine sees no lease, so the wrapper keeps single ownership itself.
    lease: Mutex<Option<EngineLease>>,
    calls: Mutex<BTreeMap<&'static str, u64>>,
    delay: AtomicBool,
    delay_put: AtomicBool,
    pub reached: Notify,
    hold: AtomicBool,
    lose: AtomicBool,
    pub committed: Notify,
    release: Semaphore,
    fail_put: Mutex<usize>,
}

impl Probe {
    pub async fn new(store: Arc<dyn LogStore>) -> Result<Arc<Self>> {
        let lease = store.acquire_engine().await?;
        Ok(Arc::new(Self {
            inner: lease.as_ref().map_or(store, EngineLease::store),
            lease: Mutex::new(lease),
            calls: Mutex::default(),
            delay: AtomicBool::new(false),
            delay_put: AtomicBool::new(false),
            reached: Notify::new(),
            hold: AtomicBool::new(false),
            lose: AtomicBool::new(false),
            committed: Notify::new(),
            release: Semaphore::new(0),
            fail_put: Mutex::new(0),
        }))
    }

    /// Return and reset the number of calls per method.
    pub fn take(&self) -> BTreeMap<&'static str, u64> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }

    /// Pause the next append before it writes anything.
    pub fn delay_next_append(&self) {
        self.delay.store(true, Ordering::SeqCst);
    }

    /// Pause the next append after its commit and before its reply.
    pub fn hold_next_append(&self) {
        self.hold.store(true, Ordering::SeqCst);
    }

    /// Commit the next append, then report an I/O error instead of its result.
    pub fn lose_next_append(&self) {
        self.lose.store(true, Ordering::SeqCst);
    }

    /// Pause the next `put_registry` before it writes anything.
    pub fn delay_next_put(&self) {
        self.delay_put.store(true, Ordering::SeqCst);
    }

    pub fn release(&self) {
        self.release.add_permits(1);
    }

    /// Fail the nth registry write from now, counting from one.
    pub fn fail_registry_write(&self, nth: usize) {
        *self.fail_put.lock().unwrap() = nth;
    }

    /// Wait until SQLite ownership is released before reopening the file.
    pub async fn close(&self) {
        let lease = self.lease.lock().unwrap().take();
        if let Some(lease) = lease {
            lease.release().await;
        }
    }

    fn hit(&self, method: &'static str) {
        *self.calls.lock().unwrap().entry(method).or_default() += 1;
    }

    async fn pause(&self, armed: &AtomicBool) {
        if armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
    }

    async fn after_append(&self) -> Result<()> {
        if self.hold.swap(false, Ordering::SeqCst) {
            self.committed.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        if self.lose.swap(false, Ordering::SeqCst) {
            return Err(LogError::Task("injected lost result".into()));
        }
        Ok(())
    }

    fn registry_write(&self) -> Result<()> {
        let mut left = self.fail_put.lock().unwrap();
        let fail = *left == 1;
        *left = left.saturating_sub(1);
        if fail {
            return Err(LogError::Invalid("injected registry failure".into()));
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
        Ok(None)
    }
    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Result<Appended> {
        self.hit("append");
        self.pause(&self.delay).await;
        let done = self.inner.append(event).await;
        self.after_append().await?;
        done
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Result<Option<Appended>> {
        self.hit("append_bound");
        self.pause(&self.delay).await;
        let done = self.inner.append_bound(event, bindings).await;
        self.after_append().await?;
        done
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Result<Vec<Event>> {
        self.hit("read");
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Result<Option<Event>> {
        self.hit("get");
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Result<Option<Event>> {
        self.hit("get_by_id");
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Result<Seq> {
        self.hit("head");
        self.inner.head(c).await
    }
    async fn committees(&self) -> Result<Vec<CommitteeId>> {
        self.hit("committees");
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, name: &str) -> Result<Option<Seq>> {
        self.hit("cursor");
        self.inner.cursor(c, o, name).await
    }
    async fn set_cursor(
        &self,
        c: &CommitteeId,
        o: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Result<()> {
        self.hit("set_cursor");
        self.inner.set_cursor(c, o, name, seq).await
    }
    async fn epoch(&self) -> Result<String> {
        self.hit("epoch");
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Result<Vec<Event>> {
        self.hit("thread");
        self.inner.thread(c, root).await
    }
    async fn bindings(&self) -> Result<Vec<Event>> {
        self.hit("bindings");
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Result<Vec<Event>> {
        self.hit("search");
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Result<()> {
        self.hit("put_mirror");
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(
        &self,
        c: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Result<Vec<MirrorRef>> {
        self.hit("mirrors_of_seq");
        self.inner.mirrors_of_seq(c, seq, platform).await
    }
    async fn mirror_of_message(&self, platform: &str, message: &str) -> Result<Option<MirrorRef>> {
        self.hit("mirror_of_message");
        self.inner.mirror_of_message(platform, message).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Result<()> {
        self.hit("record_heartbeat");
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Result<Vec<HeartbeatRecord>> {
        self.hit("heartbeats");
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<HeartbeatRecord>> {
        self.hit("last_heartbeat");
        self.inner.last_heartbeat(c, agent).await
    }
    async fn registry(&self, prefix: &str) -> Result<Vec<(String, Value)>> {
        self.hit("registry");
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Result<Option<Value>> {
        self.hit("registry_value");
        self.inner.registry_value(key).await
    }
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Result<Vec<u8>> {
        self.hit("registry_slots");
        self.inner.registry_slots(prefix, limit).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Result<bool> {
        self.hit("insert_registry");
        self.registry_write()?;
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Result<bool> {
        self.hit("bind_registry");
        self.registry_write()?;
        self.inner.bind_registry(entries).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Result<()> {
        self.hit("put_registry");
        self.pause(&self.delay_put).await;
        self.registry_write()?;
        self.inner.put_registry(key, value).await
    }
}
