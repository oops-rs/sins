use std::sync::Arc;

use crate::api::Heartbeat;
use crate::{Appended, CommitteeId, Event, EventId, MirrorRef, NewEvent, SenatorName, Seq};
use async_trait::async_trait;
use chrono::{DateTime, SubsecRound, Utc};

use crate::storage::error::LogError;
use crate::storage::memory::MemoryStore;
#[cfg(feature = "log")]
use crate::storage::sqlite::SqliteStore;

/// The `database_url` that selects [`MemoryStore`].
pub const MEMORY_URL: &str = "memory:";

/// The `database_url` prefix that selects `SqliteStore`: `sqlite:<path>`.
pub const SQLITE_PREFIX: &str = "sqlite:";

/// Headers carrying provider delivery ids are outside the signed webhook body.
/// Match the recorded id or the authenticated bytes within the replay window.
pub(crate) struct WebhookReceipt<'a> {
    pub delivery: &'a str,
    pub digest: &'a str,
    pub since: DateTime<Utc>,
}
impl<'a> WebhookReceipt<'a> {
    pub fn of(event: &'a NewEvent) -> Option<Self> {
        if !matches!(&event.from, crate::Address::Other(s) if s.starts_with("trigger::")) {
            return None;
        }
        let stamp = event.meta.get("trigger")?;
        Some(Self {
            delivery: stamp.get("delivery_id")?.as_str()?,
            digest: stamp.get("payload_sha256")?.as_str()?,
            since: now() - chrono::TimeDelta::hours(24),
        })
    }
}

/// The latest heartbeat one agent's bridge sent for a committee. It is kept
/// per agent ([`Heartbeat::agent`], the full path), so two agents of one
/// person each have their own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatRecord {
    pub committee: CommitteeId,
    pub agent: SenatorName,
    pub heartbeat: Heartbeat,
    pub at: DateTime<Utc>,
}

/// Whose a named cursor is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CursorOwner {
    /// An in-process, server-side consumer (the Speaker, a gateway).
    Hub,
    /// One senator, by full path: `claude` and `codex` have
    /// separate cursors, and neither is `wendell`'s own.
    Senator(SenatorName),
}

impl CursorOwner {
    /// The text a store keeps. A senator's is prefixed so no path can equal
    /// the hub's.
    pub fn key(&self) -> String {
        match self {
            Self::Hub => "hub".to_string(),
            Self::Senator(path) => format!("senator::{path}"),
        }
    }
}

impl From<SenatorName> for CursorOwner {
    fn from(path: SenatorName) -> Self {
        Self::Senator(path)
    }
}

impl From<&SenatorName> for CursorOwner {
    fn from(path: &SenatorName) -> Self {
        Self::Senator(path.clone())
    }
}

/// Refuse what the log cannot hold: an event whose `to`, `from` or
/// `on_behalf_of` still names `senator::*`. A stored event always
/// names concrete senators, so whoever accepts the event resolves the
/// wildcard first. Every store calls this before it writes.
pub(crate) fn check_storable(event: &NewEvent) -> Result<(), LogError> {
    if event.is_resolved() {
        Ok(())
    } else {
        Err(LogError::Invalid(format!(
            "event {} still holds a senator::<person>/* address; resolve it before appending",
            event.id
        )))
    }
}

/// The log's storage seam. Object safe: the server holds `Arc<dyn LogStore>`.
///
/// See the crate docs for the semantics every implementation keeps.
///
/// # Abandoned and failed writes
///
/// A caller may drop the future of a write before it has answered, and a
/// write may answer with an error. Either way the caller does not know
/// whether it was stored, and the store may still be working on it. Its fate
/// must be settled by the time a later write answers:
///
/// - Let `A` be a write that was dropped or that failed. Let `B` be any write
///   that was first polled after that, through any handle of the same store,
///   and that answered `Ok`.
/// - When `B` answers, `A` is either stored already, and took effect before
///   `B`, or it is never stored.
///
/// So a later write is never undone by an earlier one, and what a caller
/// reads after `B` no longer changes because of `A`. The server depends on
/// this: once a caller has gone, the next one reads the record and saves it
/// again. While no later write has answered, `A` may land at any time.
///
/// This covers every method that changes the store: [`append`](Self::append),
/// [`append_bound`](Self::append_bound), [`set_cursor`](Self::set_cursor),
/// [`put_mirror`](Self::put_mirror),
/// [`record_heartbeat`](Self::record_heartbeat),
/// [`insert_registry`](Self::insert_registry),
/// [`bind_registry`](Self::bind_registry) and
/// [`put_registry`](Self::put_registry). Two writes that are in progress at
/// the same time, both still wanted, may take effect in either order.
///
/// A store that writes before its future first yields, as [`MemoryStore`]
/// does, keeps this rule. One that hands writes to a thread, a pool of
/// connections or a server must keep them in order there: a lock held by the
/// caller's future is released when the caller goes, while the write goes on.
/// The case `an_abandoned_write_never_lands_after_a_later_one` in
/// `tests/conformance.rs` takes any `Arc<dyn LogStore>` and checks this for
/// dropped writes of every method above. It cannot make a store fail, so test
/// failed writes, such as one that times out, in the store's own tests.
#[async_trait]
pub trait LogStore: Send + Sync + 'static {
    /// Opt into a stable organization ID for this log's lifetime. Requires
    /// atomic insert-if-absent and exact reads of the registry. Without
    /// this support each engine launch gets a new session-local ID.
    #[cfg(feature = "memory")]
    fn supports_organization_id(&self) -> bool {
        false
    }

    /// Atomicity and retention for task exchange. Wrappers must opt in.
    #[cfg(feature = "rpc")]
    fn receipt_support(&self) -> crate::storage::ReceiptSupport {
        crate::storage::ReceiptSupport::Unsupported
    }

    #[cfg(feature = "log")]
    /// Claim this log for a server before recovery. Use the returned lease's
    /// store for all server work and keep the lease until shutdown. Stores
    /// with no such restriction return `None`. Wrappers over SQLite must
    /// forward this call to preserve single-server ownership.
    async fn acquire_engine(&self) -> Result<Option<crate::storage::EngineLease>, LogError> {
        Ok(None)
    }

    /// Release resources owned by this store after its producers have stopped.
    /// Call only for a store you own. This may invalidate every shared handle.
    /// Stores without external resources need no shutdown step.
    async fn close(&self) -> Result<(), LogError> {
        Ok(())
    }

    /// Store `event` as the committee's next seq, stamped with [`now`]. A known
    /// `(committee, id)` returns the stored event with `duplicate: true`.
    /// An event that is not [`NewEvent::is_resolved`] is [`LogError::Invalid`].
    async fn append(&self, event: NewEvent) -> Result<Appended, LogError>;

    /// Atomically reserve registry bindings and append the event. With
    /// empty bindings this has the ordinary [Self::append] semantics.
    /// For nonempty bindings, return None on a conflicting binding or
    /// event without changing either. An existing event is a duplicate
    /// only if its entire payload and all supplied bindings already match.
    /// Matching reservations from an interrupted older writer may be
    /// completed when the event is absent. Never emulate this in two writes.
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Result<Option<Appended>, LogError> {
        if bindings.is_empty() {
            return self.append(event).await.map(Some);
        }
        Err(LogError::Invalid(
            "this store cannot append events and registry bindings atomically".into(),
        ))
    }

    /// Events with `seq > after`, ascending, at most `limit`.
    async fn read(
        &self,
        committee: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Event>, LogError>;

    async fn get(&self, committee: &CommitteeId, seq: Seq) -> Result<Option<Event>, LogError>;

    /// Read the exact event occupying an idempotency key.
    async fn get_by_id(
        &self,
        committee: &CommitteeId,
        id: &EventId,
    ) -> Result<Option<Event>, LogError> {
        let mut after = Seq::ZERO;
        loop {
            let page = self.read(committee, after, 200).await?;
            let Some(last) = page.last() else {
                return Ok(None);
            };
            after = last.seq;
            if let Some(event) = page.into_iter().find(|event| &event.id == id) {
                return Ok(Some(event));
            }
        }
    }

    /// The committee's highest stored seq; [`Seq::ZERO`] when it has no events.
    async fn head(&self, committee: &CommitteeId) -> Result<Seq, LogError>;

    /// Committees with at least one event, sorted.
    async fn committees(&self) -> Result<Vec<CommitteeId>, LogError>;

    /// A named cursor. `owner` scopes it: the agent's full path for a
    /// bridge, [`CursorOwner::Hub`] for in-process consumers.
    async fn cursor(
        &self,
        committee: &CommitteeId,
        owner: &CursorOwner,
        name: &str,
    ) -> Result<Option<Seq>, LogError>;

    /// Overwrite a named cursor (not monotonic: a consumer may rewind).
    async fn set_cursor(
        &self,
        committee: &CommitteeId,
        owner: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Result<(), LogError>;

    /// The log's identity: minted once when the log is created and constant
    /// for its life, so a reset log (a new `memory:` process, a recreated
    /// database) is told apart from the old one.
    async fn epoch(&self) -> Result<String, LogError>;

    /// The thread rooted at `root`: the root itself (if stored), then every
    /// event with `thread == root` and `seq > root`, ascending.
    async fn thread(&self, committee: &CommitteeId, root: Seq) -> Result<Vec<Event>, LogError>;

    /// Every `binding` event of every committee: committees in [`LogStore::committees`]
    /// order, each committee's in seq order.
    async fn bindings(&self) -> Result<Vec<Event>, LogError>;

    /// Up to `limit` events whose bodies contain every query term as a
    /// case-insensitive substring, newest first (descending `seq`). See
    /// [`crate::hub::search_terms`] and [`crate::hub::matches_terms`].
    /// `%` and `_` are literal. A query with no terms matches nothing.
    async fn search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
    ) -> Result<Vec<Event>, LogError>;

    /// Record one outbound copy; first write wins on
    /// `(committee, seq, platform, target)`.
    async fn put_mirror(&self, mirror: MirrorRef) -> Result<(), LogError>;

    /// Every recorded copy of one event on `platform`, ordered by `target`.
    async fn mirrors_of_seq(
        &self,
        committee: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Result<Vec<MirrorRef>, LogError>;

    /// The copy that is this platform message (lowest `(committee, seq,
    /// target)` when several claim it).
    async fn mirror_of_message(
        &self,
        platform: &str,
        message_ref: &str,
    ) -> Result<Option<MirrorRef>, LogError>;

    /// Keep `heartbeat` as its agent's ([`Heartbeat::agent`]) latest for the
    /// committee.
    async fn record_heartbeat(
        &self,
        committee: &CommitteeId,
        heartbeat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Result<(), LogError>;

    /// The latest heartbeat of every agent that has sent one for the
    /// committee, by agent path. A restarted server restores presence from
    /// these.
    async fn heartbeats(&self, committee: &CommitteeId) -> Result<Vec<HeartbeatRecord>, LogError>;

    /// The latest heartbeat of exactly this agent.
    async fn last_heartbeat(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<HeartbeatRecord>, LogError>;

    /// The registry: what the Senate keeps beside its log, facts that are
    /// no committee's events (a child Senate registered from below, the
    /// secretaries registered for a senator). Every entry whose key starts
    /// with `prefix`, by key. Keys are namespaced (`child:<name>`); values
    /// are JSON.
    ///
    /// The default keeps nothing (a store that wraps another for a test);
    /// every store Senate ships keeps it.
    async fn registry(&self, prefix: &str) -> Result<Vec<(String, serde_json::Value)>, LogError> {
        let _ = prefix;
        Ok(Vec::new())
    }

    /// Read one exact registry key.
    async fn registry_value(&self, key: &str) -> Result<Option<serde_json::Value>, LogError> {
        Ok(self
            .registry(key)
            .await?
            .into_iter()
            .find(|(k, _)| k == key)
            .map(|(_, value)| value))
    }

    /// Occupied slots in numeric order for exact keys `{prefix}{slot}`,
    /// with decimal slots in `0..limit`. A stored JSON null counts as present.
    /// Preserve read errors for matching keys. The default works for custom
    /// stores with only exact reads. This observation does not reserve slots.
    async fn registry_slots(&self, prefix: &str, limit: u8) -> Result<Vec<u8>, LogError> {
        let mut slots = Vec::new();
        for slot in 0..limit {
            if self
                .registry_value(&format!("{prefix}{slot}"))
                .await?
                .is_some()
            {
                slots.push(slot);
            }
        }
        Ok(slots)
    }

    /// Insert a registry entry only if its key has never been claimed. Returns
    /// false on conflict and preserves the first value, including under contention.
    async fn insert_registry(
        &self,
        key: &str,
        _value: serde_json::Value,
    ) -> Result<bool, LogError> {
        Err(LogError::Invalid(format!(
            "this store cannot reserve registry key {key}"
        )))
    }

    /// Atomically bind every key to its value, retaining identical prior
    /// bindings. Conflicting values return false without changing any key.
    /// A custom store must implement batch atomicity before accepting more
    /// than one entry. Single-entry callers retain the insert-only contract.
    async fn bind_registry(
        &self,
        entries: &[(String, serde_json::Value)],
    ) -> Result<bool, LogError> {
        match entries {
            [] => Ok(true),
            [(key, value)] => Ok(self.insert_registry(key, value.clone()).await?
                || self.registry_value(key).await?.as_ref() == Some(value)),
            _ => Err(LogError::Invalid(
                "this store cannot bind multiple registry entries atomically".into(),
            )),
        }
    }

    /// Set (`Some`) or remove (`None`) one registry entry. The default
    /// refuses: it keeps nothing.
    async fn put_registry(
        &self,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Result<(), LogError> {
        let _ = value;
        Err(LogError::Invalid(format!(
            "this store keeps no registry; cannot set {key}"
        )))
    }
}

/// The log's clock: now, truncated to microseconds, so values round-trip
/// exactly through every store.
pub fn now() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

/// A new epoch: a fresh ULID string (an [`EventId`] is one).
pub(crate) fn mint_epoch() -> String {
    EventId::new().to_string()
}

/// What a log at `database_url` is, found by reading only: it is neither
/// created nor migrated (`senated doctor`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inspection {
    /// `memory:`: a log that is gone when senated stops.
    Memory,
    /// No log there yet; senated creates it when it first starts.
    Missing,
    /// A Senate log. `epoch` is `None` before the first start minted one;
    /// `pending` when senated will migrate it when it next starts.
    Log {
        epoch: Option<String>,
        pending: bool,
    },
}

#[cfg(feature = "log")]
fn sqlite_path(database_url: &str) -> Result<&str, LogError> {
    database_url
        .strip_prefix(SQLITE_PREFIX)
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| {
            LogError::Invalid(format!(
                "database_url must be {MEMORY_URL:?} or {SQLITE_PREFIX}<path>"
            ))
        })
}

#[cfg(not(feature = "log"))]
fn memory_only() -> LogError {
    LogError::Invalid("memory: is the only enabled store".into())
}

/// Look at the log `database_url` names, reading only. A database that is
/// not Senate's is refused with [`LogError::ForeignDatabase`], as opening
/// it would be.
pub async fn inspect(database_url: &str) -> Result<Inspection, LogError> {
    if database_url == MEMORY_URL {
        return Ok(Inspection::Memory);
    }
    #[cfg(not(feature = "log"))]
    return Err(memory_only());
    #[cfg(feature = "log")]
    SqliteStore::inspect_path(std::path::Path::new(sqlite_path(database_url)?)).await
}

/// Open the store a `database_url` names:
///
/// - [`MEMORY_URL`] (`memory:`): a fresh [`MemoryStore`];
/// - `sqlite:<path>`: a `SqliteStore` on that file, created when missing.
pub async fn connect(database_url: &str) -> Result<Arc<dyn LogStore>, LogError> {
    if database_url == MEMORY_URL {
        return Ok(Arc::new(MemoryStore::new()));
    }
    #[cfg(not(feature = "log"))]
    return Err(memory_only());
    #[cfg(feature = "log")]
    Ok(Arc::new(
        SqliteStore::open(sqlite_path(database_url)?).await?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_STORES: &[&str] = &[
        MEMORY_URL,
        #[cfg(feature = "log")]
        "sqlite::memory:",
    ];

    #[tokio::test]
    async fn bound_appends_require_matching_history_and_recover_partial_reservations()
    -> Result<(), Box<dyn std::error::Error>> {
        let entry = |key: &str, value: u8| (format!("bound:{key}"), serde_json::json!(value));
        let bindings = [entry("receipt", 1), entry("slot", 1)];
        let room: CommitteeId = "demo".parse()?;
        let note = || {
            NewEvent::new(
                room.clone(),
                crate::Kind::Note,
                crate::Address::Committee,
                "task",
            )
        };
        for &url in TEST_STORES {
            let store = connect(url).await?;
            let old = note();
            store.append(old.clone()).await?;
            // A matching historical note cannot acquire authority retroactively.
            assert!(store.append_bound(old.clone(), &bindings).await?.is_none());
            assert!(store.registry("bound:").await?.is_empty());
            assert!(
                store
                    .insert_registry(&bindings[0].0, bindings[0].1.clone())
                    .await?
            );
            assert!(store.append_bound(old, &bindings).await?.is_none());
            let root = note();
            for conflict in [
                [entry("slot", 1), entry("receipt", 2)],
                [entry("slot", 1), entry("slot", 2)],
            ] {
                assert!(store.append_bound(root.clone(), &conflict).await?.is_none());
                assert!(store.get_by_id(&room, &root.id).await?.is_none());
                assert_eq!(store.registry("bound:").await?, vec![bindings[0].clone()]);
            }
            let first = store
                .append_bound(root.clone(), &bindings)
                .await?
                .ok_or("missing root")?;
            assert!(!first.duplicate);
            assert_eq!(first.event.seq, Seq(2));
            let retry = store
                .append_bound(root.clone(), &bindings)
                .await?
                .ok_or("missing replay")?;
            assert!(retry.duplicate);
            assert_eq!(retry.event, first.event);
            let mut changed = root;
            changed.body.push('!');
            assert!(
                store
                    .append_bound(changed.clone(), &bindings)
                    .await?
                    .is_none()
            );
            // Ordinary append remains id-only.
            assert_eq!(store.append(changed).await?.event, first.event);
            assert_eq!(store.registry("bound:").await?, bindings);
        }
        Ok(())
    }

    #[tokio::test]
    async fn registry_prefixes_match_exactly_in_key_order() -> Result<(), LogError> {
        let keys = [
            "a",
            "a%:x",
            "a:",
            "a:1",
            "a:10",
            "a:2",
            "a:\u{10ffff}",
            "a;",
            "b:李:1",
            "b:李:2",
            "b:李四:1",
        ];
        for &url in TEST_STORES {
            let store = connect(url).await?;
            for key in keys.iter().rev() {
                assert!(store.insert_registry(key, serde_json::json!(key)).await?);
            }
            for prefix in ["", "a", "a:", "a:1", "a%", "A", "b:李", "b:李:", "c"] {
                let found = store.registry(prefix).await?;
                assert!(found.iter().all(|(key, value)| value == key));
                let found: Vec<_> = found.iter().map(|(key, _)| key.as_str()).collect();
                let expected: Vec<_> = keys
                    .into_iter()
                    .filter(|key| key.starts_with(prefix))
                    .collect();
                assert_eq!(found, expected, "{url} {prefix:?}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn registry_batches_are_atomic_and_replayable() -> Result<(), LogError> {
        let entry = |key: &str, value: u8| (format!("batch:{key}"), serde_json::json!(value));
        for &url in TEST_STORES {
            let store = connect(url).await?;
            assert!(store.bind_registry(&[]).await?);
            assert!(
                store
                    .insert_registry("batch:a", serde_json::json!(1))
                    .await?
            );
            assert!(!store.bind_registry(&[entry("b", 2), entry("a", 9)]).await?);
            assert!(!store.bind_registry(&[entry("b", 2), entry("b", 9)]).await?);
            assert_eq!(store.registry("batch:").await?, vec![entry("a", 1)]);
            let batch = [entry("a", 1), entry("b", 2), entry("b", 2)];
            assert!(store.bind_registry(&batch).await?);
            assert!(store.bind_registry(&batch).await?);
            assert_eq!(
                store.registry("batch:").await?,
                vec![entry("a", 1), entry("b", 2)]
            );
        }
        Ok(())
    }

    #[cfg(feature = "log")]
    #[tokio::test]
    async fn invalid_database_urls_are_refused_without_echoing_secrets() {
        for url in [
            "sqlite:",
            "sqlite:  \t",
            "postgres://senate:secret@127.0.0.1:5432/senate",
            "postgresql://senate@db/senate",
        ] {
            match inspect(url).await {
                Err(LogError::Invalid(detail)) => {
                    assert!(detail.contains("memory:"), "{detail}");
                    assert!(detail.contains("sqlite:<path>"), "{detail}");
                    assert!(!detail.contains("secret"), "{detail}");
                }
                other => panic!("inspect({url}) = {other:?}"),
            }
            match connect(url).await {
                Err(LogError::Invalid(detail)) => {
                    assert!(detail.contains("sqlite:<path>"), "{detail}");
                }
                Err(other) => panic!("connect({url}) = {other:?}"),
                Ok(_) => panic!("connect({url}) opened a store"),
            }
        }
    }
}
