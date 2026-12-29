//! SQLite implementation of the log operations.
use super::*;

/// How many events a search reads before other calls get their turn. A page
/// takes well under a millisecond with ordinary events.
const SEARCH_PAGE: usize = 1_000;

#[async_trait]
impl LogStore for SqliteStore {
    #[cfg(feature = "memory")]
    fn supports_organization_id(&self) -> bool {
        true
    }

    #[cfg(feature = "rpc")]
    fn receipt_support(&self) -> crate::storage::ReceiptSupport {
        use crate::storage::ReceiptSupport::*;
        match &self.access {
            Access::Engine(owner) => match owner.upgrade() {
                Some(lock) if lock._file.is_some() => Durable,
                Some(_) => Session,
                None => Unsupported,
            },
            Access::Raw(slot) => match slot.try_lock() {
                Ok(file) if file.is_some() => Durable,
                Ok(_) => Session,
                Err(_) => Unsupported,
            },
        }
    }

    async fn acquire_engine(&self) -> Result<Option<EngineLease>, LogError> {
        let Access::Raw(slot) = &self.access else {
            return Err(engine_busy());
        };
        let slot = slot.clone().try_lock_owned().map_err(|_| engine_busy())?;
        let queue = self.queue.clone();
        tokio::task::spawn_blocking(move || {
            let file = slot.as_ref().map(SqliteFile::lock_engine).transpose()?;
            let (release, released) = oneshot::channel();
            let owner = Arc::new(EngineLock {
                _file: file,
                _slot: slot,
                _released: release,
            });
            Ok(Some(EngineLease {
                store: Arc::new(SqliteStore {
                    queue,
                    access: Access::Engine(Arc::downgrade(&owner)),
                }),
                owner,
                released,
            }))
        })
        .await
        .map_err(task_failed)?
    }

    async fn close(&self) -> Result<(), LogError> {
        if matches!(self.access, Access::Engine(_)) {
            return Err(LogError::Invalid(
                "only the original SQLite store can close its connection".into(),
            ));
        }
        // Closing takes its turn: earlier calls finish first, also those
        // whose caller has gone, and later ones see None, even when actors
        // retain handles.
        self.enqueue(|slot| {
            if let Some(db) = slot.take()
                && let Err((db, error)) = db.close()
            {
                *slot = Some(db);
                return Err(LogError::from(error));
            }
            Ok(())
        })
        .await
    }

    async fn append(&self, event: NewEvent) -> Result<Appended, LogError> {
        check_storable(&event)?;
        self.run(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let appended = append_tx(&tx, event)?;
            tx.commit()?;
            Ok(appended)
        })
        .await
    }

    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, serde_json::Value)],
    ) -> Result<Option<Appended>, LogError> {
        if bindings.is_empty() {
            return self.append(event).await.map(Some);
        }
        check_storable(&event)?;
        let bindings = bindings.to_vec();
        self.run(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let change = bind_tx(&tx, bindings)?;
            if change == BindingChange::Conflict {
                tx.rollback()?;
                return Ok(None);
            }
            let appended = append_tx(&tx, event.clone())?;
            // Never adopt an old unbound event. Existing reservations without
            // an event can be completed by a matching retry from an older log.
            if appended.duplicate
                && (change == BindingChange::Inserted
                    || event.into_event(appended.event.seq, appended.event.ts) != appended.event)
            {
                tx.rollback()?;
                return Ok(None);
            }
            tx.commit()?;
            Ok(Some(appended))
        })
        .await
    }

    async fn read(
        &self,
        committee: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Event>, LogError> {
        let committee = committee.as_str().to_string();
        self.run(move |conn| {
            // Past i64::MAX nothing is stored.
            let Ok(after) = seq_to_db(after) else {
                return Ok(Vec::new());
            };
            events(
                conn,
                "SELECT envelope FROM events WHERE committee = ?1 AND seq > ?2 \
                 ORDER BY seq LIMIT ?3",
                params![committee, after, limit_to_db(limit)],
            )
        })
        .await
    }

    async fn get(&self, committee: &CommitteeId, seq: Seq) -> Result<Option<Event>, LogError> {
        let committee = committee.as_str().to_string();
        self.run(move |conn| {
            let Ok(seq) = seq_to_db(seq) else {
                return Ok(None);
            };
            Ok(events(
                conn,
                "SELECT envelope FROM events WHERE committee = ?1 AND seq = ?2",
                params![committee, seq],
            )?
            .pop())
        })
        .await
    }

    async fn get_by_id(
        &self,
        committee: &CommitteeId,
        id: &EventId,
    ) -> Result<Option<Event>, LogError> {
        let committee = committee.to_string();
        let id = id.to_string();
        self.run(move |conn| stored_by_id(conn, &committee, &id))
            .await
    }

    async fn head(&self, committee: &CommitteeId) -> Result<Seq, LogError> {
        let committee = committee.as_str().to_string();
        self.run(move |conn| seq_from_db(last_seq(conn, &committee)?))
            .await
    }

    async fn committees(&self) -> Result<Vec<CommitteeId>, LogError> {
        self.run(|conn| {
            // BINARY collation is SQLite's default: byte order, as promised.
            let mut stmt =
                conn.prepare("SELECT committee FROM committee_heads ORDER BY committee")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            rows.map(|name| decode_committee(name?)).collect()
        })
        .await
    }

    async fn cursor(
        &self,
        committee: &CommitteeId,
        owner: &CursorOwner,
        name: &str,
    ) -> Result<Option<Seq>, LogError> {
        let (committee, owner, name) = (
            committee.as_str().to_string(),
            owner.key(),
            name.to_string(),
        );
        self.run(move |conn| {
            let seq: Option<i64> = conn
                .query_row(
                    "SELECT seq FROM cursors WHERE committee = ?1 AND owner = ?2 AND name = ?3",
                    [committee, owner, name],
                    |r| r.get(0),
                )
                .optional()?;
            seq.map(seq_from_db).transpose()
        })
        .await
    }

    async fn set_cursor(
        &self,
        committee: &CommitteeId,
        owner: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Result<(), LogError> {
        let (committee, owner, name) = (
            committee.as_str().to_string(),
            owner.key(),
            name.to_string(),
        );
        let seq = seq_to_db(seq)?;
        self.run(move |conn| {
            conn.execute(
                "INSERT INTO cursors (committee, owner, name, seq) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (committee, owner, name) DO UPDATE SET seq = excluded.seq",
                params![committee, owner, name, seq],
            )?;
            Ok(())
        })
        .await
    }

    async fn epoch(&self) -> Result<String, LogError> {
        self.run(|conn| Ok(conn.query_row("SELECT epoch FROM log_meta", [], |r| r.get(0))?))
            .await
    }

    async fn thread(&self, committee: &CommitteeId, root: Seq) -> Result<Vec<Event>, LogError> {
        let committee = committee.as_str().to_string();
        self.run(move |conn| {
            let Ok(root) = seq_to_db(root) else {
                return Ok(Vec::new());
            };
            events(
                conn,
                // With `OR`, SQLite reads everything after the root instead of
                // using the index on `thread`.
                "SELECT envelope, seq FROM events WHERE committee = ?1 AND seq = ?2 \
                 UNION ALL \
                 SELECT envelope, seq FROM events \
                 WHERE committee = ?1 AND thread = ?2 AND seq > ?2 ORDER BY seq",
                params![committee, root],
            )
        })
        .await
    }

    async fn bindings(&self) -> Result<Vec<Event>, LogError> {
        self.run(|conn| {
            events(
                conn,
                "SELECT envelope FROM events WHERE kind = 'binding' ORDER BY committee, seq",
                [],
            )
        })
        .await
    }

    async fn search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
    ) -> Result<Vec<Event>, LogError> {
        let terms = search_terms(query);
        if terms.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let terms = Arc::new(terms);
        let mut hits = Vec::new();
        let mut before = i64::MAX;
        // Newest first, one page at a time. A stored event never changes and
        // a new one gets a higher seq, so the pages add up to the log as it
        // was at the first one.
        loop {
            let (committee, terms) = (committee.as_str().to_string(), terms.clone());
            let wanted = limit - hits.len();
            let (found, next) = self
                .run(move |conn| {
                    let mut stmt = conn.prepare_cached(
                        "SELECT seq, body, envelope FROM events \
                         WHERE committee = ?1 AND seq < ?2 ORDER BY seq DESC LIMIT ?3",
                    )?;
                    let mut rows =
                        stmt.query(params![committee, before, limit_to_db(SEARCH_PAGE)])?;
                    let (mut found, mut read, mut last) = (Vec::new(), 0, before);
                    while let Some(row) = rows.next()? {
                        (read, last) = (read + 1, row.get(0)?);
                        // Only a hit's envelope is decoded.
                        if matches_terms(&row.get::<_, String>(1)?, &terms) {
                            found.push(decode_event(&row.get::<_, String>(2)?)?);
                            if found.len() == wanted {
                                return Ok((found, None));
                            }
                        }
                    }
                    Ok((found, (read == SEARCH_PAGE).then_some(last)))
                })
                .await?;
            hits.extend(found);
            match next {
                Some(last) => before = last,
                None => return Ok(hits),
            }
        }
    }

    async fn put_mirror(&self, mirror: MirrorRef) -> Result<(), LogError> {
        let seq = seq_to_db(mirror.seq)?;
        self.run(move |conn| {
            conn.execute(
                "INSERT OR IGNORE INTO mirrors (committee, seq, platform, target, message_ref, thread_ref) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    mirror.committee.as_str(),
                    seq,
                    mirror.platform,
                    mirror.target,
                    mirror.message_ref,
                    mirror.thread_ref,
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn mirrors_of_seq(
        &self,
        committee: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Result<Vec<MirrorRef>, LogError> {
        let (committee, platform) = (committee.as_str().to_string(), platform.to_string());
        self.run(move |conn| {
            let Ok(seq) = seq_to_db(seq) else {
                return Ok(Vec::new());
            };
            let mut stmt = conn.prepare_cached(
                "SELECT committee, seq, platform, target, message_ref, thread_ref FROM mirrors \
                 WHERE committee = ?1 AND seq = ?2 AND platform = ?3 ORDER BY target",
            )?;
            let mut rows = stmt.query(params![committee, seq, platform])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(decode_mirror(row)?);
            }
            Ok(out)
        })
        .await
    }

    async fn mirror_of_message(
        &self,
        platform: &str,
        message_ref: &str,
    ) -> Result<Option<MirrorRef>, LogError> {
        let (platform, message_ref) = (platform.to_string(), message_ref.to_string());
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT committee, seq, platform, target, message_ref, thread_ref FROM mirrors \
                 WHERE platform = ?1 AND message_ref = ?2 \
                 ORDER BY committee, seq, target LIMIT 1",
            )?;
            let mut rows = stmt.query(params![platform, message_ref])?;
            rows.next()?.map(decode_mirror).transpose()
        })
        .await
    }

    async fn record_heartbeat(
        &self,
        committee: &CommitteeId,
        heartbeat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Result<(), LogError> {
        let committee = committee.as_str().to_string();
        let cursor = seq_to_db(heartbeat.cursor)?;
        self.run(move |conn| {
            conn.execute(
                "INSERT INTO heartbeats (committee, agent, sessions, delivered_seq, seen_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (committee, agent) DO UPDATE SET \
                 sessions = excluded.sessions, delivered_seq = excluded.delivered_seq, \
                 seen_at = excluded.seen_at",
                params![
                    committee,
                    heartbeat.agent.to_string(),
                    i64::from(heartbeat.sessions),
                    cursor,
                    time_to_db(at),
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn heartbeats(&self, committee: &CommitteeId) -> Result<Vec<HeartbeatRecord>, LogError> {
        let committee = committee.clone();
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT agent, sessions, delivered_seq, seen_at FROM heartbeats \
                 WHERE committee = ?1 ORDER BY agent",
            )?;
            let mut rows = stmt.query([committee.as_str()])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let agent: SenatorName = row
                    .get::<_, String>(0)?
                    .parse()
                    .map_err(|e| LogError::Corrupt(format!("heartbeat agent: {e}")))?;
                let sessions: i64 = row.get(1)?;
                out.push(HeartbeatRecord {
                    committee: committee.clone(),
                    heartbeat: Heartbeat {
                        dir: None,
                        branch: None,
                        hosted: None,
                        paused: false,
                        agent: agent.clone(),
                        sessions: u32::try_from(sessions)
                            .map_err(|_| LogError::Corrupt(format!("sessions {sessions}")))?,
                        cursor: seq_from_db(row.get(2)?)?,
                        left: false,
                    },
                    agent,
                    at: time_from_db(&row.get::<_, String>(3)?)?,
                });
            }
            Ok(out)
        })
        .await
    }

    async fn last_heartbeat(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<HeartbeatRecord>, LogError> {
        let committee = committee.clone();
        let agent = agent.clone();
        self.run(move |conn| {
            let row: Option<(i64, i64, String)> = conn
                .query_row(
                    "SELECT sessions, delivered_seq, seen_at FROM heartbeats \
                     WHERE committee = ?1 AND agent = ?2",
                    params![committee.as_str(), agent.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((sessions, delivered, seen_at)) = row else {
                return Ok(None);
            };
            Ok(Some(HeartbeatRecord {
                committee,
                heartbeat: Heartbeat {
                    dir: None,
                    branch: None,
                    hosted: None,
                    paused: false,
                    agent: agent.clone(),
                    sessions: u32::try_from(sessions)
                        .map_err(|_| LogError::Corrupt(format!("sessions {sessions}")))?,
                    cursor: seq_from_db(delivered)?,
                    left: false,
                },
                agent,
                at: time_from_db(&seen_at)?,
            }))
        })
        .await
    }

    async fn registry(&self, prefix: &str) -> Result<Vec<(String, serde_json::Value)>, LogError> {
        let prefix = prefix.to_string();
        self.run(move |conn| {
            // Keys use binary order, so matching ones are adjacent. The
            // primary key finds the first, and reading stops after the last.
            let mut stmt = conn
                .prepare_cached("SELECT key, value FROM registry WHERE key >= ?1 ORDER BY key")?;
            let mut rows = stmt.query([&prefix])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let key: String = row.get(0)?;
                if !key.starts_with(&prefix) {
                    break;
                }
                let value = serde_json::from_str(&row.get::<_, String>(1)?)
                    .map_err(|e| LogError::Corrupt(format!("registry {key}: {e}")))?;
                out.push((key, value));
            }
            Ok(out)
        })
        .await
    }

    async fn registry_value(&self, key: &str) -> Result<Option<serde_json::Value>, LogError> {
        let key = key.to_owned();
        self.run(move |conn| {
            let value: Option<String> = conn
                .prepare_cached("SELECT value FROM registry WHERE key = ?1")?
                .query_row([&key], |r| r.get(0))
                .optional()?;
            value
                .map(|v| {
                    serde_json::from_str(&v)
                        .map_err(|e| LogError::Corrupt(format!("registry {key}: {e}")))
                })
                .transpose()
        })
        .await
    }

    async fn registry_slots(&self, prefix: &str, limit: u8) -> Result<Vec<u8>, LogError> {
        let prefix = prefix.to_owned();
        self.run(move |conn| {
            // The TEXT primary key uses binary order. ':' follows '9', so
            // a single indexed range covers every decimal suffix.
            let mut stmt = conn
                .prepare_cached("SELECT key, value FROM registry WHERE key >= ?1 AND key < ?2")?;
            let mut rows = stmt.query([format!("{prefix}0"), format!("{prefix}:")])?;
            let mut slots = Vec::new();
            while let Some(row) = rows.next()? {
                let key: String = row.get(0)?;
                if let Some(slot) = crate::storage::registry_slot(&key, &prefix, limit) {
                    // Keep registry_value's corruption check for occupied slots.
                    serde_json::from_str::<serde_json::Value>(&row.get::<_, String>(1)?)
                        .map_err(|e| LogError::Corrupt(format!("registry {key}: {e}")))?;
                    slots.push(slot);
                }
            }
            slots.sort_unstable();
            Ok(slots)
        })
        .await
    }

    async fn insert_registry(&self, key: &str, value: serde_json::Value) -> Result<bool, LogError> {
        let key = key.to_owned();
        self.run(move |conn| {
            let inserted = conn
                .prepare_cached(
                    "INSERT INTO registry (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
                )?
                .execute(params![key, value.to_string()])?;
            Ok(inserted == 1)
        })
        .await
    }

    async fn bind_registry(
        &self,
        entries: &[(String, serde_json::Value)],
    ) -> Result<bool, LogError> {
        if entries.is_empty() {
            return Ok(true);
        }
        let entries = entries.to_vec();
        self.run(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if bind_tx(&tx, entries)? == BindingChange::Conflict {
                tx.rollback()?;
                return Ok(false);
            }
            tx.commit()?;
            Ok(true)
        })
        .await
    }

    async fn put_registry(
        &self,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Result<(), LogError> {
        let key = key.to_string();
        self.run(move |conn| {
            match value {
                Some(value) => conn.execute(
                    "INSERT INTO registry (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![key, value.to_string()],
                )?,
                None => conn.execute("DELETE FROM registry WHERE key = ?1", [key])?,
            };
            Ok(())
        })
        .await
    }
}

#[derive(PartialEq, Eq)]
enum BindingChange {
    Unchanged,
    Inserted,
    Conflict,
}

fn bind_tx(
    tx: &rusqlite::Transaction<'_>,
    entries: Vec<(String, serde_json::Value)>,
) -> Result<BindingChange, LogError> {
    let mut change = BindingChange::Unchanged;
    for (key, value) in entries {
        let inserted = tx.execute(
            "INSERT INTO registry (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
            params![key, value.to_string()],
        )?;
        if inserted == 0 {
            let text: String =
                tx.query_row("SELECT value FROM registry WHERE key = ?1", [&key], |r| {
                    r.get(0)
                })?;
            let prior: serde_json::Value = serde_json::from_str(&text)
                .map_err(|e| LogError::Corrupt(format!("registry {key}: {e}")))?;
            if prior != value {
                return Ok(BindingChange::Conflict);
            }
        } else {
            change = BindingChange::Inserted;
        }
    }

    Ok(change)
}

fn append_tx(tx: &rusqlite::Transaction<'_>, event: NewEvent) -> Result<Appended, LogError> {
    let committee = event.committee.as_str().to_string();
    let id = event.id.to_string();
    if let Some(stored) = stored_by_id(tx, &committee, &id)? {
        return Ok(Appended {
            event: stored,
            duplicate: true,
        });
    }
    if let Some(receipt) = crate::storage::store::WebhookReceipt::of(&event) {
        let envelope: Option<String> = tx
            .query_row(
                "SELECT envelope FROM events
                     WHERE committee = ?1 AND from_addr GLOB 'trigger::*'
                       AND from_addr = ?2 AND ts >= ?3
                       AND json_extract(envelope, '$.meta.trigger.payload_sha256') IS NOT NULL
                       AND (json_extract(envelope, '$.meta.trigger.delivery_id') = ?4
                         OR json_extract(envelope, '$.meta.trigger.payload_sha256') = ?5)
                     ORDER BY seq LIMIT 1",
                params![
                    committee,
                    event.from.to_string(),
                    time_to_db(receipt.since),
                    receipt.delivery,
                    receipt.digest
                ],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(envelope) = envelope {
            return Ok(Appended {
                event: decode_event(&envelope)?,
                duplicate: true,
            });
        }
    }
    let seq = last_seq(tx, &committee)? + 1;
    tx.prepare_cached(
        "INSERT INTO committee_heads (committee, last_seq) VALUES (?1, ?2) \
         ON CONFLICT (committee) DO UPDATE SET last_seq = excluded.last_seq",
    )?
    .execute(params![committee, seq])?;
    let stored = event.into_event(seq_from_db(seq)?, now());
    let envelope = serde_json::to_string(&stored)
        .map_err(|e| LogError::Invalid(format!("event does not serialize: {e}")))?;
    let thread = stored.thread.map(seq_to_db).transpose()?;
    tx.prepare_cached(
        "INSERT INTO events (committee, seq, id, ts, kind, from_addr, thread, body, envelope) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )?
    .execute(params![
        committee,
        seq,
        id,
        time_to_db(stored.ts),
        stored.kind.as_str(),
        stored.from.to_string(),
        thread,
        stored.body,
        envelope,
    ])?;
    Ok(Appended {
        event: stored,
        duplicate: false,
    })
}

fn last_seq(conn: &Connection, committee: &str) -> Result<i64, LogError> {
    Ok(conn
        .prepare_cached("SELECT last_seq FROM committee_heads WHERE committee = ?1")?
        .query_row([committee], |row| row.get(0))
        .optional()?
        .unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Address, Kind};

    async fn poll_once<F: Future + Unpin>(call: &mut F) -> std::task::Poll<F::Output> {
        std::future::poll_fn(|cx| std::task::Poll::Ready(std::pin::Pin::new(&mut *call).poll(cx)))
            .await
    }

    #[tokio::test]
    async fn registry_slots_only_decode_exact_in_range_keys() -> Result<(), LogError> {
        let dir = tempfile::tempdir()?;
        let db = SqliteStore::open(dir.path().join("slots.db")).await?;
        db.run(|conn| {
            conn.execute_batch(
                "INSERT INTO registry (key, value) VALUES
                 ('組_%:10','null'), ('組_%:2','{}'), ('組_%:11','broken'),
                 ('組_%:02','broken'), ('組_%:2x','broken'), ('組x%:2','broken');",
            )?;
            Ok(())
        })
        .await?;
        assert_eq!(db.registry_slots("組_%:", 11).await?, vec![2, 10]);
        assert!(matches!(
            db.registry_slots("組_%:", 12).await,
            Err(LogError::Corrupt(_))
        ));
        Ok(())
    }

    /// A call whose own task cannot start is run by the next one, here from
    /// another runtime. If it panics, only its own caller learns of it.
    #[test]
    fn a_call_does_not_depend_on_its_own_task() -> Result<(), Box<dyn std::error::Error>> {
        let next = tokio::runtime::Runtime::new()?;
        let db = next.block_on(SqliteStore::open(":memory:"))?;
        let gone = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()?;
        let (release, held) = std::sync::mpsc::channel::<()>();
        // The only blocking thread is taken.
        gone.spawn_blocking(move || held.recv());
        let mut older = db.put_registry("record", Some("older".into()));
        let mut broken = Box::pin(db.run(|_| -> Result<(), LogError> { panic!("synthetic") }));
        gone.block_on(async {
            assert!(poll_once(&mut older).await.is_pending());
            assert!(poll_once(&mut broken).await.is_pending());
        });
        gone.shutdown_background();
        next.block_on(async {
            assert!(!db.insert_registry("record", "newer".into()).await?);
            assert_eq!(db.registry_value("record").await?, Some("older".into()));
            drop(release);
            older.await?;
            assert!(matches!(broken.await, Err(LogError::Task(_))));
            Ok::<_, LogError>(())
        })?;
        Ok(())
    }

    /// The newest call's task runs the two older ones first. Their callers must
    /// get the answers while the newest still runs, whether their own tasks
    /// start late or are waiting already.
    #[test]
    fn an_answer_does_not_wait_for_a_later_call() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::mpsc::RecvTimeoutError;
        const STUCK: Duration = Duration::from_secs(10);
        for waiting in [false, true] {
            let main = tokio::runtime::Runtime::new()?;
            let db = main.block_on(SqliteStore::open(":memory:"))?;
            let late = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(2)
                .build()?;
            // Both blocking threads are taken until `start` is dropped.
            let (start, held) = std::sync::mpsc::channel::<()>();
            let held = Arc::new(std::sync::Mutex::new(held));
            for _ in 0..2 {
                let held = held.clone();
                late.spawn_blocking(move || held.lock().map(|held| held.recv()).is_ok());
            }
            // A call that runs until its second channel is dropped, and says
            // whether that happened in time.
            let long = || {
                let (running, begun) = oneshot::channel::<()>();
                let (finish, end) = std::sync::mpsc::channel::<()>();
                let call = db.run(move |_| {
                    let _ = running.send(());
                    Ok(end.recv_timeout(STUCK) == Err(RecvTimeoutError::Disconnected))
                });
                (Box::pin(call), begun, finish)
            };
            let (mut first, first_begun, finish_first) = long();
            let mut second = db.put_registry("record", Some("value".into()));
            let (mut newest, newest_begun, finish_newest) = long();
            late.block_on(async {
                assert!(poll_once(&mut first).await.is_pending());
                assert!(poll_once(&mut second).await.is_pending());
            });
            main.block_on(async {
                assert!(poll_once(&mut newest).await.is_pending());
                first_begun.await?;
                if waiting {
                    drop(start);
                    while db.queue.lock().map_or(0, |queue| queue.waiting.len()) < 2 {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    drop(finish_first);
                    newest_begun.await?;
                } else {
                    drop(finish_first);
                    newest_begun.await?;
                    drop(start);
                }
                assert!(first.await?);
                second.await?;
                drop(finish_newest);
                assert!(newest.await?, "held back, waiting: {waiting}");
                Ok::<_, Box<dyn std::error::Error>>(())
            })?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_call_made_during_a_long_search_runs_before_its_end() -> Result<(), LogError> {
        let db = SqliteStore::open(":memory:").await?;
        let room = CommitteeId::new("lab").unwrap();
        for _ in 0..=SEARCH_PAGE {
            let note = NewEvent::new(room.clone(), Kind::Note, Address::Committee, "hay");
            db.append(note).await?;
        }
        // Nothing runs until both calls are in the queue.
        let (go_on, held) = std::sync::mpsc::channel::<()>();
        let mut hold = Box::pin(db.run(move |_| Ok(held.recv().is_err())));
        assert!(poll_once(&mut hold).await.is_pending());
        let mut search = db.search(&room, "needle", 1);
        assert!(poll_once(&mut search).await.is_pending());
        // The search reads newest first, so the oldest event is on its last
        // page. Only a call that runs before that page can change what it finds.
        let mut change =
            Box::pin(db.run(|conn| {
                Ok(conn.execute("UPDATE events SET body = 'needle' WHERE seq = 1", [])?)
            }));
        assert!(poll_once(&mut change).await.is_pending());
        drop(go_on);
        assert!(hold.await?);
        let (found, changed) = tokio::join!(search, change);
        assert_eq!((found?.len(), changed?), (1, 1));
        Ok(())
    }

    #[tokio::test]
    async fn event_insert_failure_rolls_back_both_reservations_and_head() -> Result<(), LogError> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("atomic.db");
        let db = SqliteStore::open(&path).await?;
        let room = CommitteeId::new("lab").unwrap();
        let root = NewEvent::new(room.clone(), Kind::Note, Address::Committee, "test");
        let bindings = ["receipt", "slot"].map(|key| (key.to_owned(), serde_json::json!(1)));
        db.run(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER fail_bound BEFORE INSERT ON events
                WHEN (SELECT count(*) FROM registry WHERE key IN ('receipt','slot')) = 2
                BEGIN SELECT RAISE(ABORT, 'injected bound failure'); END;",
            )?;
            Ok(())
        })
        .await?;
        let error = db.append_bound(root.clone(), &bindings).await.unwrap_err();
        assert!(
            error.to_string().contains("injected bound failure"),
            "{error}"
        );
        db.close().await?;
        let db = SqliteStore::open(&path).await?;
        for (key, _) in &bindings {
            assert!(db.registry_value(key).await?.is_none());
        }
        assert_eq!(db.head(&room).await?, Seq::ZERO);
        assert!(db.get_by_id(&room, &root.id).await?.is_none());
        let stored = db.append_bound(root, &bindings).await?.unwrap();
        assert!(!stored.duplicate);
        assert_eq!(stored.event.seq, Seq(1));
        Ok(())
    }
}
