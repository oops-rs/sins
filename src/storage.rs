//! The committee log: one append-only table keyed by `(committee, seq)`,
//! plus the small side tables a restart needs — named cursors, outbound
//! mirror refs, and the latest bridge heartbeat per agent.
//!
//! [`LogStore`] is the seam. The server holds an `Arc<dyn LogStore>` and is the
//! only component that does; everything else reaches the log through
//! `Admin`. [`connect`] selects a store by URL. The `memory` feature
//! alone only accepts `memory:`. The `log` feature also enables SQLite.
//!
//! - [`MemoryStore`] (`memory:`): a mutex over vectors, for tests and dev mode.
//! - `SqliteStore` (`sqlite:<path>`): one embedded on-disk file, for a
//!   persistent log. Its search is a plain substring scan.
//!
//! Both pass the same conformance suite (`tests/conformance.rs`).
//!
//! # SQLite server ownership
//!
//! Each server claims an engine lease before
//! recovery. Its writers and live notifications belong to that server.
//! On disk the lease uses an advisory lock on `<file>.senate-engine.lock`.
//! Keep the database and this empty file together in a trusted directory.
//! Leave the lock file in place across restarts. The OS releases the lock
//! on close or process exit. Raw stores can still open the log concurrently
//! and their direct writes do not publish server notifications.
//!
//! # Logs written when senators were paths
//!
//! A log from before senators were flat names ([`flatten`]) is converted
//! once: the embedded store does it on open, as schema version 2, after
//! copying the file to `<file>.pre-flat-names` beside it (that copy is never
//! removed). A log that cannot be converted (a nested agent, one name under
//! two people) is refused and left as it was.
//!
//! # A database Senate did not make
//!
//! `SqliteStore::open` looks at what a file holds before writing anything.
//! One that was not created by Senate (a SQLite file with tables of its own,
//! at a schema version Senate does not know, or with an `events` table
//! without Senate's columns) is refused with [`LogError::ForeignDatabase`]
//! and left as it was.
//!
//! # Semantics every store keeps
//!
//! - **Sequence.** `seq` is per committee, starts at 1, and has no gaps: the
//!   n-th distinct event appended to a committee gets `Seq(n)`. Assignment is
//!   correct under concurrent appends to one committee, even though the server
//!   already serializes them through the committee's single writer.
//! - **Idempotence.** Appends are keyed on `(committee, id)`. Re-appending a
//!   stored id returns the stored event with `duplicate: true`, regardless of
//!   the new body, and never consumes a seq.
//! - **Storable events only.** An event whose `to`, `from` or `on_behalf_of`
//!   still holds `senator::<person>/*` ([`crate::NewEvent::is_resolved`]
//!   is false) is refused with [`LogError::Invalid`]; whoever accepts an event
//!   resolves the wildcard against the roster first.
//! - **Time.** `ts` is the store's clock at append, truncated to microseconds
//!   so an appended event compares equal to the same event read back.
//! - **Cursors** are overwrite, not monotonic: `set_cursor` stores exactly the
//!   seq given, so a consumer can rewind. An unset cursor reads as `None`.
//!   A cursor belongs to a [`CursorOwner`]: the full path of one agent, or the
//!   hub. Two agents of one person never share a cursor.
//! - **Epoch.** Minted once when the log is created (a [`MemoryStore`] at
//!   construction, a `SqliteStore` file on its first migration) and
//!   constant after that. It is a ULID string.
//! - **Mirror refs** are first-write-wins on `(committee, seq, platform,
//!   target)`: a second `put_mirror` for the same key is a no-op, so a retried
//!   post can never re-point a mirror, while one event may have several
//!   copies under different targets. When several copies claim the same
//!   platform message, [`LogStore::mirror_of_message`] returns the one with
//!   the lowest `(committee, seq, target)` — normally the thread root.
//! - **Queries.** [`LogStore::thread`], [`LogStore::bindings`] and
//!   [`LogStore::search`] return exactly what the scanning defaults of the
//!   same-named `Admin` methods return; stores answer them from
//!   an index instead of a scan.
//! - **Order.** Once a later write has answered, a write whose caller left or
//!   that failed is stored already or never will be. See [`LogStore`].
//! - **Heartbeats** keep only the latest per `(committee, agent)`, the agent
//!   by its full [`crate::SenatorName`].

mod error;
pub use crate::flatten;
#[cfg(feature = "log")]
mod foreign;
mod memory;
#[cfg(feature = "log")]
mod sqlite;
mod store;

pub use error::LogError;
pub use memory::MemoryStore;
#[cfg(feature = "log")]
pub use sqlite::{EngineLease, SqliteStore};
/// Scope of an atomic append with its receipt bindings. A custom store must
/// implement both the capability and the atomic commit before advertising it.
#[cfg(feature = "rpc")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptSupport {
    Unsupported,
    Session,
    Durable,
}

pub use store::{
    CursorOwner, HeartbeatRecord, Inspection, LogStore, MEMORY_URL, SQLITE_PREFIX, connect,
    inspect, now,
};

// Match the exact keys produced by formatting a u8. In particular, parsing
// alone would accept leading zeros or a plus sign.
fn registry_slot(key: &str, prefix: &str, limit: u8) -> Option<u8> {
    let suffix = key.strip_prefix(prefix)?;
    if suffix.starts_with('+') || (suffix.len() > 1 && suffix.starts_with('0')) {
        return None;
    }
    suffix.parse::<u8>().ok().filter(|&slot| slot < limit)
}
