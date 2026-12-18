//! Validate and upgrade an existing committee database.
use std::path::Path;

use rusqlite::{Connection, params};

use super::reserve;
use crate::storage::{LogError, foreign, store::mint_epoch};

/// One schema step: SQL, or the conversion of a log written when senators
/// were paths ([`crate::storage::flatten`]).
pub(super) enum Step {
    Sql(&'static str),
    FlatNames,
}

/// Migrations, in order. Index `n` takes the file from version `n` to `n + 1`.
pub(super) const MIGRATIONS: &[Step] = &[
    Step::Sql(include_str!("migrations/0001_init.sql")),
    Step::FlatNames,
    Step::Sql(include_str!("migrations/0003_registry.sql")),
    Step::Sql(include_str!("migrations/0004_webhook_receipts.sql")),
];

/// The suffix of the copy a file is saved to before its names are
/// converted: `log.db.pre-flat-names`.
const PRE_FLAT_NAMES: &str = "pre-flat-names";

pub(super) fn read_version(conn: &Connection) -> Result<i64, LogError> {
    match conn.query_row("PRAGMA user_version", [], |r| r.get(0)) {
        Err(rusqlite::Error::SqliteFailure(e, _))
            if e.code == rusqlite::ErrorCode::NotADatabase =>
        {
            Err(foreign::foreign("it is not a SQLite database"))
        }
        result => Ok(result?),
    }
}

/// Refuse a file that is not a Senate log, reading only: a file that is not
/// a SQLite database at all, one with tables of someone else's, or one at a
/// schema Senate does not know.
pub(super) fn refuse_foreign(conn: &Connection, version: i64) -> Result<(), LogError> {
    let inspected = (|| -> rusqlite::Result<(i64, Vec<String>, Option<Vec<String>>)> {
        let mut statement = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let tables = statement
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let events = if tables.iter().any(|t| t == "events") {
            let mut statement = conn.prepare("SELECT name FROM pragma_table_info('events')")?;
            Some(
                statement
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            )
        } else {
            None
        };
        Ok((version, tables, events))
    })();
    let (version, tables, events) = match inspected {
        Ok(found) => found,
        // Not a database at all: the header is not SQLite's.
        Err(rusqlite::Error::SqliteFailure(e, _))
            if e.code == rusqlite::ErrorCode::NotADatabase =>
        {
            return Err(foreign::foreign("it is not a SQLite database"));
        }
        Err(other) => return Err(other.into()),
    };
    match foreign::sqlite_refusal(version, &tables, events.as_deref(), MIGRATIONS.len()) {
        Some(detail) => Err(foreign::foreign(detail)),
        None => Ok(()),
    }
}

pub(super) fn migrate(conn: &mut Connection, file: Option<&Path>) -> Result<(), LogError> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    for (n, step) in MIGRATIONS
        .iter()
        .enumerate()
        .skip(usize::try_from(version).unwrap_or(0))
    {
        let version = i64::try_from(n + 1).unwrap_or(i64::MAX);
        match step {
            Step::Sql(sql) => {
                let tx = conn.transaction()?;
                tx.execute_batch(sql)?;
                tx.pragma_update(None, "user_version", version)?;
                tx.commit()?;
            }
            Step::FlatNames => flatten_names(conn, file, version)?,
        }
    }
    // The epoch is minted once, when the log is created.
    conn.execute(
        "INSERT OR IGNORE INTO log_meta (singleton, epoch) VALUES (1, ?1)",
        [mint_epoch()],
    )?;
    Ok(())
}

/// Schema step 2: convert a log written when senators were paths to flat
/// names ([`crate::storage::flatten`]), once. Everything is read and checked first;
/// a log that cannot be converted is refused with nothing changed. A log
/// with something to convert is copied beside the file before the one
/// transaction that rewrites it and records the version, so a crash leaves
/// either the original or the converted file, and the copy.
fn flatten_names(conn: &mut Connection, file: Option<&Path>, version: i64) -> Result<(), LogError> {
    use crate::storage::flatten::{Flattener, Place};
    let mut scan = Flattener::new();
    let events: Vec<(String, i64, String)> = {
        let mut stmt = conn.prepare("SELECT committee, seq, envelope FROM events")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    let mut parsed = Vec::with_capacity(events.len());
    for (committee, seq, envelope) in events {
        let value: serde_json::Value = serde_json::from_str(&envelope)
            .map_err(|e| LogError::Corrupt(format!("event envelope {committee} {seq}: {e}")))?;
        scan.see_envelope(
            &value,
            &Place::Event {
                committee: committee.clone(),
                seq,
            },
        );
        parsed.push((committee, seq, value));
    }
    let cursors: Vec<(String, String)> = {
        let mut stmt = conn.prepare("SELECT DISTINCT committee, owner FROM cursors")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    for (committee, owner) in &cursors {
        scan.see_address(
            owner,
            &Place::Cursor {
                committee: committee.clone(),
                owner: owner.clone(),
            },
        );
    }
    let beats: Vec<(String, String)> = {
        let mut stmt = conn.prepare("SELECT committee, agent FROM heartbeats")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    for (committee, agent) in &beats {
        scan.see_agent(
            agent,
            &Place::Heartbeat {
                committee: committee.clone(),
                agent: agent.clone(),
            },
        );
    }
    scan.check()?;
    if scan.has_paths()
        && let Some(file) = file
    {
        backup(conn, file)?;
    }
    let tx = conn.transaction()?;
    if scan.has_paths() {
        for (committee, seq, value) in &parsed {
            let converted = Flattener::envelope(value);
            if &converted == value {
                continue;
            }
            let from = converted
                .get("from")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned();
            tx.execute(
                "UPDATE events SET from_addr = ?1, envelope = ?2 WHERE committee = ?3 AND seq = ?4",
                params![from, converted.to_string(), committee, seq],
            )?;
        }
        for (committee, owner) in &cursors {
            let flat = Flattener::address(owner);
            if &flat != owner {
                tx.execute(
                    "UPDATE cursors SET owner = ?1 WHERE committee = ?2 AND owner = ?3",
                    params![flat, committee, owner],
                )?;
            }
        }
        for (committee, agent) in &beats {
            let flat = Flattener::agent(agent);
            if &flat != agent {
                tx.execute(
                    "UPDATE heartbeats SET agent = ?1 WHERE committee = ?2 AND agent = ?3",
                    params![flat, committee, agent],
                )?;
            }
        }
        tracing::info!(
            agents = ?scan.owners(),
            "converted the log to flat senator names"
        );
    }
    tx.pragma_update(None, "user_version", version)?;
    tx.commit()?;
    Ok(())
}

/// Copy the database at `file` to `<file>.pre-flat-names` (a free numbered
/// name when that exists), consistently, before it is converted. The copy
/// is never removed.
fn backup(conn: &Connection, file: &Path) -> Result<std::path::PathBuf, LogError> {
    let base = format!("{}.{PRE_FLAT_NAMES}", file.display());
    let mut target = std::path::PathBuf::from(&base);
    let mut n = 1;
    while !reserve(&target)? {
        target = std::path::PathBuf::from(format!("{base}.{n}"));
        n += 1;
    }
    let to = target.to_string_lossy().into_owned();
    conn.execute("VACUUM INTO ?1", [&to])?;
    tracing::info!(copy = %target.display(), "saved the log before converting its names");
    Ok(target)
}
