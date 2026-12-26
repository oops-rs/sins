//! The embedded on-disk store, for developer machines.
//!
//! A [`SqliteStore`] is one SQLite file (`sqlite:<path>` in
//! [`connect`](crate::storage::connect)), bundled with the crate so a developer needs
//! no database server. It keeps the whole stored [`Event`] as a JSON `envelope` next to the scalar columns
//! that are keyed or indexed.
//!
//! # Blocking calls
//!
//! SQLite's API blocks, so every call runs on tokio's blocking pool
//! ([`tokio::task::spawn_blocking`]) over one connection.
//!
//! Calls take effect one at a time, in the order in which they were made. A
//! call is made when its future is first polled. From then on it runs, even
//! when its caller goes away or stops polling, and no call waits for another
//! caller. Clones and the store of an [`EngineLease`] share this order;
//! opening the file again gives a store with an order of its own.
//!
//! Seq assignment happens in an `IMMEDIATE` transaction, so it stays gapless
//! and correct even when a second process opens the same file.
//!
//! # Search
//!
//! Search is a plain substring match, not an index: the committee's events
//! are scanned newest first and kept when every term of the query occurs in
//! the body, compared exactly as [`matches_terms`] does (case-insensitive,
//! any language). There are no near matches. A long scan is a series of
//! calls, so others get their turn in between.
//!
//! # Schema versions
//!
//! `PRAGMA user_version` counts the migrations applied; opening a file runs
//! the ones after it, in one transaction each.

mod operations;

use std::collections::{BTreeMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread::{self, Thread};
use std::time::Duration;
use std::{fs, io, path::Path};

use crate::api::Heartbeat;
use crate::hub::{matches_terms, search_terms};
use crate::{Appended, CommitteeId, Event, EventId, MirrorRef, NewEvent, SenatorName, Seq};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, SubsecRound, Utc};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use tokio::sync::OwnedMutexGuard;
use tokio::sync::oneshot::{self, error::TryRecvError};

use crate::storage::error::LogError;

use crate::storage::store::{CursorOwner, HeartbeatRecord, LogStore, check_storable, now};

mod migration;

use migration::{MIGRATIONS, migrate, read_version, refuse_foreign};

/// A [`LogStore`] over one SQLite file.
#[derive(Clone)]
pub struct SqliteStore {
    queue: Arc<Mutex<Queue>>,
    access: Access,
}

type Call = Box<dyn FnOnce(&mut Option<Connection>) + Send>;

/// The connection and the calls that wait for it.
struct Queue {
    /// `None` while a call runs. The inner value is `None` once the store is
    /// closed.
    idle: Option<Option<Connection>>,
    /// Oldest first. Each has a number of its own.
    calls: VecDeque<(u64, Call)>,
    next: u64,
    /// Parked threads by the number of the call whose answer they wait for.
    waiting: BTreeMap<u64, Thread>,
}

#[derive(Clone)]
enum Access {
    // Clones share a slot, including for a private :memory: connection.
    Raw(Arc<tokio::sync::Mutex<Option<SqliteFile>>>),
    Engine(Weak<EngineLock>),
}

struct EngineLock {
    _file: Option<fs::File>,
    _slot: OwnedMutexGuard<Option<SqliteFile>>,
    // Drop last so a waiter can immediately claim both locks.
    _released: oneshot::Sender<()>,
}

#[cfg(unix)]
impl Drop for EngineLock {
    fn drop(&mut self) {
        // A concurrent spawn can retain a duplicate until exec. Release
        // flock on the final engine pin, before notifying the next owner.
        if let Some(file) = &self._file {
            let _ = file.unlock();
        }
    }
}

/// Exclusive server ownership. Dropping the lease retires the engine's
/// handles without closing the embedding's original store.
pub struct EngineLease {
    store: Arc<SqliteStore>,
    owner: Arc<EngineLock>,
    released: oneshot::Receiver<()>,
}

impl EngineLease {
    /// A handle valid only while this server owns the database.
    pub fn store(&self) -> Arc<dyn LogStore> {
        self.store.clone()
    }

    /// Also wait for SQLite work whose async caller was cancelled.
    pub async fn release(self) {
        drop(self.owner);
        let _ = self.released.await;
    }
}

fn engine_busy() -> LogError {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "SQLite log already owned by another Senate server",
    )
    .into()
}

// SQLite derives Unix sidecar permissions from the database. Reserve
// the name privately before SQLite writes anything, including backups.
fn reserve(path: &Path) -> std::io::Result<bool> {
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    match options.write(true).create_new(true).open(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error),
    }
}

/// A sidecar in a state that ends by itself while another connection opens or
/// closes the database. [`settled`] starts the check again for this one only.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Moving(&'static str);

fn moving(what: &'static str) -> io::Error {
    io::Error::other(Moving(what))
}

/// Run a check of the files again while it finds a sidecar [`Moving`]. One
/// that stays that way is refused with the same error, after 45 ms of pauses.
fn settled<T>(mut check: impl FnMut(bool) -> Result<T, LogError>) -> Result<T, LogError> {
    const ATTEMPTS: u64 = 10;
    for attempt in 1..ATTEMPTS {
        match check(attempt > 1) {
            Err(LogError::Io(e)) if e.get_ref().is_some_and(|e| e.is::<Moving>()) => {
                thread::sleep(Duration::from_millis(attempt));
            }
            result => return result,
        }
    }
    check(true)
}

// SQLite owns process-wide POSIX locks on the database and shared memory.
// Even closing an unrelated descriptor for either inode loses those locks.
// Inspect and tighten by path only, including when another store is live.
#[cfg(unix)]
#[allow(unsafe_code)]
fn validate_owner(meta: &fs::Metadata, sidecar: bool) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    // SAFETY: geteuid has no preconditions.
    if meta.uid() != unsafe { libc::geteuid() } {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "SQLite file has a different owner",
        ));
    }
    match meta.nlink() {
        1 => Ok(()),
        // The last connection to close is just deleting it.
        0 if sidecar => Err(moving("expected one link to SQLite file")),
        _ => Err(io::Error::other("expected one link to SQLite file")),
    }
}

fn checked_metadata(path: &Path, sidecar: bool) -> io::Result<fs::Metadata> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular SQLite file",
        ));
    }
    #[cfg(unix)]
    validate_owner(&meta, sidecar)?;
    #[cfg(not(unix))]
    let _ = sidecar;
    Ok(meta)
}

struct SqliteFile {
    path: std::path::PathBuf,
    before: Option<fs::Metadata>,
    /// `-wal` or `-shm`: SQLite deletes it on the last close.
    sidecar: bool,
}

fn check_files(path: &Path) -> io::Result<Vec<SqliteFile>> {
    let mut files = Vec::new();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let path = std::path::PathBuf::from(name);
        let sidecar = !suffix.is_empty();
        let before = match checked_metadata(&path, sidecar) {
            Ok(meta) => Some(meta),
            Err(e) if sidecar && e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        files.push(SqliteFile {
            path,
            before,
            sidecar,
        });
    }
    Ok(files)
}

#[cfg(unix)]
fn identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

impl SqliteFile {
    // Never open the primary or SHM for locking. Keep the empty lock file
    // between runs: unlinking it would let two owners lock different inodes.
    fn lock_engine(&self) -> Result<fs::File, LogError> {
        self.verify()?;
        let mut name = self.path.as_os_str().to_owned();
        name.push(".senate-engine.lock");
        let path = Path::new(&name);
        reserve(path)?;
        let before = checked_metadata(path, false)?;
        if before.len() != 0 {
            return Err(io::Error::other("expected empty SQLite engine lock file").into());
        }
        let mut options = fs::OpenOptions::new();
        options.write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            Self::require_private(Some(&before))?;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(engine_busy()),
            Err(fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        #[cfg(unix)]
        if identity(&before) != identity(&file.metadata()?)
            || identity(&before) != identity(&checked_metadata(path, false)?)
        {
            return Err(io::Error::other("SQLite engine lock file replaced").into());
        }
        self.verify()?;
        Ok(file)
    }

    fn same_file(&self, other: &Self) -> bool {
        #[cfg(unix)]
        let same = self.before.as_ref().map(identity) == other.before.as_ref().map(identity);
        #[cfg(not(unix))]
        let same = self.before.is_some() == other.before.is_some();
        same
    }

    fn verify(&self) -> io::Result<Option<fs::Metadata>> {
        const REPLACED: &str = "SQLite file replaced during open";
        let meta = match checked_metadata(&self.path, self.sidecar) {
            Ok(meta) => Some(meta),
            Err(e) if self.sidecar && e.kind() == io::ErrorKind::NotFound => {
                if self.before.is_some() {
                    return Err(moving(REPLACED));
                }
                None
            }
            Err(e) => return Err(e),
        };
        #[cfg(unix)]
        if self.before.as_ref().map(identity) != meta.as_ref().map(identity) {
            return Err(if self.sidecar {
                moving(REPLACED)
            } else {
                io::Error::other(REPLACED)
            });
        }
        Ok(meta)
    }

    #[cfg(unix)]
    fn require_private(meta: Option<&fs::Metadata>) -> io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        if meta.is_some_and(|m| m.mode() & 0o777 != 0o600) {
            return Err(io::Error::other("expected private SQLite sidecar"));
        }
        Ok(())
    }

    fn tighten(&self) -> io::Result<()> {
        let Some(meta) = self.verify()? else {
            return Ok(());
        };
        #[cfg(not(unix))]
        let _ = meta;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.mode() & 0o077 != 0 {
                chmod_private(&self.path)?;
                let after = checked_metadata(&self.path, self.sidecar)?;
                if identity(&after) != identity(&meta) || after.mode() & 0o777 != 0o600 {
                    return Err(io::Error::other(
                        "SQLite file changed during permission repair",
                    ));
                }
            }
        }
        #[cfg(not(unix))]
        let _ = meta;
        Ok(())
    }
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn chmod_private(path: &Path) -> io::Result<()> {
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    {
        use std::os::unix::ffi::OsStrExt;
        let name = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: name is a live, NUL-terminated path throughout the call.
        let result = unsafe {
            libc::fchmodat(
                libc::AT_FDCWD,
                name.as_ptr(),
                0o600,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )))]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }
}

// SQLite can silently discard a malformed WAL during recovery. For a
// nonempty WAL that appeared since preflight, verify the header *before*
// handing it to SQLite. Never open an extra descriptor for the primary
// or SHM: those files carry the process-wide POSIX locks.
#[cfg(unix)]
fn verify_new_wal(file: &SqliteFile, expected: &fs::Metadata) -> io::Result<()> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    let mut wal = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&file.path)
    {
        Ok(wal) => wal,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let meta = wal.metadata()?;
    validate_owner(&meta, true)?;
    if !meta.is_file() || identity(&meta) != identity(expected) {
        return Err(moving("SQLite WAL changed before inspection"));
    }
    SqliteFile::require_private(Some(&meta))?;
    // SQLite WAL format, walIndexRecover and walChecksumBytes. The low
    // magic bit selects the word order for the checksum of the first 24 bytes.
    let mut bytes = [0u8; 32];
    wal.read_exact(&mut bytes)?;
    let word = |i: usize| [bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]];
    let be = |i| u32::from_be_bytes(word(i));
    let magic = be(0);
    let page = be(8);
    let native = |i| {
        if magic & 1 == 0 {
            u32::from_le_bytes(word(i))
        } else {
            be(i)
        }
    };
    let (mut a, mut b) = (0u32, 0u32);
    for offset in [0, 8, 16] {
        a = a.wrapping_add(native(offset)).wrapping_add(b);
        b = b.wrapping_add(native(offset + 4)).wrapping_add(a);
    }
    if magic & !1 != 0x377f_0682
        || be(4) != 3_007_000
        || !(512..=65536).contains(&page)
        || !page.is_power_of_two()
        || (a, b) != (be(24), be(28))
    {
        return Err(io::Error::other("invalid new SQLite WAL header"));
    }
    Ok(())
}

// The last SQLite client may checkpoint and unlink both sidecars until
// our first read takes a shared lock. Keep the original primary throughout.
// Paths must live in a trusted directory. Metadata cannot authenticate a
// same-uid writer replacing private files before SQLite acquires its lock.
fn recognize(
    file: &Path,
    original: &[SqliteFile],
) -> Result<(Connection, Vec<SqliteFile>), LogError> {
    // No URI interpretation or permission to recreate a removed database.
    let conn = Connection::open_with_flags(
        file,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(5))?;
    original[0].verify()?;
    #[cfg(unix)]
    {
        // Last-close removes sidecars. It cannot install a different file.
        // Refuse a visible substitution *before* SQLite can resize or unlink
        // it. Another opener may create a private WAL pair where none
        // existed (or a still-empty file while assembling that pair).
        let current = check_files(file)?;
        let pair = current[1..].iter().all(|f| f.before.is_some());
        // The bundled SQLite uses a 32-byte WAL header and 32 KiB
        // wal-index regions. Reject impossible new files without opening
        // extra descriptors (closing one would release POSIX locks).
        const WAL_HEADER: u64 = 32;
        const SHM_REGION: u64 = 32 * 1024;
        for ((old, now), minimum) in original[1..]
            .iter()
            .zip(&current[1..])
            .zip([WAL_HEADER, SHM_REGION])
        {
            if !old.same_file(now)
                && let Some(meta) = &now.before
            {
                if old.before.is_some() || (meta.len() != 0 && (!pair || meta.len() < minimum)) {
                    return Err(moving("unexpected SQLite sidecar before first read").into());
                }
                SqliteFile::require_private(Some(meta))?;
                if minimum == WAL_HEADER && meta.len() != 0 {
                    verify_new_wal(now, meta)?;
                }
            }
        }
    }
    let version = read_version(&conn)?;
    let pinned = check_files(file)?;
    refuse_foreign(&conn, version)?;
    original[0].verify()?;
    #[cfg(unix)]
    if !original[0].same_file(&pinned[0]) {
        return Err(io::Error::other("SQLite file replaced during open").into());
    }
    for sidecar in &pinned[1..] {
        sidecar.verify()?;
    }
    #[cfg(unix)]
    if original[1..]
        .iter()
        .zip(&pinned[1..])
        .any(|(old, new)| !old.same_file(new))
    {
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if mode != "wal" || pinned[1..].iter().any(|f| f.before.is_none()) {
            return Err(moving("unexpected SQLite sidecar change").into());
        }
    }
    Ok((conn, pinned))
}

fn open_reserved(file: &Path, original: &[SqliteFile]) -> Result<Connection, LogError> {
    let (conn, pinned) = recognize(file, original)?;
    #[cfg(unix)]
    let conn = {
        use std::os::unix::fs::MetadataExt;
        let primary = original[0].before.as_ref().expect("primary is required");
        // SQLite can regenerate either sidecar with the old primary's
        // permissions, including SHM during WAL-only recovery. Never chmod these newly observed files. Close
        // the recognition handle so SQLite can remove them, then
        // require private files on the operational connection.
        let (conn, pinned) = if primary.mode() & 0o077 != 0
            && original[1..].iter().zip(&pinned[1..]).any(|(old, new)| {
                !old.same_file(new)
                    && new
                        .before
                        .as_ref()
                        .is_some_and(|m| m.mode() & 0o777 == primary.mode() & 0o777)
            }) {
            original[0].tighten()?;
            drop(conn);
            original[0].verify()?;
            recognize(file, original)?
        } else {
            (conn, pinned)
        };
        for (old, new) in original[1..].iter().zip(&pinned[1..]) {
            if old.same_file(new) {
                new.tighten()?;
            } else {
                SqliteFile::require_private(new.verify()?.as_ref())?;
            }
        }
        conn
    };
    #[cfg(not(unix))]
    let _ = pinned;
    original[0].tighten()?;
    Ok(conn)
}

/// The files as they are before SQLite touches any of them.
fn preflight(file: &Path) -> Result<Vec<SqliteFile>, LogError> {
    settled(|_| Ok(check_files(file)?))
}

/// [`open_reserved`], again while a sidecar is [`Moving`]. The primary stays
/// the one in `original`. A sidecar that is no longer the one in `original`
/// counts as new from then on, so it must pass what [`recognize`] asks of a
/// new one: starting again never makes a substituted file a known one.
fn open_settled(file: &Path, original: &mut [SqliteFile]) -> Result<Connection, LogError> {
    settled(|again| {
        if again {
            original[0].verify()?;
            let current = check_files(file)?;
            for (old, now) in original[1..].iter_mut().zip(&current[1..]) {
                if !old.same_file(now) {
                    old.before = None;
                }
            }
        }
        open_reserved(file, original)
    })
}

impl SqliteStore {
    /// Open (creating it when missing) the database at `path` and apply the
    /// embedded migrations. `":memory:"` gives a private in-memory database.
    ///
    /// A file at schema version 1 (written when senators were paths) is
    /// converted to flat names once, in one transaction, after a copy of it
    /// is written beside it (`<file>.pre-flat-names`, never removed). One
    /// that cannot be converted is refused, unchanged
    /// ([`LogError::Flatten`]).
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, LogError> {
        Self::open_inner(path.as_ref(), false).await
    }

    /// Require an existing, current database on the recovery path.
    #[cfg(feature = "memory")]
    pub(crate) async fn recover(path: &Path) -> Result<Self, LogError> {
        if path.as_os_str() == ":memory:" {
            return Err(LogError::Invalid(
                "recovery needs an existing SQLite file".into(),
            ));
        }
        Self::open_inner(path, true).await
    }

    /// Hold the same exclusive lock as a running writer for the whole upgrade.
    #[cfg(feature = "memory")]
    pub(crate) async fn upgrade(path: &Path) -> Result<(), LogError> {
        let file = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut original = preflight(&file)?;
            let _owner = original[0].lock_engine()?;
            let mut conn = open_settled(&file, &mut original)?;
            migrate(&mut conn, Some(&file))
        })
        .await
        .map_err(task_failed)?
    }

    async fn open_inner(path: &Path, existing: bool) -> Result<Self, LogError> {
        let file = (path.as_os_str() != ":memory:").then(|| path.to_path_buf());
        tokio::task::spawn_blocking(move || {
            let mut primary = None;
            let mut conn = if let Some(file) = &file {
                if !existing {
                    reserve(file)?;
                }
                let mut files = preflight(file)?;
                let conn = open_settled(file, &mut files)?;
                let mut db = files.remove(0);
                db.path = std::path::absolute(&db.path)?;
                primary = Some(db);
                conn
            } else {
                let conn = Connection::open_in_memory()?;
                conn.busy_timeout(Duration::from_secs(5))?;
                conn
            };
            if existing && read_version(&conn)? != MIGRATIONS.len() as i64 {
                return Err(LogError::Invalid(
                    "upgrade this log explicitly before recovery".into(),
                ));
            }
            // Journal mode answers with a row, so it is read, not executed.
            let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
            conn.pragma_update(None, "synchronous", "NORMAL")?;
            if !existing {
                migrate(&mut conn, file.as_deref())?;
            }
            Ok(Self {
                queue: Arc::new(Mutex::new(Queue {
                    idle: Some(Some(conn)),
                    calls: VecDeque::new(),
                    next: 0,
                    waiting: BTreeMap::new(),
                })),
                access: Access::Raw(Arc::new(tokio::sync::Mutex::new(primary))),
            })
        })
        .await
        .map_err(task_failed)?
    }

    /// What the file at `path` is, reading only ([`crate::storage::inspect`]).
    pub(crate) async fn inspect_path(path: &Path) -> Result<crate::storage::Inspection, LogError> {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<crate::storage::Inspection, LogError> {
            match preflight(&path) {
                Err(LogError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok(crate::storage::Inspection::Missing);
                }
                result => result?,
            };
            let conn = Connection::open_with_flags(
                &path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            conn.busy_timeout(Duration::from_secs(5))?;
            let version = read_version(&conn)?;
            refuse_foreign(&conn, version)?;
            let epoch = conn
                .query_row("SELECT epoch FROM log_meta", [], |r| r.get::<_, String>(0))
                .optional()
                .ok()
                .flatten();
            Ok(crate::storage::Inspection::Log {
                epoch,
                pending: usize::try_from(version).unwrap_or(0) < MIGRATIONS.len(),
            })
        })
        .await
        .map_err(task_failed)?
    }

    /// Run `f` with the connection when its turn comes.
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, LogError> + Send + 'static,
    ) -> Result<T, LogError> {
        let access = self.access.clone();
        self.enqueue(move |conn| {
            // Pin ownership only while the call runs. A cancelled call may
            // finish, but a queued call cannot inherit its pin.
            let _owner = match access {
                Access::Raw(_) => None,
                Access::Engine(owner) => Some(
                    owner
                        .upgrade()
                        .ok_or_else(|| LogError::Invalid("SQLite engine stopped".into()))?,
                ),
            };
            f(conn
                .as_mut()
                .ok_or_else(|| LogError::Invalid("SQLite store closed".into()))?)
        })
        .await
    }

    /// Put `f` at the end of the queue, then work through the queue on the
    /// blocking pool until `f` has run.
    ///
    /// The place in the queue belongs to the call, not to its caller or to
    /// its task. A lock handed from caller to caller would stop every call
    /// once it reaches a future that nobody polls. A task may start late, or
    /// never when its runtime shuts down; the next call then runs `f` first.
    async fn enqueue<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Option<Connection>) -> Result<T, LogError> + Send + 'static,
    ) -> Result<T, LogError> {
        let (answer, mut answered) = oneshot::channel();
        let shared = self.queue.clone();
        let own = {
            let mut queue = shared.lock().unwrap_or_else(PoisonError::into_inner);
            let own = queue.next;
            queue.next += 1;
            let call: Call = Box::new(move |conn| {
                let _ = answer.send(f(conn));
            });
            queue.calls.push_back((own, call));
            own
        };
        tokio::task::spawn_blocking(move || {
            let lock = || shared.lock().unwrap_or_else(PoisonError::into_inner);
            let mut queue = lock();
            let result = loop {
                match answered.try_recv() {
                    Ok(result) => break result,
                    Err(TryRecvError::Closed) => {
                        break Err(LogError::Task("SQLite call panicked".into()));
                    }
                    Err(TryRecvError::Empty) => {}
                }
                // The connection and the next call are taken in one step, so
                // that no later call can overtake.
                if let Some(mut conn) = queue.idle.take() {
                    let next = queue.calls.pop_front();
                    // Others can take their answers while this call runs.
                    drop(queue);
                    let ran = next.map(|(number, call)| {
                        // This may be another caller's. Its panic drops its
                        // answer, which tells that caller, and must not end
                        // this task.
                        let _ = catch_unwind(AssertUnwindSafe(|| call(&mut conn)));
                        number
                    });
                    queue = lock();
                    queue.idle = Some(conn);
                    if let Some(thread) = ran.and_then(|number| queue.waiting.remove(&number)) {
                        thread.unpark();
                    }
                } else {
                    queue.waiting.insert(own, thread::current());
                    drop(queue);
                    thread::park();
                    queue = lock();
                    queue.waiting.remove(&own);
                }
            };
            // Leave the rest to one waiting thread. Waking them all for each
            // call would cost more than the calls.
            if queue.idle.is_some()
                && let Some((_, thread)) = queue.waiting.pop_first()
            {
                thread.unpark();
            }
            result
        })
        .await
        .map_err(task_failed)?
    }
}

fn task_failed(error: tokio::task::JoinError) -> LogError {
    LogError::Task(error.to_string())
}

fn seq_to_db(seq: Seq) -> Result<i64, LogError> {
    i64::try_from(seq.0).map_err(|_| LogError::Invalid(format!("seq {seq} exceeds i64::MAX")))
}

fn seq_from_db(value: i64) -> Result<Seq, LogError> {
    u64::try_from(value)
        .map(Seq)
        .map_err(|_| LogError::Corrupt(format!("negative seq {value}")))
}

fn limit_to_db(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

fn decode_event(envelope: &str) -> Result<Event, LogError> {
    serde_json::from_str(envelope).map_err(|e| LogError::Corrupt(format!("event envelope: {e}")))
}

fn decode_committee(value: String) -> Result<CommitteeId, LogError> {
    CommitteeId::new(value).map_err(|e| LogError::Corrupt(e.to_string()))
}

fn time_to_db(at: DateTime<Utc>) -> String {
    at.trunc_subsecs(6)
        .to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn time_from_db(value: &str) -> Result<DateTime<Utc>, LogError> {
    DateTime::parse_from_rfc3339(value)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| LogError::Corrupt(format!("timestamp {value:?}: {e}")))
}

fn events(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
) -> Result<Vec<Event>, LogError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query_map(args, |r| r.get::<_, String>(0))?;
    rows.map(|envelope| decode_event(&envelope?)).collect()
}

fn stored_by_id(conn: &Connection, committee: &str, id: &str) -> Result<Option<Event>, LogError> {
    let envelope: Option<String> = conn
        .prepare_cached("SELECT envelope FROM events WHERE committee = ?1 AND id = ?2")?
        .query_row([committee, id], |r| r.get(0))
        .optional()?;
    envelope.as_deref().map(decode_event).transpose()
}

fn decode_mirror(row: &Row<'_>) -> Result<MirrorRef, LogError> {
    Ok(MirrorRef {
        committee: decode_committee(row.get("committee")?)?,
        seq: seq_from_db(row.get("seq")?)?,
        platform: row.get("platform")?,
        target: row.get("target")?,
        message_ref: row.get("message_ref")?,
        thread_ref: row.get("thread_ref")?,
    })
}

#[cfg(all(test, unix))]
mod file_tests;
