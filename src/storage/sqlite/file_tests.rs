use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

#[tokio::test]
async fn engine_handoff_drains_cancelled_work_but_rejects_queued_work() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let raw = SqliteStore::open(&path).await?;
    let peer = SqliteStore::open(&path).await?;
    let lease = raw.acquire_engine().await?.unwrap();
    // Model a concurrent fork holding the same open file description
    // until exec. Closing only the parent's descriptor leaves flock held.
    #[cfg(unix)]
    let _inherited = lease.owner._file.as_ref().unwrap().try_clone()?;
    let scoped = lease.store.clone();
    let worker = scoped.clone();
    let (entered, running) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        worker
            .run(move |conn| {
                entered.send(()).unwrap();
                paused.recv().unwrap();
                conn.execute_batch("SELECT 1")?;
                Ok(())
            })
            .await
    });
    running.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let mut queued = std::pin::pin!(scoped.put_registry("stale", Some(true.into())));
    let mut releasing = std::pin::pin!(lease.release());
    tokio::select! {
        biased;
        result = &mut queued => panic!("ran while the connection was busy: {result:?}"),
        () = &mut releasing => panic!("released the file while SQLite work was active"),
        () = std::future::ready(()) => {}
    }
    assert!(matches!(
        peer.acquire_engine().await,
        Err(LogError::Io(e)) if e.kind() == io::ErrorKind::WouldBlock
    ));
    resume.send(()).unwrap();
    releasing.await;
    let _next = peer.acquire_engine().await?.unwrap();
    assert!(queued.await.is_err());
    assert!(scoped.close().await.is_err());
    assert_eq!(raw.registry_value("stale").await?, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_drains_cancelled_work_and_retires_retained_handles() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let store = Arc::new(SqliteStore::open(&path).await?);
    let epoch = store.epoch().await?;
    let retained = store.clone();
    let worker = store.clone();
    let (entered, running) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        worker
            .run(move |conn| {
                entered.send(()).unwrap();
                resume.recv().unwrap();
                conn.execute_batch("SELECT 1")?;
                Ok(())
            })
            .await
    });
    running.recv().unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The cancelled caller is gone but its blocking work still owns
    // the mutex. Start closing before letting that operation finish.
    let mut closing = std::pin::pin!(store.close());
    tokio::select! {
        biased;
        result = &mut closing => panic!("closed while SQLite work was active: {result:?}"),
        () = std::future::ready(()) => {}
    }
    release.send(()).unwrap();
    closing.await?;
    assert!(retained.epoch().await.is_err());
    retained.close().await?;
    assert!(!dir.path().join("log-wal").exists());
    assert!(!dir.path().join("log-shm").exists());
    let reopened = SqliteStore::open(&path).await?;
    assert_eq!(reopened.epoch().await?, epoch);
    Ok(())
}

#[tokio::test]
async fn rejects_redirected_database_and_sidecars() -> Result<(), LogError> {
    for name in ["log", "log-wal", "log-shm"] {
        let dir = tempfile::tempdir()?;
        let target = dir.path().join("outside");
        fs::write(&target, b"untouched")?;
        let path = dir.path().join("log");
        if name != "log" {
            reserve(&path)?;
        }
        symlink(&target, dir.path().join(name))?;
        assert!(matches!(
            SqliteStore::open(&path).await,
            Err(LogError::Io(_))
        ));
        assert!(matches!(
            SqliteStore::inspect_path(&path).await,
            Err(LogError::Io(_))
        ));
        assert_eq!(fs::read(&target)?, b"untouched");
    }
    Ok(())
}

#[test]
fn a_replaced_inode_is_rejected_before_chmod() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    reserve(&path)?;
    let files = check_files(&path)?;
    fs::rename(&path, dir.path().join("original"))?;
    reserve(&path)?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
    assert!(files.iter().try_for_each(SqliteFile::tighten).is_err());
    assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o644);
    Ok(())
}

#[tokio::test]
async fn recovery_preserves_commits_and_cursors_while_another_writer_is_busy()
-> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let store = SqliteStore::open(&path).await?;
    let epoch = store.epoch().await?;
    let committee = CommitteeId::new("demo").unwrap();
    let actor: SenatorName = "demo".parse().unwrap();
    let owner = CursorOwner::from(actor.clone());
    let reader = Connection::open(&path)?;
    reader.execute_batch("BEGIN; SELECT * FROM events")?;
    let event = store
        .append(NewEvent::new(
            committee.clone(),
            crate::Kind::Note,
            crate::Address::Senator(actor),
            "committed",
        ))
        .await?
        .event;
    store
        .set_cursor(&committee, &owner, "seen", event.seq)
        .await?;
    let writer = Connection::open(&path)?;
    writer.execute_batch("BEGIN IMMEDIATE; DELETE FROM events")?;

    // The writer is parked. Capture the committed database and WAL
    // without a checkpoint or an SHM file, as after an interrupted run.
    let recovered = dir.path().join("recovered");
    fs::copy(&path, &recovered)?;
    fs::copy(dir.path().join("log-wal"), dir.path().join("recovered-wal"))?;
    for file in [&recovered, &dir.path().join("recovered-wal")] {
        fs::set_permissions(file, fs::Permissions::from_mode(0o644))?;
    }
    let mut busy = open_reserved(&path, &check_files(&path)?)?;
    busy.busy_timeout(Duration::ZERO)?;
    assert!(matches!(migrate(&mut busy, Some(&path)),
        Err(LogError::Sqlite(rusqlite::Error::SqliteFailure(e, _)))
            if e.code == rusqlite::ErrorCode::DatabaseBusy));
    drop(busy);
    writer.execute_batch("ROLLBACK")?;
    reader.execute_batch("COMMIT")?;
    drop((reader, writer));
    store.close().await?;

    for db in [path, recovered] {
        let reopened = SqliteStore::open(&db).await?;
        assert_eq!(reopened.epoch().await?, epoch);
        assert_eq!(
            reopened.get(&committee, event.seq).await?.as_ref(),
            Some(&event)
        );
        assert_eq!(
            reopened.cursor(&committee, &owner, "seen").await?,
            Some(event.seq)
        );
        reopened.close().await?;
        assert_eq!(fs::metadata(db)?.permissions().mode() & 0o777, 0o600);
    }
    Ok(())
}

#[tokio::test]
async fn last_close_between_snapshot_and_read_recreates_private_wal() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let first = SqliteStore::open(&path).await?;
    assert!(!reserve(&path)?);
    let original = check_files(&path)?;
    assert!(original[1..].iter().all(|f| f.before.is_some()));
    drop(first);
    assert!(check_files(&path)?[1..].iter().all(|f| f.before.is_none()));

    let second = open_reserved(&path, &original)?;
    second.execute_batch("SELECT * FROM log_meta")?;
    original[0].verify()?;
    for sidecar in &check_files(&path)?[1..] {
        // Filesystems may reuse an inode immediately after unlink.
        assert_eq!(
            sidecar.before.as_ref().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    Ok(())
}

// The last connection deletes both sidecars as it closes, and the next one
// makes new ones. Neither is a reason to refuse the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opens_while_another_store_closes() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    SqliteStore::open(&path).await?.close().await?;
    let tasks: Vec<_> = (0..2)
        .map(|_| {
            let path = path.clone();
            tokio::spawn(async move {
                let mut refused = Vec::new();
                for _ in 0..400 {
                    match SqliteStore::open(&path).await {
                        Ok(store) => store.close().await.unwrap(),
                        Err(e) => refused.push(e.to_string()),
                    }
                    let found = SqliteStore::inspect_path(&path).await;
                    refused.extend(found.err().map(|e| e.to_string()));
                }
                refused
            })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), Vec::<String>::new());
    }
    Ok(())
}

#[tokio::test]
async fn legacy_last_close_preserves_epoch_and_private_sidecars() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let first = SqliteStore::open(&path).await?;
    let epoch = first.epoch().await?;
    for file in check_files(&path)? {
        fs::set_permissions(file.path, fs::Permissions::from_mode(0o644))?;
    }
    let original = check_files(&path)?;
    first.close().await?;
    let second = open_reserved(&path, &original)?;
    assert_eq!(
        second.query_row("SELECT epoch FROM log_meta", [], |row| row
            .get::<_, String>(0))?,
        epoch
    );
    for file in check_files(&path)? {
        assert_eq!(file.before.unwrap().permissions().mode() & 0o777, 0o600);
    }
    Ok(())
}

#[test]
fn reserved_database_is_never_recreated_or_redirected() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    reserve(&path)?;
    let mut original = check_files(&path)?;
    fs::rename(&path, dir.path().join("moved"))?;
    assert!(open_settled(&path, &mut original).is_err());
    assert!(!path.try_exists()?);
    reserve(&path)?;
    assert!(matches!(
        open_settled(&path, &mut original),
        Err(LogError::Io(_))
    ));
    Ok(())
}

#[test]
fn refuses_hard_links_before_sqlite_opens_files() -> io::Result<()> {
    for name in ["log", "log-wal", "log-shm"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("log");
        if name != "log" {
            reserve(&path)?;
        }
        let target = dir.path().join("outside");
        fs::write(&target, b"outside")?;
        fs::hard_link(&target, dir.path().join(name))?;
        assert!(check_files(&path).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn never_repairs_new_or_substituted_sidecars() -> Result<(), LogError> {
    for name in ["log-wal", "log-shm"] {
        for (existed, mode) in [(false, 0o600), (true, 0o600), (false, 0o644), (true, 0o644)] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("log");
            drop(SqliteStore::open(&path).await?);
            let sidecar = dir.path().join(name);
            if existed {
                reserve(&sidecar)?;
            }
            let mut original = check_files(&path)?;
            if existed {
                fs::rename(&sidecar, dir.path().join("old"))?;
            }
            fs::write(&sidecar, b"unrelated")?;
            fs::set_permissions(&sidecar, fs::Permissions::from_mode(mode))?;
            assert!(matches!(
                open_settled(&path, &mut original),
                Err(LogError::Io(_))
            ));
            assert_eq!(fs::read(&sidecar)?, b"unrelated");
            assert_eq!(fs::metadata(&sidecar)?.permissions().mode() & 0o777, mode);
        }
    }
    Ok(())
}

#[tokio::test]
async fn distinguish_new_peer_sidecars_from_invalid_private_files() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    SqliteStore::open(&path).await?.close().await?;
    let original = check_files(&path)?;
    let peer = SqliteStore::open(&path).await?;
    peer.put_registry("peer", Some(serde_json::json!(1)))
        .await?;
    let concurrent = open_reserved(&path, &original)?;
    peer.close().await?;
    drop(concurrent);
    for (wal, shm) in [(9, 9), (9, 32768), (32, 9), (32, 32768)] {
        let mut original = check_files(&path)?;
        let files = [
            (dir.path().join("log-wal"), wal),
            (dir.path().join("log-shm"), shm),
        ];
        for (file, size) in &files {
            assert!(reserve(file)?);
            fs::write(file, vec![b'x'; *size])?;
        }
        assert!(matches!(
            open_settled(&path, &mut original),
            Err(LogError::Io(_))
        ));
        for (file, size) in files {
            assert_eq!(fs::read(&file)?, vec![b'x'; size]);
            assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
            fs::remove_file(file)?;
        }
    }
    Ok(())
}

// Starting the check again does not turn a substituted pair into a known one.
#[tokio::test]
async fn a_replaced_pair_must_be_the_one_of_another_connection() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let sidecars = ["log-wal", "log-shm"].map(|name| dir.path().join(name));
    // A filesystem may give a new file the inode of one just deleted.
    let occupy =
        |name: &str| (0..4).try_for_each(|n| fs::write(dir.path().join(format!("{name}{n}")), b""));
    let first = SqliteStore::open(&path).await?;
    let mut original = check_files(&path)?;
    first.close().await?;
    occupy("a")?;
    let peer = SqliteStore::open(&path).await?;
    peer.put_registry("peer", Some(serde_json::json!(1)))
        .await?;
    assert!(matches!(
        open_reserved(&path, &original),
        Err(LogError::Io(_))
    ));
    drop(open_settled(&path, &mut original)?);
    let mut original = check_files(&path)?;
    peer.close().await?;
    occupy("b")?;

    let garbage = vec![b'x'; 32768];
    for file in &sidecars {
        assert!(reserve(file)?);
        fs::write(file, &garbage)?;
    }
    let refused = open_settled(&path, &mut original).unwrap_err();
    assert!(matches!(refused, LogError::Io(_)), "{refused}");
    for file in &sidecars {
        assert_eq!(fs::read(file)?, garbage);
    }
    Ok(())
}

#[test]
fn private_pair_needs_an_actual_wal() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    reserve(&path)?;
    let mut original = check_files(&path)?;
    for name in ["log-wal", "log-shm"] {
        reserve(&dir.path().join(name))?;
    }
    assert!(matches!(
        open_settled(&path, &mut original),
        Err(LogError::Io(_))
    ));
    Ok(())
}

#[tokio::test]
async fn pinned_sidecars_must_keep_their_identity() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let first = SqliteStore::open(&path).await?;
    let original = check_files(&path)?;
    let (second, pinned) = recognize(&path, &original)?;
    drop(first);
    for file in &pinned[1..] {
        let saved = file.path.with_extension("saved");
        fs::rename(&file.path, &saved)?;
        fs::write(&file.path, b"unrelated")?;
        fs::set_permissions(&file.path, fs::Permissions::from_mode(0o644))?;
        assert!(file.tighten().is_err());
        assert_eq!(
            fs::metadata(&file.path)?.permissions().mode() & 0o777,
            0o644
        );
        fs::rename(saved, &file.path)?;
    }
    drop(second);
    Ok(())
}

// F_GETLK omits the caller's own locks. Probe in a process that
// owns no SQLite handles, without taking or releasing any locks.
#[test]
#[allow(unsafe_code)]
fn reader_lock_probe() -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let Some(dir) = std::env::var_os("SENATE_TEST_READER_LOCKS") else {
        return Ok(());
    };
    for name in ["log", "log-shm"] {
        let file = fs::File::open(Path::new(&dir).join(name))?;
        // SAFETY: zero is valid for flock's integer fields. Start and
        // length zero query the entire inode, including bytes past EOF.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        // SAFETY: the descriptor is live and F_GETLK writes one flock.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut lock) } == -1 {
            return Err(io::Error::last_os_error());
        }
        let reader: libc::c_short = libc::F_RDLCK as _;
        assert_eq!(lock.l_type, reader, "{name}");
        // SAFETY: getppid has no preconditions.
        assert_eq!(lock.l_pid, unsafe { libc::getppid() }, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn tightening_a_legacy_wal_keeps_the_process_reader_locks() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let store = SqliteStore::open(&path).await?;
    store
        .run(|conn| {
            conn.execute_batch("BEGIN; SELECT * FROM log_meta;")?;
            Ok(())
        })
        .await?;
    let probe = || -> io::Result<()> {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "storage::sqlite::file_tests::reader_lock_probe"])
            .env("SENATE_TEST_READER_LOCKS", dir.path())
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
        Ok(())
    };
    for name in ["log", "log-wal", "log-shm"] {
        fs::set_permissions(dir.path().join(name), fs::Permissions::from_mode(0o644))?;
    }
    probe()?;
    let second = SqliteStore::open(&path).await?;
    for name in ["log", "log-wal", "log-shm"] {
        assert_eq!(
            fs::metadata(dir.path().join(name))?.permissions().mode() & 0o777,
            0o600
        );
    }
    probe()?;
    let lease = store.acquire_engine().await?.unwrap();
    assert!(matches!(
        second.acquire_engine().await,
        Err(LogError::Io(e)) if e.kind() == io::ErrorKind::WouldBlock
    ));
    lease.release().await;
    probe()?;
    Ok(())
}

#[tokio::test]
async fn refuses_redirected_or_replaced_engine_files() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("log");
    let store = SqliteStore::open(&db).await?;
    let lock = dir.path().join("log.senate-engine.lock");
    assert!(!lock.exists());
    symlink(&db, &lock)?;
    assert!(store.acquire_engine().await.is_err());
    fs::remove_file(&lock)?;
    fs::hard_link(&db, &lock)?;
    assert!(store.acquire_engine().await.is_err());
    fs::remove_file(&lock)?;
    let lease = store.acquire_engine().await?.unwrap();
    lease.release().await;
    assert_eq!(fs::metadata(&lock)?.permissions().mode() & 0o777, 0o600);
    fs::rename(&db, dir.path().join("saved"))?;
    fs::write(&db, b"other")?;
    assert!(store.acquire_engine().await.is_err());
    Ok(())
}

#[tokio::test]
async fn tightens_only_recognized_logs_and_their_sidecars() -> Result<(), LogError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let mode = |p: &Path| fs::metadata(p).map(|m| m.permissions().mode() & 0o777);
    let legacy = |p: &Path| fs::set_permissions(p, fs::Permissions::from_mode(0o644));
    let other = dir.path().join("foreign");
    Connection::open(&other)?.execute_batch("CREATE TABLE other (id INTEGER)")?;
    legacy(&other)?;
    assert!(matches!(
        SqliteStore::open(&other).await,
        Err(LogError::ForeignDatabase(_))
    ));
    assert_eq!(mode(&other)?, 0o644);

    drop(SqliteStore::open(&path).await?);
    legacy(&path)?;
    let _store = SqliteStore::open(&path).await?;
    let files = [
        &path,
        &dir.path().join("log-wal"),
        &dir.path().join("log-shm"),
    ];
    for file in files {
        assert_eq!(mode(file)?, 0o600);
        legacy(file)?;
    }
    let _second = SqliteStore::open(&path).await?;
    for file in files {
        assert_eq!(mode(file)?, 0o600);
    }
    Ok(())
}
