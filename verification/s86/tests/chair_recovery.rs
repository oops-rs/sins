//! Ablation for the writer rebuild after an uncertain chair change. The
//! runner expects this to fail on a variant without the fix.
use s86_consumer::{probe::Probe, *};
use sins::storage::{LogStore, MemoryStore, SqliteStore};
use std::sync::Arc;

async fn run(store: Arc<dyn LogStore>) -> Result<()> {
    let probe = Probe::new(store).await?;
    let app = open(probe.clone(), ALICE, 8).await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    let root = app.dispatch(&g, 0, "work").await?;
    probe.lose_next_append();
    assert!(app.appoint_chair(ALICE, "ios", NEXT_CHAIR).await.is_err());
    // The change is durable, so the previous chair has no authority left.
    // A rebuilding writer may refuse a read. That grants nothing either.
    let old_permit = app.live(&root).await.unwrap_or(false);
    let new_root = app.dispatch(&g, 1, "next").await.is_ok();
    assert_eq!((old_permit, new_root), (false, false), "stale chair");
    app.stop().await?;
    probe.close().await;
    Ok(())
}

#[tokio::test]
async fn a_lost_chair_reply_ends_the_old_tenure_in_memory() -> Result<()> {
    Box::pin(run(Arc::new(MemoryStore::new()))).await
}

#[tokio::test]
async fn a_lost_chair_reply_ends_the_old_tenure_in_sqlite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::open(dir.path().join("log.db")).await?;
    Box::pin(run(Arc::new(store))).await
}
