//! One log, several SINS versions. `write DIR` creates it, `check DIR`
//! verifies it. Every step in `check` is idempotent, so the runner can chain
//! writer, variant and writer again on the same file.
use s86_consumer::{ALICE, App, CHAIR, NEXT_CHAIR, Result, grant, open};
use sins::{Event, procedure::TaskCommand, secretary_work::SecretaryGrant, storage::SqliteStore};
use std::{env, fs, path::Path, sync::Arc};

type Saved = ([SecretaryGrant; 4], [Event; 5], [sins::EventId; 1], String);

async fn start(dir: &Path) -> Result<(App, String)> {
    let store = Arc::new(SqliteStore::open(dir.join("log.db")).await?);
    let epoch = sins::storage::LogStore::epoch(store.as_ref()).await?;
    Ok((open(store, ALICE, 8).await?, epoch))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    let [_, step, dir] = &args[..] else {
        return Err("usage: replay write|check DIR".into());
    };
    let dir = Path::new(dir);
    match step.as_str() {
        "write" => Box::pin(write(dir)).await,
        "check" => Box::pin(check(dir)).await,
        _ => Err("unknown step".into()),
    }
}

async fn write(dir: &Path) -> Result<()> {
    let (app, epoch) = start(dir).await?;
    for committee in ["ios", "web"] {
        app.seat(committee).await?;
    }
    let grants = [grant("ios"), grant("ios"), grant("ios"), grant("web")];
    let [used, _idle, revoked, moved] = &grants;
    app.appoint(used, true).await?;
    for g in &grants {
        app.issue(g).await?;
    }
    let root = app.dispatch(used, 0, "work").await?;
    let command = app.child(&root);
    let child = app.submit(command.clone()).await?.event;
    let gone = app.dispatch(revoked, 0, "work").await?;
    app.revoke(&revoked.id).await?;
    let old = app.dispatch(moved, 0, "work").await?;
    app.appoint_chair(ALICE, "web", NEXT_CHAIR).await?;
    app.appoint_chair(ALICE, "web", CHAIR).await?;
    let ordinary = app.request("ios", "ordinary").await?;
    app.approve(&ordinary).await?;
    let ordinary = app.delegate(&ordinary).await?;
    app.stop().await?;
    let saved: Saved = (
        grants,
        [root, child, gone, old, ordinary],
        [command.id],
        epoch,
    );
    fs::write(dir.join("state.json"), serde_json::to_vec(&saved)?)?;
    Ok(())
}

async fn check(dir: &Path) -> Result<()> {
    let (grants, events, [command], epoch): Saved =
        serde_json::from_slice(&fs::read(dir.join("state.json"))?)?;
    let [used, idle, revoked, moved] = &grants;
    let [root, child, gone, old, ordinary] = &events;
    let (app, current) = start(dir).await?;
    assert_eq!(current, epoch);
    for (event, live) in [
        (root, true),
        (child, true),
        (gone, false),
        (old, false),
        (ordinary, true),
    ] {
        assert_eq!(app.live(event).await?, live, "event {}", event.seq);
    }
    assert_eq!(&app.dispatch(used, 0, "work").await?, root);
    let retry = app
        .submit(TaskCommand {
            id: command,
            ..app.child(root)
        })
        .await?;
    assert!(retry.duplicate);
    assert_eq!(&retry.event, child);
    app.issue(used).await?;
    assert!(app.issue(revoked).await.is_err());
    assert!(app.dispatch(revoked, 1, "work").await.is_err());
    assert!(app.dispatch(moved, 0, "work").await.is_err());
    // Unused slots of ordinary 0.4.0 grants stay usable in every version.
    for (g, slot) in [(idle, 0), (moved, 1)] {
        let event = app.dispatch(g, slot, "later").await?;
        assert!(app.live(&event).await?);
        assert!(app.spent(g).await?.contains(&slot));
    }
    // The stored history is unchanged and no retry added a root.
    let log = app.log("ios").await?;
    for event in [root, child, gone, ordinary] {
        assert!(log.contains(event), "event {} changed", event.seq);
    }
    assert!(app.log("web").await?.contains(old));
    assert_eq!(app.spent(used).await?, [0]);
    assert_eq!(app.spent(revoked).await?, [0]);
    app.stop().await
}
