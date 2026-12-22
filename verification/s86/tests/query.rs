//! Self-scoped listing of current personal grants.
use chrono::{TimeDelta, Utc};
use s86_consumer::{probe::Probe, *};
use sins::{
    EventId,
    engine::host::ops::secretary_work::list_grants,
    secretary_work::SecretaryGrant,
    storage::{LogStore, MemoryStore, SqliteStore},
};
use std::{collections::BTreeSet, sync::Arc};

async fn listed(app: &App) -> Result<Vec<SecretaryGrant>> {
    let mut held = list_grants(app.ctx(), &app.local()).await?;
    held.sort_by_key(|g| g.id.to_string());
    Ok(held)
}

fn sorted(grants: &[&SecretaryGrant]) -> Vec<SecretaryGrant> {
    let mut all: Vec<_> = grants.iter().map(|g| (*g).clone()).collect();
    all.sort_by_key(|g| g.id.to_string());
    all
}

enum Log {
    Memory(Arc<dyn LogStore>),
    Sqlite(tempfile::TempDir),
}

impl Log {
    async fn store(&self) -> Result<Arc<dyn LogStore>> {
        Ok(match self {
            Self::Memory(store) => store.clone(),
            Self::Sqlite(dir) => Arc::new(SqliteStore::open(dir.path().join("log.db")).await?),
        })
    }
}

async fn lifecycle(log: Log) -> Result<()> {
    let probe = Probe::new(log.store().await?).await?;
    let app = open(probe.clone(), ALICE, 8).await?;
    for committee in ["ios", "web", "bobs"] {
        app.seat(committee).await?;
    }
    assert!(listed(&app).await?.is_empty());
    let (used, idle, web, revoked) = (grant("ios"), grant("ios"), grant("web"), grant("ios"));
    let second = SecretaryGrant {
        secretary: OTHER_SECRETARY.parse()?,
        ..grant("ios")
    };
    let brief = SecretaryGrant {
        expires_at: Utc::now() + TimeDelta::seconds(2),
        ..grant("ios")
    };
    app.appoint(&used, true).await?;
    app.appoint(&second, true).await?;
    for g in [&used, &idle, &web, &revoked, &second, &brief] {
        app.issue(g).await?;
    }
    let all = sorted(&[&used, &idle, &web, &revoked, &second, &brief]);
    if Utc::now() < brief.expires_at {
        let held = listed(&app).await?;
        assert!(held == all || Utc::now() >= brief.expires_at);
    }
    // Spending and exhausting slots changes neither the terms nor the list.
    for slot in 0..used.max_requests {
        app.dispatch(&used, slot, "work").await?;
    }
    app.revoke(&revoked.id).await?;
    // The ID is reserved but its terms never arrived.
    let interrupted = grant("ios");
    probe.fail_registry_write(2);
    assert!(app.issue(&interrupted).await.is_err());
    while Utc::now() < brief.expires_at {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let current = sorted(&[&used, &idle, &web, &second]);
    assert_eq!(listed(&app).await?, current);

    // Listing is a read: it writes nothing and does not refresh authority.
    probe.take();
    listed(&app).await?;
    let calls: BTreeSet<_> = probe.take().into_keys().collect();
    assert!(
        calls
            .iter()
            .all(|c| ["registry_value", "registry"].contains(c)),
        "{calls:?}"
    );
    app.appoint_chair(ALICE, "ios", NEXT_CHAIR).await?;
    assert_eq!(listed(&app).await?, current);
    assert!(app.dispatch(&idle, 0, "work").await.is_err());
    app.appoint_chair(ALICE, "ios", CHAIR).await?;

    // Only the machine-local person can read, and only their own grants.
    for who in [app.remote(ALICE), app.remote(BOB)] {
        let refused = list_grants(app.ctx(), &who).await;
        assert_eq!(refused.unwrap_err().status(), 403);
    }
    app.appoint(&second, false).await?;
    let current = sorted(&[&used, &idle, &web]);
    assert_eq!(listed(&app).await?, current);
    app.appoint(&second, true).await?;
    assert_eq!(listed(&app).await?, current);
    app.stop().await?;
    probe.close().await;

    let bob = open(log.store().await?, BOB, 8).await?;
    assert!(listed(&bob).await?.is_empty());
    bob.appoint_chair(BOB, "bobs", BOBS_CHAIR).await?;
    let own = bobs_grant("bobs");
    bob.appoint(&own, true).await?;
    bob.issue(&own).await?;
    assert_eq!(listed(&bob).await?, sorted(&[&own]));
    bob.stop().await?;

    let app = open(log.store().await?, ALICE, 8).await?;
    assert_eq!(listed(&app).await?, current);
    // A listed ID is enough to find and withdraw a grant after losing it.
    let ids: Vec<EventId> = listed(&app).await?.into_iter().map(|g| g.id).collect();
    for id in &ids {
        app.revoke(id).await?;
    }
    assert!(listed(&app).await?.is_empty());
    app.stop().await
}

#[tokio::test(flavor = "multi_thread")]
async fn listing_in_memory() -> Result<()> {
    Box::pin(lifecycle(Log::Memory(Arc::new(MemoryStore::new())))).await
}

#[tokio::test(flavor = "multi_thread")]
async fn listing_in_sqlite() -> Result<()> {
    Box::pin(lifecycle(Log::Sqlite(tempfile::tempdir()?))).await
}
