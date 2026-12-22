//! Behavior a 0.4.0 consumer relies on. Every variant runs this unchanged,
//! once per store. Races are ordered through the store, never by timing.
use chrono::{TimeDelta, Utc};
use s86_consumer::{probe::Probe, *};
use sins::{
    Event, EventId, Kind, Name, NewEvent, SeatGrant, SeatGrantRevocation,
    api::ThreadOperation,
    engine::{
        host::ops::secretary_work::{dispatch, issue_grant, revoke_grant},
        procedure::{AppendEvent, ListSeatGrants},
    },
    meta,
    secretary_work::SecretaryGrant,
    storage::{LogStore, MemoryStore, SqliteStore},
};
use std::{pin::pin, sync::Arc};

/// The same log across restarts. Memory keeps one store object alive and
/// SQLite closes and reopens the file.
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

    async fn open(&self) -> Result<App> {
        open(self.store().await?, ALICE, 8).await
    }

    async fn probed(&self) -> Result<(App, Arc<Probe>)> {
        let probe = Probe::new(self.store().await?).await?;
        Ok((open(probe.clone(), ALICE, 8).await?, probe))
    }
}

macro_rules! on_both_stores {
    ($($case:ident)*) => {
        mod memory {$(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $case() -> super::Result<()> {
                Box::pin(super::$case(super::Log::Memory(std::sync::Arc::new(super::MemoryStore::new())))).await
            }
        )*}
        mod sqlite {$(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $case() -> super::Result<()> {
                Box::pin(super::$case(super::Log::Sqlite(tempfile::tempdir()?))).await
            }
        )*}
    };
}

on_both_stores! {
    ordinary_and_personal_authority_are_independent
    zero_use_and_multiple_grants_survive_restart
    expiry_closes_every_path
    requests_and_children_are_bounded
    one_slot_admits_one_root_under_contention
    a_lost_dispatch_receipt_recovers_the_same_root
    an_interrupted_issue_stays_inert
    revocation_waits_for_an_admitted_dispatch
    people_secretaries_and_committees_are_isolated
    a_returning_chair_keeps_only_unused_slots
    dismissing_a_secretary_retires_its_grants
    seat_grants_are_unaffected
}

fn status<T: std::fmt::Debug>(r: std::result::Result<T, sins::engine::ApiFailure>) -> u16 {
    r.unwrap_err().status()
}

async fn ordinary_and_personal_authority_are_independent(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;

    let ordinary = app.request("ios", "ordinary").await?;
    // A request alone authorizes nothing.
    assert!(!app.live(&ordinary).await?);
    assert!(app.delegate(&ordinary).await.is_err());
    app.approve(&ordinary).await?;
    let ordinary_child = app.delegate(&ordinary).await?;
    assert!(app.live(&ordinary_child).await?);

    let personal = app.dispatch(&g, 0, "personal").await?;
    let command = app.child(&personal);
    let personal_child = app.submit(command.clone()).await?.event;
    assert!(app.live(&personal).await? && app.live(&personal_child).await?);
    let retry = app.submit(command).await?;
    assert!(retry.duplicate);
    assert_eq!(retry.event, personal_child);

    app.revoke(&g.id).await?;
    assert!(!app.live(&personal).await? && !app.live(&personal_child).await?);
    assert!(app.live(&ordinary_child).await?);
    app.command(ALICE, &ordinary, ThreadOperation::RevokeDelegation)
        .await?;
    assert!(!app.live(&ordinary_child).await?);
    app.stop().await?;

    let app = log.open().await?;
    for event in [&ordinary_child, &personal, &personal_child] {
        assert!(!app.live(event).await?);
    }
    app.stop().await
}

async fn zero_use_and_multiple_grants_survive_restart(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let [used, idle, revoked] = [grant("ios"), grant("ios"), grant("ios")];
    app.appoint(&used, true).await?;
    for g in [&used, &idle, &revoked] {
        app.issue(g).await?;
        app.issue(g).await?;
    }
    let root = app.dispatch(&used, 1, "later slot first").await?;
    app.revoke(&revoked.id).await?;
    app.stop().await?;

    let app = log.open().await?;
    assert!(app.live(&root).await?);
    assert_eq!(app.spent(&used).await?, [1]);
    assert!(app.spent(&idle).await?.is_empty());
    assert_eq!(app.dispatch(&used, 1, "later slot first").await?, root);
    assert!(app.dispatch(&revoked, 0, "work").await.is_err());
    assert!(app.issue(&revoked).await.is_err());
    // An unused grant can still be withdrawn by its ID.
    app.revoke(&idle.id).await?;
    app.revoke(&idle.id).await?;
    assert!(app.dispatch(&idle, 0, "work").await.is_err());
    assert!(app.live(&root).await?);
    app.stop().await
}

async fn expiry_closes_every_path(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let mut g = grant("ios");
    app.appoint(&g, true).await?;
    g.expires_at = Utc::now() - TimeDelta::seconds(1);
    assert!(app.issue(&g).await.is_err());
    g.expires_at = Utc::now() + TimeDelta::seconds(3);
    app.issue(&g).await?;
    let second = SecretaryGrant {
        id: EventId::new(),
        secretary: OTHER_SECRETARY.parse()?,
        ..g.clone()
    };
    app.appoint(&second, true).await?;
    app.issue(&second).await?;
    let ordinary = app.request("ios", "ordinary").await?;
    app.approve(&ordinary).await?;
    let assign = || app.child_for(&ordinary, OTHER_SECRETARY);
    // A session that can originate work must not also receive delegated work.
    assert!(!app.live(&app.submit(assign()).await?.event).await?);
    let root = app.dispatch(&g, 0, "work").await?;
    let child = app.delegate(&root).await?;
    let permit = app.permit(&app.local(), &child).await?.ok_or("no permit")?;
    // Optional since 0.6; this file also builds against earlier releases.
    let ends: Option<chrono::DateTime<chrono::Utc>> = permit.expires_at.into();
    assert!(ends.is_some_and(|end| end <= g.expires_at));
    // Expiry is a wall-clock condition, so wait for the clock itself.
    while Utc::now() <= g.expires_at {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // Only live grants make a session privileged.
    assert!(app.live(&app.submit(assign()).await?.event).await?);
    let mut app = app;
    for _ in 0..2 {
        for event in [&root, &child] {
            assert!(app.permit(&app.local(), event).await?.is_none());
        }
        assert!(app.dispatch(&g, 0, "work").await.is_err());
        assert!(app.dispatch(&g, 1, "work").await.is_err());
        assert!(app.delegate(&root).await.is_err());
        app.revoke(&g.id).await?;
        assert!(app.issue(&g).await.is_err());
        app.stop().await?;
        app = log.open().await?;
    }
    app.stop().await
}

async fn requests_and_children_are_bounded(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    let root = app.dispatch(&g, 0, "work").await?;
    assert!(app.live(&app.delegate(&root).await?).await?);
    // Past the child budget the child is recorded but holds no permit.
    assert!(!app.live(&app.delegate(&root).await?).await?);
    app.dispatch(&g, 1, "work").await?;
    app.stop().await?;

    let app = log.open().await?;
    assert_eq!(status(app.dispatch(&g, 2, "work").await), 403);
    assert_eq!(status(app.dispatch(&g, u32::MAX, "work").await), 403);
    assert!(!app.live(&app.delegate(&root).await?).await?);
    assert_eq!(app.spent(&g).await?, [0, 1]);
    // Larger terms under the same ID never refill it.
    let mut wider = g.clone();
    wider.max_requests += 1;
    assert!(app.issue(&wider).await.is_err());
    assert_eq!(status(app.dispatch(&g, 2, "work").await), 403);
    app.stop().await
}

async fn one_slot_admits_one_root_under_contention(log: Log) -> Result<()> {
    let app = Arc::new(log.open().await?);
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    for (slot, same) in [(0, true), (1, false)] {
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let tasks: Vec<_> = (0..8)
            .map(|n| {
                let (app, g, start) = (app.clone(), g.clone(), start.clone());
                let body = if same {
                    "same".into()
                } else {
                    format!("text {n}")
                };
                tokio::spawn(async move {
                    start.wait().await;
                    app.dispatch(&g, slot, &body).await
                })
            })
            .collect();
        let mut stored: Vec<Event> = Vec::new();
        for task in tasks {
            match task.await? {
                Ok(event) => stored.push(event),
                Err(e) => assert_eq!((same, e.status()), (false, 409)),
            }
        }
        assert_eq!(stored.len(), if same { 8 } else { 1 });
        assert!(stored.iter().all(|e| e == &stored[0]));
        assert!(app.live(&stored[0]).await?);
    }
    assert_eq!(app.spent(&g).await?, [0, 1]);
    Arc::try_unwrap(app)
        .map_err(|_| "app still shared")?
        .stop()
        .await
}

/// The caller disappears after the commit and before the reply.
async fn a_lost_dispatch_receipt_recovers_the_same_root(log: Log) -> Result<()> {
    let (app, probe) = log.probed().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    probe.hold_next_append();
    tokio::select! {
        r = app.dispatch(&g, 0, "work") => panic!("the reply was held: {r:?}"),
        () = probe.committed.notified() => {}
    }
    probe.release();
    let root = app.dispatch(&g, 0, "work").await?;
    assert_eq!(status(app.dispatch(&g, 0, "other").await), 409);
    app.stop().await?;
    probe.close().await;

    let app = log.open().await?;
    assert_eq!(app.dispatch(&g, 0, "work").await?, root);
    assert_eq!(app.spent(&g).await?, [0]);
    assert!(app.live(&root).await?);
    app.stop().await
}

/// The ID is reserved before the terms. Losing the second write must leave
/// a permanently unusable ID, never a grant with partial terms.
async fn an_interrupted_issue_stays_inert(log: Log) -> Result<()> {
    let (app, probe) = log.probed().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    probe.fail_registry_write(2);
    assert!(app.issue(&g).await.is_err());
    app.stop().await?;
    probe.close().await;

    let app = log.open().await?;
    assert!(app.dispatch(&g, 0, "work").await.is_err());
    assert!(app.issue(&g).await.is_err());
    app.revoke(&g.id).await?;
    assert!(app.spent(&g).await?.is_empty());
    let fresh = grant("ios");
    app.issue(&fresh).await?;
    assert!(app.live(&app.dispatch(&fresh, 0, "work").await?).await?);
    app.stop().await
}

/// The writer holds the personal gate through its commit, so a concurrent
/// revocation takes effect after the root and still withdraws its permit.
async fn revocation_waits_for_an_admitted_dispatch(log: Log) -> Result<()> {
    let (app, probe) = log.probed().await?;
    app.seat("ios").await?;
    app.seat("web").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    probe.hold_next_append();
    let root = {
        let mut sent = pin!(app.dispatch(&g, 0, "work"));
        tokio::select! {
            r = &mut sent => panic!("the reply was held: {r:?}"),
            () = probe.committed.notified() => {}
        }
        let mut revoked = pin!(app.revoke(&g.id));
        // Unrelated work completes many round trips. The revocation must not
        // finish meanwhile. Correct code cannot fail this, however slow it is.
        tokio::select! {
            biased;
            r = &mut revoked => panic!("revoked during an admission: {r:?}"),
            r = async {
                for _ in 0..100 {
                    app.log("web").await?;
                }
                Result::Ok(())
            } => r?,
        }
        probe.release();
        let (root, revoked) = tokio::join!(sent, revoked);
        revoked?;
        root?
    };
    assert!(!app.live(&root).await?);
    assert!(app.dispatch(&g, 0, "work").await.is_err());
    assert!(app.delegate(&root).await.is_err());
    app.stop().await?;
    probe.close().await;
    Ok(())
}

async fn people_secretaries_and_committees_are_isolated(log: Log) -> Result<()> {
    let app = log.open().await?;
    for committee in ["ios", "web", "bobs"] {
        app.seat(committee).await?;
    }
    app.appoint_chair(BOB, "bobs", BOBS_CHAIR).await?;
    let (ios, web) = (grant("ios"), grant("web"));
    let second = SecretaryGrant {
        secretary: OTHER_SECRETARY.parse()?,
        ..grant("ios")
    };
    app.appoint(&ios, true).await?;
    app.appoint(&second, true).await?;

    // Terms outside the caller's own agents or the current chair.
    let refused = [
        SecretaryGrant {
            principal: Name::new(BOB)?,
            ..grant("ios")
        },
        SecretaryGrant {
            secretary: BOBS_SECRETARY.parse()?,
            ..grant("ios")
        },
        SecretaryGrant {
            chair: NEXT_CHAIR.parse()?,
            ..grant("ios")
        },
        SecretaryGrant {
            chair: BOBS_CHAIR.parse()?,
            ..grant("bobs")
        },
        SecretaryGrant {
            secretary: CHAIR.parse()?,
            ..grant("ios")
        },
        SecretaryGrant {
            max_requests: 0,
            ..grant("ios")
        },
    ];
    for g in &refused {
        assert!(app.issue(g).await.is_err(), "{g:?}");
    }
    for g in [&ios, &web, &second] {
        app.issue(g).await?;
    }

    // Neither another session nor a caller without local authority can use it.
    let ctx = app.ctx();
    for (who, actor) in [
        (app.remote(ALICE), &ios.secretary),
        (app.remote(BOB), &ios.secretary),
        (app.local(), &second.secretary),
    ] {
        let sent = dispatch(ctx, &who, actor, &ios.id, 0, "work".into()).await;
        assert_eq!(status(sent), 403);
    }
    for who in [app.remote(ALICE), app.remote(BOB)] {
        assert_eq!(status(issue_grant(ctx, &who, grant("ios")).await), 403);
        assert_eq!(status(revoke_grant(ctx, &who, &ios.id).await), 403);
    }

    let [a, b, c] = [
        app.dispatch(&ios, 0, "work").await?,
        app.dispatch(&web, 0, "work").await?,
        app.dispatch(&second, 0, "work").await?,
    ];
    assert_eq!(
        (&a.committee, &b.committee),
        (&ios.committee, &web.committee)
    );
    assert!(app.permit(&app.remote(BOB), &a).await?.is_none());
    app.revoke(&ios.id).await?;
    assert!(!app.live(&a).await?);
    assert!(app.live(&b).await? && app.live(&c).await?);
    app.stop().await?;

    // Bob is now the local person on the same log.
    let app = open(log.store().await?, BOB, 8).await?;
    assert!(app.revoke(&web.id).await.is_err());
    assert_eq!(status(app.dispatch(&web, 1, "work").await), 403);
    let bobs = bobs_grant("bobs");
    app.appoint(&bobs, true).await?;
    app.issue(&bobs).await?;
    let own = app.dispatch(&bobs, 0, "work").await?;
    assert!(app.permit(&app.local(), &own).await?.is_some());
    assert!(app.permit(&app.remote(ALICE), &own).await?.is_none());
    app.stop().await?;

    let app = log.open().await?;
    assert!(app.live(&b).await? && app.live(&c).await?);
    assert!(app.revoke(&bobs.id).await.is_err());
    app.stop().await
}

/// The documented 0.4.0 contract for grants without strict tenure.
async fn a_returning_chair_keeps_only_unused_slots(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    let root = app.dispatch(&g, 0, "work").await?;
    let child = app.delegate(&root).await?;
    // Reappointing the same chair does not start a new tenure.
    app.appoint_chair(ALICE, "ios", CHAIR).await?;
    assert!(app.live(&root).await? && app.live(&child).await?);
    app.appoint_chair(ALICE, "ios", NEXT_CHAIR).await?;
    assert!(app.dispatch(&g, 1, "next").await.is_err());
    app.appoint_chair(ALICE, "ios", CHAIR).await?;
    app.stop().await?;

    let app = log.open().await?;
    assert!(!app.live(&root).await? && !app.live(&child).await?);
    assert!(app.dispatch(&g, 0, "work").await.is_err());
    let next = app.dispatch(&g, 1, "next").await?;
    assert!(app.live(&next).await?);
    app.stop().await
}

async fn dismissing_a_secretary_retires_its_grants(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let g = grant("ios");
    let second = SecretaryGrant {
        secretary: OTHER_SECRETARY.parse()?,
        ..grant("ios")
    };
    for g in [&g, &second] {
        app.appoint(g, true).await?;
        app.issue(g).await?;
    }
    let root = app.dispatch(&g, 0, "work").await?;
    app.appoint(&g, false).await?;
    app.appoint(&g, true).await?;
    app.stop().await?;

    let app = log.open().await?;
    assert!(!app.live(&root).await?);
    assert!(app.dispatch(&g, 1, "work").await.is_err());
    assert!(app.issue(&g).await.is_err());
    assert!(app.live(&app.dispatch(&second, 0, "work").await?).await?);
    let fresh = grant("ios");
    app.issue(&fresh).await?;
    assert!(app.live(&app.dispatch(&fresh, 0, "work").await?).await?);
    app.stop().await
}

async fn seat_grants_are_unaffected(log: Log) -> Result<()> {
    let app = log.open().await?;
    app.seat("ios").await?;
    let seat_grant = SeatGrant {
        committee: room("ios"),
        target_seat: CHAIR.parse()?,
        granted_by: Name::new(ALICE)?,
        grantee: Name::new(BOB)?,
        include_their_agents: false,
        expires_at: None,
        note: None,
    };
    let note = |who: &str, key: &str, value| {
        NewEvent::new(room("ios"), Kind::Note, senator(who), "seat grant").with_meta(key, value)
    };
    let write =
        async |who: &str, event| invoke(app.ctx(), &app.remote(who), AppendEvent(event)).await;
    assert!(
        write(BOB, note(BOB, meta::SEAT_GRANT, seat_grant.value()))
            .await
            .is_err()
    );
    let issued = write(ALICE, note(ALICE, meta::SEAT_GRANT, seat_grant.value()))
        .await?
        .event;
    // A personal grant is a separate authority and does not appear here.
    let g = grant("ios");
    app.appoint(&g, true).await?;
    app.issue(&g).await?;
    app.dispatch(&g, 0, "work").await?;
    let page = invoke(app.ctx(), &app.remote(BOB), ListSeatGrants(room("ios"))).await?;
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].grant, seat_grant);
    assert!(page.grants[0].is_active(Utc::now()));
    let unknown = SeatGrantRevocation {
        grant_id: EventId::new(),
        reason: None,
    };
    assert!(
        write(ALICE, note(ALICE, meta::SEAT_GRANT_REVOKE, unknown.value()))
            .await
            .is_err()
    );
    let revoke = SeatGrantRevocation {
        grant_id: issued.id,
        reason: None,
    };
    write(ALICE, note(ALICE, meta::SEAT_GRANT_REVOKE, revoke.value())).await?;
    app.stop().await?;

    let app = log.open().await?;
    let page = invoke(app.ctx(), &app.remote(ALICE), ListSeatGrants(room("ios"))).await?;
    assert!(page.grants[0].revoked.is_some());
    app.stop().await
}
