//! Grants that end with the Chair's tenure, next to default grants that
//! keep the 0.4.0 contract.
use s86_consumer::{probe::Probe, *};
use sins::{
    CommitteeSeatAction, EventId, Kind, NewEvent,
    api::SetCommitteeSeat,
    engine::{
        ApiFailure,
        host::ops::secretary_work::issue_tenure_grant,
        procedure::{AppendEvent, SetSeat},
    },
    secretary_work::SecretaryGrant,
    storage::{LogStore, MemoryStore, SqliteStore},
};
use std::sync::Arc;

type Checked<T> = std::result::Result<T, ApiFailure>;

enum Log {
    Memory(Arc<dyn LogStore>),
    Sqlite(tempfile::TempDir),
}

impl Log {
    async fn open(&self) -> Result<(App, Arc<Probe>)> {
        let store: Arc<dyn LogStore> = match self {
            Self::Memory(store) => store.clone(),
            Self::Sqlite(dir) => Arc::new(SqliteStore::open(dir.path().join("log.db")).await?),
        };
        let probe = Probe::new(store).await?;
        Ok((open(probe.clone(), ALICE, 8).await?, probe))
    }
}

macro_rules! on_both_stores {
    ($($case:ident)*) => {
        mod memory {$(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $case() -> super::Result<()> {
                let store = std::sync::Arc::new(super::MemoryStore::new());
                Box::pin(super::$case(super::Log::Memory(store))).await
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
    a_restart_and_a_reappointment_keep_the_tenure
    a_returning_chair_does_not_revive_a_bound_grant
    removing_the_chair_ends_the_tenure
    a_lost_chair_reply_still_ends_the_tenure
    an_issue_behind_a_chair_change_is_refused
    only_an_appointed_chair_and_the_local_person_qualify
    an_issue_abandoned_before_its_write_never_happens
    an_issue_abandoned_during_its_write_completes
}

async fn stop((app, probe): (App, Arc<Probe>)) -> Result<()> {
    app.stop().await?;
    probe.close().await;
    Ok(())
}

async fn bind(app: &App, g: &SecretaryGrant) -> Checked<()> {
    Box::pin(issue_tenure_grant(app.ctx(), &app.local(), g.clone())).await
}

/// One default and one bound grant with the same terms, each with one root.
async fn pair(app: &App) -> Result<[(SecretaryGrant, sins::Event); 2]> {
    app.seat("ios").await?;
    let (default, bound) = (grant("ios"), grant("ios"));
    app.appoint(&default, true).await?;
    app.issue(&default).await?;
    bind(app, &bound).await?;
    let a = app.dispatch(&default, 0, "work").await?;
    let b = app.dispatch(&bound, 0, "work").await?;
    assert!(app.live(&a).await? && app.live(&b).await?);
    Ok([(default, a), (bound, b)])
}

/// The bound grant is over for every slot, retry and reissue.
async fn over(app: &App, g: &SecretaryGrant, root: &sins::Event) -> Result<()> {
    assert!(!app.live(root).await?);
    assert!(app.delegate(root).await.is_err());
    for slot in 0..g.max_requests {
        assert_eq!(
            app.dispatch(g, slot, "work").await.unwrap_err().status(),
            403
        );
    }
    assert!(bind(app, g).await.is_err());
    assert!(app.issue(g).await.is_err());
    assert_eq!(app.spent(g).await?, [0]);
    Ok(())
}

async fn a_restart_and_a_reappointment_keep_the_tenure(log: Log) -> Result<()> {
    let run = log.open().await?;
    let [_, (g, root)] = pair(&run.0).await?;
    let child = run.0.delegate(&root).await?;
    run.0.appoint_chair(ALICE, "ios", CHAIR).await?;
    stop(run).await?;

    let run = log.open().await?;
    let app = &run.0;
    assert!(app.live(&root).await? && app.live(&child).await?);
    bind(app, &g).await?;
    assert_eq!(app.dispatch(&g, 0, "work").await?, root);
    assert!(app.live(&app.dispatch(&g, 1, "next").await?).await?);
    assert_eq!(app.dispatch(&g, 2, "more").await.unwrap_err().status(), 403);
    app.revoke(&g.id).await?;
    assert!(!app.live(&root).await? && !app.live(&child).await?);
    assert!(app.dispatch(&g, 1, "next").await.is_err());
    stop(run).await
}

async fn a_returning_chair_does_not_revive_a_bound_grant(log: Log) -> Result<()> {
    let run = log.open().await?;
    let app = &run.0;
    let [(default, _), (bound, root)] = pair(app).await?;
    // Same terms, never used.
    let idle = grant("ios");
    bind(app, &idle).await?;
    for chair in [NEXT_CHAIR, CHAIR] {
        app.appoint_chair(ALICE, "ios", chair).await?;
        over(app, &bound, &root).await?;
        assert!(app.dispatch(&idle, 0, "work").await.is_err());
    }
    stop(run).await?;

    let run = log.open().await?;
    let app = &run.0;
    over(app, &bound, &root).await?;
    assert!(app.dispatch(&idle, 0, "work").await.is_err());
    // Documented for the combined candidate: listing reads registration, not
    // tenure, so an ended grant is still listed although no slot works.
    #[cfg(feature = "query")]
    {
        use sins::engine::host::ops::secretary_work::list_grants;
        let held = list_grants(app.ctx(), &app.local()).await?;
        assert!(held.contains(&bound) && held.contains(&idle));
    }
    // The default grant keeps its unused slot, and a fresh ID starts anew.
    assert!(app.live(&app.dispatch(&default, 1, "next").await?).await?);
    let fresh = grant("ios");
    bind(app, &fresh).await?;
    assert!(app.live(&app.dispatch(&fresh, 0, "work").await?).await?);
    stop(run).await
}

async fn removing_the_chair_ends_the_tenure(log: Log) -> Result<()> {
    let run = log.open().await?;
    let app = &run.0;
    let [_, (bound, root)] = pair(app).await?;
    for action in [CommitteeSeatAction::Unseat, CommitteeSeatAction::Join] {
        let change = SetCommitteeSeat {
            senator: CHAIR.parse()?,
            action,
            id: EventId::new(),
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        invoke(app.ctx(), &app.remote(ALICE), SetSeat(room("ios"), change)).await?;
        assert!(app.dispatch(&bound, 1, "next").await.is_err());
    }
    app.beat(&app.remote(ALICE), "ios", CHAIR).await?;
    app.appoint_chair(ALICE, "ios", CHAIR).await?;
    over(app, &bound, &root).await?;
    stop(run).await?;

    let run = log.open().await?;
    over(&run.0, &bound, &root).await?;
    stop(run).await
}

async fn a_lost_chair_reply_still_ends_the_tenure(log: Log) -> Result<()> {
    let run = log.open().await?;
    let (app, probe) = &run;
    let [_, (bound, root)] = pair(app).await?;
    probe.lose_next_append();
    assert!(app.appoint_chair(ALICE, "ios", NEXT_CHAIR).await.is_err());
    assert!(app.settled_permit(&root).await?.is_none());
    app.appoint_chair(ALICE, "ios", CHAIR).await?;
    over(app, &bound, &root).await?;
    stop(run).await
}

/// The change has reached the writer but is not stored when the issue starts.
/// This proves the outcome, not which check refused it: the caller-side checks
/// also wait for the writer. Only a kernel unit test can order the two exactly.
async fn an_issue_behind_a_chair_change_is_refused(log: Log) -> Result<()> {
    let run = log.open().await?;
    let (app, probe) = &run;
    app.seat("web").await?;
    pair(app).await?;
    let late = grant("ios");
    probe.delay_next_append();
    let (changed, issued) = {
        let mut change = std::pin::pin!(app.appoint_chair(ALICE, "ios", NEXT_CHAIR));
        tokio::select! {
            r = &mut change => panic!("the change was held: {r:?}"),
            () = probe.reached.notified() => {}
        }
        let mut issue = std::pin::pin!(bind(app, &late));
        // Round trips elsewhere give the issue time to queue. Too few would
        // only weaken the check, because a later issue is refused as well.
        tokio::select! {
            biased;
            r = &mut issue => panic!("issued during a chair change: {r:?}"),
            r = async {
                for _ in 0..100 {
                    app.log("web").await?;
                }
                Result::Ok(())
            } => r?,
        }
        probe.release();
        tokio::join!(change, issue)
    };
    changed?;
    assert_eq!(issued.unwrap_err().status(), 403);
    app.appoint_chair(ALICE, "ios", CHAIR).await?;
    assert!(app.dispatch(&late, 0, "work").await.is_err());
    // Nothing was reserved, so the person can still issue it for this tenure.
    bind(app, &late).await?;
    assert!(app.live(&app.dispatch(&late, 0, "work").await?).await?);
    stop(run).await
}

async fn only_an_appointed_chair_and_the_local_person_qualify(log: Log) -> Result<()> {
    let run = log.open().await?;
    let app = &run.0;
    let [(default, _), (bound, _)] = pair(app).await?;
    // The first agent chairs a new committee without an appointment.
    let note = NewEvent::new(room("web"), Kind::Note, senator(CHAIR), "ready");
    invoke(app.ctx(), &app.remote(ALICE), AppendEvent(note)).await?;
    app.beat(&app.remote(ALICE), "web", CHAIR).await?;
    let web = grant("web");
    assert_eq!(bind(app, &web).await.unwrap_err().status(), 403);
    app.issue(&web).await?;

    for who in [app.remote(ALICE), app.remote(BOB)] {
        let refused = Box::pin(issue_tenure_grant(app.ctx(), &who, grant("ios"))).await;
        assert_eq!(refused.unwrap_err().status(), 403);
    }
    let foreign = SecretaryGrant {
        secretary: BOBS_SECRETARY.parse()?,
        ..grant("ios")
    };
    assert!(bind(app, &foreign).await.is_err());
    // An ID never changes between the two kinds.
    assert!(app.issue(&bound).await.is_err());
    assert!(bind(app, &default).await.is_err());
    stop(run).await
}

#[cfg(feature = "query")]
async fn listed(app: &App, g: &SecretaryGrant) -> Result<bool> {
    use sins::engine::host::ops::secretary_work::list_grants;
    Ok(list_grants(app.ctx(), &app.local()).await?.contains(g))
}

/// A default issue paused in its write holds the grant lock. The writer stops
/// at that lock inside the first bound issue, with the second one behind it.
/// Each caller drops its issue future on an external timeout.
async fn an_issue_abandoned_before_its_write_never_happens(log: Log) -> Result<()> {
    let run = log.open().await?;
    let (app, probe) = &run;
    let [(_, root), _] = pair(app).await?;
    let (blocker, first, second) = (grant("ios"), grant("ios"), grant("ios"));
    probe.delay_next_put();
    {
        let mut blocking = std::pin::pin!(app.issue(&blocker));
        tokio::select! {
            r = &mut blocking => panic!("the write was held: {r:?}"),
            () = probe.reached.notified() => {}
        }
        // Dropping too early would pass without testing anything, so this
        // check counts only where a kernel without the fix fails it.
        for g in [&first, &second] {
            let gone = tokio::time::timeout(std::time::Duration::from_millis(200), bind(app, g));
            assert!(gone.await.is_err(), "the writer did not wait");
        }
        probe.release();
        blocking.await?;
    }
    // A read through the writer runs after everything queued before it.
    assert!(app.live(&root).await?);
    for g in [&first, &second] {
        #[cfg(feature = "query")]
        assert!(!listed(app, g).await?);
        assert!(app.dispatch(g, 0, "work").await.is_err());
    }
    // No ID was reserved: each can still be issued, even as the other kind.
    bind(app, &first).await?;
    app.issue(&second).await?;
    for g in [&first, &second] {
        assert!(app.live(&app.dispatch(g, 0, "work").await?).await?);
    }
    stop(run).await
}

async fn an_issue_abandoned_during_its_write_completes(log: Log) -> Result<()> {
    let run = log.open().await?;
    let (app, probe) = &run;
    let [(_, root), _] = pair(app).await?;
    let g = grant("ios");
    probe.delay_next_put();
    {
        let mut issue = std::pin::pin!(bind(app, &g));
        tokio::select! {
            r = &mut issue => panic!("the write was held: {r:?}"),
            () = probe.reached.notified() => {}
        }
    }
    probe.release();
    assert!(app.live(&root).await?);
    #[cfg(feature = "query")]
    assert!(listed(app, &g).await?);
    bind(app, &g).await?;
    assert!(app.live(&app.dispatch(&g, 0, "work").await?).await?);
    stop(run).await
}
