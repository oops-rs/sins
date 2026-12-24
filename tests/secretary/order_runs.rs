//! Reproductions for `docs/design/order-runs.md`.
//!
//! A standing order writes a run to the committee log and then stores the
//! order's state beside it, as two separate writes. Each test cuts one
//! operation between the two, repeats it as its caller would, and states what
//! the log should hold. Every one of them fails on the engine as it is, so
//! they are ignored until the design is implemented: run them with
//! `--ignored`.
use chrono::{DateTime, TimeDelta, Utc};
use host::ops::orders;
use sins::{
    OrderRunOutcome,
    api::{
        OrderIntakePayload, OrderStateChange, OrderTokenAdmin, ProposalAction,
        ResolveProposalRequest,
    },
    procedure::ResolveProposal,
    standing_order::OrderRunPayload,
};
use std::time::Duration;

use super::*;

const STATE: &str = "order-state:ios:sweep";

/// An in-memory store and a SQLite one.
async fn stores(dir: &tempfile::TempDir) -> Result<[Arc<dyn LogStore>; 2]> {
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    Ok([memory(), storage::connect(&url).await?])
}

/// The order's state, as the registry holds it.
fn state(write: &Write<'_>) -> bool {
    matches!(write, Write::Put(key, Some(_)) if *key == STATE)
}

/// A run's dispatch or its completion note.
fn run_event(write: &Write<'_>) -> bool {
    matches!(write, Write::Append(event) if event.meta.contains_key(meta::ORDER_RUN))
}

/// A Senate on a store whose writes can be made to fail, with the order
/// `sweep` enacted on `ios`. It is due once a year, so no tick of the
/// background schedule runs it during a test.
async fn enacted(
    inner: &Arc<dyn LogStore>,
    more: serde_json::Value,
) -> Result<(Arc<Faulty>, Senate)> {
    let store = Faulty::over(inner.clone());
    let s = Senate::staffed(store.clone()).await?;
    let mut spec = serde_json::json!({
        "name": "sweep", "title": "t", "prompt": "look",
        "scope": {"kind": "advisory"}, "schedule": {"cron": "0 0 1 1 *"},
    });
    for (key, value) in more.as_object().into_iter().flatten() {
        spec[key] = value.clone();
    }
    let payload = serde_json::json!({
        "v": 1, "title": "t", "resolution": "r",
        "effect": {"kind": "standing_order", "spec": spec},
    });
    let asked = NewEvent::new(at("ios"), Kind::Note, senator("ios-lead"), "please");
    let asked = s.send(asked.with_meta(meta::PROPOSAL, payload)).await?;
    let approve = ResolveProposalRequest {
        action: ProposalAction::Approve,
        expected_revision: asked.id.clone(),
    };
    let approve = ResolveProposal(at("ios"), asked.seq, approve);
    Box::pin(invoke(&s.0.requests, &s.remote("alice"), None, approve)).await?;
    // The engine first stores when the order is due.
    while inner.registry_value(STATE).await?.is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok((store, s))
}

async fn run_now(s: &Senate) -> Result<EventId> {
    let (alice, sweep) = (Name::new("alice")?, Name::new("sweep")?);
    let run =
        s.1.run_order(&alice, &at("ios"), &sweep, Default::default())
            .await?;
    Ok(run.run_id)
}

async fn complete(s: &Senate, run: &EventId) -> Result {
    let path = ("ios".into(), "sweep".into(), run.to_string());
    let done = serde_json::json!({"outcome": "finding", "summary": "done"});
    let done = Ok(serde_json::from_value(done)?);
    let ctx = s.0.requests.clone();
    Box::pin(orders::complete(ctx, s.local(), None, Ok(path), done)).await?;
    Ok(())
}

/// The runs the log says were dispatched, and how it says each run ended.
async fn runs(log: &Arc<dyn LogStore>) -> Result<(Vec<EventId>, Vec<(EventId, OrderRunOutcome)>)> {
    let (mut dispatched, mut ended) = (Vec::new(), Vec::new());
    for event in log.read(&at("ios"), Seq::ZERO, 1_000).await? {
        match OrderRunPayload::of(&event) {
            Some(OrderRunPayload::Dispatched(run)) => dispatched.push(run.run_id),
            Some(OrderRunPayload::Completed(done)) => ended.push((done.run_id, done.outcome)),
            None => {}
        }
    }
    Ok((dispatched, ended))
}

/// The run that the registry says is in flight.
async fn in_flight(log: &Arc<dyn LogStore>) -> Result<Option<EventId>> {
    let state = log.registry_value(STATE).await?.ok_or("no state")?;
    Ok(serde_json::from_value(state["active"]["run_id"].clone())?)
}

/// The dispatch is in the log, the order's state is not stored, and the server
/// stops. The person asks again once it is back. Now: two dispatches, and
/// nothing can complete the first.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_run_cut_off_after_its_dispatch_is_not_dispatched_again() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        store.next(1, Act::Fail, state);
        assert!(run_now(&s).await.is_err());
        assert!(store.spent());
        s.stop().await?;

        let s = Senate::open(inner.clone(), "alice").await?;
        // It answers with the run or says that one is in flight.
        let _ = run_now(&s).await;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one Run-Now: {dispatched:?}");
        assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
        s.stop().await?;
    }
    Ok(())
}

/// The dispatch is stored and its reply is lost: the caller cannot tell
/// whether it was written. Now: a second dispatch under a new id.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_dispatch_with_a_lost_reply_is_not_dispatched_again() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        store.next(1, Act::LoseReply, run_event);
        assert!(run_now(&s).await.is_err());
        assert!(store.spent());
        let _ = run_now(&s).await;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one Run-Now: {dispatched:?}");
        assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
        s.stop().await?;
    }
    Ok(())
}

/// The caller goes away while the dispatch is being written. The write is
/// finished all the same and nothing stores the order's state. Now: a second
/// dispatch.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_dispatch_whose_caller_went_away_is_not_dispatched_again() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        *store.hold.lock().unwrap() = Some(At::OrderRun);
        {
            let mut gone = Box::pin(run_now(&s));
            tokio::select! {
                done = &mut gone => return Err(format!("not held: {done:?}").into()),
                () = store.held.notified() => {}
            }
        }
        store.go_on.notify_one();
        while runs(&inner).await?.0.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = run_now(&s).await;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one Run-Now: {dispatched:?}");
        assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
        s.stop().await?;
    }
    Ok(())
}

/// The dispatch is stored and its reply is lost, and then the committee is
/// archived. An archived committee takes no new threads, so the writer would
/// refuse the same event again although the log holds it: a refusal does not
/// say that nothing was written. Now: the run is in the log and nothing holds
/// it.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_dispatch_stored_before_its_committee_was_archived_stays_in_flight() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        store.next(1, Act::LoseReply, run_event);
        assert!(run_now(&s).await.is_err());
        assert!(store.spent());
        // Only a committee without sessions can be archived.
        for agent in AGENTS {
            let owner = if agent == "bob-agent" { "bob" } else { "alice" };
            s.heartbeat("ios", agent, owner, true).await?;
        }
        let change = SetCommitteeArchive {
            archived: true,
            id: EventId::new(),
        };
        let change = SetArchive(at("ios"), change);
        Box::pin(invoke(&s.0.requests, &s.local(), None, change)).await?;
        let _ = run_now(&s).await;
        s.0.runtime.tick_standing_orders(Utc::now()).await;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one Run-Now: {dispatched:?}");
        assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
        s.stop().await?;
    }
    Ok(())
}

/// The dispatch is stored and its reply is lost, and then a person pauses or
/// revokes the order. A run that the log holds is in flight all the same, as
/// one dispatched a moment before the change is. Now: nothing holds it.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_dispatch_stored_before_its_order_was_stopped_stays_in_flight() -> Result {
    for change in [OrderStateChange::Pause, OrderStateChange::Revoke] {
        let dir = tempfile::tempdir()?;
        for inner in stores(&dir).await? {
            let (store, s) = enacted(&inner, serde_json::json!({})).await?;
            store.next(1, Act::LoseReply, run_event);
            assert!(run_now(&s).await.is_err());
            assert!(store.spent());
            let (alice, sweep) = (Name::new("alice")?, Name::new("sweep")?);
            s.1.put_order_state(&alice, &at("ios"), &sweep, change)
                .await?;
            s.0.runtime.tick_standing_orders(Utc::now()).await;
            let (dispatched, _) = runs(&inner).await?;
            assert_eq!(dispatched.len(), 1, "one Run-Now: {dispatched:?}");
            assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
            s.stop().await?;
        }
    }
    Ok(())
}

/// A server that starts looks at every order with no call to prompt it. The
/// design relies on this to finish what a stop cut off. It holds today.
#[tokio::test]
async fn a_restart_looks_at_the_orders_without_being_asked() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (_, s) = enacted(&inner, serde_json::json!({})).await?;
        s.stop().await?;
        // A tick came due while it was stopped.
        let mut stored = inner.registry_value(STATE).await?.ok_or("no state")?;
        stored["next_tick"] = serde_json::json!(Utc::now() - TimeDelta::minutes(1));
        inner.put_registry(STATE, Some(stored)).await?;

        let s = Senate::open(inner.clone(), "alice").await?;
        let started = std::time::Instant::now();
        while runs(&inner).await?.0.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(5), "no tick");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        s.stop().await?;
    }
    Ok(())
}

/// A tick that falls while its order is paused is still due when the order is
/// resumed, and runs once. The design keeps this for a dispatch that it drops
/// because the order was paused. It holds today.
#[tokio::test]
async fn a_tick_missed_while_paused_runs_once_on_resume() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (_, s) = enacted(&inner, serde_json::json!({})).await?;
        let stored = inner.registry_value(STATE).await?.ok_or("no state")?;
        let due: DateTime<Utc> = serde_json::from_value(stored["next_tick"].clone())?;
        let now = due + TimeDelta::seconds(30);
        let (alice, sweep) = (Name::new("alice")?, Name::new("sweep")?);
        let set = async |change| {
            s.1.put_order_state(&alice, &at("ios"), &sweep, change)
                .await
        };
        set(OrderStateChange::Pause).await?;
        s.0.runtime.tick_standing_orders(now).await;
        assert!(runs(&inner).await?.0.is_empty());
        set(OrderStateChange::Resume).await?;
        s.0.runtime.tick_standing_orders(now).await;
        s.0.runtime.tick_standing_orders(now).await;
        assert_eq!(runs(&inner).await?.0.len(), 1);
        s.stop().await?;
    }
    Ok(())
}

/// A tick that was due dispatches its run and cannot store the state. Now:
/// the next look at the schedule finds the same tick due and runs it again.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_due_tick_is_dispatched_once() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        let stored = inner.registry_value(STATE).await?.ok_or("no state")?;
        let due: DateTime<Utc> = serde_json::from_value(stored["next_tick"].clone())?;
        let now = due + TimeDelta::seconds(30);
        store.next(1, Act::Fail, state);
        s.0.runtime.tick_standing_orders(now).await;
        assert!(store.spent());
        s.0.runtime.tick_standing_orders(now).await;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one tick was due: {dispatched:?}");
        s.stop().await?;
    }
    Ok(())
}

/// The completion note is in the log and the order's state is not stored. The
/// runner reports again. Now: a second note for the same run.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_completion_cut_off_after_its_note_is_recorded_once() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        let run = run_now(&s).await?;
        store.next(1, Act::Fail, state);
        assert!(complete(&s, &run).await.is_err());
        assert!(store.spent());
        // It succeeds or says that the run is over.
        let _ = complete(&s, &run).await;
        let (_, ended) = runs(&inner).await?;
        assert_eq!(ended.len(), 1, "one run ended: {ended:?}");
        s.stop().await?;
    }
    Ok(())
}

/// As above, and nobody reports again. Now: the run stays in flight in the
/// registry, and six hours later the log says that the run which ended with
/// a finding also failed for want of a report.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_run_that_the_log_says_ended_is_not_timed_out() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({})).await?;
        let run = run_now(&s).await?;
        store.next(1, Act::Fail, state);
        assert!(complete(&s, &run).await.is_err());
        assert!(store.spent());
        let later = Utc::now() + TimeDelta::hours(7);
        s.0.runtime.tick_standing_orders(later).await;
        let (_, ended) = runs(&inner).await?;
        assert_eq!(ended.len(), 1, "one run ended once: {ended:?}");
        s.stop().await?;
    }
    Ok(())
}

/// A delivery sets off a run and the order's state is not stored, so neither
/// is the delivery. The sender repeats it. Now: it is taken as new and sets
/// off a second run for the same matter.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_delivery_repeated_after_an_error_sets_off_one_run() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let (store, s) = enacted(&inner, serde_json::json!({"intake": {}})).await?;
        let path = Ok(("ios".into(), "sweep".into()));
        let issue = Ok(OrderTokenAdmin::Issue { label: None });
        let ctx = s.0.requests.clone();
        let issued = Box::pin(orders::tokens(ctx, s.local(), None, path, issue)).await?;
        let token = issued.token.ok_or("no token")?;
        let deliver = async || {
            let payload = OrderIntakePayload {
                id: "delivery-1".into(),
                matter: None,
                body: "the disk is full".into(),
            };
            let (ios, sweep) = (at("ios"), Name::new("sweep").unwrap());
            let taken = s.0.requests.intake(&token, &ios, &sweep, payload);
            taken.await.map_err(|e| format!("{e:?}"))
        };
        store.next(1, Act::Fail, state);
        assert!(deliver().await.is_err());
        assert!(store.spent());
        deliver().await?;
        let (dispatched, _) = runs(&inner).await?;
        assert_eq!(dispatched.len(), 1, "one delivery: {dispatched:?}");
        assert_eq!(in_flight(&inner).await?.as_ref(), dispatched.first());
        s.stop().await?;
    }
    Ok(())
}

/// A machine's claim is stored and its reply is lost. Now: the run counts as
/// claimed, no later claim is handed it, and it fails when it times out.
///
/// The design leaves open how a machine asks for such a run again, so the
/// request here may need a field once that is decided.
#[tokio::test]
#[ignore = "known fault, fails until docs/design/order-runs.md is implemented"]
async fn a_claim_with_a_lost_reply_can_be_made_again() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let scope = serde_json::json!({"kind": "worktree", "machine": "mbp", "repo": "senate"});
        let (store, s) = enacted(&inner, serde_json::json!({"scope": scope})).await?;
        let run = run_now(&s).await?;
        let claim = async || {
            let machine = serde_json::from_value(serde_json::json!({"machine": "mbp"}));
            let ctx = s.0.requests.clone();
            Box::pin(orders::claim(ctx, s.local(), Ok(machine.unwrap()))).await
        };
        store.next(1, Act::LoseReply, state);
        assert!(claim().await.is_err());
        assert!(store.spent());
        let again = claim().await?.run.map(|claimed| claimed.run_id);
        assert_eq!(again, Some(run), "the machine never learnt of its run");
        s.stop().await?;
    }
    Ok(())
}
