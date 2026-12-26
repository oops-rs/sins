#![cfg(feature = "embedded")]

//! The SQLite store works through its calls in the order they were made,
//! whatever becomes of the callers.

use std::{task::Poll, time::Duration};

use sins::storage::{LogStore, SqliteStore};
use sins::{Address, CommitteeId, Kind, NewEvent, Seq};
use tokio::time::timeout;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Far longer than any test here needs. Only a call that never ends takes it.
const STUCK: Duration = Duration::from_secs(20);

fn note(n: usize) -> Result<NewEvent> {
    let room = CommitteeId::new("lab")?;
    let body = n.to_string();
    Ok(NewEvent::new(room, Kind::Note, Address::Committee, body))
}

/// Make the call without waiting for its answer. A quick one may have it
/// already, and must not be polled again.
async fn start<F: Future + Unpin>(call: &mut F) -> Option<F::Output> {
    match futures::poll!(call) {
        Poll::Ready(answer) => Some(answer),
        Poll::Pending => None,
    }
}

async fn stored(store: &dyn LogStore) -> Result<Vec<usize>> {
    let events = store
        .read(&CommitteeId::new("lab")?, Seq::ZERO, 1000)
        .await?;
    Ok(events
        .iter()
        .map(|e| e.body.parse())
        .collect::<std::result::Result<_, _>>()?)
}

/// The server writes through its lease and the embedding through the store it
/// opened. Both are one store, so they share one order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_take_effect_in_the_order_they_were_made() -> Result {
    let dir = tempfile::tempdir()?;
    let raw = SqliteStore::open(dir.path().join("log.db")).await?;
    let lease = raw.acquire_engine().await?.ok_or("no lease")?;
    let engine = lease.store();
    let mut kept = Vec::new();
    for n in 0..200 {
        let event = note(n)?;
        let mut call = if n % 2 == 0 {
            raw.append(event)
        } else {
            engine.append(event)
        };
        // Every third caller leaves.
        match start(&mut call).await {
            Some(answer) => drop(answer?),
            None if n % 3 != 0 => kept.push(call),
            None => {}
        }
    }
    for call in kept {
        call.await?;
    }
    assert_eq!(stored(&raw).await?, (0..200).collect::<Vec<_>>());
    Ok(())
}

/// A caller may hold a call it has started, for example in a `select!` loop,
/// and make another one before it goes on with the first.
#[tokio::test]
async fn a_call_that_is_no_longer_polled_does_not_hold_up_others() -> Result {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::open(dir.path().join("log.db")).await?;
    let mut idle = Vec::new();
    for n in 0..20 {
        let mut call = store.append(note(n)?);
        start(&mut call).await;
        idle.push(call);
    }
    timeout(STUCK, store.append(note(20)?)).await??;
    assert_eq!(stored(&store).await?, (0..=20).collect::<Vec<_>>());
    Ok(())
}

/// What a server started but did not wait for is over once its lease is
/// released, and does not reach the log behind the next writer's back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_lease_leaves_nothing_to_land_later() -> Result {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::open(dir.path().join("log.db")).await?;
    for round in 0..20 {
        let lease = store.acquire_engine().await?.ok_or("no lease")?;
        let engine = lease.store();
        let mut idle = Vec::new();
        for n in 0..20 {
            let mut call = engine.append(note(n)?);
            start(&mut call).await;
            idle.push(call);
        }
        timeout(STUCK, lease.release()).await?;
        timeout(STUCK, store.append(note(1000 + round)?)).await??;
        let before = stored(&store).await?;
        drop(idle);
        assert!(engine.append(note(0)?).await.is_err());
        assert_eq!(stored(&store).await?, before);
        assert_eq!(before.last(), Some(&(1000 + round)));
    }
    Ok(())
}

/// Closing takes its turn too: what was started before it is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_lets_earlier_calls_finish() -> Result {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log.db");
    let store = SqliteStore::open(&path).await?;
    for n in 0..50 {
        start(&mut store.append(note(n)?)).await;
    }
    timeout(STUCK, store.close()).await??;
    assert!(store.append(note(50)?).await.is_err());
    let store = SqliteStore::open(&path).await?;
    assert_eq!(stored(&store).await?, (0..50).collect::<Vec<_>>());
    Ok(())
}
