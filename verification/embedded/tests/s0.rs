use futures::StreamExt;
use kernel_consumer::{ALICE, BOB, CI, Directory, start};
use sins::{
    Address, CommitteeId, EventId, Kind, NewEvent,
    api::*,
    engine::{Credentials, Frame, procedure::*},
};
use std::{sync::Arc, time::Duration};
fn addr(s: &str) -> Address {
    Address::Senator(s.parse().unwrap())
}
fn committee() -> CommitteeId {
    CommitteeId::new("platform").unwrap()
}
fn note() -> NewEvent {
    NewEvent::new(committee(), Kind::Note, addr("alice"), "example note")
}
fn task() -> RequestTask {
    RequestTask {
        id: EventId::new(),
        committee: committee(),
        from: addr("alice"),
        to: addr("codex"),
        body: "check example".into(),
    }
}
fn read() -> ReadEvents {
    ReadEvents(committee(), EventsQuery::default())
}
#[tokio::test]
async fn contracts() {
    let dir = tempfile::tempdir().unwrap();
    let auth = Arc::new(Directory::default());
    let k = start(dir.path(), auth.clone()).await.unwrap();
    let c = k.client();
    let w = &Credentials::bearer(ALICE);
    let n = note();
    let sizes = [
        std::mem::size_of_val(&c.append(w, n.clone())),
        std::mem::size_of_val(&c.invoke(w, AppendEvent(n.clone()))),
        std::mem::size_of_val(&c.invoke(w, task())),
    ];
    eprintln!("append / typed / request future bytes {sizes:?}");
    assert!(sizes.iter().all(|&v| v <= 2048));
    let first = c.invoke(w, AppendEvent(n.clone())).await.unwrap();
    assert_eq!(first.event, c.append(w, n).await.unwrap().event);
    c.append(
        &Credentials::bearer(BOB),
        NewEvent::new(committee(), Kind::Note, addr("codex"), "here"),
    )
    .await
    .unwrap();
    let page = EventsQuery {
        after: first.event.seq,
        limit: Some(1),
    };
    let replay = c.invoke(w, ReadEvents(committee(), page)).await.unwrap();
    assert_eq!(replay, c.events(w, &committee(), page).await.unwrap());
    assert_eq!(replay.events.len(), 1);
    assert!(replay.events[0].seq > first.event.seq);

    // Resume both readers at the same cursor, then compare replay and live delivery.
    let query = StreamQuery {
        after: first.event.seq,
        senator: None,
    };
    let typed = c
        .invoke(w, Subscribe(committee(), query.clone(), false))
        .await
        .unwrap();
    let direct = c.subscribe(w, &committee(), query, false).await.unwrap();
    let t = task();
    let receipt = c.invoke(w, t.clone()).await.unwrap();
    assert_eq!(receipt.event.kind, Kind::Request);
    let retry = c.append(w, t.clone().into()).await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.event, receipt.event);
    tokio::time::timeout(Duration::from_secs(3), async {
        for mut stream in [typed, direct] {
            let mut replayed = false;
            loop {
                if let Frame::Event(e) = stream.next().await.unwrap() {
                    if !replayed {
                        assert_eq!(*e, replay.events[0]);
                        replayed = true;
                    }
                    if e.seq == receipt.event.seq {
                        assert_eq!(*e, receipt.event);
                        break;
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    let ci = &Credentials::bearer(CI);
    let denied = RequestTask {
        from: addr("ci"),
        ..task()
    };
    assert_eq!(
        c.invoke(ci, denied.clone()).await.unwrap_err().status(),
        403
    );
    assert_eq!(c.append(ci, denied.into()).await.unwrap_err().status(), 403);
    k.shutdown().await.unwrap();
    assert_eq!(c.invoke(w, read()).await.unwrap_err().status(), 503);
    let k = start(dir.path(), auth).await.unwrap();
    assert!(k.client().invoke(w, t).await.unwrap().duplicate);
    k.shutdown().await.unwrap();
}
#[tokio::test]
async fn submission_is_lazy_bounded_and_correlated() {
    let dir = tempfile::tempdir().unwrap();
    let auth = Arc::new(Directory::default());
    let k = start(dir.path(), auth.clone()).await.unwrap();
    let c = k.client();
    let w = &Credentials::bearer(ALICE);
    c.append(w, note()).await.unwrap();
    drop(c.submit(w, [AppendEvent(note())], 1.try_into().unwrap()));
    assert_eq!(c.invoke(w, read()).await.unwrap().events.len(), 1);
    let mut indexed = std::collections::BTreeMap::new();
    let ops = [
        AppendEvent(note()),
        AppendEvent(NewEvent::new(committee(), Kind::Note, addr("bob"), "wrong")),
        AppendEvent(note()),
    ];
    let ids = ops.each_ref().map(|x| x.0.id.clone());
    let mut s = Box::pin(c.submit(w, ops, 2.try_into().unwrap()));
    while let Some(x) = s.next().await {
        assert!(indexed.insert(x.index, x.result).is_none());
    }
    assert_eq!(indexed.len(), 3);
    for i in [0, 2] {
        assert_eq!(indexed[&i].as_ref().unwrap().event.id, ids[i]);
    }
    assert_eq!(indexed[&1].as_ref().unwrap_err().status(), 403);
    let mut pending = Box::pin(c.submit(w, [read(), read()], 1.try_into().unwrap()));
    assert!(pending.next().await.unwrap().result.is_ok());
    auth.revoke(ALICE);
    assert_eq!(
        pending.next().await.unwrap().result.unwrap_err().status(),
        401
    );
    assert!(pending.next().await.is_none());
    k.shutdown().await.unwrap();
}
