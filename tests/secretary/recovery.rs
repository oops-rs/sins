//! A write whose reply is lost, or whose caller goes away, and what the server
//! does about it while it runs and when it starts.
use std::pin::Pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use sins::engine::{host::ops::Frame, procedure::Subscribe};

use super::*;

type Frames = Pin<Box<dyn Stream<Item = Frame> + Send>>;

/// An in-memory store and a SQLite one.
async fn stores(dir: &tempfile::TempDir) -> Result<[Arc<dyn LogStore>; 2]> {
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    Ok([memory(), storage::connect(&url).await?])
}

fn note(committee: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), Kind::Note, senator("worker"), body)
}

fn close(root: &Event) -> NewEvent {
    let status = StatusPayload::new(StatusState::Archived);
    NewEvent::new(
        root.committee.clone(),
        Kind::Status,
        senator("alice"),
        "stop",
    )
    .in_thread(root.seq)
    .with_meta(meta::STATUS, serde_json::json!(status))
}

/// What `who` reads on `committee` from now on, over one connection. It has
/// caught up: all that follows comes from the committee's writer.
async fn connected(s: &Senate, committee: &str, who: &str) -> Result<Frames> {
    let after = s.events(committee).await?.last().map(|e| e.seq);
    let query = serde_json::from_value(serde_json::json!({"senator": who, "after": after}))?;
    let open = Subscribe(at(committee), query, false);
    let frames = Box::pin(invoke(&s.0.requests, &s.remote("alice"), None, open)).await?;
    let mut frames: Frames = Box::pin(frames);
    assert!(matches!(frames.next().await, Some(Frame::Office(Some(_)))));
    let more = tokio::time::timeout(Duration::from_millis(20), frames.next()).await;
    assert!(more.is_err(), "{more:?}");
    Ok(frames)
}

/// The events `frames` brings, up to `last`. It fails if the stream ends.
async fn up_to(frames: &mut Frames, last: Seq) -> Result<Vec<Event>> {
    let mut events: Vec<Event> = Vec::new();
    while events.last().is_none_or(|e| e.seq < last) {
        match tokio::time::timeout(Duration::from_secs(5), frames.next()).await? {
            Some(Frame::Event(event)) => events.push((*event).clone()),
            Some(_) => {}
            None => return Err("the stream ended".into()),
        }
    }
    Ok(events)
}

/// Each connection brought exactly what the log holds after `before`.
async fn missed_nothing(
    s: &Senate,
    committee: &str,
    before: usize,
    streams: &mut [Frames],
) -> Result {
    let log = s.events(committee).await?.split_off(before);
    let last = log.last().expect("something was written").seq;
    for frames in streams {
        assert_eq!(up_to(frames, last).await?, log);
    }
    Ok(())
}

/// The copy is in the receiving log, its reply is lost, and something else is
/// written there before the sender repeats the request.
#[tokio::test]
async fn a_request_delivered_with_a_lost_reply_can_be_accepted() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::staffed(store.clone()).await?;
        let ask = across("ios", "ios-lead", "web");
        store.next(
            1,
            Act::LoseReply,
            |w| matches!(w, Write::Append(e) if e.committee == at("web") && e.meta.contains_key(meta::ORIGIN)),
        );
        assert!(s.send(ask.clone()).await.is_err());
        assert!(store.spent());
        s.send(note("web", "something else")).await?;
        let sent = s.send(ask).await?;
        let copy = s.delivered("web", &sent).await?.expect("delivered");
        assert!(s.state(&sent).await?.delivered);
        s.accept(&copy, "web-lead").await?;
        assert!(s.permit(&copy).await?.is_some());
        s.stop().await?;
    }
    Ok(())
}

/// The end of accepted work is stored and its reply lost. Everybody who was
/// connected all the while reads the whole log, in order.
#[tokio::test]
async fn work_closed_with_a_lost_reply_gives_no_permit() -> Result {
    let dir = tempfile::tempdir()?;
    for inner in stores(&dir).await? {
        let store = Faulty::over(inner);
        let s = Senate::staffed(store.clone()).await?;
        let root = s.send(request("ios", "clerk", "ios-lead")).await?;
        s.accept(&root, "ios-lead").await?;
        assert!(s.permit(&root).await?.is_some());
        let before = s.events("ios").await?.len();
        let mut streams = [
            connected(&s, "ios", "worker").await?,
            connected(&s, "ios", "alice").await?,
        ];

        let stop = close(&root);
        store.next(
            1,
            Act::LoseReply,
            |w| matches!(w, Write::Append(e) if e.kind == Kind::Status),
        );
        assert!(s.send(stop.clone()).await.is_err());
        assert!(store.spent());
        assert!(s.permit(&root).await?.is_none(), "before anything else");
        s.send(note("ios", "something else")).await?;
        let stored = s.send(stop.clone()).await?;
        assert_eq!(s.send(stop).await?, stored, "a retry stays a duplicate");
        assert!(s.permit(&root).await?.is_none());
        assert_eq!(s.events("ios").await?.len(), before + 2);
        missed_nothing(&s, "ios", before, &mut streams).await?;
        s.stop().await?;
    }
    Ok(())
}

/// Each failed append costs its caller an error. It ends no connection.
#[tokio::test]
async fn a_store_that_keeps_failing_ends_no_connection() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let before = s.events("ios").await?.len();
    let mut streams = [
        connected(&s, "ios", "worker").await?,
        connected(&s, "ios", "alice").await?,
    ];
    let ios = |w: &Write<'_>| matches!(w, Write::Append(e) if e.committee == at("ios"));
    let mut sent = Vec::new();
    for (act, stored) in [(Act::Fail, 0), (Act::LoseReply, 4), (Act::Fail, 4)] {
        store.next(4, act, ios);
        for n in 0..4 {
            let event = note("ios", &format!("{n}"));
            assert!(s.send(event.clone()).await.is_err());
            sent.push(event);
        }
        // A change of who chairs fails like any other write.
        store.next(1, Act::Fail, ios);
        assert!(s.appoint("ios", "next").await.is_err());
        assert!(store.spent());
        assert_eq!(s.events("ios").await?.len(), before + stored);
    }
    for event in &sent {
        s.send(event.clone()).await?;
    }
    s.appoint("ios", "next").await?;
    let log = s.events("ios").await?;
    assert_eq!(log.len(), before + sent.len() + 1);
    missed_nothing(&s, "ios", before, &mut streams).await?;
    s.stop().await
}

/// While the log cannot be read, nobody is answered from what the writer knew
/// before. Afterwards it goes on where it stopped.
#[tokio::test]
async fn nothing_is_answered_while_a_lost_event_cannot_be_read() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let root = s.send(request("ios", "clerk", "ios-lead")).await?;
    s.accept(&root, "ios-lead").await?;
    let before = s.events("ios").await?.len();
    let mut streams = [connected(&s, "ios", "worker").await?];

    store.unreadable.store(true, Relaxed);
    store.next(1, Act::LoseReply, |w| matches!(w, Write::Append(_)));
    assert!(s.send(close(&root)).await.is_err());
    for _ in 0..3 {
        assert_eq!(s.permit(&root).await.unwrap_err().status(), 503);
    }
    store.unreadable.store(false, Relaxed);
    assert!(s.permit(&root).await?.is_none());
    s.send(note("ios", "something else")).await?;
    missed_nothing(&s, "ios", before, &mut streams).await?;
    s.stop().await
}

/// A session's end is recorded once, also when the reply to it is lost.
#[tokio::test]
async fn a_presence_stored_with_a_lost_reply_is_not_written_again() -> Result {
    let store = Faulty::over(memory());
    let s = Senate::staffed(store.clone()).await?;
    let before = s.events("ios").await?.len();
    store.next(
        1,
        Act::LoseReply,
        |w| matches!(w, Write::Append(e) if e.kind == Kind::Presence),
    );
    for _ in 0..3 {
        s.heartbeat("ios", "worker", "alice", true).await?;
        // Another one would carry a later time, and so another ID.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(store.spent());
    let log = s.events("ios").await?.split_off(before);
    assert_eq!(log.len(), 1, "{log:?}");
    s.stop().await
}
