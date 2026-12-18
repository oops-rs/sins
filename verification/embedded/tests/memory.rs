use kernel_consumer::{ALICE, Directory, start};
use sins::{
    Address, CommitteeId, Kind, NewEvent,
    api::{Cursor, CursorQuery, MemoryQuery, SearchQuery},
    engine::{
        Credentials,
        procedure::{GetCursor, PutCursor, ReadBrief, ReadMemory, SearchEvents},
    },
};
use std::sync::Arc;

#[tokio::test]
async fn projections_and_owned_positions_follow_the_same_log() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = start(dir.path(), Arc::new(Directory::default()))
        .await
        .unwrap();
    let c = kernel.client();
    let who = &Credentials::bearer(ALICE);
    let id = CommitteeId::new("platform").unwrap();
    let note = NewEvent::new(
        id.clone(),
        Kind::Note,
        Address::Senator("alice".parse().unwrap()),
        "quartz",
    );
    let event = c.append(who, note).await.unwrap().event;
    let hits = c
        .invoke(
            who,
            SearchEvents(
                id.clone(),
                SearchQuery {
                    q: "QUARTZ".into(),
                    limit: Some(1),
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(hits.events.as_slice(), std::slice::from_ref(&event));
    assert_eq!(
        c.invoke(who, ReadBrief(id.clone())).await.unwrap().head,
        event.seq
    );
    // An ordinary note is searchable but never a memory point.
    assert!(
        c.invoke(who, ReadMemory(id.clone(), MemoryQuery::default()))
            .await
            .unwrap()
            .points
            .is_empty()
    );

    let cursor = Cursor { seq: event.seq };
    c.invoke(
        who,
        PutCursor {
            committee: id.clone(),
            name: "reader".into(),
            senator: None,
            cursor,
        },
    )
    .await
    .unwrap();
    let peek = |senator| GetCursor {
        committee: id.clone(),
        name: "reader".into(),
        query: CursorQuery {
            senator,
            peek: true,
        },
    };
    assert_eq!(c.invoke(who, peek(None)).await.unwrap(), cursor);
    // Bob owns codex. Peek must still honor ownership.
    assert_eq!(
        c.invoke(who, peek(Some("codex".parse().unwrap())))
            .await
            .unwrap_err()
            .status(),
        403
    );
    kernel.shutdown().await.unwrap();
}
