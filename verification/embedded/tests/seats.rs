use kernel_consumer::{ALICE, BOB, Directory, start};
use sins::{
    CommitteeId, CommitteeSeatAction, EventId, SenatorName,
    api::{SetCommitteeSeat, SetCommitteeVisibility},
    engine::{
        Credentials,
        procedure::{GetSeat, GetVisibility, ListSeatGrants, ReadPresence, SetSeat, SetVisibility},
    },
};
use std::sync::Arc;

#[tokio::test]
async fn private_membership_and_owned_seats_are_separate() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = start(dir.path(), Arc::new(Directory::default()))
        .await
        .unwrap();
    let client = kernel.client();
    let alice = Credentials::bearer(ALICE);
    let bob = Credentials::bearer(BOB);
    let room = CommitteeId::new("private-room").unwrap();
    let visibility = |members| {
        SetVisibility(
            room.clone(),
            SetCommitteeVisibility {
                private: true,
                members: Some(members),
                id: EventId::new(),
            },
        )
    };
    client.invoke(&alice, visibility(vec![])).await.unwrap();
    let read = || GetVisibility(room.clone());
    assert_eq!(client.invoke(&bob, read()).await.unwrap_err().status(), 404);
    client
        .invoke(&alice, visibility(vec![sins::Name::new("bob").unwrap()]))
        .await
        .unwrap();
    assert!(client.invoke(&bob, read()).await.unwrap().private);
    let outside = bob
        .clone()
        .from_committee(CommitteeId::new("another").unwrap());
    assert_eq!(
        client.invoke(&outside, read()).await.unwrap_err().status(),
        404
    );

    // A typed ID skips parsing, but still checks the caller and stream kind.
    let conference = CommitteeId::new("conf-private").unwrap();
    for (who, id, status) in [(&outside, &room, 404), (&bob, &conference, 403)] {
        assert_eq!(
            client
                .invoke(who, ReadPresence(id.clone()))
                .await
                .unwrap_err()
                .status(),
            status
        );
        assert_eq!(
            client
                .invoke(who, ListSeatGrants(id.clone()))
                .await
                .unwrap_err()
                .status(),
            status
        );
    }

    let agent: SenatorName = "codex".parse().unwrap();
    let set = |action, id| {
        SetSeat(
            room.clone(),
            SetCommitteeSeat {
                senator: agent.clone(),
                action,
                id,
                acted_by: None,
                duty: None,
                keep_alias: false,
            },
        )
    };
    let join = || set(CommitteeSeatAction::Join, EventId::new());
    assert_eq!(
        client.invoke(&alice, join()).await.unwrap_err().status(),
        403
    );
    client.invoke(&bob, join()).await.unwrap();
    let id = EventId::new();
    let remove = || set(CommitteeSeatAction::Unseat, id.clone());
    let first = client.invoke(&bob, remove()).await.unwrap();
    let retry = client.invoke(&bob, remove()).await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.seq, first.seq);
    assert!(
        client
            .invoke(&bob, GetSeat(room.clone(), agent.clone()))
            .await
            .unwrap()
            .unseated
    );
    assert_eq!(
        client
            .invoke(&bob, ListSeatGrants(room.clone()))
            .await
            .unwrap()
            .committee,
        room
    );
    kernel.shutdown().await.unwrap();
}
