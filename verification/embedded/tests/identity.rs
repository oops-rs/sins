use kernel_consumer::{ALICE, Directory, start};
use sins::engine::Credentials;
use sins::engine::procedure::{Identify, ListAliases, ReadDirectory, ReadPresence, WhoAmI};
use sins::{Address, CommitteeId, Kind, NewEvent};
use std::sync::Arc;

#[tokio::test]
async fn discovery_tracks_the_same_log_and_checks_the_current_bearer() {
    let dir = tempfile::tempdir().unwrap();
    let auth = Arc::new(Directory::default());
    let kernel = start(dir.path(), auth.clone()).await.unwrap();
    let client = kernel.client();
    let alice = &Credentials::bearer(ALICE);
    let name = client.invoke(alice, Identify).await.unwrap();
    assert_eq!(name.as_str(), "alice");
    assert_eq!(client.invoke(alice, WhoAmI).await.unwrap().person, name);
    assert!(client.invoke(alice, ListAliases).await.unwrap().is_empty());

    let committee = CommitteeId::new("platform").unwrap();
    let note = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::senior(&name),
        "open",
    );
    let head = client.append(alice, note).await.unwrap().event.seq;
    let visible = client
        .invoke(alice, ReadDirectory(Default::default()))
        .await
        .unwrap();
    assert_eq!(visible.committees.len(), 1);
    assert_eq!(visible.committees[0].id, committee);
    assert_eq!(visible.committees[0].head, head);
    assert!(visible.committees[0].card.is_none());
    assert_eq!(
        client
            .invoke(alice, ReadPresence(committee))
            .await
            .unwrap()
            .head,
        head
    );

    auth.revoke(ALICE);
    assert_eq!(
        client
            .invoke(alice, ReadDirectory(Default::default()))
            .await
            .unwrap_err()
            .status(),
        401
    );
    kernel.shutdown().await.unwrap();
}
