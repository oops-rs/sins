use kernel_consumer::{ALICE, BOB, Directory, start};
use sins::api::ThreadOperation;
use sins::engine::{
    Credentials,
    procedure::{ReadDelegation, ReadThreads, RequestTask, TaskCommand},
};
use sins::{Address, CommitteeId, EventId, Kind, NewEvent, meta};
use std::sync::Arc;

fn sender(name: &str) -> Address {
    Address::Senator(name.parse().unwrap())
}

#[tokio::test]
async fn an_approval_is_recorded_once_and_does_not_imply_delegation() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = start(dir.path(), Arc::new(Directory::default()))
        .await
        .unwrap();
    let client = kernel.client();
    let bob = Credentials::bearer(BOB);
    let committee = CommitteeId::new("platform").unwrap();
    client
        .append(
            &bob,
            NewEvent::new(committee.clone(), Kind::Note, sender("codex"), "here"),
        )
        .await
        .unwrap();
    let root = client
        .invoke(
            &Credentials::bearer(ALICE),
            RequestTask {
                id: EventId::new(),
                committee: committee.clone(),
                from: sender("alice"),
                to: sender("codex"),
                body: "check example".into(),
            },
        )
        .await
        .unwrap()
        .event;
    let board = client
        .invoke(&bob, ReadThreads(committee.clone(), Default::default()))
        .await
        .unwrap();
    assert!(board.threads.iter().any(|thread| thread.root == root.seq));
    let command = TaskCommand {
        id: EventId::new(),
        committee: committee.clone(),
        from: sender("bob"),
        root: root.seq,
        operation: ThreadOperation::Authorize { refuse: false },
    };
    let grant = client.invoke(&bob, command.clone()).await.unwrap();
    assert!(grant.event.meta.contains_key(meta::EXECUTION_AUTH));
    assert!(!grant.event.meta.contains_key(meta::DELEGATION_BUDGET));
    assert!(client.invoke(&bob, command).await.unwrap().duplicate);
    assert!(
        client
            .invoke(&bob, ReadDelegation(committee.clone(), root.seq))
            .await
            .unwrap()
            .is_none()
    );
    kernel.shutdown().await.unwrap();
}
