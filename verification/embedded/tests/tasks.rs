use kernel_consumer::{ALICE, BOB, Directory, start};
use sins::api::ThreadOperation;
use sins::engine::{
    Credentials,
    procedure::{PreviewDelegation, ReadDelegation, ReadThreads, RequestTask, TaskCommand},
};
use sins::{Address, CommitteeId, EventId, Kind, NewEvent, meta};
use std::sync::Arc;

fn sender(name: &str) -> Address {
    Address::Senator(name.parse().unwrap())
}

#[tokio::test]
async fn approval_is_bound_to_the_preview_and_does_not_imply_delegation() {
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
    let preview = client
        .invoke(&bob, PreviewDelegation(committee.clone(), root.seq))
        .await
        .unwrap();
    assert_eq!(preview.root_id, root.id);
    let approve = |preview| TaskCommand {
        id: EventId::new(),
        committee: committee.clone(),
        from: sender("bob"),
        root: root.seq,
        operation: ThreadOperation::ConfirmAuthorization { preview },
    };
    let mut stale = preview.clone();
    stale.root_id = EventId::new();
    assert_eq!(
        client
            .invoke(&bob, approve(stale))
            .await
            .unwrap_err()
            .status(),
        403
    );
    let command = approve(preview);
    let grant = client.invoke(&bob, command.clone()).await.unwrap();
    assert!(grant.event.meta.contains_key(meta::EXECUTION_AUTH));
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

/// With a real chair and a worker under the same owner, approval grants a
/// bounded delegation. Replay must not resurrect a withdrawn grant.
#[tokio::test]
async fn chair_delegation_and_revocation_survive_restart() {
    for ceiling in [None, Some(0), Some(u8::MAX)] {
        check_chair_delegation(ceiling).await;
    }
}

async fn check_chair_delegation(ceiling: Option<u8>) {
    use sins::{
        Kernel, Name, SeatedAgent,
        engine::procedure::{AppendEvent, PutChair, SendHeartbeat},
    };
    let dir = tempfile::tempdir().unwrap();
    let open = || async {
        let mut config = kernel_consumer::config(dir.path());
        config.service_run_limit = ceiling;
        config.delegation.max_children = 3;
        for (agent, owner) in [("worker", "bob"), ("requester", "alice")] {
            config.roster.agents.push(SeatedAgent::new(
                agent.parse().unwrap(),
                Name::new(owner).unwrap(),
            ));
        }
        let store = sins::storage::connect(&config.database_url).await.unwrap();
        Kernel::builder(config, store)
            .auth(Arc::new(Directory::default()))
            .start_embedded()
            .await
            .unwrap()
    };
    let kernel = open().await;
    let c = kernel.client();
    let room = CommitteeId::new("ios").unwrap();
    let bob = &Credentials::bearer(BOB);
    for agent in ["codex", "worker"] {
        c.invoke(
            bob,
            AppendEvent(NewEvent::new(
                room.clone(),
                Kind::Note,
                sender(agent),
                "ready",
            )),
        )
        .await
        .unwrap();
        c.invoke(
            bob,
            SendHeartbeat(
                room.clone(),
                sins::api::Heartbeat {
                    agent: agent.parse().unwrap(),
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: sins::Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                },
            ),
        )
        .await
        .unwrap();
    }
    c.invoke(
        bob,
        PutChair {
            committee: room.clone(),
            senator: "codex".parse().unwrap(),
            acted_by: None,
        },
    )
    .await
    .unwrap();
    let parent = c
        .invoke(
            &Credentials::bearer(ALICE),
            RequestTask {
                id: EventId::new(),
                committee: room.clone(),
                from: sender("requester"),
                to: sender("codex"),
                body: "verify fix".into(),
            },
        )
        .await
        .unwrap()
        .event;
    let preview = c
        .invoke(bob, PreviewDelegation(room.clone(), parent.seq))
        .await
        .unwrap();
    assert_eq!(preview.budget.map(|b| b.limit), Some(3));
    let command = |from: &str, operation| TaskCommand {
        id: EventId::new(),
        committee: room.clone(),
        from: sender(from),
        root: parent.seq,
        operation,
    };
    c.invoke(
        bob,
        command("bob", ThreadOperation::ConfirmAuthorization { preview }),
    )
    .await
    .unwrap();
    let assign = || {
        command(
            "codex",
            ThreadOperation::Delegate {
                worker: "worker".parse().unwrap(),
                body: "reproduce".into(),
            },
        )
    };
    let assignment = assign();
    let child = c.invoke(bob, assignment.clone()).await.unwrap().event;
    let permit = || ReadDelegation(room.clone(), child.seq);
    let active = c.invoke(bob, permit()).await.unwrap().unwrap();
    assert_eq!(active.event_id, child.id);
    assert!(c.invoke(bob, assignment).await.unwrap().duplicate);
    c.invoke(bob, command("bob", ThreadOperation::RevokeDelegation))
        .await
        .unwrap();
    assert!(c.invoke(bob, permit()).await.unwrap().is_none());
    kernel.shutdown().await.unwrap();
    let reopened = open().await;
    let c = reopened.client();
    assert!(c.invoke(bob, permit()).await.unwrap().is_none());
    assert_eq!(c.invoke(bob, assign()).await.unwrap_err().status(), 403);
    reopened.shutdown().await.unwrap();
}
