//! What a host does with the kernel, through `Client` alone: set
//! up committees and members, delegate and track a task, keep memory,
//! approve, and pick up after a restart on the same SQLite log.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use kernel_consumer::{ALICE, BOB, CI, Directory, start};
use sins::Client;
use sins::api::{
    EventsQuery, MemoryQuery, ProposalAction, ResolveProposalRequest, StreamQuery, ThreadOperation,
    ThreadsQuery,
};
use sins::engine::{ApiFailure, Credentials, Frame};
use sins::{
    Address, CommitteeId, Event, EventId, Kind, MemoryPayload, NewEvent, ProposalEffect,
    ProposalPayload, ProposalState, SenatorName, Seq, StatusPayload, StatusState, meta,
};

const WAIT: Duration = Duration::from_secs(5);

fn platform() -> CommitteeId {
    CommitteeId::new("platform").unwrap()
}

fn billing() -> CommitteeId {
    CommitteeId::new("billing").unwrap()
}

fn senator(handle: &str) -> Address {
    Address::Senator(handle.parse().unwrap())
}

fn refused<T: std::fmt::Debug>(result: Result<T, ApiFailure>) -> (u16, &'static str) {
    let failure = result.unwrap_err();
    (failure.status(), failure.code())
}

async fn write(client: &Client, token: &str, event: NewEvent) -> Event {
    client
        .append(&Credentials::bearer(token), event)
        .await
        .unwrap()
        .event
}

fn status(root: Seq, from: &str, state: StatusState) -> NewEvent {
    let payload = StatusPayload::new(state);
    NewEvent::new(platform(), Kind::Status, senator(from), "")
        .in_thread(root)
        .with_meta(meta::STATUS, serde_json::to_value(payload).unwrap())
}

/// The thread at `root` on `committee`'s board, as `token` sees it.
async fn thread_state(client: &Client, token: &str, root: Seq) -> Option<StatusState> {
    let query = ThreadsQuery {
        include_archived: true,
        ..Default::default()
    };
    client
        .threads(&Credentials::bearer(token), &platform(), query)
        .await
        .unwrap()
        .threads
        .into_iter()
        .find(|thread| thread.root == root)
        .map(|thread| thread.state)
}

/// Everything the consumer reads back after a restart.
#[derive(Debug, PartialEq)]
struct Seen {
    events: Vec<Event>,
    threads: serde_json::Value,
    memory: serde_json::Value,
}

async fn seen(client: &Client) -> Seen {
    let alice = Credentials::bearer(ALICE);
    let events = client
        .events(&alice, &platform(), EventsQuery::default())
        .await
        .unwrap()
        .events;
    let threads = client
        .threads(
            &alice,
            &platform(),
            ThreadsQuery {
                include_archived: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let memory = client
        .memory(
            &alice,
            &platform(),
            MemoryQuery {
                all: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    Seen {
        events,
        threads: serde_json::to_value(threads).unwrap(),
        memory: serde_json::to_value(memory).unwrap(),
    }
}

#[tokio::test]
async fn a_host_runs_an_organization_through_the_kernel_and_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let auth = Arc::new(Directory::default());
    let senate = start(dir.path(), auth.clone()).await.unwrap();
    let client = senate.client();
    let alice = Credentials::bearer(ALICE);
    let bob = Credentials::bearer(BOB);

    // Organization: committees open with their first event; people come
    // from the roster; Bob's agent is seated at its first contact.
    write(
        &client,
        ALICE,
        NewEvent::new(platform(), Kind::Note, senator("alice"), "platform"),
    )
    .await;
    write(
        &client,
        ALICE,
        NewEvent::new(billing(), Kind::Note, senator("alice"), "billing"),
    )
    .await;
    write(
        &client,
        BOB,
        NewEvent::new(platform(), Kind::Note, senator("codex"), "here"),
    )
    .await;
    let me = client.me(&bob).await.unwrap();
    assert_eq!(me.committees, [billing(), platform()]);
    assert_eq!(me.agents, ["codex".parse::<SenatorName>().unwrap()]);
    assert_eq!(
        refused(
            client
                .append(
                    &alice,
                    NewEvent::new(platform(), Kind::Note, senator("codex"), "not mine")
                )
                .await
        ),
        (403, "forbidden"),
        "a person writes only as themselves or their own agents"
    );
    assert_eq!(
        refused(client.me(&Credentials::bearer("nobody")).await),
        (401, "unauthorized")
    );

    // Delegation: Alice asks Bob's agent; a service may not hand out work.
    let request = NewEvent::new(
        platform(),
        Kind::Request,
        senator("alice"),
        "rotate the keys",
    )
    .to(senator("codex"));
    assert_eq!(
        refused(
            client
                .append(
                    &Credentials::bearer(CI),
                    NewEvent::new(platform(), Kind::Request, senator("ci"), "deploy")
                        .to(senator("codex"))
                )
                .await
        ),
        (403, "forbidden")
    );
    let root = write(&client, ALICE, request.clone()).await;
    let retried = client.append(&alice, request).await.unwrap();
    assert!(retried.duplicate, "the same id is the same request");
    assert_eq!(retried.event, root);

    // Approval of the work: a person authorizes it, acting as themselves;
    // an agent or a service does not. One decision per request.
    let decide = |by: &str, refuse: bool| {
        ThreadOperation::Authorize { refuse }.append_command(
            platform(),
            senator(by),
            root.seq,
            EventId::new(),
        )
    };
    assert_eq!(
        refused(client.append(&bob, decide("codex", false)).await),
        (403, "forbidden")
    );
    assert_eq!(
        refused(
            client
                .append(&Credentials::bearer(CI), decide("ci", false))
                .await
        ),
        (403, "forbidden")
    );
    let authorize = decide("bob", false);
    let grant = write(&client, BOB, authorize.clone()).await;
    assert!(grant.meta.contains_key(meta::EXECUTION_AUTH));
    let again = client.append(&bob, authorize).await.unwrap();
    assert!(again.duplicate, "the same decision, retried");
    assert_eq!(again.event, grant);
    assert_eq!(
        refused(client.append(&alice, decide("alice", true)).await),
        (409, "conflict"),
        "the opposite decision"
    );

    // Codex follows its committee as itself and sees the work, authorized.
    let mut stream = client
        .subscribe(
            &bob,
            &platform(),
            StreamQuery {
                after: Seq::ZERO,
                senator: Some("codex".parse().unwrap()),
            },
            false,
        )
        .await
        .unwrap();
    let mut seqs = Vec::new();
    while !seqs.contains(&grant.seq) {
        let frame = tokio::time::timeout(WAIT, stream.next())
            .await
            .unwrap()
            .unwrap();
        if let Frame::Event(event) = frame {
            seqs.push(event.seq);
        }
    }
    assert!(seqs.contains(&root.seq));

    // Tracking: the board follows the thread through its states.
    write(
        &client,
        BOB,
        status(root.seq, "codex", StatusState::Processing),
    )
    .await;
    assert_eq!(
        thread_state(&client, ALICE, root.seq).await,
        Some(StatusState::Processing)
    );
    let answer = NewEvent::new(platform(), Kind::Answer, senator("codex"), "rotated")
        .in_thread(root.seq)
        .to(senator("alice"));
    write(&client, BOB, answer).await;
    write(
        &client,
        ALICE,
        status(root.seq, "alice", StatusState::Archived),
    )
    .await;
    assert_eq!(
        thread_state(&client, BOB, root.seq).await,
        Some(StatusState::Archived)
    );

    // Memory: the Speaker's desk keeps a point; a person corrects it; an
    // agent writes none.
    let decision = write(
        &client,
        ALICE,
        NewEvent::new(
            platform(),
            Kind::Decision,
            senator("alice"),
            "keys rotate every 90 days",
        ),
    )
    .await;
    let point = |from: Address, payload: MemoryPayload, text: &str| {
        NewEvent::new(platform(), Kind::Note, from, text)
            .with_meta(meta::MEMORY, payload.to_value())
    };
    let kept = write(
        &client,
        ALICE,
        point(
            Address::Speaker,
            MemoryPayload::Point {
                refs: vec![decision.seq],
                supersedes: Vec::new(),
                digest: None,
            },
            "Keys rotate every 90 days.",
        ),
    )
    .await;
    assert_eq!(
        refused(
            client
                .append(
                    &bob,
                    point(
                        senator("codex"),
                        MemoryPayload::Point {
                            refs: Vec::new(),
                            supersedes: Vec::new(),
                            digest: None
                        },
                        "mine"
                    )
                )
                .await
        ),
        (403, "forbidden")
    );
    write(
        &client,
        BOB,
        point(
            senator("bob"),
            MemoryPayload::Correct {
                target: kept.seq,
                refs: Vec::new(),
            },
            "Keys rotate every 30 days.",
        ),
    )
    .await;
    let found = client
        .memory(
            &bob,
            &platform(),
            MemoryQuery {
                q: "rotate".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        found
            .points
            .iter()
            .map(|hit| hit.point.text.as_str())
            .collect::<Vec<_>>(),
        ["Keys rotate every 30 days."]
    );

    // Approval of a decision: an agent proposes, a person resolves.
    let proposal = ProposalPayload {
        v: 1,
        title: "Adopt the 30-day rotation".into(),
        resolution: "Keys rotate every 30 days.".into(),
        effect: ProposalEffect::Decision,
        origin_order: None,
        origin_order_rev: None,
        matters: Vec::new(),
        supersedes: None,
    };
    let opened = write(
        &client,
        BOB,
        NewEvent::new(platform(), Kind::Note, senator("codex"), "why")
            .with_meta(meta::PROPOSAL, proposal.value()),
    )
    .await;
    let resolve = |revision: &EventId| ResolveProposalRequest {
        action: ProposalAction::Approve,
        expected_revision: revision.clone(),
    };
    assert_eq!(
        refused(
            client
                .resolve_proposal(
                    &Credentials::bearer(CI),
                    &platform(),
                    opened.seq,
                    resolve(&opened.id)
                )
                .await
        ),
        (403, "forbidden"),
        "a service does not resolve"
    );
    assert_eq!(
        refused(
            client
                .resolve_proposal(&alice, &platform(), opened.seq, resolve(&EventId::new()))
                .await
        ),
        (409, "conflict"),
        "a stale revision"
    );
    let resolved = client
        .resolve_proposal(&alice, &platform(), opened.seq, resolve(&opened.id))
        .await
        .unwrap();
    assert_eq!(resolved.proposal.state, ProposalState::Approved);
    assert_eq!(
        refused(
            client
                .resolve_proposal(&alice, &platform(), opened.seq, resolve(&opened.id))
                .await
        ),
        (409, "conflict"),
        "resolved once"
    );

    // Revocation: the host withdraws Bob's bearer.
    auth.revoke(BOB);
    assert_eq!(refused(client.me(&bob).await), (401, "unauthorized"));
    drop(stream);

    // Restart on the same log: the same events, board and memory; the same
    // request id is still the same request; the stopped client is refused.
    let before = seen(&client).await;
    senate.shutdown().await.unwrap();
    assert_eq!(refused(client.me(&alice).await), (503, "internal"));
    let again = start(dir.path(), auth.clone()).await.unwrap();
    let client = again.client();
    assert_eq!(seen(&client).await, before);
    let retried = client
        .append(
            &alice,
            NewEvent::new(
                platform(),
                Kind::Request,
                senator("alice"),
                "rotate the keys",
            )
            .to(senator("codex"))
            .with_id(root.id.clone()),
        )
        .await
        .unwrap();
    assert!(retried.duplicate);
    assert_eq!(retried.event, root);
    assert_eq!(refused(client.me(&bob).await), (401, "unauthorized"));
    again.shutdown().await.unwrap();
}
