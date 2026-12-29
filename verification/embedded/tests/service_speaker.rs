//! A service may dispatch to the named chair without gaining the right to approve.
use kernel_consumer::{ALICE, BOB, CI, Directory, config};
use sins::{
    Address, CommitteeId, EventId, Kernel, Kind, Name, Seq,
    api::{Heartbeat, ThreadOperation},
    engine::{Credentials, ServiceSpeakerPolicy},
    meta,
    procedure::{PutChair, ReadEvents, RequestTask, SendHeartbeat, TaskCommand},
};
use std::{path::Path, sync::Arc};

async fn open(path: &Path, enable: bool) -> Kernel {
    let mut cfg = config(path);
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    let store = sins::storage::connect(&cfg.database_url).await.unwrap();
    let mut builder = Kernel::builder(cfg, store).auth(Arc::new(Directory::default()));
    if enable {
        builder = builder.service_speaker(ServiceSpeakerPolicy::new(
            Name::new("ci").unwrap(),
            [("ios".parse().unwrap(), "codex".parse().unwrap())],
        ));
    }
    builder.start_embedded().await.unwrap()
}

fn task(room: &str, target: &str) -> RequestTask {
    RequestTask {
        id: EventId::new(),
        committee: room.parse().unwrap(),
        from: Address::Speaker,
        to: Address::Senator(target.parse().unwrap()),
        body: "Reproduce the reported issue".into(),
    }
}

fn heartbeat(room: CommitteeId, agent: &str) -> SendHeartbeat {
    SendHeartbeat(
        room,
        Heartbeat {
            agent: agent.parse().unwrap(),
            dir: None,
            branch: None,
            sessions: 1,
            cursor: Seq::ZERO,
            left: false,
            paused: false,
            hosted: None,
        },
    )
}

#[tokio::test]
async fn service_dispatch_is_bound_to_the_current_office_route_and_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = open(dir.path(), true).await;
    let client = kernel.client();
    let ci = &Credentials::bearer(CI);
    let bob = &Credentials::bearer(BOB);
    let ios: CommitteeId = "ios".parse().unwrap();
    let chair = |committee, agent: &str| PutChair {
        committee,
        senator: agent.parse().unwrap(),
        acted_by: None,
    };
    // Both committees have the same chair. Only one is in the allowlist.
    for room in [ios.clone(), "android".parse().unwrap()] {
        for (token, agent) in [(BOB, "codex"), (ALICE, "desk")] {
            client
                .invoke(&Credentials::bearer(token), heartbeat(room.clone(), agent))
                .await
                .unwrap();
        }
        client.invoke(bob, chair(room, "codex")).await.unwrap();
    }
    let dispatch = task("ios", "codex");
    for (actor, input) in [
        (bob, dispatch.clone()),
        (ci, task("android", "codex")),
        (ci, task("ios", "desk")),
    ] {
        assert_eq!(client.invoke(actor, input).await.unwrap_err().status(), 403);
    }
    // A policy does not grant general office provenance or cross-committee routing.
    let cross = Credentials::bearer(CI).from_committee("android".parse().unwrap());
    assert_eq!(
        client
            .invoke(&cross, dispatch.clone())
            .await
            .unwrap_err()
            .status(),
        403
    );
    let plain = sins::NewEvent::from(dispatch.clone());
    let mut as_principal = plain.clone();
    as_principal.from = Address::Senator("ci".parse().unwrap());
    let mut wildcard = plain.clone();
    wildcard.to = vec![Address::AnyAgent];
    for denied in [
        as_principal,
        wildcard,
        plain.clone().in_thread(Seq(1)),
        plain
            .clone()
            .with_meta(meta::ACTED_BY, serde_json::json!("ci")),
        plain
            .clone()
            .with_meta(meta::EXECUTION_AUTH, serde_json::json!({})),
        plain.with_meta(meta::INTENDED, serde_json::json!("android::senator::codex")),
    ] {
        assert_eq!(client.append(ci, denied).await.unwrap_err().status(), 403);
    }
    let first = client.invoke(ci, dispatch.clone()).await.unwrap();
    assert!(!first.duplicate);
    let root = first.event;
    assert_eq!(root.kind, Kind::Request);
    assert_eq!(root.from, Address::Senator("ci".parse().unwrap()));
    assert_eq!(root.to, vec![dispatch.to.clone()]);
    assert_eq!(root.meta[meta::ACTED_BY], "ci");
    assert!(!root.meta.contains_key(meta::EXECUTION_AUTH));
    let page = client
        .invoke(bob, ReadEvents(ios.clone(), Default::default()))
        .await
        .unwrap();
    assert!(
        page.events
            .iter()
            .filter(|e| e.thread == Some(root.seq))
            .filter_map(sins::TriagePayload::of)
            .any(|t| t.verdict == sins::TriageVerdict::NeedsHuman
                && t.rule.as_deref() == Some("request"))
    );
    let retry = client.invoke(ci, dispatch.clone()).await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.event, root);
    let mut changed = dispatch.clone();
    changed.body = "different issue".into();
    assert_eq!(client.invoke(ci, changed).await.unwrap_err().status(), 409);
    let approve = TaskCommand {
        id: EventId::new(),
        committee: ios.clone(),
        root: root.seq,
        from: Address::Senator("ci".parse().unwrap()),
        operation: ThreadOperation::Authorize { refuse: false },
    };
    assert_eq!(
        client
            .invoke(ci, approve.clone())
            .await
            .unwrap_err()
            .status(),
        403
    );
    let human = client
        .invoke(
            bob,
            TaskCommand {
                from: Address::Senator("bob".parse().unwrap()),
                ..approve
            },
        )
        .await
        .unwrap();
    assert!(human.event.meta.contains_key(meta::EXECUTION_AUTH));
    client
        .invoke(bob, chair(ios.clone(), "desk"))
        .await
        .unwrap();
    // The route is closed for new work. What was filed before keeps its receipt.
    let repeat = client.invoke(ci, dispatch.clone()).await.unwrap();
    assert!(repeat.duplicate);
    assert_eq!(repeat.event, root);
    for target in ["codex", "desk"] {
        assert_eq!(
            client
                .invoke(ci, task("ios", target))
                .await
                .unwrap_err()
                .status(),
            403
        );
    }
    client
        .invoke(bob, chair(ios.clone(), "codex"))
        .await
        .unwrap();
    kernel.shutdown().await.unwrap();

    // Same roster, same SQLite log, same chair. Omit only the policy.
    let reopened = open(dir.path(), false).await;
    let c = reopened.client();
    let refused = c.invoke(ci, task("ios", "codex")).await.unwrap_err();
    assert_eq!(refused.status(), 403);
    let repeat = c.invoke(ci, dispatch.clone()).await.unwrap();
    assert!(repeat.duplicate);
    assert_eq!(repeat.event, root);
    // Somebody else's call, and other work under the same ID, are no repeat.
    let mut changed = dispatch.clone();
    changed.body = "different issue".into();
    for (actor, request) in [(bob, dispatch), (ci, changed)] {
        assert_eq!(c.invoke(actor, request).await.unwrap_err().status(), 403);
    }
    let page = c
        .invoke(bob, ReadEvents(ios, Default::default()))
        .await
        .unwrap();
    let requests: Vec<_> = page
        .events
        .into_iter()
        .filter(|e| e.kind == Kind::Request)
        .collect();
    assert_eq!(requests, vec![root]);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_routes_and_inferred_authority_fail_before_serving() {
    let dir = tempfile::tempdir().unwrap();
    let route: (CommitteeId, sins::SenatorName) =
        ("ios".parse().unwrap(), "codex".parse().unwrap());
    for (speaker, owner, routes) in [
        (None, "ci", vec![route.clone()]),
        (Some("senator::desk"), "ci", vec![route.clone()]),
        (Some("senator::alice"), "alice", vec![route.clone()]),
        (Some("senator::ci"), "ci", vec![]),
        (
            Some("senator::ci"),
            "ci",
            vec![route.clone(), route.clone()],
        ),
        (
            Some("senator::ci"),
            "ci",
            vec![(route.0.clone(), "missing".parse().unwrap())],
        ),
        (
            Some("senator::ci"),
            "ci",
            vec![(route.0.clone(), "bob".parse().unwrap())],
        ),
    ] {
        let mut cfg = config(dir.path());
        cfg.roster.speaker = speaker.map(|n| n.parse().unwrap());
        let store = sins::storage::connect("memory:").await.unwrap();
        let result = Kernel::builder(cfg, store)
            .service_speaker(ServiceSpeakerPolicy::new(Name::new(owner).unwrap(), routes))
            .start_embedded()
            .await;
        assert!(
            matches!(result, Err(sins::engine::ServerError::Config(_))),
            "{speaker:?} as {owner}"
        );
    }
}

/// No human principal, admin handle, provider or synthetic human token.
#[tokio::test]
async fn a_service_can_dispatch_to_its_own_chair_but_not_as_a_human() {
    use sins::{Principal, PrincipalKind, SeatedAgent, procedure::WhoAmI};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    // Disabling executor registrations leaves the explicitly granted route usable.
    cfg.service_run_limit = Some(0);
    let service = Name::new("ci").unwrap();
    let room: CommitteeId = "ios".parse().unwrap();
    let chair: sins::SenatorName = "codex".parse().unwrap();
    cfg.roster.principals = vec![Principal::of_kind(service.clone(), PrincipalKind::Service)];
    cfg.roster.agents = vec![SeatedAgent::new(chair.clone(), service.clone())];
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    let auth = Arc::new(Directory::default());
    let kernel = Kernel::builder(cfg, sins::storage::connect("memory:").await.unwrap())
        .auth(auth.clone())
        .service_speaker(ServiceSpeakerPolicy::new(
            service,
            [(room.clone(), chair.clone())],
        ))
        .start_embedded()
        .await
        .unwrap();
    let client = kernel.client();
    let ci = &Credentials::bearer(CI);
    assert_eq!(
        client.invoke(ci, WhoAmI).await.unwrap().person_kind,
        PrincipalKind::Service
    );
    client
        .invoke(ci, heartbeat(room.clone(), "codex"))
        .await
        .unwrap();
    client
        .invoke(
            ci,
            PutChair {
                committee: room.clone(),
                senator: chair,
                acted_by: None,
            },
        )
        .await
        .unwrap();
    let request = task("ios", "codex");
    let root = client.invoke(ci, request.clone()).await.unwrap().event;
    let page = client
        .invoke(ci, ReadEvents(room, Default::default()))
        .await
        .unwrap();
    assert!(
        page.events
            .iter()
            .filter(|e| e.thread == Some(root.seq))
            .filter_map(sins::TriagePayload::of)
            .any(|t| t.verdict == sins::TriageVerdict::NeedsHuman)
    );
    auth.revoke(CI);
    assert_eq!(client.invoke(ci, request).await.unwrap_err().status(), 401);
    kernel.shutdown().await.unwrap();
}
