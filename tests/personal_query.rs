#![cfg(feature = "host")]
//! What a person can learn about their own grants: from receipts and history
//! alone, then from `list_grants`. Synthetic setup adapted from tests/personal.rs.
use chrono::{TimeDelta, Utc};
use sins::{
    Address, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::{EventsQuery, Heartbeat},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{dispatch, issue_grant, list_grants, put_session, revoke_grant},
            procedure::invoke,
        },
        procedure::{AppendEvent, PutChair, ReadDelegation, ReadEvents, SendHeartbeat},
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(url: &str) -> Result<Host> {
    open_as(url, "alice").await
}

/// Open the store on the machine of `local`. Bob owns one session and one seat.
async fn open_as(url: &str, local: &str) -> Result<Host> {
    let owner = Name::new(local)?;
    let mut agents = Vec::new();
    for (person, names) in [
        (
            "alice",
            &["codex-assistant", "claude-assistant", "lead", "worker"][..],
        ),
        ("bob", &["codex-bob", "bob-lead"][..]),
    ] {
        for name in names {
            agents.push(SeatedAgent::new(name.parse()?, person.parse()?));
        }
    }
    let roster = RosterConfig {
        principals: ["alice", "bob"]
            .map(|p| Principal::new(p.parse().unwrap()))
            .into(),
        agents,
        ..Default::default()
    };
    let mut config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(owner.clone(), "test-only")],
    );
    config.database_url = url.to_string();
    let store = sins::storage::connect(url).await?;
    Ok(host::launch(
        Server::builder(config, store),
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

fn grant() -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new("alice").unwrap(),
        secretary: "codex-assistant".parse().unwrap(),
        committee: sins::CommitteeId::new("ios").unwrap(),
        chair: "lead".parse().unwrap(),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests: 3,
        max_children: 1,
    }
}

async fn appoint(h: &Host, g: &SecretaryGrant, appointed: bool) -> Result<()> {
    let ctx = &h.requests;
    put_session(
        ctx.clone(),
        h.local.as_ref().unwrap().identify(ctx)?,
        Ok(g.principal.to_string()),
        Ok(SetSecretarySession {
            senator: g.secretary.clone(),
            appointed,
        }),
    )
    .await?;
    Ok(())
}

async fn prepare(h: &Host, g: &SecretaryGrant) -> Result<()> {
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let alice = ["lead", "worker", "codex-assistant", "claude-assistant"];
    let bob = ["bob-lead", "codex-bob"];
    let seats = if g.principal.as_str() == "bob" {
        &bob[..]
    } else {
        &alice[..]
    };
    for name in seats {
        let agent = name.parse()?;
        invoke(
            ctx,
            &owner,
            None,
            AppendEvent(NewEvent::new(
                g.committee.clone(),
                Kind::Note,
                Address::senator(&agent),
                "ready",
            )),
        )
        .await?;
        invoke(
            ctx,
            &owner,
            None,
            SendHeartbeat(
                g.committee.clone(),
                Heartbeat {
                    agent,
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                },
            ),
        )
        .await?;
    }
    invoke(
        ctx,
        &owner,
        None,
        PutChair {
            committee: g.committee.clone(),
            senator: g.chair.clone(),
            acted_by: None,
        },
    )
    .await?;
    appoint(h, g, true).await
}

use sins::{ExecutionAuthMode, ExecutionAuthPayload};
use std::collections::BTreeSet;

async fn used(h: &Host, g: &SecretaryGrant) -> Result<BTreeSet<u32>> {
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let mut slots = BTreeSet::new();
    let mut after = Seq::ZERO;
    loop {
        let page = invoke(
            ctx,
            &owner,
            None,
            ReadEvents(
                g.committee.clone(),
                EventsQuery {
                    after,
                    limit: Some(1),
                },
            ),
        )
        .await?;
        for event in page.events {
            after = event.seq;
            if event.kind == Kind::Request
                && event.thread.is_none()
                && let Some(ExecutionAuthPayload {
                    authorized_by,
                    mode:
                        ExecutionAuthMode::PersonalSecretary {
                            secretary,
                            grant_id,
                            slot,
                        },
                    ..
                }) = ExecutionAuthPayload::of(&event)
                && grant_id == g.id
            {
                assert_eq!(authorized_by, g.principal);
                assert_eq!(secretary, g.secretary);
                assert_eq!(event.to, [Address::senator(&g.chair)]);
                assert!(slot < g.max_requests && slots.insert(slot));
            }
        }
        if !page.has_more {
            return Ok(slots);
        }
    }
}

#[tokio::test]
async fn receipts_plus_history_recover_usage_but_miss_revocation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("events.db").display());
    let receipts = dir.path().join("receipts.json");
    let root = {
        let h = open(&url).await?;
        let a = grant();
        let b = grant();
        prepare(&h, &a).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        for g in [&a, &b] {
            issue_grant(ctx, &owner, g.clone()).await?;
        }
        std::fs::write(&receipts, serde_json::to_vec(&[&a, &b])?)?;
        let send = || dispatch(ctx, &owner, &a.secretary, &a.id, 2, "work".into());
        let root = send().await?;
        assert_eq!(send().await?, root);
        // Simulate losing the dispatch reply. Only the grant terms survive locally.
        h.runtime.shutdown().await?;
        root
    };
    let [a, b]: [SecretaryGrant; 2] = serde_json::from_slice(&std::fs::read(&receipts)?)?;
    {
        let h = open(&url).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        let slots = used(&h, &a).await?;
        assert_eq!(slots, [2].into());
        assert_eq!(a.max_requests - slots.len() as u32, 2);
        assert!(used(&h, &b).await?.is_empty());
        assert!(
            invoke(
                ctx,
                &owner,
                None,
                ReadDelegation(a.committee.clone(), root.seq)
            )
            .await?
            .is_some()
        );
        for g in [&a, &b] {
            assert!(
                revoke_grant(ctx, &h.managed[&g.principal].identify(ctx)?, &g.id)
                    .await
                    .is_err()
            );
            revoke_grant(ctx, &owner, &g.id).await?;
        }
        // Simulate lost revoke replies before updating the private receipts.
        h.runtime.shutdown().await?;
    }
    let h = open(&url).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    assert_eq!(used(&h, &a).await?, [2].into());
    assert!(used(&h, &b).await?.is_empty());
    assert!(
        invoke(
            ctx,
            &owner,
            None,
            ReadDelegation(a.committee.clone(), root.seq)
        )
        .await?
        .is_none()
    );
    for g in [&a, &b] {
        assert!(
            dispatch(ctx, &owner, &g.secretary, &g.id, 0, "fresh".into())
                .await
                .is_err()
        );
        revoke_grant(ctx, &owner, &g.id).await?;
    }
    h.runtime.shutdown().await?;
    Ok(())
}

fn sqlite(dir: &tempfile::TempDir) -> String {
    format!("sqlite:{}", dir.path().join("events.db").display())
}

/// List as the local person, sorted by ID.
async fn listed(h: &Host) -> Result<Vec<SecretaryGrant>> {
    let ctx = &h.requests;
    let mut grants = list_grants(ctx, &h.local.as_ref().unwrap().identify(ctx)?).await?;
    grants.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(grants)
}

fn sorted<const N: usize>(grants: [&SecretaryGrant; N]) -> Vec<SecretaryGrant> {
    let mut grants = grants.map(Clone::clone).to_vec();
    grants.sort_by(|a, b| a.id.cmp(&b.id));
    grants
}

async fn put_chair(h: &Host, g: &SecretaryGrant, senator: &str) -> Result<()> {
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    invoke(
        ctx,
        &owner,
        None,
        PutChair {
            committee: g.committee.clone(),
            senator: senator.parse()?,
            acted_by: None,
        },
    )
    .await?;
    Ok(())
}

/// Two secretaries, two committees, two Chairs. One grant is never used.
#[tokio::test]
async fn a_listing_follows_revocation_dismissal_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for url in ["memory:".into(), sqlite(&dir)] {
        let used = grant();
        let unused = SecretaryGrant {
            committee: "web".parse()?,
            chair: "worker".parse()?,
            ..grant()
        };
        let second = SecretaryGrant {
            secretary: "claude-assistant".parse()?,
            max_children: 0,
            ..grant()
        };
        let mut h = open(&url).await?;
        assert!(listed(&h).await?.is_empty());
        for g in [&used, &unused] {
            prepare(&h, g).await?;
        }
        appoint(&h, &second, true).await?;
        // An appointment alone is not a grant.
        assert!(listed(&h).await?.is_empty());
        {
            let ctx = &h.requests;
            let owner = h.local.as_ref().unwrap().identify(ctx)?;
            for g in [&used, &unused, &second] {
                issue_grant(ctx, &owner, g.clone()).await?;
            }
            dispatch(ctx, &owner, &used.secretary, &used.id, 2, "work".into()).await?;
            // A managed identity for the same person is not the local person.
            let managed = h.managed[&used.principal].identify(ctx)?;
            assert_eq!(list_grants(ctx, &managed).await.unwrap_err().status(), 403);
        }
        // A used slot changes history, never the listed terms.
        assert_eq!(listed(&h).await?, sorted([&used, &unused, &second]));
        if url != "memory:" {
            h.runtime.shutdown().await?;
            h = open(&url).await?;
            assert_eq!(listed(&h).await?, sorted([&used, &unused, &second]));
        }
        let owner = h.local.as_ref().unwrap().identify(&h.requests)?;
        revoke_grant(&h.requests, &owner, &unused.id).await?;
        assert_eq!(listed(&h).await?, sorted([&used, &second]));
        appoint(&h, &used, false).await?;
        assert_eq!(listed(&h).await?, sorted([&second]));
        // Reappointment restores no earlier grant. A fresh ID is needed.
        appoint(&h, &used, true).await?;
        assert_eq!(listed(&h).await?, sorted([&second]));
        let fresh = grant();
        issue_grant(&h.requests, &owner, fresh.clone()).await?;
        assert_eq!(listed(&h).await?, sorted([&second, &fresh]));
        if url != "memory:" {
            h.runtime.shutdown().await?;
            h = open(&url).await?;
            assert_eq!(listed(&h).await?, sorted([&second, &fresh]));
        }
        h.runtime.shutdown().await?;
    }
    Ok(())
}

/// A listed grant is not permission: the writer still decides every dispatch.
#[tokio::test]
async fn a_listed_grant_does_not_replace_admission() -> Result<()> {
    let h = open("memory:").await?;
    let g = grant();
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    issue_grant(ctx, &owner, g.clone()).await?;
    let send = |slot| dispatch(ctx, &owner, &g.secretary, &g.id, slot, "work".into());
    put_chair(&h, &g, "worker").await?;
    assert_eq!(listed(&h).await?, sorted([&g]));
    assert!(send(0).await.is_err());
    put_chair(&h, &g, "lead").await?;
    for slot in 0..g.max_requests {
        send(slot).await?;
    }
    // Every slot is used, yet the terms stay registered until expiry.
    assert_eq!(listed(&h).await?, sorted([&g]));
    assert!(send(g.max_requests).await.is_err());
    assert_eq!(used(&h, &g).await?.len() as u32, g.max_requests);
    h.runtime.shutdown().await?;
    Ok(())
}

/// The caller goes away after the revocation started and before its reply.
#[tokio::test]
async fn a_listing_waits_for_a_revocation_whose_caller_left() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for url in ["memory:".into(), sqlite(&dir)] {
        let h = open(&url).await?;
        let g = grant();
        prepare(&h, &g).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        issue_grant(ctx, &owner, g.clone()).await?;
        {
            let mut revoke = std::pin::pin!(revoke_grant(ctx, &owner, &g.id));
            // On this single-threaded runtime one poll takes the gate and
            // hands it to the write, which cannot have run yet.
            let first = std::future::poll_fn(|cx| std::task::Poll::Ready(revoke.as_mut().poll(cx)));
            assert!(first.await.is_pending());
        }
        assert!(listed(&h).await?.is_empty());
        h.runtime.shutdown().await?;
    }
    Ok(())
}

/// Fail the second registry write of an issue, then the only write of a revocation.
#[tokio::test]
async fn a_listing_settles_an_interrupted_issue_and_a_failed_revocation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = sqlite(&dir);
    let faults = rusqlite::Connection::open(dir.path().join("events.db"))?;
    let fail = |op: &str| {
        faults.execute_batch(&format!(
            "CREATE TRIGGER fault BEFORE {op} ON registry
             WHEN {}.key LIKE 'personal-grants:%'
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
            if op == "DELETE" { "OLD" } else { "NEW" }
        ))
    };
    let heal = || faults.execute_batch("DROP TRIGGER fault");
    let (lost, unsent, live) = (grant(), grant(), grant());
    let h = open(&url).await?;
    prepare(&h, &lost).await?;
    {
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        fail("INSERT")?;
        assert!(issue_grant(ctx, &owner, lost.clone()).await.is_err());
        heal()?;
        assert!(listed(&h).await?.is_empty());
    }
    h.runtime.shutdown().await?;
    let h = open(&url).await?;
    assert!(listed(&h).await?.is_empty());
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    // Both IDs are absent from the listing. The reserved one is spent and
    // inert. The one that never arrived can still be issued.
    assert!(issue_grant(ctx, &owner, lost.clone()).await.is_err());
    revoke_grant(ctx, &owner, &lost.id).await?;
    assert!(revoke_grant(ctx, &owner, &unsent.id).await.is_err());
    issue_grant(ctx, &owner, unsent.clone()).await?;
    assert_eq!(listed(&h).await?, sorted([&unsent]));
    // A failed revocation leaves the grant listed, so the host knows to retry.
    fail("DELETE")?;
    assert!(revoke_grant(ctx, &owner, &unsent.id).await.is_err());
    heal()?;
    assert_eq!(listed(&h).await?, sorted([&unsent]));
    revoke_grant(ctx, &owner, &unsent.id).await?;
    issue_grant(ctx, &owner, live.clone()).await?;
    assert_eq!(listed(&h).await?, sorted([&live]));
    h.runtime.shutdown().await?;
    Ok(())
}

/// Each person opens the same store on their own machine.
#[tokio::test]
async fn a_listing_never_includes_another_person() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = sqlite(&dir);
    let a = grant();
    let b = SecretaryGrant {
        principal: "bob".parse()?,
        secretary: "codex-bob".parse()?,
        committee: "web".parse()?,
        chair: "bob-lead".parse()?,
        ..grant()
    };
    let h = open(&url).await?;
    prepare(&h, &a).await?;
    let owner = h.local.as_ref().unwrap().identify(&h.requests)?;
    issue_grant(&h.requests, &owner, a.clone()).await?;
    // An identity from another host is refused before any read.
    let other = open("memory:").await?;
    let denied = list_grants(&other.requests, &owner).await.unwrap_err();
    assert_eq!(denied.status(), 401);
    other.runtime.shutdown().await?;
    h.runtime.shutdown().await?;

    let h = open_as(&url, "bob").await?;
    prepare(&h, &b).await?;
    // Bob may add Alice's session to his team. Her grant to it stays hers.
    appoint(
        &h,
        &SecretaryGrant {
            principal: b.principal.clone(),
            ..a.clone()
        },
        true,
    )
    .await?;
    assert!(listed(&h).await?.is_empty());
    let owner = h.local.as_ref().unwrap().identify(&h.requests)?;
    issue_grant(&h.requests, &owner, b.clone()).await?;
    assert_eq!(listed(&h).await?, sorted([&b]));
    assert!(revoke_grant(&h.requests, &owner, &a.id).await.is_err());
    h.runtime.shutdown().await?;

    let h = open(&url).await?;
    assert_eq!(listed(&h).await?, sorted([&a]));
    h.runtime.shutdown().await?;
    Ok(())
}

/// Registry rows as SINS 0.4.0 wrote them, with only the expiry years changed.
#[tokio::test]
async fn a_listing_reads_stores_written_by_earlier_versions() -> Result<()> {
    const TEAM: (&str, &str) = ("secretary-team:alice", r#"["codex-assistant"]"#);
    const GRANTS: [(&str, &str); 3] = [
        (
            "personal-id:01MADT4F5WNXF829DYSBFPD53M",
            r#""codex-assistant""#,
        ),
        (
            "personal-id:01MADT4F64E04XD3SVQTZE1Q3A",
            r#""codex-assistant""#,
        ),
        (
            "personal-grants:codex-assistant",
            r#"[{"chair":"lead","committee":"ios","expires_at":"2020-12-22T03:43:50.588721Z","id":"01MADT4F5WNXF829DYSBFPD53M","max_children":1,"max_requests":3,"principal":"alice","secretary":"codex-assistant"},{"chair":"lead","committee":"ios","expires_at":"2120-12-22T03:43:50.596284Z","id":"01MADT4F64E04XD3SVQTZE1Q3A","max_children":1,"max_requests":3,"principal":"alice","secretary":"codex-assistant"}]"#,
        ),
    ];
    let dir = tempfile::tempdir()?;
    let url = sqlite(&dir);
    let write = async |rows: &[(&str, &str)]| -> Result<()> {
        let store = sins::storage::connect(&url).await?;
        for (key, value) in rows {
            store
                .put_registry(key, Some(serde_json::from_str(value)?))
                .await?;
        }
        Ok(())
    };
    // Before 0.4.0 a store could hold a team and no grants at all.
    write(&[TEAM]).await?;
    let h = open(&url).await?;
    assert!(listed(&h).await?.is_empty());
    h.runtime.shutdown().await?;
    write(&GRANTS).await?;
    let h = open(&url).await?;
    let [live] = &listed(&h).await?[..] else {
        panic!("only the unexpired grant is current")
    };
    assert_eq!(live.id.to_string(), "01MADT4F64E04XD3SVQTZE1Q3A");
    assert_eq!((live.max_requests, live.max_children), (3, 1));
    h.runtime.shutdown().await?;
    Ok(())
}
