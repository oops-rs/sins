#![cfg(feature = "host")]
//! S9 independent public host probe. Fixture adapted from tests/personal.rs.
use chrono::{TimeDelta, Utc};
use sins::{
    Address, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::{Heartbeat, ThreadOperation},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{dispatch, issue_grant, put_session, revoke_grant},
            procedure::invoke,
        },
        procedure::{AppendEvent, GetChair, PutChair, ReadDelegation, SendHeartbeat, TaskCommand},
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(url: &str) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["codex-assistant", "lead", "worker"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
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
        max_requests: 2,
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
    for name in ["lead", "worker", "codex-assistant"] {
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

fn delegate(g: &SecretaryGrant, root: Seq) -> TaskCommand {
    TaskCommand {
        id: EventId::new(),
        committee: g.committee.clone(),
        from: Address::senator(&g.chair),
        root,
        operation: ThreadOperation::Delegate {
            worker: "worker".parse().unwrap(),
            body: "check".into(),
        },
    }
}

async fn scenario(change: bool, revoke: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("history.db").display());
    let g = grant();
    let untouched = grant();
    let h = open(&url).await?;
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let before = invoke(ctx, &owner, None, GetChair(g.committee.clone())).await?;
    assert_eq!(before.chair.as_ref(), Some(&g.chair));
    for policy in [&g, &untouched] {
        issue_grant(ctx, &owner, policy.clone()).await?;
    }
    let root = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "work".into()).await?;
    let child = invoke(ctx, &owner, None, delegate(&g, root.seq))
        .await?
        .event;
    let permit = |seq| invoke(ctx, &owner, None, ReadDelegation(g.committee.clone(), seq));
    assert!(permit(root.seq).await?.is_some());
    assert!(permit(child.seq).await?.is_some());
    if revoke {
        for policy in [&g, &untouched] {
            revoke_grant(ctx, &owner, &policy.id).await?;
        }
    }
    for name in [if change { "worker" } else { "lead" }, "lead"] {
        let current = invoke(
            ctx,
            &owner,
            None,
            PutChair {
                committee: g.committee.clone(),
                senator: name.parse()?,
                acted_by: None,
            },
        )
        .await?;
        assert_eq!(current.chair.unwrap().as_str(), name);
        assert_eq!(permit(root.seq).await?.is_some(), !change && !revoke);
        assert_eq!(permit(child.seq).await?.is_some(), !change && !revoke);
        if name == "worker" {
            assert!(
                dispatch(ctx, &owner, &g.secretary, &g.id, 1, "next".into())
                    .await
                    .is_err()
            );
        }
    }
    h.runtime.shutdown().await?;

    // No fresh appointment, heartbeat or grant before probing the restored authority.
    let h = open(&url).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    assert_eq!(
        invoke(ctx, &owner, None, GetChair(g.committee.clone())).await?,
        before
    );
    let permit = |seq| invoke(ctx, &owner, None, ReadDelegation(g.committee.clone(), seq));
    for seq in [root.seq, child.seq] {
        assert_eq!(permit(seq).await?.is_some(), !change && !revoke);
    }
    let retry = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "work".into()).await;
    if change || revoke {
        assert!(retry.is_err());
    } else {
        assert_eq!(retry?, root);
    }
    for (policy, slot) in [(&g, 1), (&untouched, 0)] {
        let next = dispatch(
            ctx,
            &owner,
            &policy.secretary,
            &policy.id,
            slot,
            "next".into(),
        )
        .await;
        if revoke {
            assert_eq!(next.unwrap_err().status(), 403);
            assert!(issue_grant(ctx, &owner, policy.clone()).await.is_err());
        } else {
            let event = next?;
            assert_ne!(event.id, root.id);
            assert!(permit(event.seq).await?.is_some());
        }
    }
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn same_chair_keeps_permits_and_unused_slots() -> Result<()> {
    scenario(false, false).await
}

#[tokio::test]
async fn aba_lapses_permits_but_keeps_unused_slots() -> Result<()> {
    scenario(true, false).await
}

#[tokio::test]
async fn revoke_before_aba_blocks_unused_slots() -> Result<()> {
    scenario(true, true).await
}
