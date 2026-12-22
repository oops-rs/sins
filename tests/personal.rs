#![cfg(feature = "host")]
//! Personal dispatch, Chair delegation and revocation through a real host.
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
        procedure::{AppendEvent, PutChair, ReadDelegation, SendHeartbeat, TaskCommand},
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(url: &str) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["codex-assistant", "claude-assistant", "lead", "worker"]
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
        max_requests: 1,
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
    for name in ["lead", "worker", "codex-assistant", "claude-assistant"] {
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

#[tokio::test]
async fn a_personal_appointment_alone_never_grants_dispatch() -> Result<()> {
    let h = open("memory:").await?;
    let g = grant();
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let managed = h.managed[&g.principal].identify(ctx)?;
    let send = |body: &str| dispatch(ctx, &owner, &g.secretary, &g.id, 0, body.to_string());
    assert!(send("work").await.is_err());
    assert!(issue_grant(ctx, &managed, g.clone()).await.is_err());
    issue_grant(ctx, &owner, g.clone()).await?;
    assert!(revoke_grant(ctx, &managed, &g.id).await.is_err());
    let other = "claude-assistant".parse()?;
    for (who, actor, slot) in [
        (&managed, &g.secretary, 0),
        (&owner, &other, 0),
        (&owner, &g.secretary, 1),
    ] {
        assert!(
            dispatch(ctx, who, actor, &g.id, slot, "work".into())
                .await
                .is_err()
        );
    }
    let (a, b) = tokio::join!(send("first"), send("second"));
    assert_ne!(a.is_ok(), b.is_ok());
    let root = a.or(b)?;
    assert_eq!(root.from, Address::senator(&g.secretary));
    assert_eq!(root.to, [Address::senator(&g.chair)]);
    assert_eq!(send(&root.body).await?, root);
    assert_eq!(send("changed").await.unwrap_err().status(), 409);
    appoint(&h, &g, false).await?;
    appoint(&h, &g, true).await?;
    assert!(issue_grant(ctx, &owner, g.clone()).await.is_err());
    assert!(send(&root.body).await.is_err());
    assert!(
        invoke(
            ctx,
            &owner,
            None,
            ReadDelegation(g.committee.clone(), root.seq)
        )
        .await?
        .is_none()
    );
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn personal_budget_survives_restart_and_revocation_stops_pending_children() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("history.db").display());
    let g = grant();
    let (root, child) = {
        let h = open(&url).await?;
        prepare(&h, &g).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        issue_grant(ctx, &owner, g.clone()).await?;
        let root = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "work".into()).await?;
        let child = invoke(ctx, &owner, None, delegate(&g, root.seq))
            .await?
            .event;
        assert!(
            invoke(
                ctx,
                &owner,
                None,
                ReadDelegation(g.committee.clone(), child.seq)
            )
            .await?
            .is_some()
        );
        h.runtime.shutdown().await?;
        (root, child)
    };
    for active in [true, false] {
        let h = open(&url).await?;
        let ctx = &h.requests;
        let owner = h.local.as_ref().unwrap().identify(ctx)?;
        let permit = |seq| invoke(ctx, &owner, None, ReadDelegation(g.committee.clone(), seq));
        assert_eq!(permit(child.seq).await?.is_some(), active);
        if active {
            // A lost issue reply can be retried after restart without refilling the budget.
            issue_grant(ctx, &owner, g.clone()).await?;
            assert_eq!(
                dispatch(ctx, &owner, &g.secretary, &g.id, 0, "work".into()).await?,
                root
            );
            let held = invoke(ctx, &owner, None, delegate(&g, root.seq))
                .await?
                .event;
            assert!(permit(held.seq).await?.is_none());
            revoke_grant(ctx, &owner, &g.id).await?;
        } else {
            revoke_grant(ctx, &owner, &g.id).await?;
            assert!(issue_grant(ctx, &owner, g.clone()).await.is_err());
        }
        assert!(permit(root.seq).await?.is_none());
        assert!(permit(child.seq).await?.is_none());
        assert!(
            invoke(ctx, &owner, None, delegate(&g, root.seq))
                .await
                .is_err()
        );
        h.runtime.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn two_secretaries_share_a_team_but_only_one_can_delegate() -> Result<()> {
    let h = open("memory:").await?;
    let g = grant();
    prepare(&h, &g).await?;
    let second = SecretaryGrant {
        secretary: "claude-assistant".parse()?,
        max_children: 0,
        ..grant()
    };
    appoint(&h, &second, true).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    for grant in [&g, &second] {
        issue_grant(ctx, &owner, grant.clone()).await?;
    }
    let root = dispatch(ctx, &owner, &second.secretary, &second.id, 0, "test".into()).await?;
    let read = |seq| invoke(ctx, &owner, None, ReadDelegation(g.committee.clone(), seq));
    assert!(read(root.seq).await?.is_some());
    assert!(
        invoke(ctx, &owner, None, delegate(&second, root.seq))
            .await
            .is_err()
    );
    revoke_grant(ctx, &owner, &second.id).await?;
    assert!(read(root.seq).await?.is_none());
    let other = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "test".into()).await?;
    assert!(read(other.seq).await?.is_some());
    let child = invoke(ctx, &owner, None, delegate(&g, other.seq))
        .await?
        .event;
    assert!(read(child.seq).await?.is_some());
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn chair_change_lapses_the_root_and_a_grantee_cannot_be_a_worker() -> Result<()> {
    let h = open("memory:").await?;
    let mut g = grant();
    g.max_requests = 2;
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    issue_grant(ctx, &owner, g.clone()).await?;
    let submit = |slot| dispatch(ctx, &owner, &g.secretary, &g.id, slot, "review".into());
    let root = submit(0).await?;
    let second = SecretaryGrant {
        secretary: "claude-assistant".parse()?,
        ..grant()
    };
    appoint(&h, &second, true).await?;
    issue_grant(ctx, &owner, second.clone()).await?;
    let mut command = delegate(&g, root.seq);
    command.operation = ThreadOperation::Delegate {
        worker: second.secretary.clone(),
        body: "check".into(),
    };
    let held = invoke(ctx, &owner, None, command).await?.event;
    let permit = |seq| invoke(ctx, &owner, None, ReadDelegation(g.committee.clone(), seq));
    assert!(permit(held.seq).await?.is_none());
    let child = invoke(ctx, &owner, None, delegate(&g, root.seq))
        .await?
        .event;
    assert!(permit(child.seq).await?.is_some());
    for senator in ["worker".parse()?, g.chair.clone()] {
        invoke(
            ctx,
            &owner,
            None,
            PutChair {
                committee: g.committee.clone(),
                senator: senator.clone(),
                acted_by: None,
            },
        )
        .await?;
        assert!(permit(root.seq).await?.is_none());
        assert!(permit(child.seq).await?.is_none());
        if senator != g.chair {
            assert!(submit(1).await.is_err());
        }
    }
    // Returning to the same Chair keeps unused slots but retires the old tenure.
    assert!(submit(0).await.is_err());
    let next = submit(1).await?;
    assert_ne!(next.id, root.id);
    assert!(permit(next.seq).await?.is_some());
    h.runtime.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn public_permit_checks_the_exact_root_and_clamps_both_limits() -> Result<()> {
    let h = open("memory:").await?;
    let mut g = grant();
    prepare(&h, &g).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    g.expires_at = Utc::now() - TimeDelta::seconds(1);
    assert!(issue_grant(ctx, &owner, g.clone()).await.is_err());
    g.max_children = u8::MAX;
    g.expires_at = Utc::now() + TimeDelta::days(2);
    issue_grant(ctx, &owner, g.clone()).await?;
    let root = dispatch(ctx, &owner, &g.secretary, &g.id, 0, "work".into()).await?;
    let permit = invoke(
        ctx,
        &owner,
        None,
        ReadDelegation(g.committee.clone(), root.seq),
    )
    .await?
    .unwrap();
    assert!(permit.allows(&root, &g.chair, &g.principal, Utc::now()));
    assert!(!permit.allows(&root, &g.secretary, &g.principal, Utc::now()));
    assert!(!permit.allows(&root, &g.chair, &g.principal, permit.expires_at.unwrap()));
    let budget: sins::DelegationBudget =
        serde_json::from_value(root.meta[sins::meta::DELEGATION_BUDGET].clone())?;
    assert_eq!(budget.limit, sins::delegation::DEFAULT_LIMIT);
    assert!(
        budget.expires_at
            <= root.ts + TimeDelta::seconds(sins::delegation::DEFAULT_TTL_SECS.into())
    );
    assert_eq!(Some(budget.expires_at), permit.expires_at);
    let mut copied = NewEvent::new(
        g.committee.clone(),
        Kind::Request,
        root.from.clone(),
        "different",
    )
    .to(Address::senator(&g.chair));
    copied.meta = root.meta.clone();
    assert!(
        invoke(ctx, &owner, None, AppendEvent(copied))
            .await
            .is_err()
    );
    h.runtime.shutdown().await?;
    Ok(())
}
