#![cfg(feature = "host")]
//! Consumer probe. Synthetic host setup adapted from tests/personal.rs.
use chrono::{TimeDelta, Utc};
use sins::{
    Address, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::{EventsQuery, Heartbeat},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::secretary_work::{dispatch, issue_grant, put_session, revoke_grant},
            procedure::invoke,
        },
        procedure::{AppendEvent, PutChair, ReadDelegation, ReadEvents, SendHeartbeat},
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
