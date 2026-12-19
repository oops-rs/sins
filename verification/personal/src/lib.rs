//! Personal dispatch, Chair delegation and revocation through a real host.
use chrono::{TimeDelta, Utc};
use sins::{
    Address, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::{Heartbeat, ThreadOperation},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{self, ops::secretary_work::put_session, procedure::invoke},
        procedure::{AppendEvent, PutChair, SendHeartbeat, TaskCommand},
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
};

pub type Host = host::Hosted<(), ()>;
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub async fn open(url: &str) -> Result<Host> {
    open_with_limit(url, sins::delegation::DEFAULT_LIMIT).await
}

pub async fn open_with_limit(url: &str, limit: u8) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: [
            "codex-assistant",
            "claude-assistant",
            "lead",
            "codex-worker",
        ]
        .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
        .into(),
        ..Default::default()
    };
    let mut config = ServerConfig::new(
        roster,
        vec![TokenConfig::with_token(owner.clone(), "test-only")],
    );
    config.delegation.max_children = limit;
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

pub fn grant() -> SecretaryGrant {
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

pub async fn appoint(h: &Host, g: &SecretaryGrant, appointed: bool) -> Result<()> {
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

pub async fn prepare(h: &Host, g: &SecretaryGrant) -> Result<()> {
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    for name in [
        "lead",
        "codex-worker",
        "codex-assistant",
        "claude-assistant",
    ] {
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

pub fn delegate(g: &SecretaryGrant, root: Seq) -> TaskCommand {
    TaskCommand {
        id: EventId::new(),
        committee: g.committee.clone(),
        from: Address::senator(&g.chair),
        root,
        operation: ThreadOperation::Delegate {
            worker: "codex-worker".parse().unwrap(),
            body: "check".into(),
        },
    }
}
