//! Fixtures shared by the matrix, replay and benchmark programs. Everything
//! goes through the published host surface with synthetic identities.
pub mod probe;

use chrono::{TimeDelta, Utc};
use sins::{
    Address, CommitteeId, DelegationPermit, Event, EventId, ExecutionAuthMode,
    ExecutionAuthPayload, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, SenatorName,
    Seq,
    api::{AppendResponse, EventsQuery, Heartbeat, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::{
                Context, Person,
                secretary_work::{dispatch, issue_grant, put_session, revoke_grant},
            },
            procedure,
        },
        procedure::{
            AppendEvent, PreviewDelegation, Procedure, PutChair, ReadDelegation, ReadEvents,
            RequestTask, SendHeartbeat, TaskCommand,
        },
    },
    secretary_work::{SecretaryGrant, SetSecretarySession},
    storage::LogStore,
};
use std::{collections::BTreeSet, sync::Arc};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub const ALICE: &str = "alice";
pub const BOB: &str = "bob";
pub const SECRETARY: &str = "codex-assistant";
pub const OTHER_SECRETARY: &str = "claude-assistant";
pub const CHAIR: &str = "lead";
pub const NEXT_CHAIR: &str = "deputy";
pub const WORKER: &str = "builder";
const ALICES: [&str; 5] = [SECRETARY, OTHER_SECRETARY, CHAIR, NEXT_CHAIR, WORKER];
pub const BOBS_SECRETARY: &str = "codex-bobdesk";
pub const BOBS_CHAIR: &str = "bobs-lead";
const BOBS: [&str; 2] = [BOBS_SECRETARY, BOBS_CHAIR];

/// One running host. `me` is the machine-local person of this launch.
pub struct App {
    pub host: host::Hosted<(), ()>,
    pub me: Name,
}

pub fn senator(name: &str) -> Address {
    Address::senator(&name.parse::<SenatorName>().unwrap())
}

pub fn room(name: &str) -> CommitteeId {
    CommitteeId::new(name).unwrap()
}

/// The struct literal is deliberate: a 0.4.0 consumer writes it like this,
/// so a variant that breaks the literal fails to compile here.
pub fn grant(committee: &str) -> SecretaryGrant {
    SecretaryGrant {
        id: EventId::new(),
        principal: Name::new(ALICE).unwrap(),
        secretary: SECRETARY.parse().unwrap(),
        committee: room(committee),
        chair: CHAIR.parse().unwrap(),
        expires_at: Utc::now() + TimeDelta::hours(1),
        max_requests: 2,
        max_children: 1,
    }
}

pub fn bobs_grant(committee: &str) -> SecretaryGrant {
    SecretaryGrant {
        principal: Name::new(BOB).unwrap(),
        secretary: BOBS_SECRETARY.parse().unwrap(),
        chair: BOBS_CHAIR.parse().unwrap(),
        ..grant(committee)
    }
}

/// `max_children` is the server ceiling for each authorized root.
pub async fn open(store: Arc<dyn LogStore>, local: &str, max_children: u8) -> Result<App> {
    let names = [Name::new(ALICE)?, Name::new(BOB)?];
    let agents = |list: &[&str], owner: &Name| -> Vec<SeatedAgent> {
        list.iter()
            .map(|a| SeatedAgent::new(a.parse().unwrap(), owner.clone()))
            .collect()
    };
    let roster = RosterConfig {
        principals: names.iter().cloned().map(Principal::new).collect(),
        agents: [agents(&ALICES, &names[0]), agents(&BOBS, &names[1])].concat(),
        ..Default::default()
    };
    let tokens = names
        .iter()
        .map(|n| TokenConfig::with_token(n.clone(), format!("synthetic-{n}")))
        .collect();
    let mut config = ServerConfig::new(roster, tokens);
    config.delegation.max_children = max_children;
    let me = Name::new(local)?;
    let host = host::launch(
        Server::builder(config, store),
        Some(me.clone()),
        BTreeSet::from(names),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?;
    Ok(App { host, me })
}

/// An append future holds tens of kilobytes. Box it, as the embedded client
/// does, so nested callers do not carry it on the stack.
pub async fn invoke<O: Procedure>(
    ctx: &Context,
    who: &Person,
    op: O,
) -> std::result::Result<O::Output, ApiFailure> {
    Box::pin(procedure::invoke(ctx, who, None, op)).await
}

impl App {
    pub fn ctx(&self) -> &Context {
        &self.host.requests
    }

    /// The machine-local person, who may manage personal grants.
    pub fn local(&self) -> Person {
        self.host
            .local
            .as_ref()
            .unwrap()
            .identify(self.ctx())
            .unwrap()
    }

    /// The same or another person without machine-local authority.
    pub fn remote(&self, name: &str) -> Person {
        self.host.managed[&Name::new(name).unwrap()]
            .identify(self.ctx())
            .unwrap()
    }

    pub async fn stop(self) -> Result<()> {
        Ok(self.host.runtime.shutdown().await?)
    }

    pub async fn beat(&self, who: &Person, committee: &str, agent: &str) -> Result<()> {
        let beat = Heartbeat {
            agent: agent.parse()?,
            dir: None,
            branch: None,
            sessions: 1,
            cursor: Seq::ZERO,
            left: false,
            paused: false,
            hosted: None,
        };
        invoke(self.ctx(), who, SendHeartbeat(room(committee), beat)).await?;
        Ok(())
    }

    /// Seat both teams and appoint Alice's chair.
    pub async fn seat(&self, committee: &str) -> Result<()> {
        for (owner, team) in [(ALICE, &ALICES[..]), (BOB, &BOBS[..])] {
            let who = self.remote(owner);
            for agent in team {
                let note = NewEvent::new(room(committee), Kind::Note, senator(agent), "ready");
                invoke(self.ctx(), &who, AppendEvent(note)).await?;
                self.beat(&who, committee, agent).await?;
            }
        }
        self.appoint_chair(ALICE, committee, CHAIR).await
    }

    pub async fn appoint_chair(&self, who: &str, committee: &str, chair: &str) -> Result<()> {
        let change = PutChair {
            committee: room(committee),
            senator: chair.parse()?,
            acted_by: None,
        };
        invoke(self.ctx(), &self.remote(who), change).await?;
        Ok(())
    }

    pub async fn appoint(&self, g: &SecretaryGrant, appointed: bool) -> Result<()> {
        let session = SetSecretarySession {
            senator: g.secretary.clone(),
            appointed,
        };
        put_session(
            self.ctx().clone(),
            self.remote(g.principal.as_str()),
            Ok(g.principal.to_string()),
            Ok(session),
        )
        .await?;
        Ok(())
    }

    pub async fn issue(&self, g: &SecretaryGrant) -> std::result::Result<(), ApiFailure> {
        Box::pin(issue_grant(self.ctx(), &self.local(), g.clone())).await
    }

    pub async fn revoke(&self, id: &EventId) -> std::result::Result<(), ApiFailure> {
        revoke_grant(self.ctx(), &self.local(), id).await
    }

    pub async fn dispatch(
        &self,
        g: &SecretaryGrant,
        slot: u32,
        body: &str,
    ) -> std::result::Result<Event, ApiFailure> {
        let body = body.to_string();
        let me = self.local();
        Box::pin(dispatch(self.ctx(), &me, &g.secretary, &g.id, slot, body)).await
    }

    /// An ordinary request from Bob's agent to Alice's chair.
    pub async fn request(
        &self,
        committee: &str,
        body: &str,
    ) -> std::result::Result<Event, ApiFailure> {
        let task = RequestTask {
            id: EventId::new(),
            committee: room(committee),
            from: senator(BOBS_CHAIR),
            to: senator(CHAIR),
            body: body.into(),
        };
        let done = invoke(self.ctx(), &self.remote(BOB), task).await?;
        Ok(done.event)
    }

    pub async fn command(
        &self,
        from: &str,
        root: &Event,
        operation: ThreadOperation,
    ) -> std::result::Result<AppendResponse, ApiFailure> {
        let command = TaskCommand {
            id: EventId::new(),
            committee: root.committee.clone(),
            from: senator(from),
            root: root.seq,
            operation,
        };
        invoke(self.ctx(), &self.remote(ALICE), command).await
    }

    /// Alice reads the offered terms and approves exactly those.
    pub async fn approve(&self, root: &Event) -> std::result::Result<Event, ApiFailure> {
        let offer = PreviewDelegation(root.committee.clone(), root.seq);
        let preview = invoke(self.ctx(), &self.remote(ALICE), offer).await?;
        let confirm = ThreadOperation::ConfirmAuthorization { preview };
        Ok(self.command(ALICE, root, confirm).await?.event)
    }

    pub fn child(&self, root: &Event) -> TaskCommand {
        self.child_for(root, WORKER)
    }

    pub fn child_for(&self, root: &Event, worker: &str) -> TaskCommand {
        TaskCommand {
            id: EventId::new(),
            committee: root.committee.clone(),
            from: root.to[0].clone(),
            root: root.seq,
            operation: ThreadOperation::Delegate {
                worker: worker.parse().unwrap(),
                body: "check".into(),
            },
        }
    }

    pub async fn delegate(&self, root: &Event) -> std::result::Result<Event, ApiFailure> {
        Ok(self.submit(self.child(root)).await?.event)
    }

    pub async fn submit(
        &self,
        command: TaskCommand,
    ) -> std::result::Result<AppendResponse, ApiFailure> {
        invoke(self.ctx(), &self.remote(ALICE), command).await
    }

    pub async fn permit(
        &self,
        who: &Person,
        event: &Event,
    ) -> std::result::Result<Option<DelegationPermit>, ApiFailure> {
        let read = ReadDelegation(event.committee.clone(), event.seq);
        invoke(self.ctx(), who, read).await
    }

    /// Alice's permit once the writer answers. A writer that rebuilds after an
    /// uncertain commit refuses calls with 503 for a moment. Only that refusal
    /// is retried, so any permit granted meanwhile is returned.
    pub async fn settled_permit(&self, event: &Event) -> Result<Option<DelegationPermit>> {
        for _ in 0..10_000 {
            match self.permit(&self.remote(ALICE), event).await {
                Err(e) if e.status() == 503 => tokio::task::yield_now().await,
                answer => return Ok(answer?),
            }
        }
        Err("the writer never came back".into())
    }

    /// Whether Alice holds a live permit that covers exactly this event.
    pub async fn live(&self, event: &Event) -> Result<bool> {
        let owner = Name::new(ALICE)?;
        let seat = event.to[0].as_senator().ok_or("no seat")?;
        let permit = self.permit(&self.remote(ALICE), event).await?;
        Ok(permit.is_some_and(|p| p.allows(event, seat, &owner, Utc::now())))
    }

    /// The whole readable log, one bounded page at a time.
    pub async fn log(&self, committee: &str) -> Result<Vec<Event>> {
        let mut all = Vec::new();
        let mut after = Seq::ZERO;
        loop {
            let limit = Some(50);
            let query = ReadEvents(room(committee), EventsQuery { after, limit });
            let page = invoke(self.ctx(), &self.remote(ALICE), query).await?;
            after = page.events.last().map_or(after, |e| e.seq);
            all.extend(page.events);
            if !page.has_more {
                return Ok(all);
            }
        }
    }

    /// Slots a grant has spent, one entry per stored root.
    pub async fn spent(&self, g: &SecretaryGrant) -> Result<Vec<u32>> {
        let log = self.log(g.committee.as_str()).await?;
        Ok(log
            .iter()
            .filter(|e| e.kind == Kind::Request && e.thread.is_none())
            .filter_map(|e| match ExecutionAuthPayload::of(e)?.mode {
                ExecutionAuthMode::PersonalSecretary { grant_id, slot, .. } if grant_id == g.id => {
                    Some(slot)
                }
                _ => None,
            })
            .collect())
    }
}
