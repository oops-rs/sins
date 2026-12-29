#![cfg(all(feature = "assembly", feature = "log"))]
//! The command chain: work goes down and questions go up one level at a time,
//! from an agent to the appointed chair of its committee, to the Speaker, and
//! only from there to the Speaker's person.
//!
//! Every case runs on an in-memory store and on a SQLite one.
use std::{panic::AssertUnwindSafe, sync::Arc};

use futures::FutureExt as _;
use serde_json::json;
use sins::{
    Address, Admin, Administration, CommitteeId, Event, Kind, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, Me},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, Procedure, SendHeartbeat, WhoAmI},
    },
    storage::{self, LogStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

/// Every agent with who runs it and where it has a seat.
const AGENTS: [(&str, &str, &[&str]); 9] = [
    ("claude", "alice", &["ios", "web"]),
    ("lead", "alice", &["ios"]),
    ("worker", "alice", &["ios"]),
    ("other", "alice", &["ios"]),
    ("next", "alice", &["ios"]),
    ("clerk", "alice", &["ios"]),
    ("web-lead", "alice", &["web"]),
    ("web-worker", "alice", &["web"]),
    ("bobs", "bob", &["ios"]),
];

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}
fn senator(s: &str) -> Address {
    Address::senator(&seat(s))
}
fn at(s: &str) -> CommitteeId {
    CommitteeId::new(s).unwrap()
}
fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}
fn event(committee: &str, kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), kind, senator(from), body)
}

/// Whose machine writes as `from`.
fn runs(from: &Address) -> String {
    let from = from.as_senator().map_or("alice", SenatorName::as_str);
    let owner = AGENTS.iter().find(|(agent, ..)| *agent == from);
    owner.map_or(from, |(_, owner, _)| owner).to_owned()
}

struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    log: Arc<dyn LogStore>,
}

impl World {
    /// Alice and Bob, with `speaker`: Alice herself or an agent of hers.
    async fn open(log: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        let people = ["alice", "bob"].map(name);
        let roster = RosterConfig {
            principals: people.iter().cloned().map(Principal::new).collect(),
            agents: AGENTS
                .map(|(agent, owner, _)| SeatedAgent::new(seat(agent), name(owner)))
                .into(),
            speaker: Some(format!("senator::{speaker}").parse()?),
            ..Default::default()
        };
        let tokens = people
            .iter()
            .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")));
        let mut config = ServerConfig::new(roster, tokens.collect());
        config.owners = vec![name("alice")];
        let (host, admin) = assembly::launch(
            Server::builder(config, log.clone()),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, admin, log })
    }

    /// Everybody has taken their seat. No chair is appointed yet, and both
    /// switches are off.
    async fn seated(log: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        let w = Self::open(log, speaker).await?;
        for (agent, _, committees) in AGENTS {
            for committee in committees {
                w.join(committee, agent).await?;
            }
        }
        Ok(w)
    }

    async fn restart(self, speaker: &str) -> Result<Self> {
        let Self { host, log, .. } = self;
        host.runtime.shutdown().await?;
        Self::open(log, speaker).await
    }

    /// The machine of `person` calls, with the token that all its agents share.
    async fn call<P: Procedure>(&self, person: &str, what: P) -> Reply<P::Output> {
        let who = &self.host.managed[&name(person)];
        let who = who.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &who, None, what)).await
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let person = runs(&event.from);
        Ok(self.call(&person, AppendEvent(event)).await?.event)
    }

    async fn join(&self, committee: &str, agent: &str) -> Reply<()> {
        self.send(event(committee, Kind::Note, agent, "ready"))
            .await?;
        let beat = Heartbeat {
            agent: seat(agent),
            dir: None,
            branch: None,
            sessions: 1,
            cursor: Seq::ZERO,
            left: false,
            paused: false,
            hosted: None,
        };
        let owner = runs(&beat.agent.clone().into());
        self.call(&owner, SendHeartbeat(at(committee), beat)).await
    }

    async fn me(&self) -> Reply<Me> {
        self.call("alice", WhoAmI).await
    }
}

/// Run `case` on a store of each kind.
async fn on_both(case: impl AsyncFn(Arc<dyn LogStore>) -> Result) {
    let dir = tempfile::tempdir().unwrap();
    let file = format!("sqlite:{}", dir.path().join("log.db").display());
    let mut failed = Vec::new();
    for url in ["memory:", &file] {
        let log = storage::connect(url).await.unwrap();
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(log))).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("{url}: {error}")),
            Err(_) => failed.push(format!("{url}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// The chain is a choice of its own that needs appointed authority. It lasts
/// over a restart, ends with what it rests on, and never comes back by itself.
#[tokio::test]
async fn the_chain_is_switched_on_after_appointed_authority_and_ends_with_it() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        let on = async |w: &World| -> Result<bool> { Ok(w.me().await?.command_chain) };
        let stored = async || log.registry_value("command-chain").await;
        assert!(!on(&w).await?);
        let refused = w.admin.set_command_chain(true).await.unwrap_err();
        assert!(refused.to_string().contains("appointed"), "{refused}");
        assert_eq!(stored().await?, None);

        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "one switch does not turn the other");
        w.admin.set_command_chain(true).await?;
        assert!(on(&w).await?);
        let w = w.restart("claude").await?;
        assert!(on(&w).await?, "after a restart");
        w.admin.set_appointed_authority(true).await?;
        assert!(on(&w).await?, "what is on stays on");

        w.admin.set_command_chain(false).await?;
        let me = w.me().await?;
        assert!(!me.command_chain && me.appointed_authority);
        assert_eq!(stored().await?, None);

        w.admin.set_command_chain(true).await?;
        w.admin.set_appointed_authority(false).await?;
        assert!(!on(&w).await?);
        assert_eq!(stored().await?, None);
        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "it does not come back by itself");

        // An earlier version switches off only what it knows.
        w.admin.set_command_chain(true).await?;
        let off = Some(json!(false));
        log.put_registry("appointed-authority", off).await?;
        let w = w.restart("claude").await?;
        assert!(!on(&w).await?);
        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "nor after an earlier version");
        Ok(())
    })
    .await;
}
