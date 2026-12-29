#![cfg(all(feature = "assembly", feature = "log"))]
//! What became of the features that 0.10 removed. The log of an earlier version
//! that used them keeps its thread states, its commands keep their receipts,
//! and nobody can write their metadata keys any more.
//!
//! `retired/0.9.1.sql` is a log that SINS 0.9.1 wrote, and `0.9.1.json` its task
//! board and the commands it stored (`verification/retired`).
use std::sync::Arc;

use serde_json::{Value, json};
use sins::{
    Address, Admin, Administration, CommitteeId, HubError, Kind, Name, NewEvent, Principal,
    RosterConfig, SeatedAgent, SenatorName, Seq,
    api::{AppendResponse, ThreadsQuery},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, Procedure, ReadThreads},
    },
    meta,
    storage::{self, LogStore, MemoryStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

const LOG: &str = include_str!("retired/0.9.1.sql");
const NOTES: &str = include_str!("retired/0.9.1.json");

/// The keys that nobody writes any more.
const KEYS: [&str; 5] = [
    "batch_dispatch",
    "batch_plan",
    "batch_plan_revoke",
    "batch_receipt",
    "trigger",
];

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}
fn addr(s: &str) -> Address {
    s.parse().unwrap()
}
fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

/// What 0.9.1 noted about its log.
fn noted(what: &str) -> Vec<Value> {
    let notes: Value = serde_json::from_str(NOTES).unwrap();
    notes[what].as_array().unwrap().clone()
}

/// The server of the log: Alice is its Speaker and owns `lead` and `runner`,
/// and `scout` is Bob's.
struct Senate {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        let people = ["alice", "bob"].map(name);
        let agent = |agent: &str, owner| SeatedAgent::new(agent.parse().unwrap(), name(owner));
        let roster = RosterConfig {
            principals: people.clone().map(Principal::new).into(),
            agents: vec![
                agent("lead", "alice"),
                agent("runner", "alice"),
                agent("scout", "bob"),
            ],
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let tokens = ["alice", "bob"].map(|p| TokenConfig::with_token(name(p), p.repeat(9)));
        let mut config = ServerConfig::new(roster, tokens.into());
        config.owners = vec![name("alice")];
        let (host, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, admin })
    }

    async fn close(self) -> Result {
        Ok(self.host.runtime.shutdown().await?)
    }

    async fn call<P: Procedure>(&self, who: &str, procedure: P) -> Reply<P::Output> {
        let who = self.host.managed[&name(who)].identify(&self.host.requests)?;
        Box::pin(invoke(&self.host.requests, &who, None, procedure)).await
    }

    /// Append as the person who owns the sender, over the caller's path.
    async fn send(&self, event: NewEvent) -> Reply<AppendResponse> {
        let scout: SenatorName = "scout".parse().unwrap();
        let who = match event.from.as_senator() {
            Some(from) if *from == scout || from.as_str() == "bob" => "bob",
            _ => "alice",
        };
        self.call(who, AppendEvent(event)).await
    }

    /// The whole task board, by root.
    async fn board(&self) -> Result<Vec<Value>> {
        let query = ThreadsQuery {
            include_discussions: true,
            include_archived: true,
            ..Default::default()
        };
        let page = self.call("alice", ReadThreads(ios(), query)).await?;
        let mut threads: Vec<_> = page.threads.iter().map(|thread| json!(thread)).collect();
        threads.sort_by_key(|thread| thread["root"].as_u64());
        Ok(threads)
    }

    async fn head(&self) -> Result<Seq> {
        let events = self.admin.read(&ios(), Seq::ZERO, 1000).await?;
        Ok(events.last().map_or(Seq::ZERO, |event| event.seq))
    }
}

/// The log of 0.9.1 in a new file.
async fn old_log() -> Result<(tempfile::TempDir, String)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log.db");
    rusqlite::Connection::open(&path)?.execute_batch(LOG)?;
    Ok((dir, format!("sqlite:{}", path.display())))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_used_them_keeps_its_thread_states() -> Result {
    let (_dir, url) = old_log().await?;
    let undecided = noted("undecided");
    let mut before = None;
    // Also after a restart, which decides nothing again.
    for _ in 0..2 {
        let senate = Senate::open(storage::connect(&url).await?).await?;
        for root in &undecided {
            let root = Seq(root.as_u64().unwrap());
            let root = senate.admin.get(&ios(), root).await?.unwrap();
            senate.admin.triage_deterministic_root(&root).await?;
        }
        let board = senate.board().await?;
        let (new, old): (Vec<_>, Vec<_>) =
            (board.iter().cloned()).partition(|thread| undecided.contains(&thread["root"]));
        assert_eq!(old, noted("threads"));
        // 0.9.1 stopped before it judged these two. The plan that one of them
        // names grants nothing now, so it waits for the owner of its agent.
        let [plan, grant] = new.as_slice() else {
            panic!("{new:?}");
        };
        assert_eq!(
            (&plan["triage"], &plan["escalated_to"], &plan["state"]),
            (&json!("needs_human"), &json!("alice"), &json!("suspended"))
        );
        assert_eq!(grant["triage"], json!("agent"));
        let head = senate.head().await?;
        assert_eq!(*before.get_or_insert((board.clone(), head)), (board, head));
        senate.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_used_them_keeps_its_receipt() -> Result {
    let (_dir, url) = old_log().await?;
    let senate = Senate::open(storage::connect(&url).await?).await?;
    let head = senate.head().await?;
    let mut keys = Vec::new();
    for sent in noted("sent") {
        let command: NewEvent = serde_json::from_value(sent["command"].clone())?;
        let again = senate.send(command.clone()).await?;
        assert!(again.duplicate, "{sent}");
        assert_eq!(json!(again.event.seq), sent["seq"]);
        // It is served as it was written.
        assert_eq!(again.event.meta, command.meta);
        let retired = command.meta.keys().find(|key| KEYS.contains(&key.as_str()));
        keys.extend(retired.cloned());
        // Another command under its ID is refused for what it is.
        let mut other = command.clone();
        other.body.push('!');
        let refused = senate.send(other).await.unwrap_err();
        let expected = if retired.is_some() { 403 } else { 409 };
        assert_eq!(refused.status(), expected, "{refused} for {sent}");
    }
    keys.sort();
    keys.dedup();
    // The server wrote `trigger` itself, so no command carries it.
    assert_eq!(keys, KEYS[..4]);
    assert_eq!(senate.head().await?, head);
    senate.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_writes_their_keys() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    for store in [
        Arc::new(MemoryStore::new()) as Arc<dyn LogStore>,
        storage::connect(&url).await?,
    ] {
        let senate = Senate::open(store).await?;
        let event = |kind: Kind, from: &str| NewEvent::new(ios(), kind, addr(from), "hello");
        let root = senate.send(event(Kind::Note, "senator::alice")).await?;
        for agent in ["senator::lead", "senator::runner", "senator::scout"] {
            senate.send(event(Kind::Note, agent)).await?;
        }
        let head = senate.head().await?;
        for key in KEYS {
            // Also under a key that alone keeps a message on its committee.
            for value in [json!({}), json!(true), json!({"plan_id": root.event.id})] {
                for event in [
                    event(Kind::Note, "senator::alice"),
                    event(Kind::Note, "senator::alice").in_thread(root.event.seq),
                    event(Kind::Note, "senator::runner").in_thread(root.event.seq),
                    event(Kind::Request, "senator::scout").to(addr("senator::runner")),
                    event(Kind::Note, "speaker").with_meta(meta::ACTED_BY, "alice".into()),
                    event(Kind::Request, "senator::lead")
                        .with_meta(meta::INTENDED, "web::chair".into()),
                ] {
                    let event = event.with_meta(key, value.clone());
                    let refused = senate.send(event).await.unwrap_err();
                    assert_eq!(refused.status(), 403, "{refused}");
                    assert!(
                        refused.message().contains(&format!("meta.{key} ")),
                        "{refused}"
                    );
                }
                // Not even the host itself.
                let own = event(Kind::Note, "committee").with_meta(key, value);
                let refused = senate.admin.append(own).await.unwrap_err();
                assert!(matches!(&refused, HubError::Rejected(why)
                    if why.contains(&format!("meta.{key} "))));
            }
        }
        assert_eq!(senate.head().await?, head);
        senate.close().await?;
    }
    Ok(())
}
