#![cfg(all(feature = "assembly", feature = "log"))]
//! What became of the features that 0.10 removed. The log of an earlier version
//! that used them keeps its thread states, its commands keep their receipts, no
//! work starts on them any more, and nobody can write what they were made of.
//!
//! `retired/0.9.1.sql` is a log that SINS 0.9.1 wrote and `0.5.0.sql` one of
//! SINS 0.5.0. The notes beside each hold the task board that 0.9.1 shows for it
//! (`verification/retired`).
use std::sync::Arc;

use serde_json::{Value, json};
use sins::{
    Address, Admin, Administration, CommitteeId, Event, EventId, ExecutionAuthMode,
    ExecutionAuthPayload, HubError, Kind, Locator, Name, NewEvent, Origin, Principal, RosterConfig,
    SeatedAgent, Seq,
    api::{AppendResponse, ThreadOperation, ThreadsQuery},
    delegation::grant_id,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, Procedure, ReadDelegation, ReadThreads, TaskCommand},
    },
    meta,
    storage::{self, LogStore, MemoryStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

/// The log of an earlier version.
struct Log {
    sql: &'static str,
    notes: &'static str,
    /// Its agents and who owns each. Alice is the Speaker.
    agents: &'static [(&'static str, &'static str)],
}

/// Batch plans, seat grants and a configured trigger.
const RECENT: Log = Log {
    sql: include_str!("retired/0.9.1.sql"),
    notes: include_str!("retired/0.9.1.json"),
    agents: &[("lead", "alice"), ("runner", "alice"), ("scout", "bob")],
};
/// A budget for child requests, personal grants and an execution proxy.
const OLDER: Log = Log {
    sql: include_str!("retired/0.5.0.sql"),
    notes: include_str!("retired/0.5.0.json"),
    agents: &[
        ("lead", "alice"),
        ("worker", "alice"),
        ("asker", "alice"),
        ("desk", "alice"),
        ("codex-assistant", "alice"),
    ],
};

/// The keys that nobody writes any more.
const KEYS: [&str; 12] = [
    "batch_dispatch",
    "batch_plan",
    "batch_plan_revoke",
    "batch_receipt",
    "delegation",
    "delegation_budget",
    "delegation_pending",
    "delegation_revoked",
    "delegation_usage",
    "seat_grant",
    "seat_grant_revoke",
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

impl Log {
    /// The log in a new file.
    async fn copy(&self) -> Result<(tempfile::TempDir, Arc<dyn LogStore>)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("log.db");
        rusqlite::Connection::open(&path)?.execute_batch(self.sql)?;
        let store = storage::connect(&format!("sqlite:{}", path.display())).await?;
        Ok((dir, store))
    }

    fn note(&self, what: &str) -> Value {
        let notes: Value = serde_json::from_str(self.notes).unwrap();
        notes[what].clone()
    }

    fn list(&self, what: &str) -> Vec<Value> {
        self.note(what).as_array().unwrap().clone()
    }

    /// The server of the log.
    async fn open(&self, store: Arc<dyn LogStore>) -> Result<Senate> {
        Senate::open(store, self).await
    }
}

struct Senate {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    agents: &'static [(&'static str, &'static str)],
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>, log: &Log) -> Result<Self> {
        let people = ["alice", "bob"].map(name);
        let seated =
            |(agent, owner): &(&str, &str)| SeatedAgent::new(agent.parse().unwrap(), name(owner));
        let roster = RosterConfig {
            principals: people.clone().map(Principal::new).into(),
            agents: log.agents.iter().map(seated).collect(),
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
        let agents = log.agents;
        Ok(Self {
            host,
            admin,
            agents,
        })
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
        let who = match event.from.as_senator().map(|from| from.as_str()) {
            Some("bob") => "bob",
            Some(from) => (self.agents.iter())
                .find(|(agent, _)| *agent == from)
                .map_or("alice", |(_, owner)| *owner),
            None => "alice",
        };
        self.call(who, AppendEvent(event)).await
    }

    /// Alice, or an agent of hers, decides a request.
    async fn decide(&self, by: &str, root: &Value, refuse: bool) -> Reply<Event> {
        let command = TaskCommand {
            id: EventId::new(),
            committee: ios(),
            from: addr(&format!("senator::{by}")),
            root: Seq(root.as_u64().unwrap()),
            operation: ThreadOperation::Authorize { refuse },
        };
        Ok(self.call("alice", command).await?.event)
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

    async fn log(&self) -> Result<Vec<Event>> {
        Ok(self.admin.read(&ios(), Seq::ZERO, 1000).await?)
    }
}

/// `event` as Alice authorized it in this way, itself or the request `target`.
fn stamp(event: NewEvent, mode: &ExecutionAuthMode, target: Option<&EventId>) -> NewEvent {
    let auth = ExecutionAuthPayload {
        authorized_by: name("alice"),
        mode: mode.clone(),
        target_event_id: target.cloned(),
        note: None,
    };
    event.with_meta(meta::EXECUTION_AUTH, auth.value())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_used_them_keeps_its_thread_states() -> Result {
    let (_dir, store) = RECENT.copy().await?;
    let undecided = RECENT.list("undecided");
    let mut before = None;
    // Also after a restart, which decides nothing again.
    for _ in 0..2 {
        let senate = RECENT.open(store.clone()).await?;
        for root in &undecided {
            let root = Seq(root.as_u64().unwrap());
            let root = senate.admin.get(&ios(), root).await?.unwrap();
            senate.admin.triage_deterministic_root(&root).await?;
        }
        let board = senate.board().await?;
        let (new, old): (Vec<_>, Vec<_>) =
            (board.iter().cloned()).partition(|thread| undecided.contains(&thread["root"]));
        assert_eq!(old, RECENT.list("threads"));
        // 0.9.1 stopped before it judged these two. The plan and the seat grant
        // that cover them count for nothing now, so both wait for the owner of
        // their agent.
        assert_eq!(new.len(), 2);
        for thread in &new {
            assert_eq!(
                (&thread["triage"], &thread["escalated_to"], &thread["state"]),
                (&json!("needs_human"), &json!("alice"), &json!("suspended"))
            );
        }
        let state = (board, senate.log().await?);
        assert_eq!(*before.get_or_insert_with(|| state.clone()), state);
        senate.close().await?;
    }
    Ok(())
}

/// What a personal grant, a budget or a proxy let start is on record as
/// authorized. Nothing starts on it any more, whether or not chairs may be
/// appointed, and the older grants themselves decide nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_authorization_stands_and_starts_nothing() -> Result {
    let (_dir, store) = OLDER.copy().await?;
    for on in [false, true] {
        let senate = OLDER.open(store.clone()).await?;
        senate.admin.set_appointed_authority(on).await?;
        assert_eq!(senate.board().await?, OLDER.list("threads"));
        let log = senate.log().await?;
        let mut stamps = 0;
        for event in &log {
            let permit = senate.call("alice", ReadDelegation(ios(), event.seq));
            assert_eq!(permit.await?, None, "{event:?}");
            // A receiver knows that it has to ask.
            let auth = ExecutionAuthPayload::of(event).map(|auth| auth.mode);
            let is_older = auth.is_some_and(|mode| mode != ExecutionAuthMode::Direct);
            assert_eq!(grant_id(event).is_some(), is_older, "{event:?}");
            stamps += usize::from(is_older);
        }
        assert_eq!(stamps, 6);

        // Asking again for a decision that is in the log gets that decision.
        let again = (senate.decide("alice", &OLDER.note("approved"), false)).await?;
        assert_eq!(json!(again.seq), OLDER.note("approval"));
        assert!(again.meta.contains_key("delegation_budget"));
        // The proxy that made one cannot repeat it, and nobody else makes another.
        for by in ["desk", "alice"] {
            let stands = senate.decide(by, &OLDER.note("proxied"), false).await;
            assert_eq!(stands.unwrap_err().status(), 409, "{by}");
        }
        for refuse in [false, true] {
            let refused = senate.decide("desk", &OLDER.note("waiting"), refuse).await;
            assert_eq!(refused.unwrap_err().status(), 403);
        }
        assert_eq!(senate.log().await?, log);
        senate.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_used_them_keeps_its_receipt() -> Result {
    let (_dir, store) = RECENT.copy().await?;
    let senate = RECENT.open(store).await?;
    let log = senate.log().await?;
    let mut keys = Vec::new();
    for sent in RECENT.list("sent") {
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
    // The server wrote the others itself, so no command carries them.
    assert_eq!([&keys[..4], &keys[4..]], [&KEYS[..4], &KEYS[9..11]]);
    assert_eq!(senate.log().await?, log);
    senate.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_writes_what_they_were_made_of() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    for store in [
        Arc::new(MemoryStore::new()) as Arc<dyn LogStore>,
        storage::connect(&url).await?,
    ] {
        let senate = RECENT.open(store).await?;
        let event = |kind: Kind, from: &str| NewEvent::new(ios(), kind, addr(from), "hello");
        let root = senate.send(event(Kind::Note, "senator::alice")).await?;
        for agent in ["senator::lead", "senator::runner", "senator::scout"] {
            senate.send(event(Kind::Note, agent)).await?;
        }
        let log = senate.log().await?;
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
        // Nor by an operation of the mailbox.
        for operation in [
            json!({"action": "revoke_delegation"}),
            json!({"action": "delegate", "worker": "runner", "body": "hello"}),
        ] {
            let command = NewEvent::new(ios(), Kind::Status, addr("senator::alice"), "");
            let command = command.in_thread(root.event.seq);
            let command = command.with_meta(ThreadOperation::META_KEY, operation);
            let refused = senate.send(command).await.unwrap_err();
            assert_eq!(refused.status(), 400, "{refused}");
        }

        // The stamps of the older authorizations, and the one that only the
        // server writes: on a request the Speaker forwards, and in a thread.
        let (id, lead) = (root.event.id.clone(), "lead".parse()?);
        for (mode, why) in [
            (
                ExecutionAuthMode::PersonalSecretary {
                    secretary: "runner".parse()?,
                    grant_id: id.clone(),
                    slot: 0,
                },
                "no longer issued",
            ),
            (
                ExecutionAuthMode::Delegated {
                    parent: root.event.seq,
                    grant_id: id.clone(),
                    command_id: id.clone(),
                    slot: 0,
                    worker: "runner".parse()?,
                },
                "no longer issued",
            ),
            (
                ExecutionAuthMode::SecretaryProxy {
                    secretary: "lead".parse()?,
                },
                "no longer issued",
            ),
            (
                ExecutionAuthMode::Appointed {
                    chair: lead,
                    appointment: id.clone(),
                },
                "only the server stamps",
            ),
        ] {
            let from = Origin {
                locator: Locator::on("web".parse()?, addr("senator::lead")),
                thread: Seq(1),
            };
            let forwarded = event(Kind::Request, "speaker")
                .to(addr("senator::runner"))
                .with_meta(meta::ORIGIN, from.value())
                .with_meta(meta::ACTED_BY, "alice".into());
            let approval = event(Kind::Note, "senator::alice").in_thread(root.event.seq);
            for event in [
                stamp(forwarded, &mode, None),
                stamp(approval, &mode, Some(&id)),
                stamp(
                    event(Kind::Request, "senator::lead").to(addr("senator::runner")),
                    &mode,
                    None,
                ),
            ] {
                let refused = senate.send(event.clone()).await.unwrap_err();
                assert_eq!(refused.status(), 403, "{refused}");
                let refused = senate.admin.append(event).await.unwrap_err();
                assert!(matches!(&refused, HubError::Rejected(it) if it.contains(why)));
            }
        }
        assert_eq!(senate.log().await?, log);
        senate.close().await?;
    }
    Ok(())
}
