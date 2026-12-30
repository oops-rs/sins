//! The logs of `tests/retired.rs`, as the last release before SINS 0.10 writes
//! and shows them.
//!
//! usage: write log <new log.db>
//!            Write a log with batch plans, seat grants and a message of a
//!            configured trigger. Print the task board and the commands.
//!        write board <log.db of 0.5.0> <its notes>
//!            Print the notes with the task board added.
use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sins::{
    Address, BatchAction, BatchDispatch, BatchPlan, BatchPlanRevocation, BatchReceipt,
    BatchReceiptPhase, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal, RosterConfig,
    SeatGrant, SeatGrantRevocation, SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    api::{Heartbeat, ThreadOperation, ThreadsQuery},
    engine::{
        Server, ServerConfig, TokenConfig,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, Procedure, ReadThreads, SendHeartbeat, TaskCommand},
    },
    meta, storage,
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
const SHA: &str = "0a6e8a10c0ffee0a6e8a10c0ffee0a6e8a10c0ff";
const PEOPLE: [&str; 2] = ["alice", "bob"];
/// The agents of each log, and who owns them.
type Agents = &'static [(&'static str, &'static str)];
const AGENTS: Agents = &[("lead", "alice"), ("runner", "alice"), ("scout", "bob")];
const OLDER: Agents = &[
    ("lead", "alice"),
    ("worker", "alice"),
    ("asker", "alice"),
    ("desk", "alice"),
    ("codex-assistant", "alice"),
];

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}
fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}
fn addr(s: &str) -> Address {
    Address::senator(&seat(s))
}
fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}
fn event(kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(ios(), kind, addr(from), body)
}
fn request(from: &str, to: &str, body: &str) -> NewEvent {
    event(Kind::Request, from, body).to(addr(to))
}

struct Lab {
    host: Host,
    agents: Agents,
    /// Commands as they were sent, with the sequence each is stored at.
    sent: Vec<Value>,
}

impl Lab {
    async fn open(path: &str, agents: Agents) -> Result<Self> {
        let store = storage::connect(&format!("sqlite:{path}")).await?;
        let seated = |(agent, owner): &(&str, &str)| SeatedAgent::new(seat(agent), name(owner));
        let roster = RosterConfig {
            principals: PEOPLE.map(|p| Principal::new(name(p))).into(),
            agents: agents.iter().map(seated).collect(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let tokens = PEOPLE.map(|p| TokenConfig::with_token(name(p), format!("{p}-token")));
        let mut config = ServerConfig::new(roster, tokens.into());
        config.owners = vec![name("alice")];
        config.triggers = serde_json::from_value(json!({"schedules": [{
            "name": "nightly", "committee": "ios", "cron": "0 0 1 1 *",
            "prompt": "Look for stale branches"}]}))?;
        let host = host::launch(
            Server::builder(config, store),
            Some(name("alice")),
            PEOPLE.map(name).into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self {
            host,
            agents,
            sent: Vec::new(),
        })
    }

    fn who(&self, agent: &str) -> host::ops::Person {
        let owner = self.agents.iter().find(|(a, _)| *a == agent);
        let id = match owner.map_or(agent, |(_, owner)| owner) {
            "alice" => self.host.local.as_ref().unwrap(),
            other => &self.host.managed[&name(other)],
        };
        id.identify(&self.host.requests).unwrap()
    }

    async fn call<P: Procedure>(&self, who: &str, procedure: P) -> Result<P::Output> {
        let who = self.who(who);
        Ok(Box::pin(invoke(&self.host.requests, &who, None, procedure)).await?)
    }

    async fn send(&mut self, event: NewEvent) -> Result<Event> {
        let who = event.from.as_senator().unwrap().to_string();
        let stored = self.call(&who, AppendEvent(event.clone())).await?.event;
        self.sent.push(json!({"command": event, "seq": stored.seq}));
        Ok(stored)
    }

    /// What the server stored about `root` by itself, once it is there.
    async fn judged(&self, root: Seq) -> Result {
        while !self
            .board()
            .await?
            .iter()
            .any(|thread| thread["root"] == json!(root) && !thread["triage"].is_null())
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn board(&self) -> Result<Vec<Value>> {
        let query = ThreadsQuery {
            include_discussions: true,
            include_archived: true,
            ..Default::default()
        };
        let page = self.call("alice", ReadThreads(ios(), query)).await?;
        let mut threads: Vec<_> = page.threads.iter().map(|t| json!(t)).collect();
        threads.sort_by_key(|thread| thread["root"].as_u64());
        Ok(threads)
    }
}

/// Alice's plan for Bob's `scout` to have `runner` test, and its note.
fn plan(root: Seq) -> (BatchPlan, NewEvent) {
    let plan = BatchPlan {
        plan_id: EventId::new(),
        committee: ios(),
        parent_root: root,
        evaluation_id: Some("eval-7".into()),
        repo: "acme/app".into(),
        base_sha: SHA.into(),
        authorized_by: name("alice"),
        authorized_caller: seat("scout"),
        execution_seat: seat("runner"),
        allowed_batches: ["a", "b", "c", "d"].map(Into::into).into(),
        allowed_actions: vec![BatchAction::Test],
        expires_at: Utc::now() + Duration::days(30),
    };
    let note = event(Kind::Note, "alice", "Run the four batches")
        .in_thread(root)
        .with_id(plan.plan_id.clone())
        .with_meta(meta::BATCH_PLAN, plan.value());
    (plan, note)
}

fn dispatch(plan: &BatchPlan, batch: &str) -> NewEvent {
    let dispatch = BatchDispatch {
        plan_id: plan.plan_id.clone(),
        parent_root: plan.parent_root,
        batch_id: batch.into(),
        action: BatchAction::Test,
        repo: plan.repo.clone(),
        base_sha: plan.base_sha.clone(),
    };
    request("scout", "runner", &format!("Test batch {batch}"))
        .with_meta(meta::BATCH_DISPATCH, dispatch.value())
        .with_id(dispatch.event_id())
}

fn receipt(root: &Event, phase: BatchReceiptPhase) -> NewEvent {
    let receipt = BatchReceipt::for_dispatch(root, phase, "run-7".into(), None).unwrap();
    let status = StatusPayload::new(StatusState::Processing);
    event(Kind::Status, "runner", phase.wire())
        .in_thread(root.seq)
        .with_meta(meta::STATUS, status.value())
        .with_meta(meta::BATCH_RECEIPT, receipt.value())
}

fn seat_grant(target: &str) -> NewEvent {
    let grant = SeatGrant {
        committee: ios(),
        target_seat: seat(target),
        granted_by: name("alice"),
        grantee: name("bob"),
        include_their_agents: true,
        expires_at: None,
        note: None,
    };
    event(Kind::Note, "alice", "Bob and his agents may ask")
        .with_meta(meta::SEAT_GRANT, grant.value())
}

#[tokio::main]
async fn main() -> Result {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let notes = match args[..] {
        ["log", path] => write(path).await?,
        ["board", path, notes] => {
            let mut notes: Value = serde_json::from_reader(std::fs::File::open(notes)?)?;
            let lab = Lab::open(path, OLDER).await?;
            notes["threads"] = json!(lab.board().await?);
            lab.host.runtime.shutdown().await?;
            notes
        }
        _ => return Err("usage: write log <new log.db> | board <log.db> <notes>".into()),
    };
    println!("{}", serde_json::to_string_pretty(&notes)?);
    Ok(())
}

async fn write(path: &str) -> Result<Value> {
    let mut lab = Lab::open(path, AGENTS).await?;
    for (agent, owner) in AGENTS {
        lab.send(event(Kind::Note, agent, "here")).await?;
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
        lab.call(owner, SendHeartbeat(ios(), beat)).await?;
    }

    // A plan. One batch is done, one is waiting for `runner`.
    let work = lab.send(event(Kind::Note, "alice", "Evaluate")).await?.seq;
    let (current, note) = plan(work);
    lab.send(note).await?;
    let done = lab.send(dispatch(&current, "a")).await?;
    lab.judged(done.seq).await?;
    lab.send(receipt(&done, BatchReceiptPhase::Started)).await?;
    lab.send(receipt(&done, BatchReceiptPhase::Completed))
        .await?;
    let answer = event(Kind::Answer, "runner", "All green").in_thread(done.seq);
    lab.send(answer).await?;
    let open = lab.send(dispatch(&current, "b")).await?.seq;
    lab.judged(open).await?;
    // One that the plan does not list, and one under a revoked plan, which
    // Alice then approves.
    let refused = lab.send(dispatch(&current, "z")).await?.seq;
    lab.judged(refused).await?;
    let (ended, note) = plan(work);
    lab.send(note).await?;
    let revocation = BatchPlanRevocation {
        plan_id: ended.plan_id.clone(),
        revoked_by: name("alice"),
        reason: Some("Not needed".into()),
    };
    let revocation = event(Kind::Note, "alice", "Revoked")
        .in_thread(work)
        .with_meta(meta::BATCH_PLAN_REVOKE, revocation.value());
    lab.send(revocation).await?;
    let approved = lab.send(dispatch(&ended, "a")).await?.seq;
    lab.judged(approved).await?;
    let approve = TaskCommand {
        id: EventId::new(),
        committee: ios(),
        from: addr("alice"),
        root: approved,
        operation: ThreadOperation::Authorize { refuse: false },
    };
    lab.call("alice", approve).await?;

    // Two seat grants. One released two requests, one is revoked.
    lab.send(seat_grant("lead")).await?;
    let settled = lab
        .send(request("scout", "lead", "Format the code"))
        .await?
        .seq;
    lab.judged(settled).await?;
    let answer = event(Kind::Answer, "lead", "Formatted").in_thread(settled);
    lab.send(answer).await?;
    let open = lab
        .send(request("bob", "lead", "Update the docs"))
        .await?
        .seq;
    lab.judged(open).await?;
    let grant = lab.send(seat_grant("runner")).await?;
    let revocation = SeatGrantRevocation {
        grant_id: grant.id,
        reason: None,
    };
    let revocation = event(Kind::Note, "alice", "Revoked")
        .with_meta(meta::SEAT_GRANT_REVOKE, revocation.value());
    lab.send(revocation).await?;
    let refused = lab.send(request("scout", "runner", "Merge it")).await?.seq;
    lab.judged(refused).await?;

    // The schedule's message to the chair.
    let run = sins::trigger::Admin::Run {
        name: "nightly".into(),
    };
    let ran = lab
        .host
        .requests
        .manage_trigger(run, &lab.who("alice"))
        .await?;
    eprintln!("schedule: {ran}");

    let board = lab.board().await?;
    let sent = lab.sent;
    lab.host.runtime.shutdown().await?;

    // Requests whose verdict was not written before the server stopped. That
    // release would release both when it starts again.
    let store = storage::connect(&format!("sqlite:{path}")).await?;
    let mut undecided = Vec::new();
    for event in [
        dispatch(&current, "c"),
        request("scout", "lead", "Tidy the imports"),
    ] {
        undecided.push(store.append(event).await?.event.seq);
    }
    store.close().await?;
    Ok(
        json!({"version": sins::VERSION, "threads": board, "sent": sent,
        "undecided": undecided}),
    )
}
