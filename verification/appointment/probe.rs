//! Opens a log that holds a chair's appointment and the work it assigned.
//! Built by `run.py` against published releases (feature `old`) and this
//! checkout. `<probe> <act> <directory>` prints one JSON object of what it saw.
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal, RosterConfig,
    SeatedAgent, SenatorName, Seq,
    api::{Heartbeat, ThreadOperation, ThreadsPage, ThreadsQuery},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{
            AppendEvent, PutChair, ReadDelegation, ReadEvents, ReadThreads, SendHeartbeat,
            TaskCommand,
        },
    },
};
use std::{fs, path::Path, sync::Arc};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(dir: &Path) -> Result<(host::Hosted<(), ()>, Arc<sins::Admin>)> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["lead", "worker"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let token = TokenConfig::with_token(owner.clone(), "test-only");
    let mut config = ServerConfig::new(roster, vec![token]);
    config.database_url = format!("sqlite:{}", dir.join("log.db").display());
    let store = sins::storage::connect(&config.database_url).await?;
    Ok(assembly::launch(
        Server::builder(config, store),
        sins::Administration::ServicesAndGovernance,
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        async { Ok(()) },
    )
    .await?)
}

/// The value read, or the status of the refusal.
fn seen<T>(result: std::result::Result<T, ApiFailure>, value: impl FnOnce(T) -> Value) -> Value {
    result.map_or_else(|e| json!(e.status()), value)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (act, dir) = (args.next().unwrap(), args.next().unwrap());
    let dir = Path::new(&dir);
    let (h, _admin) = open(dir).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let committee = CommitteeId::new("ios")?;
    let lead: SenatorName = "lead".parse()?;
    let worker: SenatorName = "worker".parse()?;
    let mut out = serde_json::Map::new();

    // Both agents take their seats again after each restart.
    for agent in [&lead, &worker] {
        if act == "seed" {
            let from = Address::senator(agent);
            let note = NewEvent::new(committee.clone(), Kind::Note, from, "ready");
            invoke(ctx, &owner, None, AppendEvent(note)).await?;
        }
        let beat: Heartbeat =
            serde_json::from_value(json!({"agent": agent, "sessions": 1, "cursor": 0}))?;
        invoke(ctx, &owner, None, SendHeartbeat(committee.clone(), beat)).await?;
    }
    let mut request = NewEvent::new(
        committee.clone(),
        Kind::Request,
        Address::senator(&lead),
        "build it",
    );
    request.to = vec![Address::senator(&worker)];

    #[cfg(not(feature = "old"))]
    if act == "seed" {
        _admin.set_appointed_authority(true).await?;
        host::ops::roles::appoint_chair(ctx, &owner, &committee, lead.clone()).await?;
        let work = invoke(ctx, &owner, None, AppendEvent(request.clone())).await?;
        let page = ReadThreads(committee.clone(), ThreadsQuery::default());
        let page = invoke(ctx, &owner, None, page).await?;
        fs::write(dir.join("threads.json"), serde_json::to_vec(&page)?)?;
        fs::write(dir.join("work.json"), serde_json::to_vec(&work.event)?)?;
    }
    let raw: Value = serde_json::from_slice(&fs::read(dir.join("work.json"))?)?;
    let work: Event = serde_json::from_value(raw.clone())?;
    let seq: Seq = work.seq;

    let page = ReadEvents(committee.clone(), Default::default());
    let page = invoke(ctx, &owner, None, page).await?;
    assert!(!page.has_more);
    let stored = page.events.iter().find(|e| e.id == work.id).unwrap();
    out.insert("kept".into(), json!(serde_json::to_value(stored)? == raw));
    out.insert("events".into(), json!(page.events.len()));
    let threads = ReadThreads(committee.clone(), ThreadsQuery::default());
    let threads = invoke(ctx, &owner, None, threads).await?;
    let task = threads.threads.iter().find(|t| t.root == seq).unwrap();
    out.insert("authorized".into(), json!(task.execution_auth.is_some()));
    let permit = invoke(ctx, &owner, None, ReadDelegation(committee.clone(), seq)).await;
    out.insert("permit".into(), seen(permit, |p| json!(p.is_some())));
    let view = fs::read(dir.join("threads.json"))?;
    let view = serde_json::from_slice::<ThreadsPage>(&view).is_ok();
    out.insert("decodes view".into(), json!(view));

    if act == "use" {
        // The same request again, new work of the same shape, and a child.
        request.id = work.id.clone();
        let again = invoke(ctx, &owner, None, AppendEvent(request.clone())).await;
        let same = |r: sins::api::AppendResponse| json!(r.duplicate && r.event == work);
        out.insert("retry".into(), seen(again, same));
        request.id = EventId::new();
        let fresh = invoke(ctx, &owner, None, AppendEvent(request)).await?.event;
        out.insert(
            "new work stamped".into(),
            json!(fresh.meta.contains_key("execution_auth")),
        );
        let child = TaskCommand {
            id: EventId::new(),
            committee: committee.clone(),
            from: Address::senator(&lead),
            root: seq,
            operation: ThreadOperation::Delegate {
                worker: worker.clone(),
                body: "check".into(),
            },
        };
        let child = invoke(ctx, &owner, None, child).await;
        out.insert("child".into(), seen(child, |_| json!("ok")));
    }
    if act == "rechair" {
        for chair in [&worker, &lead] {
            let put = PutChair {
                committee: committee.clone(),
                senator: chair.clone(),
                acted_by: None,
            };
            let put = invoke(ctx, &owner, None, put).await;
            out.insert(format!("name {chair}"), seen(put, |_| json!("ok")));
        }
    }
    h.runtime.shutdown().await?;
    println!("{}", Value::Object(out));
    Ok(())
}
