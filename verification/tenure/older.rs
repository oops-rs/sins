//! Opens logs that hold a tenure-bound and a default personal grant. Built by
//! `older.py` against published releases (feature `old`) and this checkout.
//! `<probe> <act> <store>` prints one JSON object of what it observed.
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, EventId, Kind, Name, NewEvent, Principal, RosterConfig, SeatedAgent, Seq,
    api::ThreadOperation,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, ops::secretary_work::put_session, procedure::invoke},
        procedure::{AppendEvent, PutChair, ReadDelegation, ReadEvents, TaskCommand},
    },
    secretary_work::SetSecretarySession,
};

type Host = host::Hosted<(), ()>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(path: &str) -> Result<Host> {
    let owner = Name::new("alice")?;
    let roster = RosterConfig {
        principals: vec![Principal::new(owner.clone())],
        agents: ["lead", "worker", "codex-assistant"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
        ..Default::default()
    };
    let token = TokenConfig::with_token(owner.clone(), "test-only");
    let mut config = ServerConfig::new(roster, vec![token]);
    config.database_url = format!("sqlite:{path}");
    let store = sins::storage::connect(&config.database_url).await?;
    let server = Server::builder(config, store);
    let done = async { Ok(()) };
    Ok(host::launch(
        server,
        Some(owner.clone()),
        [owner].into(),
        |_| Ok(()),
        done,
    )
    .await?)
}

/// `true` and `false` for a permit, `"ok"` for other successes, else the status.
fn seen<T>(result: std::result::Result<T, ApiFailure>, value: impl FnOnce(T) -> Value) -> Value {
    result.map_or_else(|e| json!(e.status()), value)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (act, path) = (args.next().unwrap(), args.next().unwrap());
    let dir = std::path::Path::new(&path).parent().unwrap();
    let store = std::path::Path::new(&path)
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap();
    let record: Value = serde_json::from_slice(&std::fs::read(dir.join("grants.json"))?)?;
    let entry = &record[store];
    let seq = |key: &str| -> Seq { serde_json::from_value(entry[key].clone()).unwrap() };
    let committee = CommitteeId::new("ios")?;
    let h = open(&path).await?;
    let ctx = &h.requests;
    let owner = h.local.as_ref().unwrap().identify(ctx)?;
    let mut out = serde_json::Map::new();

    let read = ReadEvents(committee.clone(), Default::default());
    let page = invoke(ctx, &owner, None, read).await?;
    out.insert("events".into(), json!(page.events.len()));
    out.insert("complete".into(), json!(!page.has_more));
    for key in ["root", "child", "plain_root"] {
        let permit = ReadDelegation(committee.clone(), seq(key));
        let permit = invoke(ctx, &owner, None, permit).await;
        out.insert(
            format!("permit {key}"),
            seen(permit, |p| json!(p.is_some())),
        );
    }
    match act.as_str() {
        "read" => {
            for key in ["root", "plain_root"] {
                let command = TaskCommand {
                    id: EventId::new(),
                    committee: committee.clone(),
                    from: Address::senator(&"lead".parse()?),
                    root: seq(key),
                    operation: ThreadOperation::Delegate {
                        worker: "worker".parse()?,
                        body: "check".into(),
                    },
                };
                let child = invoke(ctx, &owner, None, command).await;
                out.insert(format!("delegate {key}"), seen(child, |_| json!("ok")));
            }
            let from = Address::senator(&"lead".parse()?);
            let note = NewEvent::new(committee.clone(), Kind::Note, from, "still here");
            let note = invoke(ctx, &owner, None, AppendEvent(note)).await;
            out.insert("note".into(), seen(note, |_| json!("ok")));
        }
        "dismiss" | "reappoint" => {
            for appointed in [false, true] {
                if act == "dismiss" && appointed {
                    break;
                }
                let senator = "codex-assistant".parse()?;
                let session = SetSecretarySession { senator, appointed };
                let me = h.local.as_ref().unwrap().identify(ctx)?;
                put_session(ctx.clone(), me, Ok("alice".into()), Ok(session)).await?;
            }
        }
        "rechair" => {
            for chair in ["worker", "lead"] {
                let put = PutChair {
                    committee: committee.clone(),
                    senator: chair.parse()?,
                    acted_by: None,
                };
                invoke(ctx, &owner, None, put).await?;
            }
        }
        #[cfg(not(feature = "old"))]
        "after" => {
            use sins::engine::host::ops::secretary_work::{dispatch, list_grants};
            use sins::secretary_work::SecretaryGrant;
            let listed = list_grants(ctx, &owner).await?;
            for kind in ["bound", "plain"] {
                let g: SecretaryGrant = serde_json::from_value(entry[kind].clone())?;
                out.insert(format!("listed {kind}"), json!(listed.contains(&g)));
                let sent = dispatch(ctx, &owner, &g.secretary, &g.id, 1, "review".into()).await;
                out.insert(format!("dispatch {kind}"), seen(sent, |_| json!("ok")));
            }
        }
        _ => panic!("unknown act {act}"),
    }
    h.runtime.shutdown().await?;
    println!("{}", Value::Object(out));
    Ok(())
}
