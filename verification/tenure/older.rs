//! Writes logs with every older kind of authorization as SINS 0.5.0 issued
//! them (feature `issue`), and opens them. Built by `older.py` against
//! published releases (feature `old`) and this checkout.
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
        agents: ["lead", "worker", "asker", "desk", "codex-assistant"]
            .map(|s| SeatedAgent::new(s.parse().unwrap(), owner.clone()))
            .into(),
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let token = TokenConfig::with_token(owner.clone(), "test-only");
    let mut config = ServerConfig::new(roster, vec![token]);
    config.database_url = format!("sqlite:{path}");
    config.owners = vec![owner.clone()];
    // The fixture outlives any test run.
    #[cfg(feature = "issue")]
    {
        config.delegation.ttl_seconds = u32::MAX;
    }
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

fn command(from: &str, root: Seq, operation: ThreadOperation) -> TaskCommand {
    TaskCommand {
        id: EventId::new(),
        committee: CommitteeId::new("ios").unwrap(),
        from: Address::senator(&from.parse().unwrap()),
        root,
        operation,
    }
}

fn delegate() -> ThreadOperation {
    ThreadOperation::Delegate {
        worker: "worker".parse().unwrap(),
        body: "check".into(),
    }
}

/// What only 0.5.0 does here: issue the older authorizations, and go on using
/// them after a newer version had the log.
#[cfg(feature = "issue")]
mod issue {
    use super::*;
    use sins::{
        SenatorName,
        api::{ExecutionProxyGrant, Heartbeat, SetSecretaries},
        engine::{
            host::ops::secretary_work::{
                dispatch, issue_grant, issue_tenure_grant, revoke_grant, work,
            },
            procedure::{ReplaceSecretaries, SendHeartbeat},
        },
        secretary_work::{
            IntelligentTaskGrant, IntelligentTaskKind, SecretaryGrant, SecretaryWorkOp,
            SecretaryWorkRequest,
        },
    };

    fn grant() -> SecretaryGrant {
        SecretaryGrant {
            id: EventId::new(),
            principal: "alice".parse().unwrap(),
            secretary: "codex-assistant".parse().unwrap(),
            committee: CommitteeId::new("ios").unwrap(),
            chair: "lead".parse().unwrap(),
            expires_at: "2100-01-01T00:00:00Z".parse().unwrap(),
            max_requests: 4,
            max_children: 2,
        }
    }

    fn ask(to: &str, body: &str) -> AppendEvent {
        let from = Address::senator(&"asker".parse().unwrap());
        let ask = NewEvent::new(CommitteeId::new("ios").unwrap(), Kind::Request, from, body);
        AppendEvent(ask.to(Address::senator(&to.parse().unwrap())))
    }

    async fn chair(h: &Host, senator: &str) -> Result<()> {
        let me = h.local.as_ref().unwrap().identify(&h.requests)?;
        let put = PutChair {
            committee: CommitteeId::new("ios")?,
            senator: senator.parse()?,
            acted_by: None,
        };
        Box::pin(invoke(&h.requests, &me, None, put)).await?;
        Ok(())
    }

    pub async fn seed(h: &Host, returned: bool) -> Result<Value> {
        let ctx = &h.requests;
        let me = || h.local.as_ref().unwrap().identify(ctx).unwrap();
        let committee = CommitteeId::new("ios")?;
        for name in ["lead", "worker", "asker", "desk", "codex-assistant"] {
            let agent: SenatorName = name.parse()?;
            let from = Address::senator(&agent);
            let note = AppendEvent(NewEvent::new(committee.clone(), Kind::Note, from, "ready"));
            Box::pin(invoke(ctx, &me(), None, note)).await?;
            let beat = Heartbeat {
                agent,
                dir: None,
                branch: None,
                sessions: 1,
                cursor: Seq::ZERO,
                left: false,
                paused: false,
                hosted: None,
            };
            let beat = SendHeartbeat(committee.clone(), beat);
            Box::pin(invoke(ctx, &me(), None, beat)).await?;
        }
        chair(h, "lead").await?;
        let senator = "codex-assistant".parse()?;
        let session = SetSecretarySession {
            senator,
            appointed: true,
        };
        put_session(ctx.clone(), me(), Ok("alice".into()), Ok(session)).await?;

        // Personal grants: one for the tenure, one default, one revoked.
        let [bound, plain, revoked] = [grant(), grant(), grant()];
        issue_tenure_grant(ctx, &me(), bound.clone()).await?;
        for g in [&plain, &revoked] {
            issue_grant(ctx, &me(), g.clone()).await?;
        }
        let send = async |g: &SecretaryGrant| {
            let me = me();
            Box::pin(dispatch(ctx, &me, &g.secretary, &g.id, 0, "review".into())).await
        };
        let (root, plain_root, revoked_root) = (
            send(&bound).await?,
            send(&plain).await?,
            send(&revoked).await?,
        );
        let child = command("lead", root.seq, delegate());
        let child = Box::pin(invoke(ctx, &me(), None, child)).await?.event;
        revoke_grant(ctx, &me(), &revoked.id).await?;

        // A person's approval with a budget, one child used.
        let yes = || ThreadOperation::Authorize { refuse: false };
        let approved = Box::pin(invoke(ctx, &me(), None, ask("lead", "build")))
            .await?
            .event;
        let approval = command("alice", approved.seq, yes());
        let approval = Box::pin(invoke(ctx, &me(), None, approval)).await?.event;
        let approved_child = command("lead", approved.seq, delegate());
        let approved_child = Box::pin(invoke(ctx, &me(), None, approved_child))
            .await?
            .event;

        // A proxy, what it approved, and what waits.
        let proxy = ExecutionProxyGrant {
            secretary: "desk".parse()?,
            expires_at: Some("2100-01-01T00:00:00Z".parse()?),
        };
        let set = SetSecretaries {
            secretaries: vec!["desk".parse()?],
            execution_proxies: Some(vec![proxy]),
            acted_by: None,
        };
        Box::pin(invoke(
            ctx,
            &me(),
            None,
            ReplaceSecretaries("alice".parse()?, set),
        ))
        .await?;
        let proxied = Box::pin(invoke(ctx, &me(), None, ask("worker", "test")))
            .await?
            .event;
        let proxy_approval = command("desk", proxied.seq, yes());
        let proxy_approval = Box::pin(invoke(ctx, &me(), None, proxy_approval))
            .await?
            .event;
        let waiting = Box::pin(invoke(ctx, &me(), None, ask("worker", "ship")))
            .await?
            .event;

        let task_grant = IntelligentTaskGrant {
            kinds: [
                IntelligentTaskKind::RouteSelection,
                IntelligentTaskKind::BriefTop,
            ]
            .into(),
            committees: Some([committee].into()),
        };
        let request = SecretaryWorkRequest {
            actor: "alice".parse()?,
            principal: None,
            operation: SecretaryWorkOp::SetIntelligentGrant {
                worker: "worker".parse()?,
                grant: Some(task_grant.clone()),
            },
        };
        work(ctx.clone(), me(), Ok(request)).await?;
        if returned {
            chair(h, "worker").await?;
            chair(h, "lead").await?;
        }
        Ok(json!({
            "bound": bound, "plain": plain, "revoked": revoked, "task_grant": task_grant,
            "root": root.seq, "child": child.seq, "plain_root": plain_root.seq,
            "revoked_root": revoked_root.seq,
            "approved": approved.seq, "approval": approval.seq,
            "approved_child": approved_child.seq,
            "proxied": proxied.seq, "proxy_approval": proxy_approval.seq,
            "waiting": waiting.seq,
        }))
    }

    /// The unused slot, the unused child and the proxy still work.
    pub async fn resume(
        h: &Host,
        entry: &Value,
        out: &mut serde_json::Map<String, Value>,
    ) -> Result<()> {
        let ctx = &h.requests;
        let me = h.local.as_ref().unwrap().identify(ctx)?;
        let at = |key: &str| -> Seq { serde_json::from_value(entry[key].clone()).unwrap() };
        for kind in ["bound", "plain"] {
            let g: SecretaryGrant = serde_json::from_value(entry[kind].clone())?;
            let sent = Box::pin(dispatch(ctx, &me, &g.secretary, &g.id, 1, "more".into())).await;
            out.insert(format!("dispatch {kind}"), seen(sent, |_| json!("ok")));
        }
        for (what, by, root, operation) in [
            ("delegate approved", "lead", "approved", delegate()),
            (
                "proxy approves",
                "desk",
                "waiting",
                ThreadOperation::Authorize { refuse: false },
            ),
        ] {
            let done = Box::pin(invoke(ctx, &me, None, command(by, at(root), operation))).await;
            out.insert(what.into(), seen(done, |_| json!("ok")));
        }
        Ok(())
    }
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
    #[cfg(feature = "issue")]
    if act == "seed" {
        let h = open(&path).await?;
        let entry = Box::pin(issue::seed(&h, store == "returned")).await?;
        h.runtime.shutdown().await?;
        println!("{entry}");
        return Ok(());
    }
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
    for key in [
        "root",
        "child",
        "plain_root",
        "revoked_root",
        "approved_child",
    ] {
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
                let child = invoke(ctx, &owner, None, command("lead", seq(key), delegate())).await;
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
        #[cfg(feature = "issue")]
        "resume" => Box::pin(issue::resume(&h, entry, &mut out)).await?,
        #[cfg(not(feature = "old"))]
        "after" => {
            use sins::engine::host::ops::secretary_work::list_grants;
            use sins::secretary_work::SecretaryGrant;
            let listed = list_grants(ctx, &owner).await?;
            for kind in ["bound", "plain", "revoked"] {
                let g: SecretaryGrant = serde_json::from_value(entry[kind].clone())?;
                out.insert(format!("listed {kind}"), json!(listed.contains(&g)));
            }
            for key in ["plain_root", "approved"] {
                let child = command("lead", seq(key), delegate());
                let child = invoke(ctx, &owner, None, child).await;
                out.insert(format!("delegate {key}"), seen(child, |_| json!("ok")));
            }
        }
        _ => panic!("unknown act {act}"),
    }
    h.runtime.shutdown().await?;
    println!("{}", Value::Object(out));
    Ok(())
}
