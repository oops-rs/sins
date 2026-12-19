//! The same consumer compiles against the registry archive and the local candidate.
use sins::{
    api::SetCommitteeVisibility,
    prelude::*,
    procedure::{GetTask, RequestTask, ResolveTask, SetVisibility, SubmitTask, TaskRef},
    storage::{CursorOwner, LogError, LogStore, SqliteStore},
};
use std::{env, fs};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let step = env::args().nth(1).unwrap();
    if matches!(step.as_str(), "grant" | "withdraw" | "check-withdrawal") {
        return authority(&step).await;
    }
    let path = env::current_dir()?.join("log.db");
    if step == "legacy-event" {
        // Exercise the old *kernel*, without pretending it understands RPC.
        let receiver = env::args().nth(2).unwrap();
        let path = env::current_dir()?.join(format!("{receiver}.db"));
        assert!(path.exists());
        let who = Credentials::generate()?;
        let s = Senate::charter(&receiver)
            .service("operator", &who)
            .agent("lead", "operator")
            .appoint_speaker("operator")
            .authorize_dispatch("internal", "lead")
            .sqlite(path)
            .convene()
            .await?;
        let events = s
            .client()
            .events(&who, &"internal".parse()?, Default::default())
            .await?;
        assert!(!events.has_more);
        let roots: Vec<_> = events
            .events
            .iter()
            .filter(|e| e.kind == Kind::Request && e.thread.is_none())
            .collect();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].body, "Check issue\n回归");
        let note = NewEvent::new(
            "internal".parse()?,
            Kind::Note,
            Address::Senator("lead".parse()?),
            "Legacy observer",
        )
        .in_thread(roots[0].seq);
        s.client().append(&who, note).await?;
        s.adjourn().await?;
        return Ok(());
    }
    if step == "future" {
        assert!(matches!(
            SqliteStore::open(path).await,
            Err(LogError::ForeignDatabase(_))
        ));
        return Ok(());
    }

    let owner = Credentials::generate()?;
    let peer = Credentials::generate()?;
    let charter = Senate::charter("lab")
        .person("alice", &owner)
        .person("bob", &peer)
        .agent("lead", "alice");
    let volatile = matches!(step.as_str(), "memory" | "legacy");
    let senate = if volatile {
        charter
    } else {
        charter.sqlite(&path)
    }
    .convene()
    .await?;
    let client = senate.client();
    if step == "legacy" {
        println!("{}", serde_json::to_string(&client.me(&owner).await?)?);
        senate.adjourn().await?;
        return Ok(());
    }
    let room = CommitteeId::new("review")?;
    let who = Address::Senator("alice".parse()?);
    let submit = |id| {
        SubmitTask(RequestTask {
            id,
            from: who.clone(),
            to: Address::Senator("lead".parse().unwrap()),
            committee: room.clone(),
            body: "Inspect fixture".into(),
        })
    };
    let ticket: TaskRef = if step == "seed" || volatile {
        client
            .invoke(
                &owner,
                SetVisibility(
                    room.clone(),
                    SetCommitteeVisibility {
                        private: true,
                        members: Some(vec![]),
                        id: EventId::new(),
                    },
                ),
            )
            .await?;
        let t = client.invoke(&owner, submit(EventId::new())).await?;
        fs::write("ticket.json", serde_json::to_vec(&t)?)?;
        t
    } else {
        serde_json::from_slice(&fs::read("ticket.json")?)?
    };
    // Exchange the SDK's real triage payload. Both versions must agree on
    // the reason used by older readers, even when the writer includes evidence.
    if !volatile {
        let matched = sins::MatchedSeatGrant {
            grant_id: ticket.id.clone(),
            target_seat: "lead".parse()?,
            granted_by: sins::Name::new("alice")?,
            grantee: sins::Name::new("bob")?,
        };
        for (lang, locale) in [("en", sins::Locale::En), ("zh", sins::Locale::Zh)] {
            let file = format!("seat-{lang}.json");
            let expected = sins::seat_grant_triage(std::slice::from_ref(&matched), locale);
            if step == "seed" {
                fs::write(&file, serde_json::to_vec(&expected)?)?;
            }
            let raw: serde_json::Value = serde_json::from_slice(&fs::read(file)?)?;
            let received: sins::TriagePayload = serde_json::from_value(raw.clone())?;
            // A structured reader must preserve the complete evidence when
            // present, and must not invent evidence for a legacy payload.
            if let Some(evidence) = serde_json::to_value(&expected)?.get("seat_grants") {
                let stored = raw.get("seat_grants");
                if let Some(value) = stored {
                    assert_eq!(value, evidence);
                }
                assert_eq!(serde_json::to_value(&received)?.get("seat_grants"), stored);
            }
            assert_eq!(received.verdict, expected.verdict);
            assert_eq!(received.rule, expected.rule);
            assert_eq!(received.reason, expected.reason);
        }
    }
    let resolve = |epoch| ResolveTask {
        epoch,
        committee: room.clone(),
        id: ticket.id.clone(),
    };
    assert_eq!(
        client
            .invoke(&peer, GetTask(ticket.clone()))
            .await
            .unwrap_err()
            .status(),
        404
    );
    assert_eq!(
        client
            .invoke(&owner, resolve("wrong".into()))
            .await
            .unwrap_err()
            .status(),
        409
    );
    assert_eq!(
        client.invoke(&owner, resolve(ticket.epoch.clone())).await?,
        Some(ticket.clone())
    );
    assert_eq!(
        client
            .invoke(&owner, GetTask(ticket.clone()))
            .await?
            .reference,
        ticket
    );
    let retry = client.invoke(&owner, submit(ticket.id.clone())).await?;
    assert_eq!(retry, ticket);
    let reply = match step.as_str() {
        "seed" | "memory" => None,
        "extend" => {
            let note = NewEvent::new(room.clone(), Kind::Note, who, "reply").in_thread(ticket.root);
            let event = client.append(&owner, note).await?.event;
            fs::write("reply.json", serde_json::to_vec(&event)?)?;
            Some(event)
        }
        "verify" => Some(serde_json::from_slice(&fs::read("reply.json")?)?),
        _ => panic!("invalid phase"),
    };
    let page = client.events(&owner, &room, Default::default()).await?;
    assert_eq!(
        page.events
            .iter()
            .filter(|e| e.kind == Kind::Request)
            .count(),
        1
    );
    if let Some(ref reply) = reply {
        assert!(page.events.contains(reply));
        assert_eq!(reply.thread, Some(ticket.root));
        assert_eq!(reply.body, "reply");
    }
    senate.adjourn().await?;
    if volatile {
        assert!(!path.exists());
        return Ok(());
    }

    // Inspect the store only after the engine relinquishes ownership.
    let store = SqliteStore::open(path).await?;
    assert_eq!(store.epoch().await?, ticket.epoch);
    let owner = CursorOwner::Hub;
    let cursor = store.cursor(&room, &owner, "lab").await?;
    match step.as_str() {
        "seed" => assert_eq!(cursor, None),
        "extend" => assert_eq!(cursor, Some(ticket.root)),
        "verify" => assert_eq!(cursor, reply.as_ref().map(|e| e.seq)),
        _ => unreachable!(),
    }
    store
        .set_cursor(&room, &owner, "lab", reply.map_or(ticket.root, |e| e.seq))
        .await?;
    Ok(())
}

// A callback may have run on a different release. A recovered receipt and
// a withdrawn grant must both survive reopening without another execution.
async fn authority(step: &str) -> Result<(), Box<dyn std::error::Error>> {
    use sins::procedure::{
        ExecuteTask, GetExecution, GetMandateStatus, Mandate, RevokeMandate, ServiceRunStatus,
        SubmitBoundTask,
    };
    use std::time::{Duration, SystemTime};
    let ci = Credentials::generate()?;
    let policy = if step == "grant" {
        let p = ServiceExecutionPolicy {
            id: EventId::new(),
            committee: "ios".parse()?,
            chair: "lead".parse()?,
            prompt: "Count".into(),
            expires_at: (SystemTime::now() + Duration::from_secs(3600)).into(),
            max_runs: 2,
        };
        fs::write("policy.json", serde_json::to_vec(&(&p.id, p.expires_at))?)?;
        p
    } else {
        let (id, expires_at) = serde_json::from_slice(&fs::read("policy.json")?)?;
        ServiceExecutionPolicy {
            id,
            expires_at,
            committee: "ios".parse()?,
            chair: "lead".parse()?,
            prompt: "Count".into(),
            max_runs: 2,
        }
    };
    let policy_id = policy.id.clone();
    let s = Senate::charter("lab")
        .service("ci", &ci)
        .agent("lead", "ci")
        .agent("review", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .sqlite(env::current_dir()?.join("grant.db"))
        .delegable_mandate(
            policy,
            ["review".parse()?],
            |_: sins::DelegatedWork| async {
                fs::File::create_new("ran-once").expect("unexpected repeated execution");
                Ok("done".into())
            },
        )
        .convene()
        .await?;
    let c = s.client();
    c.join_as_chair(&ci, "ios", "lead").await?;
    if step == "grant" {
        let task = |slot| SubmitBoundTask {
            id: EventId::new(),
            mandate: Mandate {
                policy_id: policy_id.clone(),
                slot,
            },
        };
        let a = c.invoke(&ci, task(0)).await?;
        let b = c.invoke(&ci, task(1)).await?;
        let run = c.invoke(&ci, ExecuteTask(a.clone())).await?;
        assert_eq!(run.status, ServiceRunStatus::Succeeded);
        fs::write("bound.json", serde_json::to_vec(&(a, b, run.id))?)?;
    } else {
        let (a, b, id): (TaskRef, TaskRef, EventId) =
            serde_json::from_slice(&fs::read("bound.json")?)?;
        let prior = c.invoke(&ci, GetExecution(a)).await?.unwrap();
        assert_eq!(prior.id, id);
        assert_eq!(prior.receipt.status, ServiceRunStatus::Succeeded);
        let status = || GetMandateStatus(policy_id.clone());
        assert_eq!(c.invoke(&ci, status()).await?.reserved_slots, vec![0, 1]);
        if step == "withdraw" {
            assert!(c.invoke(&ci, status()).await?.revoked_at.is_none());
            let seq = c.invoke(&ci, RevokeMandate(policy_id)).await?;
            fs::write("withdrawn.json", serde_json::to_vec(&seq)?)?;
        } else {
            let seq: Seq = serde_json::from_slice(&fs::read("withdrawn.json")?)?;
            assert_eq!(c.invoke(&ci, status()).await?.revoked_at, Some(seq));
            assert!(c.invoke(&ci, ExecuteTask(b.clone())).await.is_err());
            assert!(c.invoke(&ci, GetExecution(b)).await?.is_none());
        }
    }
    s.adjourn().await?;
    Ok(())
}
