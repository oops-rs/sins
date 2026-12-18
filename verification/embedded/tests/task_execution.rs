//! Contract for a service-owned chair. A reference can locate a task,
//! but only the original binding and the current grant permit execution.
use sins::prelude::*;
use sins::procedure::*;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn execution_is_bound_once_and_queryable_after_authority_is_removed()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let who = &Credentials::generate()?;
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Count reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 3,
    };
    let charter = || {
        Senate::charter("demo")
            .service("ci", who)
            .agent("lead", "ci")
            .appoint_speaker("ci")
            .authorize_dispatch("ios", "lead")
            .sqlite(dir.path().join("work.db"))
    };
    let calls = Arc::new(Mutex::new(Vec::new()));
    let authorized = || {
        let calls = Arc::clone(&calls);
        charter().task_executor(policy.clone(), move |w: sins::TaskWork| {
            calls.lock().unwrap().push((w.task, w.work.id));
            async {
                tokio::task::yield_now().await;
                Ok("2".to_owned())
            }
        })
    };
    let senate = authorized().convene().await?;
    let c = senate.client();
    c.join_as_chair(who, "ios", "lead").await?;

    let ordinary = c
        .invoke(
            who,
            SubmitTask(RequestTask {
                id: EventId::new(),
                committee: policy.committee.clone(),
                from: Address::Speaker,
                to: Address::Senator(policy.chair.clone()),
                body: policy.prompt.clone(),
            }),
        )
        .await?;
    let ordinary_task = c.invoke(who, GetTask(ordinary.clone())).await?;
    assert!(ordinary_task.mandate.is_none());
    assert_eq!(ordinary_task.summary.kind, Kind::Request);
    assert_eq!(
        ordinary_task.summary.triage,
        Some(sins::TriageVerdict::NeedsHuman)
    );
    assert!(c.invoke(who, ExecuteTask(ordinary)).await.is_err());
    assert!(c.run_service_task(who, &policy.id, 0).await.is_err());

    let submit = |id, slot| SubmitBoundTask {
        id,
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot,
        },
    };
    let reserved = EventId::derived(
        policy.id.timestamp_ms(),
        &format!("service-run:v1:{}:0", policy.id),
    );
    let terminal = EventId::derived(
        reserved.timestamp_ms(),
        &format!("service-result:v1:{reserved}"),
    );
    for reserved_id in [reserved, terminal] {
        assert_eq!(
            c.invoke(who, submit(reserved_id, 0))
                .await
                .unwrap_err()
                .status(),
            409
        );
    }
    let id = EventId::new();
    let task = c.invoke(who, submit(id.clone(), 0)).await?;
    assert_eq!(c.invoke(who, submit(id, 0)).await?, task);
    let pending = c.invoke(who, submit(EventId::new(), 1)).await?;
    let closed = c.invoke(who, submit(EventId::new(), 2)).await?;
    c.invoke(
        who,
        TaskCommand {
            id: EventId::new(),
            committee: closed.committee.clone(),
            from: Address::Senator(policy.chair.clone()),
            root: closed.root,
            operation: sins::api::ThreadOperation::Close {
                hold: false,
                decision: None,
                reason: Some("withdrawn".into()),
            },
        },
    )
    .await?;
    assert_eq!(
        c.invoke(who, GetTask(closed.clone())).await?.summary.state,
        sins::StatusState::Archived
    );
    assert_eq!(
        c.invoke(who, ExecuteTask(closed.clone()))
            .await
            .unwrap_err()
            .status(),
        403
    );
    assert!(c.invoke(who, GetExecution(closed)).await?.is_none());
    let by_slot = || GetServiceRun {
        committee: task.committee.clone(),
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot: 0,
        },
    };
    assert!(c.invoke(who, by_slot()).await?.is_none());
    let mut wrong_id = task.clone();
    wrong_id.id = EventId::new();
    assert_eq!(
        c.invoke(who, GetTask(wrong_id)).await.unwrap_err().status(),
        409
    );
    let mut stale = task.clone();
    stale.epoch.push_str("-other");
    assert!(c.invoke(who, GetTask(stale.clone())).await.is_err());
    assert!(c.invoke(who, GetExecution(stale.clone())).await.is_err());
    assert!(c.invoke(who, ExecuteTask(stale)).await.is_err());

    let lookup = || GetExecution(task.clone());
    let run = || ExecuteTask(task.clone());
    let before = c.events(who, &task.committee, Default::default()).await?;
    assert_eq!(c.invoke(who, GetTask(task.clone())).await?.reference, task);
    assert!(c.invoke(who, lookup()).await?.is_none());
    assert_eq!(
        c.events(who, &task.committee, Default::default()).await?,
        before
    );
    assert!(calls.lock().unwrap().is_empty());

    let (a, b) = tokio::join!(c.invoke(who, run()), c.invoke(who, run()));
    let (a, b) = (a?, b?);
    assert_eq!(a.id, b.id);
    assert_ne!(a.duplicate, b.duplicate);
    let first = if a.duplicate { b } else { a };
    assert_eq!(first.result, Some(Ok("2".into())));
    let execution = c.invoke(who, lookup()).await?.expect("durable claim");
    assert_eq!(execution.task, task);
    assert_eq!(
        c.invoke(who, by_slot()).await?,
        Some(execution.receipt.clone())
    );
    assert_eq!(execution.id, first.id);
    assert_eq!(execution.mandate.policy_id, policy.id);
    assert_eq!(execution.mandate.slot, 0);
    assert_eq!(execution.receipt.status, ServiceRunStatus::Succeeded);
    assert!(
        execution
            .receipt
            .outcome
            .is_some_and(|seq| seq > execution.receipt.claim)
    );
    assert!(c.invoke(who, submit(EventId::new(), 0)).await.is_err());
    senate.adjourn().await?;

    let restored = authorized().convene().await?;
    let c = restored.client();
    c.join_as_chair(who, "ios", "lead").await?;
    let replay = c.invoke(who, run()).await?;
    assert!(replay.duplicate && replay.result.is_none());
    assert_eq!(replay.id, first.id);
    restored.adjourn().await?;

    let read_only = charter().convene().await?;
    let c = read_only.client();
    c.join_as_chair(who, "ios", "lead").await?;
    let saved = c
        .invoke(who, lookup())
        .await?
        .expect("receipt survives grant");
    assert_eq!(saved.id, first.id);
    assert_eq!(saved.receipt.outcome, execution.receipt.outcome);
    assert!(
        c.invoke(who, GetExecution(pending.clone()))
            .await?
            .is_none()
    );
    assert!(c.invoke(who, ExecuteTask(pending)).await.is_err());
    assert_eq!(*calls.lock().unwrap(), [(task, first.id)]);
    read_only.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn fixed_and_bound_authority_cannot_be_interchanged() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let who = Credentials::generate()?;
    let human = Credentials::generate()?;
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Inspect case".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 1,
    };
    let charter = || {
        Senate::charter("demo")
            .service("ci", &who)
            .person("alice", &human)
            .agent("lead", "ci")
            .appoint_speaker("ci")
            .authorize_dispatch("ios", "lead")
            .sqlite(dir.path().join("history.db"))
    };
    let senate = charter()
        .task_executor(policy.clone(), |_| async {
            Err("synthetic failure".into())
        })
        .convene()
        .await?;
    let client = senate.client();
    client.join_as_chair(&who, "ios", "lead").await?;
    let mandate = Mandate {
        policy_id: policy.id.clone(),
        slot: 0,
    };
    let submit = || SubmitBoundTask {
        id: EventId::new(),
        mandate: mandate.clone(),
    };
    assert_eq!(
        client.invoke(&human, submit()).await.unwrap_err().status(),
        403
    );
    let task = client.invoke(&who, submit()).await?;
    assert!(
        client
            .invoke(&human, GetExecution(task.clone()))
            .await
            .is_err()
    );
    assert!(
        client
            .invoke(&human, ExecuteTask(task.clone()))
            .await
            .is_err()
    );
    let spoof = NewEvent::new(
        task.committee.clone(),
        Kind::Note,
        Address::Senator("alice".parse()?),
        "test",
    )
    .with_meta(
        "service_task",
        serde_json::json!({"policy":policy.id,"slot":0,"chair":"lead"}),
    );
    assert_eq!(
        client.append(&human, spoof).await.unwrap_err().status(),
        403
    );
    let result = client.invoke(&who, ExecuteTask(task.clone())).await?;
    assert_eq!(result.status, ServiceRunStatus::Failed);
    let record = client
        .invoke(&who, GetExecution(task.clone()))
        .await?
        .unwrap();
    assert_eq!(record.receipt.status, ServiceRunStatus::Failed);
    assert!(client.invoke(&who, ExecuteTask(task)).await?.duplicate);
    senate.adjourn().await?;
    assert!(
        charter()
            .service_executor(policy, |_| async { Ok(String::new()) })
            .convene()
            .await
            .is_err()
    );
    Ok(())
}
