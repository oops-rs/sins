//! One Service, one Chair and two Workers share an explicitly bounded policy.
use sins::{api::Heartbeat, prelude::*, procedure::*};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn join(senate: &Senate, ci: &Credentials) -> Result<Client> {
    let c = senate.client();
    c.join_as_chair(ci, "ios", "lead").await?;
    for worker in ["dev", "review", "outside"] {
        c.invoke(
            ci,
            SendHeartbeat(
                "ios".parse()?,
                Heartbeat {
                    agent: worker.parse()?,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    dir: None,
                    branch: None,
                    hosted: None,
                },
            ),
        )
        .await?;
    }
    Ok(c)
}

#[tokio::test]
async fn one_budget_is_shared_across_workers_and_revocation_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ci = &Credentials::generate()?;
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Inspect one approved report".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: u8::MAX,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let workers: [SenatorName; 2] = ["dev".parse()?, "review".parse()?];
    let charter = || {
        let calls = calls.clone();
        let expected = policy.clone();
        Senate::charter("demo")
            .sqlite(dir.path().join("work.db"))
            .service_run_limit(u8::MAX)
            .service("ci", ci)
            .appoint_speaker("ci")
            .agent("lead", "ci")
            .agent("dev", "ci")
            .agent("review", "ci")
            .agent("outside", "ci")
            .authorize_dispatch("ios", "lead")
            .delegable_mandate(
                policy.clone(),
                workers.clone(),
                move |w: sins::DelegatedWork| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(w.task.work.policy, expected);
                    let link = w.delegation.expect("only the delegated task was executed");
                    assert_eq!(link.chair, expected.chair);
                    assert_eq!(link.parent.committee, expected.committee);
                    async move { Ok(link.worker.to_string()) }
                },
            )
    };
    let senate = charter().convene().await?;
    let c = join(&senate, ci).await?;
    let root = |slot| SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot,
        },
    };
    let parent = c.invoke(ci, root(0)).await?;
    let delegate = |worker: SenatorName, id: EventId, slot| DelegateTask {
        parent: parent.clone(),
        chair: policy.chair.clone(),
        worker,
        id,
        slot,
    };
    // A joined worker outside the allowlist has no authority. Neither a
    // different sender nor a different worker can extend the shared budget.
    for invalid in [
        delegate("outside".parse()?, EventId::new(), 1),
        DelegateTask {
            chair: workers[1].clone(),
            ..delegate(workers[0].clone(), EventId::new(), 1)
        },
        delegate(workers[0].clone(), EventId::new(), 0),
        delegate(workers[0].clone(), EventId::new(), policy.max_runs),
    ] {
        assert!(c.invoke(ci, invalid).await.is_err());
    }

    let last = policy.max_runs - 1;
    let dev_id = EventId::new();
    let review_id = EventId::new();
    let (dev, review) = tokio::join!(
        c.invoke(ci, delegate(workers[0].clone(), dev_id.clone(), last)),
        c.invoke(ci, delegate(workers[1].clone(), review_id.clone(), last))
    );
    let (child, worker, id, other) = match (dev, review) {
        (Ok(t), Err(_)) => (t, workers[0].clone(), dev_id, workers[1].clone()),
        (Err(_), Ok(t)) => (t, workers[1].clone(), review_id, workers[0].clone()),
        _ => panic!("one shared slot must admit exactly one child"),
    };
    assert_eq!(
        c.invoke(ci, delegate(worker.clone(), id, last)).await?,
        child
    );
    assert!(c.invoke(ci, root(last)).await.is_err());
    let details = c.invoke(ci, GetTask(child.clone())).await?;
    let link = details.delegation.unwrap();
    assert_eq!(link.parent, parent);
    assert_eq!(link.worker, worker);
    assert_eq!(link.chair, policy.chair);
    assert!(
        c.invoke(
            ci,
            DelegateTask {
                parent: child.clone(),
                ..delegate(other.clone(), EventId::new(), 2)
            }
        )
        .await
        .is_err()
    );
    let pending = c
        .invoke(ci, delegate(other.clone(), EventId::new(), 2))
        .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let run = c.invoke(ci, ExecuteTask(child.clone())).await?;
    assert_eq!(run.result, Some(Ok(worker.to_string())));
    assert!(c.invoke(ci, ExecuteTask(child.clone())).await?.duplicate);
    let saved = c.invoke(ci, GetExecution(child.clone())).await?.unwrap();
    assert_eq!(saved.id, run.id);
    assert_eq!(saved.mandate.policy_id, policy.id);
    assert_eq!(saved.mandate.slot, last);

    let status = || GetMandateStatus(policy.id.clone());
    let snapshot = c.invoke(ci, status()).await?;
    assert_eq!(snapshot.reserved_slots, vec![0, 2, last]);
    assert_eq!(snapshot.max_runs, policy.max_runs);
    assert!(!snapshot.expired && snapshot.revoked_at.is_none());
    let scoped = ci.clone().from_committee("ios".parse()?);
    assert_eq!(
        c.invoke(&scoped, RevokeMandate(policy.id.clone()))
            .await
            .unwrap_err()
            .status(),
        403
    );
    let withdrawn = c.invoke(ci, RevokeMandate(policy.id.clone())).await?;
    assert_eq!(
        c.invoke(ci, RevokeMandate(policy.id.clone())).await?,
        withdrawn
    );
    assert_eq!(c.invoke(ci, status()).await?.revoked_at, Some(withdrawn));
    assert!(c.invoke(ci, ExecuteTask(pending.clone())).await.is_err());
    assert!(c.invoke(ci, ExecuteTask(parent.clone())).await.is_err());
    senate.adjourn().await?;

    // Restore the same policy and live seats. Slot 3 was never spent.
    let restored = charter().convene().await?;
    let c = join(&restored, ci).await?;
    assert_eq!(c.invoke(ci, status()).await?.revoked_at, Some(withdrawn));
    assert!(c.invoke(ci, root(3)).await.is_err());
    assert!(
        c.invoke(ci, delegate(other, EventId::new(), 3))
            .await
            .is_err()
    );
    assert!(c.invoke(ci, ExecuteTask(pending.clone())).await.is_err());
    assert!(c.invoke(ci, GetExecution(pending)).await?.is_none());
    assert_eq!(c.invoke(ci, GetExecution(child)).await?, Some(saved));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    restored.adjourn().await?;
    Ok(())
}

/// The trusted parent handler can invoke the client recursively. The writer
/// must not hold its mailbox while the host awaits child execution.
#[tokio::test]
async fn chair_callback_dispatches_and_collects_a_worker_result() -> Result<()> {
    use std::sync::{OnceLock, Weak};
    let ci = Credentials::generate()?;
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Check the report count".into(),
        max_runs: 2,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    let caller = Arc::new(OnceLock::<Weak<Client>>::new());
    let endpoint = caller.clone();
    let who = ci.clone();
    let senate = Senate::charter("demo")
        .service("ci", &ci)
        .agent("lead", "ci")
        .agent("dev", "ci")
        .agent("review", "ci")
        .agent("outside", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .delegable_mandate(
            policy.clone(),
            ["dev".parse()?],
            move |job: DelegatedWork| {
                let endpoint = endpoint.clone();
                let who = who.clone();
                async move {
                    if let Some(link) = job.delegation {
                        assert_eq!(link.worker.as_str(), "dev");
                        return Ok(["ios", "android", "ios"]
                            .iter()
                            .filter(|&&p| p == "ios")
                            .count()
                            .to_string());
                    }
                    let client = endpoint
                        .get()
                        .and_then(Weak::upgrade)
                        .ok_or("host unavailable")?;
                    let child = client
                        .invoke(
                            &who,
                            DelegateTask {
                                parent: job.task.task,
                                chair: job.task.work.policy.chair,
                                worker: "dev".parse().unwrap(),
                                id: EventId::new(),
                                slot: 1,
                            },
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    let outcome = client
                        .invoke(&who, ExecuteTask(child))
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(format!(
                        "chair received {}",
                        outcome.result.ok_or("unknown")??
                    ))
                }
            },
        )
        .convene()
        .await?;
    let c = Arc::new(join(&senate, &ci).await?);
    assert!(caller.set(Arc::downgrade(&c)).is_ok());
    let task = c
        .invoke(
            &ci,
            SubmitBoundTask {
                id: EventId::new(),
                mandate: Mandate {
                    policy_id: policy.id.clone(),
                    slot: 0,
                },
            },
        )
        .await?;
    let run = tokio::time::timeout(
        Duration::from_secs(5),
        c.invoke(&ci, ExecuteTask(task.clone())),
    )
    .await??;
    assert_eq!(run.result, Some(Ok("chair received 2".into())));
    assert!(c.invoke(&ci, ExecuteTask(task)).await?.duplicate);
    assert_eq!(
        c.invoke(&ci, GetMandateStatus(policy.id))
            .await?
            .reserved_slots,
        vec![0, 1]
    );
    senate.adjourn().await?;
    Ok(())
}
