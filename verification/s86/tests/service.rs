//! Service Speaker and bounded Chair delegation through the embedded API.
use s86_consumer::Result;
use sins::{prelude::*, procedure::*};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn charter(
    ci: &Credentials,
    policy: &ServiceExecutionPolicy,
    calls: &Arc<AtomicUsize>,
    path: Option<&Path>,
) -> Charter {
    let calls = calls.clone();
    let charter = Senate::charter("synthetic")
        .service("ci", ci)
        .appoint_speaker("ci")
        .agent("lead", "ci")
        .agent("builder", "ci")
        .authorize_dispatch("ios", "lead")
        .delegable_mandate(
            policy.clone(),
            ["builder".parse().unwrap()],
            move |job: DelegatedWork| {
                calls.fetch_add(1, Ordering::SeqCst);
                let worker = job.delegation.map(|link| link.worker.to_string());
                async move { Ok(worker.unwrap_or_else(|| "lead".into())) }
            },
        );
    match path {
        Some(path) => charter.sqlite(path),
        None => charter,
    }
}

async fn join(senate: &Senate, ci: &Credentials) -> Result<Client> {
    let client = senate.client();
    client.join_as_chair(ci, "ios", "lead").await?;
    let beat = sins::api::Heartbeat {
        agent: "builder".parse()?,
        sessions: 1,
        cursor: Seq::ZERO,
        dir: None,
        branch: None,
        left: false,
        paused: false,
        hosted: None,
    };
    client
        .invoke(ci, SendHeartbeat("ios".parse()?, beat))
        .await?;
    Ok(client)
}

async fn run(path: Option<&Path>) -> Result<()> {
    let ci = &Credentials::generate()?;
    let calls = Arc::new(AtomicUsize::new(0));
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Count reports".into(),
        expires_at: chrono::Utc::now() + chrono::TimeDelta::minutes(10),
        max_runs: 3,
    };
    let senate = charter(ci, &policy, &calls, path).convene().await?;
    let client = join(&senate, ci).await?;
    let root = |slot| SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot,
        },
    };
    let parent = client.invoke(ci, root(0)).await?;
    let child = DelegateTask {
        parent: parent.clone(),
        chair: policy.chair.clone(),
        worker: "builder".parse()?,
        id: EventId::new(),
        slot: 1,
    };
    let task = client.invoke(ci, child.clone()).await?;
    assert_eq!(client.invoke(ci, child).await?, task);
    let ran = client.invoke(ci, ExecuteTask(task.clone())).await?;
    assert_eq!(ran.result, Some(Ok("builder".into())));
    assert!(
        client
            .invoke(ci, ExecuteTask(task.clone()))
            .await?
            .duplicate
    );
    assert!(client.invoke(ci, root(1)).await.is_err());
    assert!(client.invoke(ci, root(3)).await.is_err());
    let withdrawn = client.invoke(ci, RevokeMandate(policy.id.clone())).await?;
    assert!(client.invoke(ci, ExecuteTask(parent)).await.is_err());
    senate.adjourn().await?;
    if path.is_some() {
        let senate = charter(ci, &policy, &calls, path).convene().await?;
        let client = join(&senate, ci).await?;
        let status = client
            .invoke(ci, GetMandateStatus(policy.id.clone()))
            .await?;
        assert_eq!(status.revoked_at, Some(withdrawn));
        assert_eq!(status.reserved_slots, [0, 1]);
        assert!(client.invoke(ci, root(2)).await.is_err());
        let saved = client.invoke(ci, GetExecution(task)).await?;
        assert_eq!(saved.ok_or("no receipt")?.id, ran.id);
        senate.adjourn().await?;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn service_delegation_in_memory() -> Result<()> {
    run(None).await
}

#[tokio::test]
async fn service_delegation_in_sqlite_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    run(Some(&dir.path().join("log.db"))).await
}
