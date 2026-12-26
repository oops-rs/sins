//! Limits the guides state, where the obvious guess is wrong.
#![cfg(feature = "memory")]
use sins::{
    Charter,
    api::Heartbeat,
    prelude::*,
    procedure::{
        GetChair, GetServiceRun, Mandate, ReadDelegation, ReadThreads, RequestTask, SendHeartbeat,
        ServiceRunStatus,
    },
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, SystemTime};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn request(from: &str, to: &str) -> Result<RequestTask> {
    Ok(RequestTask {
        id: EventId::new(),
        committee: "ios".parse()?,
        from: Address::Senator(from.parse()?),
        to: Address::Senator(to.parse()?),
        body: "Check the build".into(),
    })
}

/// `join_as_chair` names a chair. It does not let the chair assign work.
#[tokio::test]
async fn a_named_chair_has_no_authority_to_assign_work() -> Result {
    let (alice, ci) = (Credentials::generate()?, Credentials::generate()?);
    let senate = Senate::charter("demo")
        .person("alice", &alice)
        .service("ci", &ci)
        .agent("lead", "alice")
        .agent("worker", "alice")
        .agent("bot", "ci")
        .agent("helper", "ci")
        .convene()
        .await?;
    let client = senate.client();
    let ios: CommitteeId = "ios".parse()?;
    client.join_as_chair(&alice, "ios", "lead").await?;
    let beat = Heartbeat {
        agent: "worker".parse()?,
        sessions: 1,
        cursor: Seq::ZERO,
        dir: None,
        branch: None,
        left: false,
        paused: false,
        hosted: None,
    };
    client
        .invoke(&alice, SendHeartbeat(ios.clone(), beat))
        .await?;
    let info = client.invoke(&alice, GetChair(ios.clone())).await?;
    assert_eq!(info.chair, Some("lead".parse()?));
    assert_eq!(info.appointment(), None);

    // The request is filed, without a permit and without an approval.
    let sent = client.invoke(&alice, request("lead", "worker")?).await?;
    let seq = sent.event.seq;
    let permit = client.invoke(&alice, ReadDelegation(ios.clone(), seq));
    assert_eq!(permit.await?, None);
    let board = client
        .invoke(&alice, ReadThreads(ios, Default::default()))
        .await?;
    let task = board.threads.iter().find(|task| task.root == seq);
    assert!(!task.ok_or("no task")?.is_authorized());

    // The agents of a service send no requests at all.
    let refused = client.invoke(&ci, request("bot", "helper")?).await;
    assert_eq!(refused.unwrap_err().status(), 403);
    senate.adjourn().await?;
    Ok(())
}

/// Sets its flag when the callback holding it is dropped.
struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn dropping_the_call_spends_its_slot(store: impl Fn(Charter) -> Charter) -> Result {
    let ci = Credentials::generate()?;
    let grant = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Count reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 2,
    };
    let policy = grant.id.clone();
    let stopped = Arc::new(AtomicBool::new(false));
    let started = Arc::new(tokio::sync::Notify::new());
    let (flag, signal) = (stopped.clone(), started.clone());
    let charter = Senate::charter("demo")
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .service_executor(grant, move |_| {
            let held = Dropped(flag.clone());
            let signal = signal.clone();
            async move {
                let _held = held;
                signal.notify_one();
                std::future::pending::<()>().await;
                Ok("done".into())
            }
        });
    let senate = store(charter).convene().await?;
    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;

    // The caller gives up as soon as the callback runs.
    tokio::select! {
        run = client.run_service_task(&ci, &policy, 0) => panic!("it returned {run:?}"),
        () = started.notified() => {}
    }
    assert!(stopped.load(Ordering::SeqCst), "the callback went on");

    let retry = client.run_service_task(&ci, &policy, 0).await?;
    assert!(retry.duplicate);
    assert_eq!(retry.status, ServiceRunStatus::Claimed);
    let look = GetServiceRun {
        committee: "ios".parse()?,
        mandate: Mandate {
            policy_id: policy,
            slot: 0,
        },
    };
    let run = client.invoke(&ci, look).await?.ok_or("no run")?;
    assert_eq!(run.status, ServiceRunStatus::Claimed);
    senate.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn dropping_a_service_call_spends_its_slot_in_memory() -> Result {
    dropping_the_call_spends_its_slot(|charter| charter).await
}

#[cfg(feature = "embedded")]
#[tokio::test]
async fn dropping_a_service_call_spends_its_slot_in_sqlite() -> Result {
    let dir = tempfile::tempdir()?;
    dropping_the_call_spends_its_slot(|charter| charter.sqlite(dir.path().join("demo.db"))).await
}
