//! A real embedded consumer with a fixed local task, no human approvals or model calls.
use kernel_consumer::{BOB, CI, Directory, config};
use sins::{
    Address, EventId, Kernel, Name, SeatedAgent,
    api::Heartbeat,
    engine::{Credentials, ServiceExecutionPolicy, ServiceSpeakerPolicy, ServiceWork},
    procedure::{
        PutChair, ReadEvents, RequestTask, RunServiceTask, SendHeartbeat, ServiceRunStatus,
    },
};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

type Calls = Arc<Mutex<Vec<(EventId, u8)>>>;

async fn open(dir: &Path, policy: &ServiceExecutionPolicy, enabled: bool, calls: Calls) -> Kernel {
    let mut cfg = config(dir);
    let service = Name::new("ci").unwrap();
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    cfg.roster.agents = vec![SeatedAgent::new(policy.chair.clone(), service.clone())];
    let store = sins::storage::connect(&cfg.database_url).await.unwrap();
    let mut builder = Kernel::builder(cfg, store)
        .auth(Arc::new(Directory::default()))
        .service_speaker(ServiceSpeakerPolicy::new(
            service,
            [(policy.committee.clone(), policy.chair.clone())],
        ));
    if enabled {
        let input = dir.join("reports.txt");
        builder = builder.service_executor(policy.clone(), move |work: ServiceWork| {
            let input = input.clone();
            let calls = calls.clone();
            async move {
                assert_eq!(work.service.as_str(), "ci");
                assert_eq!(work.policy.prompt, "Count iOS reports");
                calls.lock().unwrap().push((work.id, work.slot));
                tokio::task::yield_now().await;
                let text = std::fs::read_to_string(input).map_err(|e| e.to_string())?;
                Ok(text
                    .lines()
                    .filter(|line| line.starts_with("ios:"))
                    .count()
                    .to_string())
            }
        });
    }
    let kernel = builder.start_embedded().await.unwrap();
    let client = kernel.client();
    let ci = &Credentials::bearer(CI);
    client
        .invoke(
            ci,
            SendHeartbeat(
                policy.committee.clone(),
                Heartbeat {
                    agent: policy.chair.clone(),
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: sins::Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                },
            ),
        )
        .await
        .unwrap();
    kernel
}

#[tokio::test]
async fn service_runs_are_bounded_and_replays_do_not_repeat_work() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("reports.txt"),
        "ios: crash\nandroid: layout\nios: freeze\n",
    )
    .unwrap();
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse().unwrap(),
        chair: "codex".parse().unwrap(),
        prompt: "Count iOS reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 2,
    };
    let calls = Calls::default();
    let ci = &Credentials::bearer(CI);
    let run = |slot| RunServiceTask {
        policy_id: policy.id.clone(),
        slot,
    };
    let k = open(dir.path(), &policy, true, calls.clone()).await;
    let c = k.client();
    c.invoke(
        ci,
        PutChair {
            committee: policy.committee.clone(),
            senator: policy.chair.clone(),
            acted_by: None,
        },
    )
    .await
    .unwrap();

    // Even the identical prompt through ordinary dispatch is not an execution ticket.
    c.invoke(
        ci,
        RequestTask {
            id: EventId::new(),
            committee: policy.committee.clone(),
            from: Address::Speaker,
            to: Address::Senator(policy.chair.clone()),
            body: policy.prompt.clone(),
        },
    )
    .await
    .unwrap();
    for (actor, input) in [
        (CI, run(policy.max_runs)),
        (BOB, run(0)),
        (
            CI,
            RunServiceTask {
                policy_id: EventId::new(),
                slot: 0,
            },
        ),
    ] {
        assert!(
            matches!(c.invoke(&Credentials::bearer(actor),input).await,Err(e) if e.status()==403)
        );
    }
    assert!(calls.lock().unwrap().is_empty());
    let (a, b) = tokio::join!(c.invoke(ci, run(0)), c.invoke(ci, run(0)));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.id, b.id);
    assert_ne!(a.duplicate, b.duplicate);
    let first = if a.duplicate { b } else { a };
    assert_eq!(first.status, ServiceRunStatus::Succeeded);
    assert_eq!(first.result, Some(Ok("2".to_owned())));
    assert_eq!(*calls.lock().unwrap(), [(first.id.clone(), 0)]);
    k.shutdown().await.unwrap();

    let k = open(dir.path(), &policy, true, calls.clone()).await;
    let retry = k.client().invoke(ci, run(0)).await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.id, first.id);
    assert_eq!(retry.status, ServiceRunStatus::Succeeded);
    assert_eq!(retry.result, None);
    assert_eq!(calls.lock().unwrap().len(), 1);
    k.shutdown().await.unwrap();

    // Neither a previous slot nor a fresh slot can run without the live policy.
    let k = open(dir.path(), &policy, false, calls.clone()).await;
    for slot in [0, 1] {
        assert!(matches!(k.client().invoke(ci,run(slot)).await,Err(e) if e.status()==403));
    }
    assert_eq!(calls.lock().unwrap().len(), 1);
    k.shutdown().await.unwrap();

    // Restore the identical grant. Slot 0 stays spent. Slot 1 fails locally
    // because an input is absent. A completed failure is also terminal.
    let k = open(dir.path(), &policy, true, calls.clone()).await;
    let c = k.client();
    std::fs::rename(
        dir.path().join("reports.txt"),
        dir.path().join("archive.txt"),
    )
    .unwrap();
    assert!(c.invoke(ci, run(0)).await.unwrap().duplicate);
    let failed = c.invoke(ci, run(1)).await.unwrap();
    assert!(matches!(failed.result, Some(Err(_))));
    let replay = c.invoke(ci, run(1)).await.unwrap();
    assert!(replay.duplicate && replay.result.is_none());
    assert_eq!(replay.status, ServiceRunStatus::Failed);
    assert_eq!(calls.lock().unwrap().len(), 2);
    let log = c
        .invoke(ci, ReadEvents(policy.committee.clone(), Default::default()))
        .await
        .unwrap()
        .events;
    let receipts: Vec<_> = log
        .iter()
        .filter(|e| e.meta.contains_key("service_run") || e.meta.contains_key("service_result"))
        .collect();
    assert_eq!(receipts.len(), 4);
    assert!(receipts.iter().all(|e| e.to.is_empty()
        && !e.body.contains("reports.txt")
        && !e.body.contains(&policy.prompt)));
    k.shutdown().await.unwrap();
}

/// Cancellation cannot distinguish a lost response from a completed external
/// effect. Consume the slot and require reconciliation instead of replay.
#[tokio::test]
async fn interrupted_work_is_not_implicitly_reissued() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    let service = Name::new("ci").unwrap();
    cfg.roster.principals.retain(|p| p.handle == service);
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse().unwrap(),
        chair: "lead".parse().unwrap(),
        prompt: "Inspect one report".into(),
        max_runs: 1,
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
    };
    cfg.roster.agents = vec![SeatedAgent::new(policy.chair.clone(), service.clone())];
    let start = Arc::new(tokio::sync::Notify::new());
    let signal = start.clone();
    let auth = Arc::new(Directory::default());
    let k = Kernel::builder(cfg, sins::storage::connect("memory:").await.unwrap())
        .auth(auth.clone())
        .service_speaker(ServiceSpeakerPolicy::new(
            service,
            [(policy.committee.clone(), policy.chair.clone())],
        ))
        .service_executor(policy.clone(), move |_| {
            signal.notify_one();
            std::future::pending()
        })
        .start_embedded()
        .await
        .unwrap();
    let ci = &Credentials::bearer(CI);
    let c = k.client();
    let run = RunServiceTask {
        policy_id: policy.id,
        slot: 0,
    };
    // A matching startup policy alone never suffices.
    assert!(matches!(c.invoke(ci,run.clone()).await,Err(e) if e.status()==403));
    c.invoke(
        ci,
        SendHeartbeat(
            policy.committee.clone(),
            Heartbeat {
                agent: policy.chair.clone(),
                sessions: 1,
                cursor: sins::Seq::ZERO,
                dir: None,
                branch: None,
                left: false,
                paused: false,
                hosted: None,
            },
        ),
    )
    .await
    .unwrap();
    c.invoke(
        ci,
        PutChair {
            committee: policy.committee,
            senator: policy.chair,
            acted_by: None,
        },
    )
    .await
    .unwrap();
    tokio::select! {
        _=start.notified()=>{},
        r=c.invoke(ci,run.clone())=>panic!("unexpected completion {r:?}"),
    }
    let prior = c.invoke(ci, run.clone()).await.unwrap();
    assert!(prior.duplicate && prior.result.is_none());
    assert_eq!(prior.status, ServiceRunStatus::Claimed);
    auth.revoke(CI);
    assert!(matches!(c.invoke(ci,run).await,Err(e) if e.status()==401));
    k.shutdown().await.unwrap();
}
