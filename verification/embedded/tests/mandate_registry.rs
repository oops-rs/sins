//! Different callbacks can share a committee, chair and slot number.
use sins::{prelude::*, procedure::*};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn policy(room: &str, prompt: &str) -> Result<ServiceExecutionPolicy> {
    Ok(ServiceExecutionPolicy {
        id: EventId::new(),
        committee: room.parse()?,
        chair: format!("{room}-lead").parse()?,
        prompt: prompt.into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 2,
    })
}

fn submit(policy: &ServiceExecutionPolicy, slot: u8) -> SubmitBoundTask {
    SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot,
        },
    }
}

async fn join(s: &Senate, who: &Credentials) -> Result<Client> {
    let c = s.client();
    c.join_as_chair(who, "ios", "ios-lead").await?;
    c.join_as_chair(who, "android", "android-lead").await?;
    Ok(c)
}

#[tokio::test]
async fn slots_are_local_to_policy_and_survive_reordering_and_selective_removal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let who = &Credentials::generate()?;
    let ios = policy("ios", "fix")?;
    let android = policy("android", "fix")?;
    let review = policy("ios", "review")?;
    let fixed = policy("ios", "count")?;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let charter = |policies: &[&ServiceExecutionPolicy]| {
        let mut s = Senate::charter("demo")
            .sqlite(dir.path().join("registry.db"))
            .service("ci", who)
            .appoint_speaker("ci")
            .agent("ios-lead", "ci")
            .authorize_dispatch("ios", "ios-lead")
            .agent("android-lead", "ci")
            .authorize_dispatch("android", "android-lead");
        for &policy in policies {
            let calls = Arc::clone(&calls);
            let expected = policy.clone();
            s = s.mandate(policy.clone(), move |w: TaskWork| {
                assert_eq!(w.work.policy, expected);
                assert_eq!(w.task.committee, expected.committee);
                calls
                    .lock()
                    .unwrap()
                    .push((expected.id.clone(), w.work.slot));
                let output = format!("{} {}", expected.committee, expected.prompt);
                async move { Ok(output) }
            });
        }
        let calls = Arc::clone(&calls);
        let expected = fixed.clone();
        s.service_executor(fixed.clone(), move |w: ServiceWork| {
            assert_eq!(w.policy, expected);
            calls.lock().unwrap().push((expected.id.clone(), w.slot));
            async { Ok("count".into()) }
        })
    };
    let first = charter(&[&ios, &android, &review]).convene().await?;
    let index: &MandateRegistry = first.mandates();
    assert_eq!(index.len(), 4);
    assert_eq!(index.iter().filter(|p| p.task_bound).count(), 3);
    assert!(!index.get(&fixed.id).unwrap().task_bound);
    assert_eq!(
        index.get(&android.id).unwrap().committee,
        &android.committee
    );
    let order: Vec<_> = index.iter().map(|p| p.id.clone()).collect();
    let c = join(&first, who).await?;
    // A case id may not consume another registered executor's receipt id.
    let claim = EventId::derived(
        fixed.id.timestamp_ms(),
        &format!("service-run:v1:{}:0", fixed.id),
    );
    let outcome = EventId::derived(claim.timestamp_ms(), &format!("service-result:v1:{claim}"));
    for reserved in [claim, outcome] {
        let mut collision = submit(&ios, 0);
        collision.id = reserved;
        assert_eq!(c.invoke(who, collision).await.unwrap_err().status(), 409);
    }
    let scoped = who.clone().from_committee(ios.committee.clone());
    assert_eq!(
        c.invoke(&scoped, submit(&android, 0))
            .await
            .unwrap_err()
            .status(),
        403
    );
    assert!(c.invoke(who, submit(&fixed, 0)).await.is_err());
    assert!(c.run_service_task(who, &ios.id, 0).await.is_err());
    let a = c.invoke(who, submit(&ios, 0)).await?;
    let b = c.invoke(who, submit(&android, 0)).await?;
    let r = c.invoke(who, submit(&review, 0)).await?;
    let pending = c.invoke(who, submit(&ios, 1)).await?;
    let retained = c.invoke(who, submit(&review, 1)).await?;
    for t in [&a, &b, &r] {
        assert!(c.invoke(who, GetExecution(t.clone())).await?.is_none());
    }
    assert!(calls.lock().unwrap().is_empty());
    let (x, y, z, f) = tokio::join!(
        c.invoke(who, ExecuteTask(a.clone())),
        c.invoke(who, ExecuteTask(b.clone())),
        c.invoke(who, ExecuteTask(r.clone())),
        c.run_service_task(who, &fixed.id, 0)
    );
    let mut ids = BTreeSet::new();
    for (run, expected) in [
        (x?, "ios fix"),
        (y?, "android fix"),
        (z?, "ios review"),
        (f?, "count"),
    ] {
        assert_eq!(run.result, Some(Ok(expected.into())));
        assert!(ids.insert(run.id));
    }
    let prior = c.invoke(who, GetExecution(a.clone())).await?.unwrap();
    assert_eq!(prior.mandate.policy_id, ios.id);
    first.adjourn().await?;

    let reversed = charter(&[&review, &android, &ios]).convene().await?;
    assert!(reversed.mandates().iter().map(|p| p.id).eq(order.iter()));
    let c = join(&reversed, who).await?;
    for t in [&a, &b, &r] {
        let saved = c.invoke(who, GetExecution(t.clone())).await?.unwrap();
        let retry = c.invoke(who, ExecuteTask(t.clone())).await?;
        assert!(retry.duplicate);
        assert_eq!(saved.id, retry.id);
    }
    assert!(c.run_service_task(who, &fixed.id, 0).await?.duplicate);
    assert_eq!(calls.lock().unwrap().len(), 4);
    reversed.adjourn().await?;

    // Removing ios/fix must not redirect its pending task to ios/review.
    let reduced = charter(&[&review, &android]).convene().await?;
    assert!(reduced.mandates().get(&ios.id).is_none());
    let c = join(&reduced, who).await?;
    assert_eq!(c.invoke(who, GetExecution(a)).await?, Some(prior));
    assert!(c.invoke(who, ExecuteTask(pending.clone())).await.is_err());
    assert!(c.invoke(who, GetExecution(pending)).await?.is_none());
    assert_eq!(
        c.invoke(who, ExecuteTask(retained)).await?.result,
        Some(Ok("ios review".into()))
    );
    let log = calls.lock().unwrap().clone();
    assert_eq!(log.len(), 5);
    assert_eq!(log.last(), Some(&(review.id.clone(), 1)));
    reduced.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn duplicate_and_conflicting_ids_never_partially_install_a_registry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("grants.db");
    let who = Credentials::generate()?;
    let draft = || {
        Senate::charter("demo")
            .service("ci", &who)
            .appoint_speaker("ci")
            .agent("ios-lead", "ci")
            .authorize_dispatch("ios", "ios-lead")
            .sqlite(&file)
    };
    let callback = |_: TaskWork| async { panic!("registration must not execute") };
    let mut early = policy("ios", "first")?;
    let mut late = policy("ios", "saved")?;
    early.id = EventId::from_bytes([1; 16]);
    late.id = EventId::from_bytes([2; 16]);
    assert!(
        draft()
            .mandate(early.clone(), callback)
            .task_executor(early.clone(), callback)
            .convene()
            .await
            .is_err()
    );
    assert!(
        draft()
            .service_executor(early.clone(), |_| async { Ok(String::new()) })
            .mandate(early.clone(), callback)
            .convene()
            .await
            .is_err()
    );
    assert!(!file.exists());
    draft()
        .mandate(late.clone(), callback)
        .convene()
        .await?
        .adjourn()
        .await?;
    let mut edited = late.clone();
    edited.prompt = "changed".into();
    // The lower ID sorts first. The later conflict must roll it back.
    assert!(
        draft()
            .mandate(early.clone(), callback)
            .mandate(edited, callback)
            .convene()
            .await
            .is_err()
    );
    early.prompt = "fresh".into();
    let s = draft()
        .mandate(early, callback)
        .mandate(late, callback)
        .convene()
        .await?;
    assert_eq!(s.mandates().len(), 2);
    s.adjourn().await?;
    Ok(())
}
