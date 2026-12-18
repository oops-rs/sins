//! A service runs one approved task and retries the same slot in memory.
use sins::prelude::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, SystemTime};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ci = Credentials::generate()?;
    let grant = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Count iOS reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 1,
    };
    let policy_id = grant.id.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();

    let senate = Senate::charter("isentinel")
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .service_executor(grant, move |work| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move {
                assert_eq!(work.policy.prompt, "Count iOS reports");
                let reports = ["ios: crash", "android: layout", "ios: freeze"];
                let count = reports.iter().filter(|s| s.starts_with("ios:")).count();
                Ok(count.to_string())
            }
        })
        .convene()
        .await?;

    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let run = client.run_service_task(&ci, &policy_id, 0).await?;
    assert!(!run.duplicate);
    assert_eq!(run.result, Some(Ok("2".into())));

    let retry = client.run_service_task(&ci, &policy_id, 0).await?;
    assert_eq!(retry.id, run.id);
    assert!(retry.duplicate && retry.result.is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    println!("2 iOS reports, 1 execution, 1 duplicate suppressed.");
    Ok(())
}
