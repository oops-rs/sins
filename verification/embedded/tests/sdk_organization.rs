//! The high-level path must keep S2.1's authority and receipt semantics.
use sins::prelude::*;
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn an_invalid_definition_never_creates_the_database() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.sqlite");
    let ci = Credentials::generate()?;
    let service = || Organization::new("demo").service("ci", &ci);
    for invalid in [
        Organization::new("demo"),
        service().agent("lead", "missing"),
        service().speaker("ci").speaker("ci"),
        service().service_run_limit(0).service_run_limit(1),
        service().allow_dispatch("ios", "lead"),
        service().speaker("ci").allow_dispatch("ios", "unknown"),
        service().sqlite(&path),
    ] {
        assert!(invalid.sqlite(&path).start().await.is_err());
        assert!(!path.exists());
    }
    Ok(())
}

#[tokio::test]
async fn sqlite_reopen_preserves_the_slot_but_accepts_only_current_credentials()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("service.sqlite");
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse()?,
        chair: "lead".parse()?,
        prompt: "Count reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 1,
    };
    let open = |ci: &Credentials| {
        Organization::new("demo")
            .service("ci", ci)
            .agent("lead", "ci")
            .speaker("ci")
            .allow_dispatch("ios", "lead")
            .sqlite(&path)
    };
    let old = Credentials::generate()?;
    let kernel = open(&old)
        .service_executor(policy.clone(), |_| async { Ok("2".to_owned()) })
        .start()
        .await?;
    let client = kernel.client();
    client.join_as_chair(&old, "ios", "lead").await?;
    let first = client.run_service_task(&old, &policy.id, 0).await?;
    assert_eq!(first.result, Some(Ok("2".into())));
    kernel.shutdown().await?;
    let new = Credentials::generate()?;
    let kernel = open(&new)
        .service_executor(policy.clone(), |_| async { panic!("must not repeat work") })
        .start()
        .await?;
    let c = kernel.client();
    assert_eq!(c.identify(&old).await.unwrap_err().status(), 401);
    c.join_as_chair(&new, "ios", "lead").await?;
    let replay = c.run_service_task(&new, &policy.id, 0).await?;
    assert_eq!(first.id, replay.id);
    assert!(replay.duplicate && replay.result.is_none());
    assert_eq!(replay.status, procedure::ServiceRunStatus::Succeeded);
    kernel.shutdown().await?;
    Ok(())
}
