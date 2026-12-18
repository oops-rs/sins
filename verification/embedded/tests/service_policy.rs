//! Owner-provided authority is validated before the executor can receive work.
use kernel_consumer::{Directory, config};
use sins::{
    EventId, Kernel, Name, SeatedAgent,
    engine::{
        ServerBuilder, ServerConfig, ServerError, ServiceExecutionPolicy, ServiceSpeakerPolicy,
    },
};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

fn policy() -> ServiceExecutionPolicy {
    ServiceExecutionPolicy {
        id: EventId::new(),
        committee: "ios".parse().unwrap(),
        chair: "codex".parse().unwrap(),
        prompt: "Count reports".into(),
        expires_at: (SystemTime::now() + Duration::from_secs(600)).into(),
        max_runs: 2,
    }
}

async fn service_builder(
    mut cfg: ServerConfig,
    policy: &ServiceExecutionPolicy,
    owner: &str,
    dispatch: bool,
) -> ServerBuilder {
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    cfg.roster.agents = vec![SeatedAgent::new(
        policy.chair.clone(),
        Name::new(owner).unwrap(),
    )];
    let store = sins::storage::connect(&cfg.database_url).await.unwrap();
    let mut builder = Kernel::builder(cfg, store).auth(Arc::new(Directory::default()));
    if dispatch {
        builder = builder.service_speaker(ServiceSpeakerPolicy::new(
            Name::new("ci").unwrap(),
            [(policy.committee.clone(), policy.chair.clone())],
        ));
    }
    builder
}

async fn open(
    dir: &Path,
    policy: ServiceExecutionPolicy,
    owner: &str,
    dispatch: bool,
) -> Result<Kernel, ServerError> {
    let mut cfg = config(dir);
    cfg.delegation.max_children = 2;
    service_builder(cfg, &policy, owner, dispatch)
        .await
        .service_executor(policy, |_| async {
            panic!("startup must not execute work")
        })
        .start_embedded()
        .await
}

#[tokio::test]
async fn execution_requires_route_ownership_and_bounded_terms() {
    async fn reject(owner: &str, dispatch: bool, input: ServiceExecutionPolicy) {
        let dir = tempfile::tempdir().unwrap();
        let result = open(dir.path(), input, owner, dispatch).await;
        assert!(matches!(result, Err(ServerError::Config(_))));
    }
    reject("ci", false, policy()).await;
    reject("bob", true, policy()).await;
    let now = SystemTime::now();
    for expiry in [
        now - Duration::from_secs(10),
        now + Duration::from_secs(91 * 86400),
    ] {
        let mut input = policy();
        input.expires_at = expiry.into();
        reject("ci", true, input).await;
    }
    for prompt in [
        "  ".to_owned(),
        "a".repeat(sins::standing_order::MAX_ORDER_PROMPT_CHARS + 1),
    ] {
        reject("ci", true, ServiceExecutionPolicy { prompt, ..policy() }).await;
    }
    for max_runs in [0, 3] {
        reject(
            "ci",
            true,
            ServiceExecutionPolicy {
                max_runs,
                ..policy()
            },
        )
        .await;
    }
}

#[tokio::test]
async fn policy_id_remains_bound_across_restarts_even_before_first_run() {
    let dir = tempfile::tempdir().unwrap();
    let original = policy();
    open(dir.path(), original.clone(), "ci", true)
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let changed = ServiceExecutionPolicy {
        prompt: "Count other reports".into(),
        ..original.clone()
    };
    assert!(matches!(
        open(dir.path(), changed, "ci", true).await,
        Err(ServerError::Config(_))
    ));
    open(dir.path(), original, "ci", true)
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}

#[tokio::test]
async fn service_ceiling_is_independent_and_respects_policy_slots()
-> Result<(), Box<dyn std::error::Error>> {
    use kernel_consumer::CI;
    use sins::Credentials;

    let dir = tempfile::tempdir()?;
    let ci = Credentials::bearer(CI);
    // Keep the policy fixed when comparing implicit and explicit limits.
    for (children, limit, runs, accepted) in [
        (0, None, 1, false),
        (0, Some(1), 1, true),
        (255, None, 9, false),
        (255, Some(9), 9, true),
        (8, Some(0), 1, false),
        (8, Some(1), 2, false),
        (0, Some(255), 255, true),
        (0, Some(255), 2, true),
    ] {
        let mut cfg = config(dir.path());
        cfg.database_url = "memory:".into();
        cfg.delegation.max_children = children;
        cfg.service_run_limit = limit;
        let p = ServiceExecutionPolicy {
            max_runs: runs,
            ..policy()
        };
        let started = service_builder(cfg, &p, "ci", true)
            .await
            .service_executor(p.clone(), |work| async move { Ok(work.slot.to_string()) })
            .start_embedded()
            .await;
        if !accepted {
            assert!(
                matches!(started, Err(ServerError::Config(_))),
                "{children}/{limit:?}/{runs}"
            );
            continue;
        }
        let kernel = started?;
        let client = kernel.client();
        client.join_as_chair(&ci, "ios", "codex").await?;
        let last = client.run_service_task(&ci, &p.id, runs - 1).await?;
        assert_eq!(last.result, Some(Ok((runs - 1).to_string())));
        assert!(
            matches!(client.run_service_task(&ci, &p.id, runs).await, Err(e) if e.status() == 403)
        );
        kernel.adjourn().await?;
    }
    Ok(())
}
