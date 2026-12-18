//! Owner-provided authority is validated before the executor can receive work.
use kernel_consumer::{Directory, config};
use sins::{
    EventId, Kernel, Name, SeatedAgent,
    engine::{ServerError, ServiceExecutionPolicy, ServiceSpeakerPolicy},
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

async fn open(
    dir: &Path,
    policy: ServiceExecutionPolicy,
    owner: &str,
    dispatch: bool,
) -> Result<Kernel, ServerError> {
    let mut cfg = config(dir);
    cfg.roster.speaker = Some("senator::ci".parse().unwrap());
    cfg.roster.agents = vec![SeatedAgent::new(
        policy.chair.clone(),
        Name::new(owner).unwrap(),
    )];
    cfg.delegation.max_children = 2;
    let store = sins::storage::connect(&cfg.database_url).await.unwrap();
    let mut builder = Kernel::builder(cfg, store).auth(Arc::new(Directory::default()));
    if dispatch {
        builder = builder.service_speaker(ServiceSpeakerPolicy::new(
            Name::new("ci").unwrap(),
            [(policy.committee.clone(), policy.chair.clone())],
        ));
    }
    builder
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
