//! A trusted host keeps checkpoints of its own beside the log.
#![cfg(feature = "memory")]
use serde_json::json;
use sins::{
    Kernel, Name, Principal, RosterConfig,
    api::code,
    engine::{ApiFailure, ServerConfig},
    prelude::*,
    storage::{LogStore, MemoryStore},
};
use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn start(store: Arc<dyn LogStore>, grant: Administration) -> Result<(Kernel, Admin)> {
    let roster = RosterConfig {
        principals: vec![Principal::new(Name::new("alice")?)],
        ..Default::default()
    };
    let config = ServerConfig::new(roster, vec![]);
    Ok(Kernel::builder(config, store)
        .start_administered(grant)
        .await?)
}

async fn a_host_keeps_its_own(open: impl AsyncFn() -> Result<Arc<dyn LogStore>>) -> Result {
    let (kernel, admin) = start(open().await?, Administration::Services).await?;
    admin
        .save_checkpoint("host:mybot:cursor", Some(json!(7)))
        .await?;
    admin
        .save_checkpoint("host:mybot2:cursor", Some(json!(8)))
        .await?;
    // The names from before stay accepted.
    admin
        .save_checkpoint("uplink:cursor", Some(json!(1)))
        .await?;
    // Nothing of the kernel's, and nothing that belongs to no named host.
    for key in [
        "",
        "mybot:cursor",
        "host:",
        "host::cursor",
        "host:mybot",
        "seat:alice",
        "append-receipt:ios:x",
        "personal-grants:x",
        "appointed-authority",
    ] {
        assert!(
            admin.save_checkpoint(key, Some(json!(7))).await.is_err(),
            "{key:?} was written"
        );
        assert!(admin.checkpoints(key).await.is_err(), "{key:?} was read");
    }
    kernel.adjourn().await?;

    let (kernel, admin) = start(open().await?, Administration::Services).await?;
    assert_eq!(
        admin.checkpoints("host:mybot:").await?,
        [("host:mybot:cursor".to_owned(), json!(7))]
    );
    admin.save_checkpoint("host:mybot:cursor", None).await?;
    assert_eq!(admin.checkpoint("host:mybot:cursor").await?, None);
    kernel.adjourn().await?;

    let (kernel, admin) = start(open().await?, Administration::Governance).await?;
    let refused = admin.save_checkpoint("host:mybot:cursor", Some(json!(7)));
    assert!(refused.await.is_err(), "only a service handle may write");
    kernel.adjourn().await?;
    Ok(())
}

#[tokio::test]
async fn a_host_keeps_its_own_checkpoints_in_memory() -> Result {
    let store = Arc::new(MemoryStore::new());
    a_host_keeps_its_own(async || Ok(store.clone() as Arc<dyn LogStore>)).await
}

#[cfg(feature = "log")]
#[tokio::test]
async fn a_host_keeps_its_own_checkpoints_in_sqlite() -> Result {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("host.db").display());
    a_host_keeps_its_own(async || Ok(sins::storage::connect(&url).await?)).await
}

/// Its administration tells a host the same as a client does.
#[tokio::test]
async fn an_administration_kept_past_the_stop_says_that_it_stopped() -> Result {
    let (kernel, admin) = start(Arc::new(MemoryStore::default()), Administration::Services).await?;
    kernel.adjourn().await?;
    let refused = admin.save_checkpoint("host:mybot:cursor", None).await;
    let refused = ApiFailure::from(refused.unwrap_err());
    assert_eq!((refused.status(), refused.code()), (503, code::STOPPED));
    Ok(())
}
