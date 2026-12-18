#![cfg(feature = "embedded")]
use sins::prelude::*;
use sins::{
    Name, Principal, RosterConfig,
    api::PutAgendaRequest,
    engine::{ServerConfig, TokenConfig},
    storage::{self, Inspection},
};
use std::error::Error;

fn config(url: &str) -> Result<ServerConfig, Box<dyn Error>> {
    let alice = Name::new("alice")?;
    let mut cfg = ServerConfig::new(
        RosterConfig {
            speaker: Some("senator::alice".parse()?),
            principals: vec![Principal::new(alice.clone())],
            ..Default::default()
        },
        vec![TokenConfig::with_token(alice, "fixture-only")],
    );
    cfg.database_url = url.into();
    Ok(cfg)
}
fn note() -> Result<NewEvent, Box<dyn Error>> {
    Ok(NewEvent::new(
        "ios".parse()?,
        Kind::Note,
        Address::Senator("alice".parse()?),
        "local",
    ))
}

#[tokio::test]
async fn four_handles_do_not_imply_one_another() -> Result<(), Box<dyn Error>> {
    let (kernel, admin) = Kernel::builder(config("memory:")?, storage::connect("memory:").await?)
        .start_administered(Administration::ServicesAndGovernance)
        .await?;
    let client: Client = kernel.client();
    let observer: Observer = kernel.observer(None, false);
    let who = Credentials::bearer("fixture-only");
    let event = note()?;
    let committee = event.committee.clone();
    let actor = Name::new("alice")?;
    let agenda = Name::new("release")?;
    let request = || PutAgendaRequest {
        title: "Release".into(),
        state: Default::default(),
        body: String::new(),
    };
    let desk = admin.restrict(Administration::Services)?;
    let governance = admin.restrict(Administration::Governance)?;
    assert!(desk.restrict(Administration::Governance).is_err());
    assert!(
        governance
            .restrict(Administration::ServicesAndGovernance)
            .is_err()
    );
    assert!(governance.append(event.clone()).await.is_err());
    assert!(
        desk.put_agenda(&actor, &committee, &agenda, request())
            .await
            .is_err()
    );
    assert!(desk.save_checkpoint("seat:alice", None).await.is_err());
    assert!(desk.checkpoints("").await.is_err());
    assert!(
        governance
            .save_checkpoint("uplink:epoch", None)
            .await
            .is_err()
    );
    assert!(
        client
            .append(&Credentials::bearer("incorrect"), event.clone())
            .await
            .is_err()
    );
    let pending = desk.append(event.clone());
    assert!(std::mem::size_of_val(&pending) <= 2 * std::mem::size_of::<usize>());
    assert_eq!(pending.await?.event.seq, Seq(1));
    assert!(client.append(&who, note()?).await.is_ok());
    assert!(observer.head(&committee).await?.0 >= 2);
    governance
        .put_agenda(&actor, &committee, &agenda, request())
        .await?;
    let later = desk.append(note()?);
    kernel.shutdown().await?;
    assert!(later.await.is_err());
    assert!(client.me(&who).await.is_err());
    assert!(observer.head(&committee).await.is_err());
    assert!(admin.restrict(Administration::Services).is_err());
    Ok(())
}

#[tokio::test]
async fn maintenance_is_exclusive_and_recovery_requires_matching_identity()
-> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("log.db");
    let url = format!("sqlite:{}", db.display());
    assert!(Admin::migrate(&db).await.is_err());
    assert!(
        Kernel::recover(config(&url)?, "missing", Administration::Governance)
            .await
            .is_err()
    );
    assert!(!db.exists());
    let store = storage::connect(&url).await?;
    let epoch = store.epoch().await?;
    let kernel = Kernel::builder(config(&url)?, store)
        .start_embedded()
        .await?;
    kernel
        .client()
        .append(&Credentials::bearer("fixture-only"), note()?)
        .await?;
    assert!(Admin::migrate(&db).await.is_err());
    kernel.shutdown().await?;
    assert!(
        Kernel::recover(config(&url)?, "not-the-epoch", Administration::Governance)
            .await
            .is_err()
    );
    Admin::migrate(&db).await?;
    let (again, admin) = Kernel::recover(config(&url)?, &epoch, Administration::Governance).await?;
    assert_eq!(admin.epoch().await?, epoch);
    assert_eq!(admin.read(&"ios".parse()?, Seq::ZERO, 10).await?.len(), 1);
    again.shutdown().await?;
    let legacy = dir.path().join("legacy.db");
    let legacy_url = format!("sqlite:{}", legacy.display());
    {
        let conn = rusqlite::Connection::open(&legacy)?;
        conn.execute_batch(include_str!(
            "../src/storage/sqlite/migrations/0001_init.sql"
        ))?;
        conn.pragma_update(None, "user_version", 1)?;
    }
    assert!(
        Kernel::recover(config(&legacy_url)?, "fixture", Administration::Services)
            .await
            .is_err()
    );
    assert!(matches!(
        storage::inspect(&legacy_url).await?,
        Inspection::Log { pending: true, .. }
    ));
    Admin::migrate(&legacy).await?;
    assert!(matches!(
        storage::inspect(&legacy_url).await?,
        Inspection::Log { pending: false, .. }
    ));
    Ok(())
}
