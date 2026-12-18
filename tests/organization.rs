use sins::SenateId;
#[cfg(feature = "memory")]
use sins::{Credentials, Senate};

#[test]
fn senate_id_has_one_canonical_spelling() {
    let raw = "0123456789abcdef0123456789abcdef";
    let id: SenateId = raw.parse().unwrap();
    assert_eq!(id.to_string(), raw);
    assert_eq!(serde_json::to_value(id).unwrap(), raw);
    assert_eq!(serde_json::from_value::<SenateId>(raw.into()).unwrap(), id);
    for invalid in [&raw[..31], &raw.to_uppercase(), &format!("{raw}0")] {
        assert!(invalid.parse::<SenateId>().is_err());
    }
}

#[cfg(feature = "memory")]
#[tokio::test]
async fn private_memory_organizations_are_distinct() -> Result<(), Box<dyn std::error::Error>> {
    let who = Credentials::generate()?;
    let start = || Senate::charter("demo").person("alice", &who).convene();
    let first = start().await?;
    let client = first.client();
    let id = first.id();
    first.adjourn().await?;
    assert_eq!(client.senate_id(), id);
    let next = start().await?;
    assert_ne!(next.id(), id);
    next.adjourn().await?;
    Ok(())
}

#[cfg(feature = "embedded")]
#[tokio::test]
async fn existing_log_retains_identity_across_rename_and_rejects_corruption()
-> Result<(), Box<dyn std::error::Error>> {
    use sins::storage::{LogStore, SqliteStore};
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("trial.db");
    let legacy = SqliteStore::open(&file).await?;
    let epoch = legacy.epoch().await?;
    let key = "sins:organization:v1";
    assert!(legacy.registry_value(key).await?.is_none());
    legacy.close().await?;
    let who = Credentials::generate()?;
    let start = |name: &str| {
        Senate::charter(name)
            .person("alice", &who)
            .sqlite(&file)
            .convene()
    };
    let first = start("original").await?;
    let id = first.id();
    first.adjourn().await?;
    let second = start("renamed").await?;
    assert_eq!(second.id(), id);
    assert_eq!(second.client().me(&who).await?.epoch, epoch);
    second.adjourn().await?;
    let store = SqliteStore::open(&file).await?;
    assert!(store.committees().await?.is_empty());
    store.put_registry(key, Some("bad".into())).await?;
    assert!(start("renamed").await.is_err());
    assert_eq!(store.registry_value(key).await?, Some("bad".into()));
    store.close().await?;
    Ok(())
}

#[cfg(feature = "embedded")]
#[tokio::test]
async fn host_recovery_preserves_identity_without_reusing_epoch_or_grants()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let who = Credentials::generate()?;
    let start = |file: &str| {
        Senate::charter("team")
            .person("alice", &who)
            .sqlite(tmp.path().join(file))
    };
    let old = start("old.db").convene().await?;
    let id = old.id();
    let epoch = old.client().me(&who).await?.epoch;
    old.adjourn().await?;
    let other = SenateId::generate().unwrap();
    assert!(start("old.db").identity(other).convene().await.is_err());
    let restored = start("old.db").convene().await?;
    assert_eq!(restored.id(), id);
    restored.adjourn().await?;
    let rebuilt = start("new.db").identity(id).convene().await?;
    assert_eq!(rebuilt.id(), id);
    assert_ne!(rebuilt.client().me(&who).await?.epoch, epoch);
    rebuilt.adjourn().await?;
    Ok(())
}
