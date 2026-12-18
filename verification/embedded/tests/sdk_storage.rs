//! Storage through the public SDK alone. The caller chooses the directory.
use sins::{Credentials, Organization};

#[tokio::test]
async fn memory_is_private_and_sqlite_keeps_its_epoch() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("组织 state.sqlite");
    let ci = Credentials::generate()?;
    let org = || Organization::new("demo").service("ci", &ci);
    let memory = org().start().await?;
    let other = org().start().await?;
    let epoch = memory.client().me(&ci).await?.epoch;
    assert_ne!(other.client().me(&ci).await?.epoch, epoch);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    memory.shutdown().await?;
    other.shutdown().await?;

    let disk = org().sqlite(&path).start().await?;
    let saved = disk.client().me(&ci).await?.epoch;
    assert_ne!(saved, epoch);
    assert!(path.is_file());
    assert!(org().sqlite(&path).start().await.is_err());
    disk.shutdown().await?;
    let reopened = org().sqlite(&path).start().await?;
    assert_eq!(reopened.client().me(&ci).await?.epoch, saved);
    reopened.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn invalid_paths_never_fall_back_to_memory() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let ci = Credentials::generate()?;
    let missing = dir.path().join("missing/state.sqlite");
    for path in [
        std::path::Path::new(""),
        std::path::Path::new(":memory:"),
        std::path::Path::new("missing/state.sqlite"),
        dir.path(),
        missing.as_path(),
    ] {
        assert!(
            Organization::new("demo")
                .service("ci", &ci)
                .sqlite(path)
                .start()
                .await
                .is_err()
        );
    }
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}
