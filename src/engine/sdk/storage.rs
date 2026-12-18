//! No implicit home, working directory or file discovery.
use crate::{
    engine::{ConfigError, ServerError},
    storage::{LogStore, MemoryStore},
};
use std::{path::Path, sync::Arc};

pub(super) async fn open(path: Option<&Path>) -> Result<Arc<dyn LogStore>, ServerError> {
    let Some(path) = path else {
        return Ok(Arc::new(MemoryStore::new()));
    };
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(ConfigError::Invalid("SQLite requires an absolute file path".into()).into());
    }
    // The store reserves the file privately, checks file type and ownership,
    // and runs migrations. It never creates missing parent directories.
    #[cfg(feature = "log")]
    {
        let store = crate::storage::SqliteStore::open(path)
            .await
            .map_err(ServerError::Ownership)?;
        Ok(Arc::new(store))
    }
    #[cfg(not(feature = "log"))]
    Err(ConfigError::Invalid("SQLite requires the log feature".into()).into())
}
