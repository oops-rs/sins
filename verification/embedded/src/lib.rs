//! A host embedding the Senate kernel: SINS started in process
//! with no listener, over a SQLite log, called through
//! [`Client`](sins::Client) and nothing else.
//!
//! The organization is fixed here. Alice and Bob are people, `ci` is a
//! service; Bob runs the agent `codex`, and Alice runs `desk`, which holds
//! the Speaker's seat (so memory points can be written with no model).
//! Bearer tokens come from a [`Directory`] the host can revoke from.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use sins::Kernel;
use sins::engine::{Authenticate, ServerConfig, ServerError};
use sins::roster::PrincipalKind;
use sins::{Name, Principal, RosterConfig, SeatedAgent};

pub const ALICE: &str = "consumer-alice-token";
pub const BOB: &str = "consumer-bob-token";
pub const CI: &str = "consumer-ci-token";

/// The host's bearer tokens, revocable while the server runs.
#[derive(Default)]
pub struct Directory {
    revoked: Mutex<BTreeSet<String>>,
}

impl Directory {
    pub fn revoke(&self, token: &str) {
        self.revoked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(token.to_owned());
    }
}

#[async_trait::async_trait]
impl Authenticate for Directory {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        if self
            .revoked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(token)
        {
            return None;
        }
        let person = match token {
            ALICE => "alice",
            BOB => "bob",
            CI => "ci",
            _ => return None,
        };
        Name::new(person).ok()
    }
}

fn name(handle: &str) -> Name {
    Name::new(handle).unwrap_or_else(|e| panic!("{handle}: {e}"))
}

fn senator(handle: &str) -> sins::SenatorName {
    handle.parse().unwrap_or_else(|e| panic!("{handle}: {e}"))
}

/// The organization: who exists, and whose agent `codex` is.
pub fn config(dir: &Path) -> ServerConfig {
    let roster = RosterConfig {
        speaker: Some(
            "senator::desk"
                .parse()
                .unwrap_or_else(|e| panic!("desk: {e}")),
        ),
        secretaries: Default::default(),
        execution_proxies: Default::default(),
        principals: vec![
            Principal::new(name("alice")),
            Principal::new(name("bob")),
            Principal::of_kind(name("ci"), PrincipalKind::Service),
        ],
        agents: vec![
            SeatedAgent::new(senator("codex"), name("bob")),
            SeatedAgent::new(senator("desk"), name("alice")),
        ],
    };
    let mut config = ServerConfig::new(roster, Vec::new());
    config.database_url = format!("sqlite:{}", dir.join("senate.db").display());
    config
}

/// Start the kernel over `dir`'s log, with `auth` checking bearers.
pub async fn start(dir: &Path, auth: Arc<Directory>) -> Result<Kernel, Box<dyn std::error::Error>> {
    let config = config(dir);
    let store = sins::storage::connect(&config.database_url).await?;
    let senate = Kernel::builder(config, store)
        .auth(auth)
        .start_embedded()
        .await
        .map_err(|e: ServerError| Box::new(e) as Box<dyn std::error::Error>)?;
    Ok(senate)
}
