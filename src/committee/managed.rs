//! Public health of operator-configured seats. Contains no launch settings or credentials.
use crate::{CommitteeId, Locale, SenatorName};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    A2a,
    Acp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Online,
    Reconnecting,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub name: SenatorName,
    pub committee: CommitteeId,
    pub protocol: Protocol,
    pub state: State,
    pub restarts: u64,
    pub last_error: Option<String>,
}

impl Status {
    pub fn describe(&self, locale: Locale) -> String {
        let protocol = match self.protocol {
            Protocol::A2a => "A2A",
            Protocol::Acp => "ACP",
        };
        let state = match self.state {
            State::Online => locale.pick("在线", "online"),
            State::Reconnecting => locale.pick("重新连接中", "reconnecting"),
            State::Error => locale.pick("错误", "error"),
        };
        let restarts = locale.pick("重启次数", "restarts");
        let error = self
            .last_error
            .as_ref()
            .map(|s| format!(" ({s})"))
            .unwrap_or_default();
        format!(
            "{protocol} {} @ {}  {state}, {restarts} {}{error}",
            self.name, self.committee, self.restarts
        )
    }
}

#[derive(Clone, Default)]
pub struct Health(Arc<Mutex<BTreeMap<SenatorName, Status>>>);

impl Health {
    pub fn set(&self, status: Status) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(status.name.clone(), status);
    }
    pub fn snapshot(&self) -> Vec<Status> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }
}
