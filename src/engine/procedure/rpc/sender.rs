//! Message construction only. Transport, correlation and peer selection are host responsibilities.
use super::{
    GetTask, Negotiated, Read, Resolve, ResolveTask, Status, Submit, SubmitTask, method, valid,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// A pinned business request. Persist this beside the receiver identity before
/// sending. The host must protect the stored text and reuse the same identity.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub struct Intent(Submit);

/// The only task fields shared with a peer. A ticket is never authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub epoch: String,
    pub request_id: String,
    pub ticket: String,
    pub status: Status,
}

impl Negotiated {
    /// Build the request once. The receiver validates all fields independently.
    pub fn intent(self, request_id: String, destination: String, text: String) -> Option<Intent> {
        let submit = Submit {
            profile: self.profile,
            epoch: self.epoch,
            request_id,
            destination,
            text,
        };
        submit.valid().then_some(Intent(submit))
    }
}

impl Submit {
    pub(super) fn valid(&self) -> bool {
        valid(&self.request_id)
            && valid(&self.destination)
            && !self.text.trim().is_empty()
            && self.text.len() <= 65536
    }
}

impl Intent {
    /// Use a fresh correlation ID on each transport attempt.
    pub fn submit(&self, id: &str) -> Value {
        json!({"jsonrpc":"2.0","id":id,"method":method::<SubmitTask>(),"params":self.0})
    }

    /// Recover without another write after an ambiguous submit.
    pub fn resolve(&self, id: &str) -> Value {
        let params = Resolve {
            profile: self.0.profile.clone(),
            epoch: self.0.epoch.clone(),
            request_id: self.0.request_id.clone(),
        };
        json!({"jsonrpc":"2.0","id":id,"method":method::<ResolveTask>(),"params":params})
    }

    /// The host must first authenticate the response and match its JSON-RPC ID.
    pub fn read(&self, id: &str, ticket: &Ticket) -> Option<Value> {
        if self.0.request_id != ticket.request_id
            || self.0.epoch != ticket.epoch
            || !super::valid_ticket(&ticket.ticket)
        {
            return None;
        }
        let params = Read {
            profile: self.0.profile.clone(),
            epoch: self.0.epoch.clone(),
            ticket: ticket.ticket.clone(),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"method":method::<GetTask>(),"params":params}))
    }
}
