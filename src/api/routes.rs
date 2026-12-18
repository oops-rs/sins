//! HTTP headers, stream conventions and endpoint paths.
use super::*;

/// Response header naming the log's epoch (see the module docs).
pub const EPOCH_HEADER: &str = "x-senate-epoch";
/// Optional request header carrying the calling agent session's committee id,
/// used by the server to isolate private committees from outside-committee
/// agents owned by the same person.
pub const CALLER_COMMITTEE_HEADER: &str = "x-senate-caller-committee";

pub const SSE_EVENT: &str = "event";
pub const SSE_PING: &str = "ping";
/// The Speaker's office, on every stream (see the module docs).
pub const SSE_OFFICE: &str = "office";
/// Authorized conference subscriptions, separate from the committee cursor.
pub const SSE_CONFERENCES: &str = "conferences";
pub const WATCH_CONFERENCES_HEADER: &str = "x-senate-watch-conferences";
pub const SSE_PING_SECS: u64 = 15;
/// Upper bound the server applies to `limit`.
pub const MAX_PAGE: usize = 500;
pub const DEFAULT_PAGE: usize = 100;

/// Cursor names the bridge uses. `delivered`: highest seq the bridge has
/// durably received. `read`: highest seq an agent's catch-up returned.
pub const CURSOR_DELIVERED: &str = "delivered";
pub const CURSOR_READ: &str = "read";

pub const HEALTH_PATH: &str = "/healthz";
pub const ME_PATH: &str = "/v1/me";

/// `GET .../checkpoints/latest`: whose. A checkpoint is one agent's, so the
/// agent is named in full; a person's handle is not enough.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointQuery {
    pub agent: SenatorName,
}

pub const RESOLVE_PATH: &str = "/v1/resolve";
pub const SECRETARIES_PATH: &str = "/v1/secretaries";
pub const CHILDREN_PATH: &str = "/v1/children";

pub const SECRETARY_WORK_PATH: &str = "/v1/secretary-teams/work";
pub const SECRETARY_REMINDERS_PATH: &str = "/v1/secretary-reminders";
