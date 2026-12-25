//! Why an operation was refused, as a transport-neutral value.
//!
//! The HTTP layer answers it as a non-2xx response with an [`ApiError`]
//! body; the embedded API hands it to the caller as it is. Both carry the
//! same status and code. A host can add its own remediation instructions.

use crate::api::{ApiError, code};
use crate::{HubError, Locator, SenatorName, Seq};

/// The HTTP status codes a refusal is answered with.
mod status {
    pub(super) const BAD_REQUEST: u16 = 400;
    pub(super) const UNAUTHORIZED: u16 = 401;
    pub(super) const FORBIDDEN: u16 = 403;
    pub(super) const NOT_FOUND: u16 = 404;
    #[cfg(feature = "host")]
    pub(super) const METHOD_NOT_ALLOWED: u16 = 405;
    pub(super) const CONFLICT: u16 = 409;
    pub(super) const INTERNAL_SERVER_ERROR: u16 = 500;
    pub(super) const SERVICE_UNAVAILABLE: u16 = 503;
}

/// What a call says that was under way when its Senate stopped, or came later.
pub(crate) const STOPPED: &str = "the embedded senate server has stopped";

/// The same from the SQLite store, whose errors carry only a text.
const STORE_STOPPED: [&str; 2] = ["SQLite engine stopped", "SQLite store closed"];

/// Structured guidance for a refused seat operation. Hosts may attach
/// their own localized examples or commands without parsing user input.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SeatRemedy {
    DeclareDuty(crate::CommitteeId),
    ImproveDuty,
    ReviewPolicy(crate::CommitteeId),
    Unseat {
        committee: crate::CommitteeId,
        target: String,
    },
}

/// A refused operation: the HTTP status it is answered with, and the
/// [`ApiError`] that says why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiFailure {
    status: u16,
    code: &'static str,
    message: String,
    remedy: Option<Box<(crate::Locale, SeatRemedy)>>,
    /// With `ambiguous_recipient`: the agents to choose from.
    candidates: Vec<SenatorName>,
    /// With `ambiguous_name`: the qualified names to choose from.
    locators: Vec<Locator>,
}

impl ApiFailure {
    pub fn new(status: impl Into<u16>, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: status.into(),
            code,
            message: message.into(),
            remedy: None,
            candidates: Vec::new(),
            locators: Vec::new(),
        }
    }

    /// A qualified name several things answer to: 409 with them.
    pub fn ambiguous_name(message: impl Into<String>, locators: Vec<Locator>) -> Self {
        Self {
            locators,
            ..Self::new(status::CONFLICT, code::AMBIGUOUS_NAME, message)
        }
    }

    pub fn unauthorized() -> Self {
        Self::new(
            status::UNAUTHORIZED,
            code::UNAUTHORIZED,
            "missing or unknown bearer token",
        )
    }

    pub fn machine_unauthorized() -> Self {
        Self::new(
            status::UNAUTHORIZED,
            code::UNAUTHORIZED,
            "This machine Senate uses the local Senate CLI or app. Its former person token no longer authorizes HTTP.",
        )
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(status::FORBIDDEN, code::FORBIDDEN, message)
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(status::BAD_REQUEST, code::BAD_REQUEST, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(status::NOT_FOUND, code::NOT_FOUND, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(status::CONFLICT, code::CONFLICT, message)
    }

    /// A person's message for a seat outside this Senate and its children:
    /// their own machine posts it above.
    pub fn elsewhere(message: impl Into<String>) -> Self {
        Self::new(status::CONFLICT, code::ELSEWHERE, message)
    }

    /// The client's cursor is beyond the committee's head: it belongs to
    /// another epoch of the log (see `crate::api`).
    pub fn cursor_ahead(after: Seq, head: Seq) -> Self {
        Self::new(
            status::CONFLICT,
            code::CURSOR_AHEAD,
            format!(
                "cursor {after} is beyond the committee's head {head}: it is from another \
                 epoch of the log (see the epoch header); drop it and start over"
            ),
        )
    }

    /// The embedded server has stopped, or is stopping: 503 like a log that is
    /// unavailable, but with [`code::STOPPED`], since no retry on it can help.
    pub fn stopped() -> Self {
        Self::new(status::SERVICE_UNAVAILABLE, code::STOPPED, STOPPED)
    }

    #[cfg(feature = "host")]
    pub fn method_not_allowed() -> Self {
        Self::new(
            status::METHOD_NOT_ALLOWED,
            code::BAD_REQUEST,
            "method not allowed on this path",
        )
    }
}

impl From<HubError> for ApiFailure {
    fn from(error: HubError) -> Self {
        match error {
            HubError::Rejected(message) if message == crate::engine::auth::REVOKED => {
                Self::unauthorized()
            }
            HubError::Rejected(message)
                if message == crate::engine::auth::GRANT_LAPSED
                    || message.starts_with(crate::engine::auth::SERVICE_REFUSED)
                    || message == crate::engine::delegation::LAPSED
                    || message == crate::engine::authority::RETIRED =>
            {
                Self::forbidden(message)
            }
            HubError::Rejected(message) if message.ends_with(crate::engine::authority::STALE) => {
                Self::new(status::CONFLICT, code::STATE_CHANGED, message)
            }
            HubError::Rejected(message)
                if message.starts_with(crate::engine::actors::committee::PROPOSAL_CONFLICT)
                    || message == crate::engine::actors::committee::APPEND_CONFLICT =>
            {
                Self::conflict(message)
            }
            HubError::Rejected(message) if STORE_STOPPED.contains(&message.as_str()) => {
                Self::stopped()
            }
            HubError::Rejected(message) => Self::bad_request(message),
            // Several agents: 409 with the candidates, so the sender names
            // one. No agent and nobody to take it instead: 400.
            HubError::Unresolved(error) => {
                let api = ApiError::from(&error);
                let status = if api.code == code::AMBIGUOUS_RECIPIENT {
                    status::CONFLICT
                } else {
                    status::BAD_REQUEST
                };
                Self {
                    status,
                    code: if api.code == code::AMBIGUOUS_RECIPIENT {
                        code::AMBIGUOUS_RECIPIENT
                    } else {
                        code::BAD_REQUEST
                    },
                    message: api.message,
                    remedy: None,
                    candidates: api.candidates,
                    locators: Vec::new(),
                }
            }
            HubError::NotFound(message) => Self::not_found(message),
            HubError::Unavailable(message) if message == STOPPED => Self::stopped(),
            HubError::Unavailable(message) => {
                tracing::warn!(%message, "request failed: log unavailable");
                Self::new(status::SERVICE_UNAVAILABLE, code::INTERNAL, message)
            }
            HubError::Other(source) => {
                tracing::error!(error = %source, "request failed");
                Self::new(
                    status::INTERNAL_SERVER_ERROR,
                    code::INTERNAL,
                    "internal error",
                )
            }
        }
    }
}

/// What a client reads: the status, and the body an HTTP response carries.
impl ApiFailure {
    /// The HTTP status this refusal is answered with (`401`, `403`, `404`,
    /// ...).
    pub fn status(&self) -> u16 {
        self.status
    }

    /// One of [`crate::api::code`].
    pub fn code(&self) -> &'static str {
        self.code
    }

    pub(super) fn with_remedy(mut self, locale: crate::Locale, remedy: SeatRemedy) -> Self {
        self.remedy = Some(Box::new((locale, remedy)));
        self
    }

    /// Optional host-side guidance. The wire error schema is unchanged.
    pub fn seat_remedy(&self) -> Option<&(crate::Locale, SeatRemedy)> {
        self.remedy.as_deref()
    }

    /// Human-readable reason for the refusal.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// With `ambiguous_recipient`: the agents to choose from.
    pub fn candidates(&self) -> &[SenatorName] {
        &self.candidates
    }

    /// With `ambiguous_name`: the qualified names to choose from.
    pub fn locators(&self) -> &[Locator] {
        &self.locators
    }
}

impl From<ApiFailure> for ApiError {
    fn from(failure: ApiFailure) -> Self {
        ApiError {
            code: failure.code.to_string(),
            message: failure.message,
            candidates: failure.candidates,
            locators: failure.locators,
        }
    }
}

impl std::fmt::Display for ApiFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}: {}", self.status, self.code, self.message)
    }
}

impl std::error::Error for ApiFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(error: HubError) -> (u16, &'static str) {
        let failure = ApiFailure::from(error);
        (failure.status(), failure.code())
    }

    #[test]
    fn a_log_that_does_not_answer_is_not_called_stopped() {
        let error = HubError::Unavailable("the writer for ios timed out".into());
        assert_eq!(told(error), (503, code::INTERNAL));
        let error = HubError::Unavailable(STOPPED.into());
        assert_eq!(told(error), (503, code::STOPPED));
    }

    /// A call that is under way at a stop finds the store gone.
    #[cfg(feature = "log")]
    #[tokio::test]
    async fn a_store_that_its_senate_gave_up_is_called_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("log.db").display());
        let store = crate::storage::connect(&url).await.unwrap();
        let read = async |store: &dyn crate::storage::LogStore| match store.epoch().await {
            Err(crate::storage::LogError::Invalid(message)) => told(HubError::Rejected(message)),
            other => panic!("{other:?}"),
        };
        let lease = store.acquire_engine().await.unwrap().unwrap();
        let engine = lease.store();
        lease.release().await;
        assert_eq!(read(engine.as_ref()).await, (503, code::STOPPED));
        store.close().await.unwrap();
        assert_eq!(read(store.as_ref()).await, (503, code::STOPPED));
    }
}
