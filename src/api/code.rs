pub const UNAUTHORIZED: &str = "unauthorized";
pub const FORBIDDEN: &str = "forbidden";
pub const NOT_FOUND: &str = "not_found";
pub const BAD_REQUEST: &str = "bad_request";
pub const CONFLICT: &str = "conflict";
/// What the request was decided on changed before it arrived, so nothing was
/// written. Show the present state and ask again; a retry gets the same answer.
pub const STATE_CHANGED: &str = "state_changed";
/// The person has to decide this themselves, and a token does not show that they
/// do. Nothing was written. A host that confirms it with them says so
/// ([`InPerson`](crate::InPerson)) and sends it again.
pub const IN_PERSON: &str = "in_person";
pub const CURSOR_AHEAD: &str = "cursor_ahead";
/// `senator::*` and several agents could get it;
/// [`ApiError::candidates`](super::ApiError::candidates) lists them.
pub const AMBIGUOUS_RECIPIENT: &str = "ambiguous_recipient";
/// A qualified name that several things answer to;
/// [`ApiError::locators`](super::ApiError::locators) lists them.
pub const AMBIGUOUS_NAME: &str = "ambiguous_name";
/// A person's message for a seat that is not in this Senate nor in a
/// child registered with it: the person's own machine posts it to the
/// Senate above.
pub const ELSEWHERE: &str = "elsewhere";
pub const INTERNAL: &str = "internal";
/// This Senate has stopped or is stopping. A handle to it never works again, so
/// do not retry on it. One that is started later on the same log may answer,
/// and only that one can say what became of a request that was under way.
pub const STOPPED: &str = "stopped";
/// Too many requests (an order intake grant over its rate, or a full
/// pending pool); `Retry-After` says when to try again.
pub const RATE_LIMITED: &str = "rate_limited";
