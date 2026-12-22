pub const UNAUTHORIZED: &str = "unauthorized";
pub const FORBIDDEN: &str = "forbidden";
pub const NOT_FOUND: &str = "not_found";
pub const BAD_REQUEST: &str = "bad_request";
pub const CONFLICT: &str = "conflict";
/// What the request was decided on changed before it arrived, so nothing was
/// written. Show the present state and ask again; a retry gets the same answer.
pub const STATE_CHANGED: &str = "state_changed";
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
/// Too many requests (an order intake grant over its rate, or a full
/// pending pool); `Retry-After` says when to try again.
pub const RATE_LIMITED: &str = "rate_limited";
