use super::reject_cursor_ahead;
use super::{ApiFailure, Context, Person};

use crate::api::{DEFAULT_PAGE, EventsPage, MAX_PAGE, StreamQuery};
use crate::conference::{
    AdjournConferenceRequest, ConferenceDetail, ConferenceId, ConferenceList, ConferenceRsvpAction,
    ConferenceSummary, CreateConferenceRequest, PostConferenceEventRequest,
    PostConferenceEventResponse,
};
use crate::{SenatorName, Seq};

use crate::engine::hub::ConferenceError;
use crate::engine::ops::feed;

impl From<ConferenceError> for ApiFailure {
    fn from(error: ConferenceError) -> Self {
        match error {
            ConferenceError::BadRequest(msg) => Self::bad_request(msg),
            ConferenceError::Forbidden(msg) => Self::forbidden(msg),
            ConferenceError::NotFound(msg) => Self::not_found(msg),
            ConferenceError::Conflict(msg) => Self::conflict(msg),
            ConferenceError::Hub(err) => err.into(),
        }
    }
}

fn conference_id(path: Result<String, ApiFailure>) -> Result<ConferenceId, ApiFailure> {
    let raw = path?;
    ConferenceId::new(raw).map_err(|e| ApiFailure::bad_request(e.to_string()))
}

#[derive(serde::Deserialize)]
pub struct RoomEventsQuery {
    #[serde(default)]
    after: Seq,
    limit: Option<usize>,
    senator: SenatorName,
}

pub async fn create(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    body: Result<CreateConferenceRequest, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    if let Some(src) = &caller
        && state.hub.is_committee_private(src).await?
    {
        return Err(ApiFailure::forbidden(state.hub.locale().pick(
            "私密委员会不能发起跨委员会会议。",
            "Private committees cannot convene conferences.",
        )));
    }
    let summary = state.hub.convene_conference(&person.0, body?).await?;
    Ok(summary)
}
pub async fn list(state: Context, person: Person) -> Result<ConferenceList, ApiFailure> {
    person.check(&state)?;
    Ok(state.hub.list_conferences(&person.0).await?)
}
pub async fn get(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
) -> Result<ConferenceDetail, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    Ok(state.hub.get_conference(&person.0, &id).await?)
}
pub async fn signoff(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<crate::conference::SignoffRequest, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    Ok(state
        .hub
        .signoff_conference(&person.0, &conference_id(path)?, body?)
        .await?)
}
pub async fn escalate(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<crate::conference::EscalateOverdueRequest, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    Ok(state
        .hub
        .escalate_conference(&person.0, &conference_id(path)?, body?.from)
        .await?)
}
pub async fn rsvp(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<ConferenceRsvpAction, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    Ok(state.hub.rsvp_conference(&person.0, &id, body?).await?)
}
pub async fn start(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    Ok(state.hub.start_conference(&person.0, &id).await?)
}
pub async fn post_event(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<PostConferenceEventRequest, ApiFailure>,
) -> Result<PostConferenceEventResponse, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    Ok(state
        .hub
        .post_conference_event(&person.0, &id, body?)
        .await?)
}
pub async fn events(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    params: Result<RoomEventsQuery, ApiFailure>,
) -> Result<EventsPage, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    let params = params?;
    state
        .hub
        .authorize_conference_stream(&person.0, &id, Some(&params.senator))
        .await?;
    let committee = id.as_committee_id();
    let limit = params.limit.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let mut events = state.hub.read(&committee, params.after, limit + 1).await?;
    state
        .hub
        .authorize_conference_stream(&person.0, &id, Some(&params.senator))
        .await?;
    if events.is_empty() {
        reject_cursor_ahead(&state, &committee, params.after).await?;
    }
    let has_more = events.len() > limit;
    events.truncate(limit);
    Ok(EventsPage { events, has_more })
}
pub async fn adjourn(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<AdjournConferenceRequest, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    let id = conference_id(path)?;
    Ok(state.hub.adjourn_conference(&person.0, &id, body?).await?)
}

pub async fn stream(
    state: Context,
    id: ConferenceId,
    person: Person,
    params: StreamQuery,
    last_event_id: Result<Option<Seq>, ApiFailure>,
) -> Result<impl futures::Stream<Item = super::Frame> + Send + 'static, ApiFailure> {
    person.check(&state)?;
    state
        .hub
        .authorize_conference_stream(&person.0, &id, params.senator.as_ref())
        .await?;
    let stream_id = id.as_committee_id();
    let after = last_event_id?.unwrap_or(params.after);
    reject_cursor_ahead(&state, &stream_id, after).await?;
    // Conference seats are independent of committee presence.
    let live = state
        .hub
        .open_stream(&stream_id, None, Some(&person.0))
        .await?;
    Ok(feed::feed(
        state.hub.clone(),
        stream_id,
        live,
        after,
        state.ping_every,
        feed::Access::Conference {
            person: person.0,
            id,
            senator: params.senator,
        },
    ))
}
