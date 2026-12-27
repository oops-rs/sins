use super::reject_cursor_ahead;
use super::{ApiFailure, Context, Person};

use crate::api::{DEFAULT_PAGE, EventsPage, MAX_PAGE, StreamQuery};
use crate::conference::{
    AdjournConferenceRequest, ConferenceCreateKey, ConferenceDetail, ConferenceId, ConferenceList,
    ConferenceRsvpAction, ConferenceSummary, CreateConferenceRequest, KeyedConference,
    PostConferenceEventRequest, PostConferenceEventResponse, SeatDelivery,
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

async fn refuse_private_caller(
    state: &Context,
    caller: Option<&crate::CommitteeId>,
) -> Result<(), ApiFailure> {
    if let Some(src) = caller
        && state.hub.is_committee_private(src).await?
    {
        return Err(ApiFailure::forbidden(state.hub.locale().pick(
            "私密委员会不能发起跨委员会会议。",
            "Private committees cannot convene conferences.",
        )));
    }
    Ok(())
}

pub async fn create(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    body: Result<CreateConferenceRequest, ApiFailure>,
) -> Result<ConferenceSummary, ApiFailure> {
    person.check(&state)?;
    refuse_private_caller(&state, caller.as_ref()).await?;
    let summary = state.hub.convene_conference(&person.0, body?).await?;
    Ok(summary)
}

/// Create the one conference `key` stands for. Safe to repeat after a
/// timeout, a lost reply, a 5xx or a restart: a repeat with the same key and
/// parameters answers `Replayed` with the same room and completes the opening
/// event and invites that are still missing.
///
/// The key is scoped to `person`, the convening session (`body.from`) and
/// `body.origin`. Parameters are compared as sent, after trimming the topic
/// and dropping repeated seats. A relative SLA is compared in seconds and its
/// deadline stays as first derived.
///
/// Refusals: 400 for an invalid request, 401 or 403 when the person may not
/// act as the session or use a committee it names, or when a calling, origin
/// or seat committee is private, and 409 when the key is bound to other
/// parameters. A 409 says nothing about the existing room. A linked thread's
/// committee that is private answers 400, like one that does not exist, and so
/// does an origin or a seat's committee that the person may not access.
///
/// `caller` is the committee the request came from, when the host knows it.
/// A private one is refused. `None` skips that check and leaves only the
/// check of `body.origin`.
pub async fn create_by_key(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    key: ConferenceCreateKey,
    body: CreateConferenceRequest,
) -> Result<KeyedConference, ApiFailure> {
    person.check(&state)?;
    refuse_private_caller(&state, caller.as_ref()).await?;
    Ok(state
        .hub
        .convene_conference_by_key(&person.0, key, body)
        .await?)
}
/// Invite the seats of one room that came online after it was created. Works
/// for keyed and unkeyed rooms, including those made by 0.4. A missing opening
/// event is written first. Nothing else about the room changes, and a repeat
/// writes nothing new.
///
/// Answers one entry per seat, in the order of the room's seats. While the
/// room is adjourned or its origin committee is private, nothing is written
/// and an invite that was never sent shows as `NotSent`.
///
/// `person` needs the same access as for [`get`]: 403 without it, or 404 if
/// the room is keyed. After a timeout or a 5xx, repeat the call.
pub async fn settle_invites(
    state: Context,
    person: Person,
    id: ConferenceId,
) -> Result<Vec<SeatDelivery>, ApiFailure> {
    person.check(&state)?;
    Ok(state.hub.settle_conference_invites(&person.0, &id).await?)
}
/// Read-only. A late seat is invited by [`settle_invites`], a keyed retry or
/// the next write to the room, never by listing or reading it.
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
    let request = body?;
    super::append::check_room_post(&state, &person, &id, &request)?;
    Ok(state
        .hub
        .post_conference_event(&person.0, &id, request)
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
