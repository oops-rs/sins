//! Where an append goes once it is admitted: the keys only an office
//! writes, a child Senate's office, a message meant for a seat outside its
//! committee ([`meta::INTENDED`]), and a wildcard put to someone to pick.

use crate::api::{ChildSenate, Resolved};
use crate::{
    Address, Appended, CommitteeId, Kind, Locator, Name, NewEvent, PickPayload, ResolveError,
    Roster, SenatePath, meta,
};

use super::{ApiFailure, Context, Person, Sender, chair_discussion};
use crate::engine::hub::{Sight, Viewer};

/// Keys only the Speaker's office (or a child's) writes: who acted for it,
/// where a forwarded message started, where it was forwarded, who answered
/// it there. A senator carrying one could pass a message off as the
/// desk's, or have the server relay a "Speaker's" answer into another
/// committee's thread.
const OFFICE_KEYS: [&str; 15] = [
    meta::ACTED_BY,
    meta::INITIATED_BY,
    meta::ORIGIN,
    meta::FORWARDED_TO,
    meta::ANSWERED_BY,
    meta::DESK_PERSON,
    meta::DESK_OUTCOME,
    meta::EXECUTION_AUTH,
    meta::RELAYED_EVENT_ID,
    meta::CONFERENCE_ID,
    meta::CONFERENCE_INVITE,
    meta::CONFERENCE_DECISION,
    meta::CONFERENCE_REPORT,
    meta::CONFERENCE_STATE,
    crate::conference::PUSH_TARGETS,
];

pub(crate) fn reject_office_keys(event: &NewEvent, sender: Sender) -> Result<(), ApiFailure> {
    if sender != Sender::Speaker
        && [
            meta::DESK_PERSON,
            meta::DESK_OUTCOME,
            meta::EXECUTION_AUTH,
            meta::INITIATED_BY,
        ]
        .iter()
        .any(|key| event.meta.contains_key(*key))
    {
        return Err(ApiFailure::forbidden(
            "only the Speaker's office writes desk receipts and execution authorizations",
        ));
    }
    if sender != Sender::Senator {
        return Ok(());
    }
    // A senator's escalation points back at the thread it is about, on its
    // own committee: an origin there is no claim to speak for the office.
    let own_thread = crate::Origin::of_new(event).is_some_and(|origin| {
        origin.locator.committee() == Some(&event.committee)
            && origin.locator.as_address().is_none()
    });
    match OFFICE_KEYS
        .iter()
        .find(|k| event.meta.contains_key(**k) && !(own_thread && **k == crate::meta::ORIGIN))
    {
        Some(key) => Err(ApiFailure::forbidden(format!(
            "meta.{key} is written by the Speaker's office, not by senators"
        ))),
        None => Ok(()),
    }
}

/// `from: <child>::<committee>::speaker` is written only by the child's
/// registered Speaker.
pub(crate) fn speak_for_child(
    state: &Context,
    person: &Person,
    senate: &Name,
) -> Result<(), ApiFailure> {
    match state.hub.child(senate) {
        Some(child) if child.speaker == person.0 => Ok(()),
        Some(child) => Err(ApiFailure::forbidden(format!(
            "{} speaks for the child Senate {senate}; {} does not",
            Address::senator(&child.speaker),
            person.0
        ))),
        None => Err(ApiFailure::forbidden(format!(
            "{senate} is not a child Senate registered here"
        ))),
    }
}

/// A child Senate's office does not decide (people decide) and runs no
/// work, as the Speaker's office does not.
pub(crate) fn check_child_write(event: &NewEvent) -> Result<(), ApiFailure> {
    if event.kind == Kind::Decision {
        return Err(ApiFailure::forbidden(
            "a Speaker's office does not decide; people decide",
        ));
    }
    if event.meta.contains_key(meta::WORK) {
        return Err(ApiFailure::forbidden(format!(
            "meta.{} is the built-in session's",
            meta::WORK
        )));
    }
    Ok(())
}

/// `to: <child>::<committee>::speaker` reaches only a child Senate
/// registered here, and nothing said on a private committee goes to one.
pub(crate) async fn check_children_addressed(
    state: &Context,
    event: &NewEvent,
) -> Result<(), ApiFailure> {
    let mut addressed = false;
    for address in &event.to {
        let Some((senate, _)) = address.as_child() else {
            continue;
        };
        if state.hub.child(senate).is_none() {
            return Err(ApiFailure::bad_request(format!(
                "{address}: {senate} is not a child Senate registered here"
            )));
        }
        addressed = true;
    }
    if addressed {
        check_child_reach(state, event).await?;
    }
    Ok(())
}

/// Nothing said on a private committee goes to a child Senate. A message
/// stored before may be a retry: the append judges it.
async fn check_child_reach(state: &Context, event: &NewEvent) -> Result<(), ApiFailure> {
    if state.hub.is_committee_private(&event.committee).await?
        && state
            .hub
            .get_by_id(&event.committee, &event.id)
            .await?
            .is_none()
    {
        return Err(ApiFailure::forbidden(
            "private committees cannot communicate with other committees or child Senates",
        ));
    }
    Ok(())
}

/// The child Senate registered here that `locator` names, if any:
/// `north-desk::ledger::...`, or this Senate's path and one name more.
fn child_named(state: &Context, path: &SenatePath, locator: &Locator) -> Option<ChildSenate> {
    let senate = locator.senate()?;
    let relative = !senate.is_absolute() && senate.depth() == 1;
    let below = senate.depth() == path.depth() + 1 && senate.names().starts_with(path.names());
    (relative || below).then(|| state.hub.child(senate.name()))?
}

/// A message carrying [`meta::INTENDED`] (a qualified name, as a tool
/// writes it) is meant for a seat outside the committee it is written on.
///
/// - Here, on this committee: addressed to it. A participant's reply in a
///   discussion between two chairs is refused instead: it would stay here.
/// - Here, on another committee: a person's message (and the Speaker's
///   office's, or a child's) is delivered there directly, a new root
///   addressed to it; any other sender's (an agent's, a team's or a
///   service's) stays on its own committee addressed to the Speaker's
///   desk, which forwards it, refuses it, or leaves it for the Speaker.
///   A machine's notice in the name of a person who takes part in a discussion
///   between two chairs stays in that thread
///   ([`chair_discussion::is_local_notice`]).
///   An agent's question or ordinary note to the other committee's chair
///   opens a discussion directly in the two committees. So does a request
///   between committees that share a secretary or a standing mandate, while
///   appointed authority is on. The receiving chair accepts it or not.
/// - In a child Senate registered here: addressed to that child's
///   Speaker's office for the committee, `<child>::<committee>::speaker`.
/// - Elsewhere (above, or a Senate unknown here): an agent's goes to the
///   desk; a person's is refused with [`ELSEWHERE`](crate::api::code::ELSEWHERE): their own
///   machine posts it to the Senate above.
///
/// `meta.intended` is kept, completed to the qualified name it resolved to.
///
/// What is delivered directly needs `person`'s access to the other committee,
/// as an append there does. What an agent asks of another committee's chair or
/// of the desk does not: that side decides what becomes of it.
pub(crate) async fn append_intended(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    roster: &Roster,
    sender: Sender,
    mut event: NewEvent,
) -> Result<Appended, ApiFailure> {
    let Some(raw) = event.meta.get(meta::INTENDED) else {
        return append_routed(state, roster, sender, event).await;
    };
    let intended: Locator = raw
        .as_str()
        .ok_or_else(|| {
            ApiFailure::bad_request(format!("meta.{} is a qualified name", meta::INTENDED))
        })?
        .parse()
        .map_err(|e| ApiFailure::bad_request(format!("meta.{}: {e}", meta::INTENDED)))?;
    let direct = match sender {
        Sender::Speaker | Sender::Child => true,
        Sender::Senator => event
            .from
            .as_senator()
            .and_then(|s| roster.principal(s.name()))
            .is_some_and(|p| p.kind.is_person()),
    };
    let path = state.hub.senate_path();
    let set_intended = |event: &mut NewEvent, locator: &Locator| {
        event.meta.insert(
            meta::INTENDED.into(),
            serde_json::Value::String(locator.to_string()),
        );
    };
    let to_desk = |mut event: NewEvent, locator: &Locator| {
        if state.hub.office().is_none() {
            return Err(ApiFailure::conflict(format!(
                "{} is outside this committee, and this Senate has no Speaker whose desk could take it",
                locator.in_text()
            )));
        }
        event.to = vec![Address::Speaker];
        set_intended(&mut event, locator);
        Ok(event)
    };

    if let Some(child) = child_named(state, &path, &intended) {
        check_child_reach(state, &event).await?;
        let committee = intended
            .committee()
            .cloned()
            .unwrap_or_else(|| event.committee.clone());
        let child_path = path
            .child(child.name.clone())
            .map_err(|e| ApiFailure::bad_request(e.to_string()))?;
        let completed = Locator::at(child_path, committee.clone(), intended.address().clone());
        event.to = vec![Address::child(child.name, committee)];
        set_intended(&mut event, &completed);
        return append_local(state, roster, event).await;
    }

    let writer = direct.then_some(Viewer {
        person: &person.0,
        caller,
    });
    let event = match state
        .hub
        .resolve(
            &intended,
            Some(&event.committee),
            Sight::On(&event.committee, writer),
        )
        .await?
    {
        Resolved::Here {
            locator,
            committee,
            address,
        } => {
            if committee == event.committee {
                event.to = vec![address];
                set_intended(&mut event, &locator);
                // A reply to another committee's chair must not end here.
                return append_routed(state, roster, sender, event).await;
            } else {
                state
                    .check_cross_committee_privacy(&event.committee, &committee)
                    .await?;
                if direct {
                    state.require_read_committee(person, &committee)?;
                    // They are about their own committee. On another one a
                    // grant gives nothing and a revocation ends nothing, and
                    // a duty would pass that committee's own rules by.
                    if let Some(key) = [
                        meta::SEAT_GRANT,
                        meta::SEAT_GRANT_REVOKE,
                        meta::BATCH_PLAN,
                        meta::BATCH_PLAN_REVOKE,
                        meta::DUTY,
                    ]
                    .iter()
                    .find(|key| event.meta.contains_key(**key))
                    {
                        return Err(ApiFailure::bad_request(format!(
                            "meta.{key} belongs on {}, not on {committee}",
                            event.committee
                        )));
                    }
                    // What a machine says in a participant's name is not for
                    // the committee it names. A retry of one that an earlier
                    // version moved there finds it.
                    if sender == Sender::Senator
                        // Boxed: every append would carry its size otherwise.
                        && Box::pin(chair_discussion::is_local_notice(&state.hub, &event)).await?
                        && state.hub.get_by_id(&committee, &event.id).await?.is_none()
                    {
                        set_intended(&mut event, &locator);
                        return append_local(state, roster, event).await;
                    }
                    event.committee = committee;
                    // A thread is a root's on its own committee: on another
                    // one the message is a new root.
                    event.thread = None;
                    event.to = vec![address];
                    set_intended(&mut event, &locator);
                    Ok(event)
                } else {
                    set_intended(&mut event, &locator);
                    if event.kind == Kind::Request
                        && let Some(receipt) =
                            // Boxed: every append would carry its size otherwise.
                            Box::pin(chair_discussion::request(
                                &state.hub, roster, &event, &committee, &address,
                            ))
                            .await?
                    {
                        return Ok(receipt);
                    }
                    if let Some(receipt) =
                        super::joint::route(&state.hub, &event, &committee, &address).await?
                    {
                        return Ok(receipt);
                    }
                    if address == Address::Chair && chair_discussion::can_start(roster, &event) {
                        return chair_discussion::start(&state.hub, event, committee).await;
                    }
                    to_desk(event, &locator)
                }
            }
        }
        Resolved::Elsewhere if direct => Err(ApiFailure::elsewhere(format!(
            "{} is not in {path} nor in a child Senate registered here: a person's message for it is posted to the Senate above by their own machine",
            intended.in_text()
        ))),
        Resolved::Elsewhere => {
            if state.hub.is_committee_private(&event.committee).await? {
                return Err(ApiFailure::forbidden(
                    "private committees cannot communicate outside their committee",
                ));
            }
            to_desk(event, &intended)
        }
        Resolved::Ambiguous { candidates } => Err(ApiFailure::ambiguous_name(
            format!("{} names several seats here", intended.in_text()),
            candidates,
        )),
        Resolved::Unknown { reason } => Err(ApiFailure::bad_request(reason)),
    }?;
    append_local(state, roster, event).await
}

/// Append a message that is meant for no seat elsewhere: to its own
/// committee, and for a participant's reply in a discussion between two chairs
/// also to the other one's. Such a reply is refused if it cannot go there
/// ([`chair_discussion::reply_peer`]).
pub(crate) async fn append_routed(
    state: &Context,
    roster: &Roster,
    sender: Sender,
    event: NewEvent,
) -> Result<Appended, ApiFailure> {
    if sender == Sender::Senator
        && let Some(peer) = chair_discussion::reply_peer(&state.hub, &event).await?
    {
        state
            .check_cross_committee_privacy(&event.committee, &peer.committee)
            .await?;
        return chair_discussion::reply(&state.hub, event, peer).await;
    }
    append_local(state, roster, event).await
}

async fn append_local(
    state: &Context,
    roster: &Roster,
    event: NewEvent,
) -> Result<Appended, ApiFailure> {
    if event.from.as_child().is_some() {
        // Boxed: every append would carry its size otherwise.
        Box::pin(super::append::check_child_thread(state, &event)).await?;
    }
    let event = put_to_pick(state, roster, event).await?;
    if event.kind == Kind::Request {
        // Again: `meta.intended`, an alias or `senator::*` may stand for the
        // sender. A secretary that its own text mentions is not meant, unless
        // the request goes to nobody else.
        let mut named = event.clone();
        if !named.to.is_empty() {
            named.body.clear();
        }
        // Boxed: every append would carry its size otherwise.
        let to = Box::pin(state.hub.stored_recipients(named)).await?;
        super::append::check_self_request(state, &event, &to).await?;
    }
    if let Some(dispatch) = crate::BatchDispatch::of_new(&event) {
        // Boxed: every append would carry its size otherwise.
        Box::pin(super::append::check_dispatch_scope(
            state, roster, &event, &dispatch,
        ))
        .await?;
    }
    let appended = state.hub.resolve_and_append(event).await?;
    Ok(appended)
}

/// A sender that cannot be expected to know the agents (anyone but an
/// agent or the Speaker's office) wrote `senator::*`, and several agents
/// are on the committee. The message is put to someone to pick
/// ([`meta::PICK`] naming the candidates): to the committee's chair when
/// the chair is an agent connected on the committee; else to the
/// Speaker's desk when anyone works it; else it is refused with the
/// candidates (409), as an agent sender always is. One pick per message:
/// several ambiguous wildcards in one are refused too.
async fn put_to_pick(
    state: &Context,
    roster: &Roster,
    mut event: NewEvent,
) -> Result<NewEvent, ApiFailure> {
    if roster.is_agent_address(&event.from)
        || event.from == Address::Speaker
        || !event.to.iter().any(Address::is_wildcard)
    {
        return Ok(event);
    }
    let candidates = state.hub.committee_agents(&event.committee).await?;
    let mut pick: Option<PickPayload> = None;
    let mut to = Vec::with_capacity(event.to.len());
    let mut picker_at = None;
    for address in &event.to {
        match roster.resolve_address_among(address, &candidates) {
            Err(ResolveError::Ambiguous { candidates }) if pick.is_none() => {
                pick = Some(PickPayload {
                    owner: None,
                    candidates,
                });
                picker_at = Some(to.len());
            }
            // Refused below, by the ordinary resolution.
            Err(_) => return Ok(event),
            Ok(_) => to.push(address.clone()),
        }
    }
    let (Some(pick), Some(at)) = (pick, picker_at) else {
        return Ok(event);
    };
    let chair = state.hub.chair(&event.committee).await?.chair;
    let chair_present = match &chair {
        Some(chair) if roster.is_agent(chair) => {
            state.hub.is_agent_connected(&event.committee, chair).await
        }
        _ => false,
    };
    let picker = if chair_present {
        Address::Chair
    } else if roster.office().is_some_and(|o| !o.desk.is_empty()) {
        Address::Speaker
    } else {
        return Ok(event);
    };
    if !to.contains(&picker) {
        to.insert(at.min(to.len()), picker);
    }
    event.to = to;
    event.meta.insert(meta::PICK.into(), pick.value());
    Ok(event)
}
