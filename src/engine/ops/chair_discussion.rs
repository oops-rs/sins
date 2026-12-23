//! A direct discussion has one root in each committee. The first receipt
//! pins the chair. Recreating the copy from a stored receipt gives it the
//! same id even after a timeout, a server restart, or a change of chair.

use crate::{
    Address, Appended, CommitteeId, Event, EventId, Handoff, HandoffBasis, Kind, Locator, NewEvent,
    Origin, Roster, SenatorName, Seq, api::HandoffInfo, joint::JointParticipants, meta,
};
use serde_json::Value;

use super::ApiFailure;
use crate::engine::hub::ServerHub;

pub(crate) fn can_start(roster: &Roster, event: &NewEvent) -> bool {
    matches!(event.kind, Kind::Question | Kind::Note) && opens(roster, event)
}

fn opens(roster: &Roster, event: &NewEvent) -> bool {
    event.thread.is_none()
        && event.on_behalf_of.is_none()
        && discussion_meta_only(event, meta::INTENDED)
        && event.meta.contains_key(meta::INTENDED)
        && event.from.as_senator().is_some_and(|s| roster.is_agent(s))
}

pub(crate) async fn start(
    hub: &ServerHub,
    event: NewEvent,
    target: CommitteeId,
) -> Result<Appended, ApiFailure> {
    let chair =
        hub.chair(&target).await?.chair.ok_or_else(|| {
            ApiFailure::conflict(format!("{target} has no chair to receive this"))
        })?;
    let pinned = Locator::at(hub.senate_path(), target.clone(), Address::Senator(chair));
    let receipt = append_receipt(hub, event, pinned.to_string().into()).await?;
    let recorded = pinned_chair(&receipt.event)
        .filter(|pinned| pinned.committee() == Some(&target))
        .ok_or_else(id_conflict)?;
    append_copy(hub, &receipt.event, &target, recorded.address(), None).await?;
    Ok(receipt)
}

/// Put a request to the appointed chair of another committee, when a secretary
/// or a standing mandate covers both. `None` when neither does: it goes to the
/// desk like any other. The receiving chair decides whether to accept it.
///
/// Both writers check what it rests on. The lookups here only choose what to
/// name.
pub(crate) async fn request(
    hub: &ServerHub,
    roster: &Roster,
    event: &NewEvent,
    target: &CommitteeId,
    address: &Address,
) -> Result<Option<Appended>, ApiFailure> {
    let Some(from) = event.from.as_senator() else {
        return Ok(None);
    };
    if event.kind != Kind::Request || !opens(roster, event) {
        return Ok(None);
    }
    // A retry finishes what the first attempt recorded, and nothing else.
    let (handoff, pinned) = match hub.joint_event(&event.committee, &event.id).await? {
        Some(root) => {
            let Some(handoff) = Handoff::of(&root) else {
                return Ok(None);
            };
            (handoff, pinned_chair(&root).ok_or_else(id_conflict)?)
        }
        None => {
            let Some((handoff, chair)) = handoff(hub, roster, event, from, target, address).await?
            else {
                return Ok(None);
            };
            let chair = Address::Senator(chair);
            (
                handoff,
                Locator::at(hub.senate_path(), target.clone(), chair),
            )
        }
    };
    if pinned.committee() != Some(target) {
        return Err(id_conflict());
    }
    let event = event.clone().with_meta(meta::HANDOFF, handoff.value());
    let receipt = append_receipt(hub, event, pinned.to_string().into()).await?;
    append_copy(hub, &receipt.event, target, pinned.address(), None).await?;
    Ok(Some(receipt))
}

/// What a new request from `from` to `address` on `target` can rest on, and
/// the chair that would decide.
async fn handoff(
    hub: &ServerHub,
    roster: &Roster,
    event: &NewEvent,
    from: &SenatorName,
    target: &CommitteeId,
    address: &Address,
) -> Result<Option<(Handoff, SenatorName)>, ApiFailure> {
    if !hub.appointed_authority() {
        return Ok(None);
    }
    let (here, there) = (hub.chair(&event.committee).await?, hub.chair(target).await?);
    let Some(term) = there.appointment() else {
        return Ok(None);
    };
    let chair = &term.chair;
    // Another person's seat still needs that person's consent.
    if chair == from
        || roster.owner_of(from).is_none()
        || roster.owner_of(from) != roster.owner_of(chair)
    {
        return Ok(None);
    }
    let asked_for = match address {
        Address::Chair => None,
        Address::Senator(named) if named == chair => None,
        Address::Senator(named) if hub.committee_agents(target).await?.contains(named) => {
            Some(named.clone())
        }
        _ => return Ok(None),
    };
    let by_chair = here.appointment().is_some_and(|a| &a.chair == from);
    let shared = here.secretaries.iter().find_map(|a| {
        (asked_for.is_none() && a.ended.is_none() && (by_chair || &a.secretary == from))
            .then(|| Some((a, there.secretary(&a.secretary)?)))?
    });
    let basis = if let Some((ours, theirs)) = shared {
        HandoffBasis::Secretary {
            secretary: ours.secretary.clone(),
            appointment: theirs.id.clone(),
            sending: Some(ours.id.clone()),
        }
    } else {
        let now = chrono::Utc::now();
        let leads = here.chair.as_ref() == Some(from);
        let member = leads || hub.committee_agents(&event.committee).await?.contains(from);
        let mandates = hub.open_joints().await?;
        let open_to_sender = mandates
            .open
            .iter()
            .filter(|j| {
                j.covers(&event.committee, target, &Kind::Request, now)
                    && (leads || member && j.mandate.participants == JointParticipants::AllMembers)
            })
            .collect();
        let Some(joint) = hub
            .first_covering(open_to_sender, &event.committee, target, &Kind::Request)
            .await?
        else {
            return Ok(None);
        };
        HandoffBasis::Joint {
            name: joint.mandate.name,
        }
    };
    let mut handoff = Handoff::new(basis, term.id.clone());
    handoff.asked_for = asked_for;
    Ok(Some((handoff, chair.clone())))
}

/// Where the request at `root` on `committee` stands. Its sender's committee
/// and the one that received it both can ask.
pub(crate) async fn handoff_info(
    hub: &ServerHub,
    committee: &CommitteeId,
    root: Seq,
) -> Result<Option<HandoffInfo>, ApiFailure> {
    let Some(event) = hub.get(committee, root).await? else {
        return Ok(None);
    };
    let Some(handoff) = Handoff::of(&event) else {
        return Ok(None);
    };
    let pinned = pinned_chair(&event);
    let (chair, received) = if let Some(pinned) = &pinned {
        let target = pinned.committee().ok_or_else(id_conflict)?;
        let copy = hub.joint_event(target, &copy_id(&event)).await?;
        (pinned.address(), copy.map(|copy| (target, copy.seq)))
    } else {
        let [chair] = event.to.as_slice() else {
            return Ok(None);
        };
        (chair, Some((committee, root)))
    };
    let Some(chair) = chair.as_senator().cloned() else {
        return Ok(None);
    };
    let state = match received {
        Some((committee, root)) => hub.handoff_state(committee, root).await?,
        None => None,
    };
    Ok(Some(HandoffInfo {
        handoff,
        chair,
        delivered: received.is_some(),
        accepted: state.as_ref().and_then(|s| s.accepted),
        lapsed: state.and_then(|s| s.lapsed),
    }))
}

pub(crate) fn copy_id(source: &Event) -> EventId {
    EventId::derived(
        u64::try_from(source.ts.timestamp_millis()).unwrap_or_default(),
        &format!("chair-discussion:{}:{}", source.committee, source.id),
    )
}

/// The seat a discussion's first event was put to: the chair, whoever a
/// request marked [`Handoff`] named.
pub(crate) fn pinned_chair(root: &Event) -> Option<Locator> {
    if !root.is_chair_discussion() {
        return None;
    }
    let intended = crate::locator::intended(root)?;
    let pinned: Locator = root
        .meta
        .get(meta::CHAIR_DISCUSSION)?
        .as_str()?
        .parse()
        .ok()?;
    (pinned.is_complete()
        && (intended.address() == &Address::Chair || Handoff::of(root).is_some())
        && pinned.committee() == intended.committee()
        && pinned.committee() != Some(&root.committee)
        && pinned.address().as_senator().is_some())
    .then_some(pinned)
}

pub(crate) struct ReplyPeer {
    pub(crate) committee: CommitteeId,
    recipient: Address,
    thread: Seq,
}

/// A numbered thread can be read by others, but only the two participants
/// may send a copy to the other committee. Each side learns its peer from
/// the root stored on its own committee.
pub(crate) async fn reply_peer(
    hub: &ServerHub,
    event: &NewEvent,
) -> Result<Option<ReplyPeer>, ApiFailure> {
    let Some(thread) = event.thread else {
        return Ok(None);
    };
    if event.on_behalf_of.is_some()
        || !matches!(event.kind, Kind::Question | Kind::Note | Kind::Answer)
    {
        return Ok(None);
    }
    let Some(seen) = reply_read_mark(event) else {
        return Ok(None);
    };
    let Some(root) = hub
        .get(&event.committee, thread)
        .await?
        .filter(|r| r.thread.is_none() && r.is_chair_discussion())
    else {
        return Ok(None);
    };
    if seen != Seq::ZERO
        && seen != thread
        && (seen < thread
            || !hub
                .get(&event.committee, seen)
                .await?
                .is_some_and(|read| read.thread == Some(thread)))
    {
        return Ok(None);
    }
    if root.from == event.from
        && let Some(pinned) = pinned_chair(&root)
        && let Some(committee) = pinned.committee()
    {
        // Reuse the copy's id to find the root and finish any interrupted
        // delivery. The store indexes ids within a committee.
        let copy = append_copy(hub, &root, committee, pinned.address(), None).await?;
        return Ok(Some(ReplyPeer {
            committee: copy.committee,
            recipient: pinned.address().clone(),
            thread: copy.seq,
        }));
    }
    if root.from == Address::Committee
        && root.to.as_slice() == std::slice::from_ref(&event.from)
        && let Some(origin) = Origin::of(&root)
        && let Some(committee) = origin.locator.committee()
    {
        return Ok(Some(ReplyPeer {
            committee: committee.clone(),
            recipient: origin.locator.address().clone(),
            thread: origin.thread,
        }));
    }
    Ok(None)
}

fn reply_read_mark(event: &NewEvent) -> Option<Seq> {
    if !discussion_meta_only(event, meta::SEEN) {
        return None;
    }
    match event.meta.get(meta::SEEN) {
        None => Some(Seq::ZERO),
        Some(seen) => {
            // Both SQL backends store sequence numbers as signed 64-bit integers.
            let seen = seen.as_i64()?;
            u64::try_from(seen).ok().map(Seq)
        }
    }
}

fn discussion_meta_only(event: &NewEvent, key: &str) -> bool {
    // The HTTP append guard restricts these keys to the verified local bridge.
    event.meta.keys().all(|candidate| {
        candidate == key || crate::engine::rules::BRIDGE_KEYS.contains(&candidate.as_str())
    })
}

pub(crate) async fn reply(
    hub: &ServerHub,
    event: NewEvent,
    peer: ReplyPeer,
) -> Result<Appended, ApiFailure> {
    let intended = Locator::at(
        hub.senate_path(),
        peer.committee.clone(),
        peer.recipient.clone(),
    );
    let event = event.with_meta(meta::INTENDED, intended.to_string().into());
    let receipt = append_receipt(hub, event, Value::Bool(true)).await?;
    append_copy(
        hub,
        &receipt.event,
        &peer.committee,
        &peer.recipient,
        Some(peer.thread),
    )
    .await?;
    Ok(receipt)
}

fn id_conflict() -> ApiFailure {
    ApiFailure::conflict("event id was already used outside this discussion")
}

async fn append_receipt(
    hub: &ServerHub,
    mut event: NewEvent,
    marker: Value,
) -> Result<Appended, ApiFailure> {
    let author = event.from.clone();
    let kind = event.kind.clone();
    let thread = event.thread;
    event.to.clear();
    let receipt = hub
        .append(event.with_meta(meta::CHAIR_DISCUSSION, marker))
        .await?;
    if receipt.duplicate
        && (receipt.event.from != author
            || receipt.event.kind != kind
            || receipt.event.thread != thread
            || !receipt.event.is_chair_discussion())
    {
        return Err(id_conflict());
    }
    Ok(receipt)
}

async fn append_copy(
    hub: &ServerHub,
    source: &Event,
    committee: &CommitteeId,
    recipient: &Address,
    thread: Option<Seq>,
) -> Result<Event, ApiFailure> {
    let origin = Origin {
        locator: Locator::at(
            hub.senate_path(),
            source.committee.clone(),
            source.from.clone(),
        ),
        thread: source.thread.unwrap_or(source.seq),
    };
    let mut copy = NewEvent::new(
        committee.clone(),
        source.kind.clone(),
        Address::Committee,
        &source.body,
    )
    .with_id(copy_id(source))
    .on_behalf_of(source.from.clone())
    .to(recipient.clone())
    .with_meta(meta::CHAIR_DISCUSSION, Value::Bool(true))
    .with_meta(meta::ORIGIN, origin.value());
    copy.thread = thread;
    if let Some(sent) = Handoff::of(source) {
        // The mark names what it was sent under, so a delivery finished late
        // never rests on something newer. The receiving writer checks its
        // side. A copy already delivered stays as it is.
        if let HandoffBasis::Secretary {
            secretary,
            sending: Some(sending),
            ..
        } = &sent.basis
            && hub.joint_event(committee, &copy.id).await?.is_none()
            && hub
                .chair(&source.committee)
                .await?
                .secretary(secretary)
                .is_none_or(|a| &a.id != sending)
        {
            return Err(ApiFailure::conflict(format!(
                "{secretary} no longer covers {}, so this request was not delivered",
                source.committee
            )));
        }
        copy = copy.with_meta(meta::HANDOFF, sent.delivered(source).value());
    }
    // Only discussion content crosses. In particular a client's metadata
    // never becomes a control field on an event written by the committee.
    copy.refs.clone_from(&source.refs);
    let appended = hub.append(copy).await?;
    let event = appended.event;
    if appended.duplicate
        && (event.from != Address::Committee
            || event.kind != source.kind
            || event.thread != thread
            || event.to.as_slice() != std::slice::from_ref(recipient)
            || event.on_behalf_of.as_ref() != Some(&source.from)
            || !event.is_chair_discussion()
            || !Origin::of(&event).is_some_and(|recorded| {
                recorded.locator.committee() == Some(&source.committee)
                    && recorded.locator.address() == &source.from
                    && recorded.thread == origin.thread
            }))
    {
        return Err(id_conflict());
    }
    Ok(event)
}
