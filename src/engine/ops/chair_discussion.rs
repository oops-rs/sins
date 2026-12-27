//! A direct discussion has one root in each committee. The first receipt
//! pins the chair. Recreating the copy from a stored receipt gives it the
//! same id even after a timeout, a server restart, or a change of chair.
//!
//! What one of the two participants says there is copied to the other
//! committee or refused ([`reply_peer`]).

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
        && other_key(event, meta::INTENDED).is_none()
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

/// What a participant's message in a discussion carries to stay on its own
/// committee, whatever else it carries. It is stored there like any other
/// message, and nothing of it reaches the other side. A [`meta::INTENDED`] that
/// names a seat of another committee does not move it there: a person's stays in
/// the thread ([`is_local_notice`]), an agent's is put to the Speaker's desk on
/// its own committee.
///
/// A machine writes the first three in the name of the seat it runs: that a
/// message is stuck there or got through, and that a terminal waits for an
/// approval. They describe that machine, whose owner may be nobody the other
/// committee knows.
///
/// The last two act on this very thread and could go nowhere else: a batch plan
/// is revoked in the thread that holds it, and a seat takes over the thread in
/// which it is named.
const LOCAL_KEYS: [&str; 5] = [
    meta::DELIVERY_CHECK,
    meta::HOSTED_APPROVAL,
    meta::APPROVAL_WAIT,
    meta::BATCH_PLAN_REVOKE,
    meta::HANDED_TO,
];

/// The other side of a discussion, as the root stored on this committee
/// names it.
pub(crate) struct ReplyPeer {
    pub(crate) committee: CommitteeId,
    recipient: Address,
    thread: PeerThread,
    /// Who takes part on this side.
    who: Address,
}

enum PeerThread {
    /// It asked: the root of its thread there.
    Asked(Seq),
    /// It was asked by this root, whose copy is its thread.
    CopyOf(Box<Event>),
}

/// Who takes part besides `who`. `None` when `who` does not take part, or when
/// the root does not say where the other side is.
fn peer_of(root: &Event, who: &Address) -> Option<ReplyPeer> {
    if &root.from == who {
        let pinned = pinned_chair(root)?;
        return Some(ReplyPeer {
            committee: pinned.committee()?.clone(),
            recipient: pinned.address().clone(),
            thread: PeerThread::CopyOf(Box::new(root.clone())),
            who: who.clone(),
        });
    }
    if root.from != Address::Committee || root.to.as_slice() != std::slice::from_ref(who) {
        return None;
    }
    let origin = Origin::of(root)?;
    Some(ReplyPeer {
        committee: origin.locator.committee()?.clone(),
        recipient: origin.locator.address().clone(),
        thread: PeerThread::Asked(origin.thread),
        who: who.clone(),
    })
}

/// The other side of the discussion that `event` is written in, when somebody
/// who takes part writes it or it is written on behalf of one.
async fn peer(hub: &ServerHub, event: &NewEvent) -> Result<Option<ReplyPeer>, ApiFailure> {
    let Some(thread) = event.thread else {
        return Ok(None);
    };
    let root = hub.get(&event.committee, thread).await?;
    let root = root.filter(|r| r.thread.is_none() && r.is_chair_discussion());
    Ok(root.and_then(|root| {
        // The append took `on_behalf_of` only from a registered secretary.
        std::iter::once(&event.from)
            .chain(&event.on_behalf_of)
            .find_map(|who| peer_of(&root, who))
    }))
}

fn stays_local(event: &NewEvent) -> bool {
    LOCAL_KEYS.iter().any(|key| event.meta.contains_key(*key))
}

/// Whether `event` stays in its thread although it names a seat elsewhere: a
/// participant's message in a discussion with one of [`LOCAL_KEYS`].
pub(crate) async fn is_local_notice(hub: &ServerHub, event: &NewEvent) -> Result<bool, ApiFailure> {
    Ok(stays_local(event) && peer(hub, event).await?.is_some())
}

/// Where a copy of `event` goes. `None` leaves it on its own committee: a
/// numbered thread can be read and written by others, but only the two
/// participants talk to the other committee. Of theirs, one with a key of
/// [`LOCAL_KEYS`] is not for it, nor is any other kind: a status, a decision, or
/// a request, with which a chair gives work to its own committee.
///
/// A question, note or answer that a participant writes, or that is written on
/// behalf of one, is otherwise delivered or refused.
/// Stored here alone, it would look delivered to its author. Nothing is written
/// before that is decided, and the refusals rest on this committee's log alone:
/// they do not depend on what became of the other one.
pub(crate) async fn reply_peer(
    hub: &ServerHub,
    event: &NewEvent,
) -> Result<Option<ReplyPeer>, ApiFailure> {
    let Some(thread) = event.thread else {
        return Ok(None);
    };
    if !matches!(event.kind, Kind::Question | Kind::Note | Kind::Answer) || stays_local(event) {
        return Ok(None);
    }
    let Some(peer) = peer(hub, event).await? else {
        return Ok(None);
    };
    let refusal = refusal(hub, event, thread, &peer.who).await?;
    // Earlier versions stored here what is refused now. A retry gets its first
    // answer, and other content under a stored ID is a conflict: the ordinary
    // append decides both.
    if let Some(stored) = hub.get_by_id(&event.committee, &event.id).await?
        && (refusal.is_some() || !stored.is_chair_discussion())
    {
        return Ok(None);
    }
    refusal.map_or(Ok(Some(peer)), Err)
}

/// Why a reply in `thread`, in which `who` takes part, cannot be delivered.
async fn refusal(
    hub: &ServerHub,
    event: &NewEvent,
    thread: Seq,
    who: &Address,
) -> Result<Option<ApiFailure>, ApiFailure> {
    if event.on_behalf_of.is_some() {
        let how = if &event.from == who {
            "in its own name"
        } else {
            "itself"
        };
        return Ok(Some(ApiFailure::forbidden(format!(
            "{who} takes part in this discussion with another committee and has to answer {how}: nothing was stored"
        ))));
    }
    if let Some(key) = other_key(event, meta::SEEN) {
        return Ok(Some(ApiFailure::bad_request(format!(
            "meta.{key} cannot go to the other committee of this discussion: nothing was stored. Reply without it"
        ))));
    }
    let Some(seen) = event.meta.get(meta::SEEN) else {
        return Ok(None);
    };
    // Both SQL backends store sequence numbers as signed 64-bit integers.
    let seen = seen.as_i64().and_then(|seen| u64::try_from(seen).ok());
    let read = match seen.map(Seq) {
        Some(seen) if seen == Seq::ZERO || seen == thread => true,
        Some(seen) if seen > thread => hub
            .get(&event.committee, seen)
            .await?
            .is_some_and(|read| read.thread == Some(thread)),
        _ => false,
    };
    Ok((!read).then(|| {
        ApiFailure::bad_request(format!(
            "meta.{} is no event of this thread: nothing was stored",
            meta::SEEN
        ))
    }))
}

/// A key of `event` other than `key` and the bridge's own.
fn other_key<'a>(event: &'a NewEvent, key: &str) -> Option<&'a String> {
    // The HTTP append guard restricts these keys to the verified local bridge.
    event.meta.keys().find(|candidate| {
        *candidate != key && !crate::engine::rules::BRIDGE_KEYS.contains(&candidate.as_str())
    })
}

/// Store a participant's reply here and its copy at `peer`. The caller has
/// checked that the two committees may talk.
pub(crate) async fn reply(
    hub: &ServerHub,
    event: NewEvent,
    peer: ReplyPeer,
) -> Result<Appended, ApiFailure> {
    let thread = match peer.thread {
        PeerThread::Asked(root) => root,
        // Its copy has a known ID, which finds it and finishes a delivery that
        // was interrupted. The store indexes IDs within a committee.
        PeerThread::CopyOf(root) => {
            append_copy(hub, &root, &peer.committee, &peer.recipient, None)
                .await?
                .seq
        }
    };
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
        Some(thread),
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
