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
use crate::engine::hub::{ServerHub, secretary::wrote};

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

/// The server filed `event` in a discussion. Unlike
/// [`Event::is_chair_discussion`] this includes a participant's message whose
/// text calls the secretary, whom the server adds to its recipients. To
/// everybody else that is a message to the secretary like any other: it is
/// triaged, and it waits for an answer here. It also includes the reply of a
/// participant who is that secretary, signed as the office.
pub(crate) fn is_filed(event: &Event) -> bool {
    // Before the server reserved the marker, a sender could write it. An
    // intended message then went to the desk, a child's office, or a seat on
    // the committee it names.
    let calls = || {
        let signed = event.thread.is_some()
            && event.from == Address::Speaker
            && event.meta.contains_key(meta::ACTED_BY);
        (signed || event.from.as_senator().is_some())
            && event.to.iter().all(|to| to.as_senator().is_some())
            && crate::locator::intended(event)
                .is_some_and(|to| to.committee().is_some_and(|c| c != &event.committee))
            && match event.meta.get(meta::CHAIR_DISCUSSION) {
                Some(Value::String(_)) => event.thread.is_none(),
                Some(Value::Bool(true)) => event.thread.is_some(),
                _ => false,
            }
    };
    event.is_chair_discussion() || calls()
}

/// The seat a discussion's first event was put to: the chair, whoever a
/// request marked [`Handoff`] named.
pub(crate) fn pinned_chair(root: &Event) -> Option<Locator> {
    if !is_filed(root) {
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

/// What a participant's message carries to stay on its own committee, whatever
/// else it carries.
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
}

enum PeerThread {
    /// It asked: the root of its thread there.
    Asked(Seq),
    /// It was asked by this root, whose copy is its thread.
    CopyOf(Box<Event>),
}

impl ReplyPeer {
    /// The thread there. A first message that never arrived is delivered now.
    async fn thread(&self, hub: &ServerHub) -> Result<Seq, ApiFailure> {
        Ok(match &self.thread {
            PeerThread::Asked(root) => *root,
            // Its copy has a known ID, which finds it and finishes a delivery
            // that was interrupted. The store indexes IDs within a committee.
            PeerThread::CopyOf(root) => {
                append_copy(hub, root, &self.committee, &self.recipient, None)
                    .await?
                    .seq
            }
        })
    }
}

/// Who takes part besides `who`. `None` when `who` does not take part, or when
/// the root does not say where the other side is.
fn peer_of(root: Event, who: &Address) -> Option<ReplyPeer> {
    if &root.from == who {
        let pinned = pinned_chair(&root)?;
        return Some(ReplyPeer {
            committee: pinned.committee()?.clone(),
            recipient: pinned.address().clone(),
            thread: PeerThread::CopyOf(Box::new(root)),
        });
    }
    if root.from != Address::Committee || root.to.as_slice() != std::slice::from_ref(who) {
        return None;
    }
    let origin = Origin::of(&root)?;
    Some(ReplyPeer {
        committee: origin.locator.committee()?.clone(),
        recipient: origin.locator.address().clone(),
        thread: PeerThread::Asked(origin.thread),
    })
}

/// The other side of the discussion in `thread`, when `speaker` takes part.
async fn peer(
    hub: &ServerHub,
    committee: &CommitteeId,
    thread: Seq,
    speaker: &Address,
) -> Result<Option<ReplyPeer>, ApiFailure> {
    let Some(root) = hub
        .get(committee, thread)
        .await?
        .filter(|r| r.thread.is_none() && is_filed(r))
    else {
        return Ok(None);
    };
    // Versions up to 0.8.1 stored a first message that calls the secretary, but
    // never delivered it. Its thread went on as a local one. Only a repeat of
    // the message itself delivers it.
    let calls = root.from != Address::Committee && !root.to.is_empty();
    let id = copy_id(&root);
    let Some(peer) = peer_of(root, speaker) else {
        return Ok(None);
    };
    if calls && hub.get_by_id(&peer.committee, &id).await?.is_none() {
        return Ok(None);
    }
    Ok(Some(peer))
}

/// Whom `event` speaks for. The append took `on_behalf_of` only from a
/// registered secretary.
fn speaker(event: &NewEvent) -> &Address {
    event.on_behalf_of.as_ref().unwrap_or(&event.from)
}

/// Where a copy of `event` goes. `None` leaves it on its own committee: a
/// numbered thread can be read and written by others, but only the two
/// participants talk to the other committee. Of theirs, one with a key of
/// [`LOCAL_KEYS`] is not for it, nor is any other kind: a status, a decision, or
/// a request, with which a chair gives work to its own committee.
///
/// Any other question, note or answer of a participant is delivered or refused.
/// Stored here alone, it would look delivered to its author. Nothing is written
/// before that is decided, and the refusals do not depend on what became of the
/// other committee.
pub(crate) async fn reply_peer(
    hub: &ServerHub,
    event: &NewEvent,
) -> Result<Option<ReplyPeer>, ApiFailure> {
    let Some(thread) = event.thread else {
        return Ok(None);
    };
    if !matches!(event.kind, Kind::Question | Kind::Note | Kind::Answer)
        || LOCAL_KEYS.iter().any(|key| event.meta.contains_key(*key))
    {
        return Ok(None);
    }
    let Some(peer) = peer(hub, &event.committee, thread, speaker(event)).await? else {
        return Ok(None);
    };
    let refusal = refusal(hub, event, thread).await?;
    // Earlier versions stored here what is refused now. A retry gets its first
    // answer, and other content under a stored ID is a conflict: the ordinary
    // append decides both.
    if let Some(stored) = hub.get_by_id(&event.committee, &event.id).await?
        && (refusal.is_some() || !is_filed(&stored))
    {
        return Ok(None);
    }
    refusal.map_or(Ok(Some(peer)), Err)
}

/// Why a participant's reply in `thread` cannot be delivered.
async fn refusal(
    hub: &ServerHub,
    event: &NewEvent,
    thread: Seq,
) -> Result<Option<ApiFailure>, ApiFailure> {
    if let Some(participant) = &event.on_behalf_of {
        return Ok(Some(ApiFailure::forbidden(format!(
            "{participant} takes part in this discussion with another committee and has to answer itself: nothing was stored"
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
    let thread = peer.thread(hub).await?;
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

/// The committee that `stored`, a participant's message, is copied to.
pub(crate) fn other_side(stored: &Event) -> Option<CommitteeId> {
    is_filed(stored)
        .then(|| crate::locator::intended(stored)?.committee().cloned())
        .flatten()
}

/// Deliver what `command` stored as `stored`, if it has not arrived: to the
/// seat it was put to then. The caller has checked that the two committees may
/// talk.
pub(crate) async fn finish(
    hub: &ServerHub,
    command: &NewEvent,
    stored: &Event,
) -> Result<(), ApiFailure> {
    let Some(thread) = stored.thread else {
        let pinned = pinned_chair(stored).ok_or_else(id_conflict)?;
        let target = pinned.committee().ok_or_else(id_conflict)?;
        append_copy(hub, stored, target, pinned.address(), None).await?;
        return Ok(());
    };
    // The office may have signed what is stored: ask who sent it.
    if let Some(peer) = peer(hub, &stored.committee, thread, speaker(command)).await? {
        let thread = Some(peer.thread(hub).await?);
        append_copy(hub, stored, &peer.committee, &peer.recipient, thread).await?;
    }
    Ok(())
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
        && (!wrote(&author, &receipt.event)
            || receipt.event.kind != kind
            || receipt.event.thread != thread
            || !is_filed(&receipt.event))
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
