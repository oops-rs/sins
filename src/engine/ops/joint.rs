//! A joint committee's mandate at append time: an agent's message for a
//! seat in another committee the mandate covers is delivered there by the
//! server, with the mandate's authority and nothing the agent supplied.
//! Requests go this way only while appointed authority is off.

use crate::{
    Address, Appended, CommitteeId, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind,
    Locator, NewEvent, Origin, SenatorName,
    joint::{JointCommittee, JointParticipants},
    meta,
};
use chrono::Utc;
use serde::Deserialize as _;
use serde_json::{Value, json};

use super::ApiFailure;
use crate::engine::hub::ServerHub;

fn copy_id(root: &Event) -> EventId {
    EventId::derived(
        root.ts.timestamp_millis().cast_unsigned(),
        &format!("joint:{}:{}", root.committee, root.id),
    )
}

fn conflict(hub: &ServerHub) -> ApiFailure {
    ApiFailure::conflict(hub.locale().pick(
        "事件 ID 已用于其他消息，或未完成的投递已失去授权。",
        "Event ID belongs to another message or its pending delivery is no longer authorized.",
    ))
}

/// Whether `copy` is what the server delivered of `root`.
fn delivers(copy: &Event, root: &Event) -> bool {
    copy.from == Address::Speaker
        && copy.meta.get(meta::JOINT) == root.meta.get(meta::JOINT)
        // Up to 0.9.1 the copy called the secretary too.
        && pinned(root).is_some_and(|to| copy.to.first() == Some(&to))
        && Origin::of(copy).is_some_and(|origin| {
            origin.thread == root.seq
                && origin.locator.committee() == Some(&root.committee)
                && origin.locator.address() == &root.from
        })
}

/// The committee that `root` was sent to under a mandate.
pub(crate) fn other_side(root: &Event) -> Option<CommitteeId> {
    if !root.meta.contains_key(meta::JOINT_RECIPIENT) {
        return None;
    }
    crate::locator::intended(root)?.committee().cloned()
}

/// Deliver `root` to `target`, unless it has arrived: to whom it was meant for when
/// it was sent, and only if its mandate allows that still.
pub(crate) async fn finish(
    hub: &ServerHub,
    root: &Event,
    target: &CommitteeId,
) -> Result<(), ApiFailure> {
    let _guard = hub.joint_gate.lock().await;
    finish_in_turn(hub, root, target).await
}

/// The caller holds the gate.
async fn finish_in_turn(
    hub: &ServerHub,
    root: &Event,
    target: &CommitteeId,
) -> Result<(), ApiFailure> {
    let conflict = || conflict(hub);
    if let Some(copy) = hub.joint_event(target, &copy_id(root)).await? {
        return delivers(&copy, root).then_some(()).ok_or_else(conflict);
    }
    // While appointed authority is on, the receiving chair decides on a request.
    // A mandate no longer authorizes the rest of an interrupted delivery.
    if root.kind == Kind::Request && hub.appointed_authority() {
        return Err(conflict());
    }
    let agent = root.from.as_senator().ok_or_else(conflict)?;
    let way = Way {
        from: &root.committee,
        agent,
        to: target,
        kind: &root.kind,
    };
    let joint = mandate_for(hub, way, root.meta.get(meta::JOINT)).await?;
    let joint = joint.ok_or_else(conflict)?;
    let recipient = pinned(root).ok_or_else(conflict)?;
    if seat_on(hub, target, &recipient).await? != Some(recipient) {
        return Err(conflict());
    }
    deliver(hub, root, target, &joint).await
}

/// Whom `root` was meant for when it was sent.
fn pinned(root: &Event) -> Option<Address> {
    Address::deserialize(root.meta.get(meta::JOINT_RECIPIENT)?).ok()
}

/// The stored root of a command from before each had a receipt. It cannot get
/// another mandate or go to somebody else.
async fn existing_root(hub: &ServerHub, event: &NewEvent) -> Result<Option<Event>, ApiFailure> {
    let Some(root) = hub.joint_event(&event.committee, &event.id).await? else {
        return Ok(None);
    };
    if !root.meta.contains_key(meta::JOINT) {
        return Ok(None);
    }
    crate::engine::hub::AppendReceipt::check_replay(hub, &root).await?;
    if root.from != event.from
        || root.kind != event.kind
        || root.body != event.body
        || root.refs != event.refs
        || root.meta.get(meta::INTENDED) != event.meta.get(meta::INTENDED)
        || root.meta.get(meta::VERIFIED_ORIGIN) != event.meta.get(meta::VERIFIED_ORIGIN)
    {
        return Err(conflict(hub));
    }
    Ok(Some(root))
}

/// Who writes what from one committee to another.
#[derive(Clone, Copy)]
struct Way<'a> {
    from: &'a CommitteeId,
    agent: &'a SenatorName,
    to: &'a CommitteeId,
    kind: &'a Kind,
}

/// The mandate that allows this now: the first one, or only the one `named`.
async fn mandate_for(
    hub: &ServerHub,
    way: Way<'_>,
    named: Option<&Value>,
) -> Result<Option<JointCommittee>, ApiFailure> {
    let Way {
        from,
        agent,
        to,
        kind,
    } = way;
    let mandates = hub.open_joints().await?;
    let now = Utc::now();
    let is_named = |j: &JointCommittee| named.is_none_or(|name| name == j.mandate.name.as_str());
    let relevant = |j: &&JointCommittee| j.covers(from, to, kind, now) && is_named(j);
    let relevant: Vec<_> = mandates.open.iter().filter(relevant).collect();
    if relevant.is_empty() {
        return Ok(None);
    }
    let is_chair = hub.chair(from).await?.chair.as_ref() == Some(agent);
    let is_member = is_chair || hub.committee_agents(from).await?.contains(agent);
    let open_to_sender = relevant
        .into_iter()
        .filter(|j| {
            is_chair || (is_member && j.mandate.participants == JointParticipants::AllMembers)
        })
        .collect();
    Ok(hub.first_covering(open_to_sender, from, to, kind).await?)
}

/// The seat on `target` that `address` stands for, if there is one.
async fn seat_on(
    hub: &ServerHub,
    target: &CommitteeId,
    address: &Address,
) -> Result<Option<Address>, ApiFailure> {
    let chair = match hub.is_chaired_from_above(target).await? {
        true => None,
        false => hub.chair(target).await?.chair,
    };
    Ok(match address {
        Address::Chair => chair.map(Address::Senator),
        Address::Senator(s)
            if chair.as_ref() == Some(s) || hub.committee_agents(target).await?.contains(s) =>
        {
            Some(address.clone())
        }
        _ => None,
    })
}

/// Serialize eligibility and both appends with mandate changes. Only message content
/// is copied. Control metadata supplied by an agent never gains office authority.
pub(crate) async fn route(
    hub: &ServerHub,
    event: &NewEvent,
    target: &CommitteeId,
    address: &Address,
) -> Result<Option<Appended>, ApiFailure> {
    let Some(agent) = event.from.as_senator() else {
        return Ok(None);
    };
    if event.thread.is_some()
        || event.on_behalf_of.is_some()
        || !matches!(event.kind, Kind::Question | Kind::Note | Kind::Request)
        || !event
            .meta
            .keys()
            .all(|k| k == meta::INTENDED || k == meta::VERIFIED_ORIGIN)
    {
        return Ok(None);
    }
    if !hub.roster_now().is_agent(agent) {
        return Ok(None);
    }
    let _guard = hub.joint_gate.lock().await;
    if !hub.open_joints().await?.any {
        return Ok(None);
    }
    if let Some(root) = existing_root(hub, event).await? {
        finish_in_turn(hub, &root, target).await?;
        return Ok(Some(Appended {
            event: root,
            duplicate: true,
        }));
    }
    // While appointed authority is on, the receiving chair decides on a
    // request ([`super::chair_discussion::request`]).
    if event.kind == Kind::Request && hub.appointed_authority() {
        return Ok(None);
    }
    let way = Way {
        from: &event.committee,
        agent,
        to: target,
        kind: &event.kind,
    };
    let Some(joint) = mandate_for(hub, way, None).await? else {
        return Ok(None);
    };
    let Some(recipient) = seat_on(hub, target, address).await? else {
        return Ok(None);
    };
    if !joint.covers(&event.committee, target, &event.kind, Utc::now()) {
        return Ok(None);
    }
    let mut source =
        stamped(event.clone(), &joint).with_meta(meta::JOINT_RECIPIENT, json!(recipient));
    source.to.clear();
    let receipt = hub.append(source).await?;
    let root = &receipt.event;
    if root.from != event.from
        || root.kind != event.kind
        || root.body != event.body
        || root.meta.get(meta::INTENDED) != event.meta.get(meta::INTENDED)
        || root.meta.get(meta::JOINT) != Some(&json!(joint.mandate.name))
    {
        return Err(conflict(hub));
    }
    deliver(hub, root, target, &joint).await?;
    Ok(Some(receipt))
}

fn stamped(event: NewEvent, joint: &JointCommittee) -> NewEvent {
    event
        .with_meta(meta::JOINT, json!(joint.mandate.name))
        .with_meta(meta::JOINT_AUTHORIZER, json!(joint.authorized_by))
}

/// Write the copy of `root` for the one it is meant for.
async fn deliver(
    hub: &ServerHub,
    root: &Event,
    target: &CommitteeId,
    joint: &JointCommittee,
) -> Result<(), ApiFailure> {
    let conflict = || conflict(hub);
    let recipient = pinned(root).ok_or_else(conflict)?;
    let origin = Origin {
        locator: Locator::at(hub.senate_path(), root.committee.clone(), root.from.clone()),
        thread: root.seq,
    };
    let copy = NewEvent::new(
        target.clone(),
        root.kind.clone(),
        Address::Speaker,
        &root.body,
    );
    let mut copy = stamped(copy, joint)
        .with_id(copy_id(root))
        .to(recipient)
        .with_meta(meta::ORIGIN, origin.value());
    copy.refs.clone_from(&root.refs);
    if root.kind == Kind::Request {
        let person = joint
            .authorized_by
            .as_senator()
            .ok_or_else(conflict)?
            .name()
            .clone();
        copy = copy.with_meta(
            meta::EXECUTION_AUTH,
            ExecutionAuthPayload {
                authorized_by: person,
                mode: ExecutionAuthMode::Joint {
                    name: joint.mandate.name.clone(),
                },
                note: None,
                target_event_id: None,
            }
            .value(),
        );
    }
    let delivery = hub.append(copy).await?;
    if delivery.duplicate && !delivers(&delivery.event, root) {
        return Err(conflict());
    }
    Ok(())
}
