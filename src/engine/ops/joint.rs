//! A joint committee's mandate at append time: an agent's message for a
//! seat in another committee the mandate covers is delivered there by the
//! server, with the mandate's authority and nothing the agent supplied.
//! Requests go this way only while appointed authority is off.

use crate::{
    Address, Appended, CommitteeId, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind,
    Locator, NewEvent, Origin, joint::JointParticipants, meta,
};
use chrono::Utc;
use serde_json::json;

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

/// Whether `root` was sent under a mandate and has not arrived. The mandate
/// decides again on what is left of such a delivery.
pub(crate) async fn is_pending(hub: &ServerHub, root: &Event) -> Result<bool, ApiFailure> {
    if !root.meta.contains_key(meta::JOINT_RECIPIENT) {
        return Ok(false);
    }
    let intended = crate::locator::intended(root);
    let Some(target) = intended.as_ref().and_then(Locator::committee) else {
        return Ok(false);
    };
    let copy = hub.joint_event(target, &copy_id(root)).await?;
    Ok(!copy.is_some_and(|copy| delivers(&copy, root)))
}

/// Whether `copy` is what the server delivered of `root`.
fn delivers(copy: &Event, root: &Event) -> bool {
    copy.from == Address::Speaker
        && copy.meta.get(meta::JOINT) == root.meta.get(meta::JOINT)
        && copy.to.len() == 1
        && Some(&json!(copy.to[0])) == root.meta.get(meta::JOINT_RECIPIENT)
        && Origin::of(copy).is_some_and(|origin| {
            origin.thread == root.seq
                && origin.locator.committee() == Some(&root.committee)
                && origin.locator.address() == &root.from
        })
}

/// Look up a previous receipt before selecting a mandate. A retry cannot
/// acquire a new mandate, change the recipient, or deliver a revoked request.
async fn existing_receipt(
    hub: &ServerHub,
    event: &NewEvent,
    target: &CommitteeId,
) -> Result<Option<(Event, bool)>, ApiFailure> {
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
    let copy = hub.joint_event(target, &copy_id(&root)).await?;
    if copy.as_ref().is_some_and(|copy| !delivers(copy, &root)) {
        return Err(conflict(hub));
    }
    Ok(Some((root, copy.is_some())))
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
    let mandates = hub.open_joints().await?;
    if !mandates.any {
        return Ok(None);
    }
    let previous = match existing_receipt(hub, event, target).await? {
        Some((root, true)) => {
            return Ok(Some(Appended {
                event: root,
                duplicate: true,
            }));
        }
        // While appointed authority is on, the receiving chair decides on a
        // request ([`super::chair_discussion::request`]). A mandate no longer
        // authorizes one, nor the rest of an interrupted delivery.
        previous if event.kind == Kind::Request && hub.appointed_authority() => {
            return previous.map_or(Ok(None), |_| Err(conflict(hub)));
        }
        Some((root, false)) => Some(root),
        None => None,
    };
    let fallback = || {
        if previous.is_some() {
            Err(conflict(hub))
        } else {
            Ok(None)
        }
    };
    let now = Utc::now();
    let relevant: Vec<_> = mandates
        .open
        .iter()
        .filter(|j| {
            j.covers(&event.committee, target, &event.kind, now)
                && previous
                    .as_ref()
                    .is_none_or(|root| root.meta[meta::JOINT] == j.mandate.name.as_str())
        })
        .collect();
    if relevant.is_empty() {
        return fallback();
    }
    let is_chair = hub.chair(&event.committee).await?.chair.as_ref() == Some(agent);
    let is_member = is_chair
        || hub
            .committee_agents(&event.committee)
            .await?
            .contains(agent);
    let open_to_sender = relevant
        .into_iter()
        .filter(|j| {
            is_chair || (is_member && j.mandate.participants == JointParticipants::AllMembers)
        })
        .collect();
    let Some(joint) = hub
        .first_covering(open_to_sender, &event.committee, target, &event.kind)
        .await?
    else {
        return fallback();
    };
    let chair = match hub.is_chaired_from_above(target).await? {
        true => None,
        false => hub.chair(target).await?.chair,
    };
    let recipient = match address {
        Address::Chair => chair.map(Address::Senator),
        Address::Senator(s)
            if chair.as_ref() == Some(s) || hub.committee_agents(target).await?.contains(s) =>
        {
            Some(address.clone())
        }
        _ => None,
    };
    let Some(recipient) = recipient else {
        return fallback();
    };
    if !joint.covers(&event.committee, target, &event.kind, Utc::now()) {
        return fallback();
    }
    if previous
        .as_ref()
        .is_some_and(|root| root.meta[meta::JOINT_RECIPIENT] != json!(recipient))
    {
        return Err(conflict(hub));
    }
    let stamp = |e: NewEvent| {
        e.with_meta(meta::JOINT, json!(joint.mandate.name))
            .with_meta(meta::JOINT_AUTHORIZER, json!(joint.authorized_by))
    };
    let mut source = stamp(event.clone()).with_meta(meta::JOINT_RECIPIENT, json!(recipient));
    source.to.clear();
    let receipt = hub.append(source).await?;
    let root = &receipt.event;
    let conflict = || conflict(hub);
    if root.from != event.from
        || root.kind != event.kind
        || root.body != event.body
        || root.meta.get(meta::INTENDED) != event.meta.get(meta::INTENDED)
        || root.meta.get(meta::JOINT) != Some(&json!(joint.mandate.name))
    {
        return Err(conflict());
    }
    let pinned: Address = serde_json::from_value(
        root.meta
            .get(meta::JOINT_RECIPIENT)
            .cloned()
            .ok_or_else(conflict)?,
    )
    .map_err(|_| conflict())?;
    let origin = Origin {
        locator: Locator::at(hub.senate_path(), root.committee.clone(), root.from.clone()),
        thread: root.seq,
    };
    let mut copy = stamp(NewEvent::new(
        target.clone(),
        root.kind.clone(),
        Address::Speaker,
        &root.body,
    ))
    .with_id(copy_id(root))
    .to(pinned.clone())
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
    if delivery.duplicate
        && (delivery.event.from != Address::Speaker
            || delivery.event.to != [pinned]
            || Origin::of(&delivery.event) != Some(origin)
            || delivery.event.meta.get(meta::JOINT) != root.meta.get(meta::JOINT))
    {
        return Err(conflict());
    }
    Ok(Some(receipt))
}
