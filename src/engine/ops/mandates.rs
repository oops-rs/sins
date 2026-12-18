use super::{ApiFailure, Context, Person};
use crate::engine::hub::ServerHub;
use crate::{
    Address, CommitteeId, EventId, Kind, NewEvent,
    joint::{JointCommittee, JointDissolve, JointInfo, JointMandate},
};
use chrono::Utc;

fn person_at_desk(state: &Context, person: &Person) -> Result<(), ApiFailure> {
    let roster = state.hub.roster_now();
    if person.machine_local()
        && roster
            .principal(&person.0)
            .is_some_and(|p| p.kind.is_person())
        && roster
            .office()
            .and_then(|o| o.desk_owner().cloned())
            .is_some_and(|owner| {
                owner.name() == &person.0 || roster.owner_of(&owner) == Some(&person.0)
            })
    {
        Ok(())
    } else {
        Err(ApiFailure::forbidden(state.hub.locale().pick(
            "请由 Speaker 本人通过受信任的守护进程确认。",
            "The human Speaker must confirm through the trusted daemon.",
        )))
    }
}

async fn roll_up(hub: &ServerHub, joint: &JointCommittee, summary: Option<&str>) {
    let Some(body) = joint.roll_up(summary, hub.locale()) else {
        return;
    };
    let ended = joint
        .dissolved_at
        .map_or(0, |t| t.timestamp_millis().cast_unsigned());
    for committee in &joint.mandate.committees {
        let note = NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, &body).with_id(
            EventId::derived(
                ended,
                &format!("joint-dissolved:{}:{committee}", joint.mandate.name),
            ),
        );
        if let Err(error) = hub.append(note).await {
            tracing::warn!(%committee, joint = %joint.mandate.name, "joint roll-up note not recorded: {error}");
        }
    }
}

pub async fn list(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
) -> Result<Vec<JointInfo>, ApiFailure> {
    person.check(&state)?;
    let now = Utc::now();
    let mut visible = Vec::new();
    for joint in state.hub.joints().await? {
        let mut allowed = true;
        for c in &joint.mandate.committees {
            if !state
                .hub
                .can_access_committee(&person.0, c, caller.as_ref())
                .await?
            {
                allowed = false;
                break;
            }
        }
        if allowed {
            visible.push(joint.info(now));
        }
    }
    Ok(visible)
}
pub async fn open(
    state: Context,
    person: Person,
    mandate: JointMandate,
) -> Result<JointInfo, ApiFailure> {
    person.check(&state)?;
    person_at_desk(&state, &person)?;
    let hub = &state.hub;
    let _guard = hub.joint_gate.lock().await;
    let created_at = Utc::now();
    let expires_at = mandate
        .validate(created_at, hub.locale())
        .map_err(ApiFailure::bad_request)?;
    let (open, _) = hub.committees_by_archive().await?;
    if !mandate.committees.iter().all(|c| open.contains(c)) {
        return Err(ApiFailure::bad_request(hub.locale().pick(
            "只能指定已存在且未归档的委员会。",
            "Every named committee must exist and be open.",
        )));
    }
    for c in &mandate.committees {
        if hub.is_committee_private(c).await? {
            return Err(ApiFailure::forbidden(hub.locale().pick(
                "私密委员会不能参与联席委员会。",
                "Private committees cannot join a joint committee.",
            )));
        }
    }
    let joint = JointCommittee {
        mandate,
        authorized_by: Address::senior(&person.0),
        created_at,
        expires_at,
        dissolved_at: None,
    };
    if !hub.insert_joint(&joint).await? {
        return Err(ApiFailure::conflict(hub.locale().pick(
            "联席委员会名称已使用。",
            "Joint committee name is already in use.",
        )));
    }
    Ok(joint.info(Utc::now()))
}
pub async fn dissolve(
    state: Context,
    person: Person,
    name: CommitteeId,
    body: Option<JointDissolve>,
) -> Result<JointInfo, ApiFailure> {
    person.check(&state)?;
    person_at_desk(&state, &person)?;
    let hub = &state.hub;
    let summary = body.and_then(|b| b.summary);
    if summary
        .as_deref()
        .is_some_and(|s| s.chars().count() > crate::joint::SUMMARY_CHARS)
    {
        return Err(ApiFailure::bad_request(hub.locale().pick(
            "总结最多 2000 个字符。",
            "The summary is at most 2000 characters.",
        )));
    }
    let _guard = hub.joint_gate.lock().await;
    let mut joint = hub
        .joints()
        .await?
        .into_iter()
        .find(|j| j.mandate.name == name)
        .ok_or_else(|| {
            ApiFailure::not_found(
                hub.locale()
                    .pick("找不到联席委员会。", "Joint committee not found."),
            )
        })?;
    let newly = joint.dissolved_at.is_none();
    joint.dissolved_at.get_or_insert_with(Utc::now);
    hub.save_joint(&joint).await?;
    if newly {
        roll_up(hub, &joint, summary.as_deref()).await;
    }
    Ok(joint.info(Utc::now()))
}
