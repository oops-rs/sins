use super::{ApiFailure, Context, Person, common::Path};
use crate::CommitteeId;
use crate::api::{
    CommitteeArchiveInfo, CommitteeSeatInfo, CommitteeSeatPolicyInfo, CommitteeSeatStatus,
    CommitteeVisibilityInfo, ExternalBotSeatInfo, ExternalBotSeatsPage, SetCommitteeArchive,
    SetCommitteeSeat, SetCommitteeSeatPolicy, SetCommitteeVisibility, SetExternalBotSeat,
};
use crate::engine::actors::committee::VisibilitySeen;
use crate::{
    Address, CommitteeArchive, CommitteeSeatChange, CommitteeSeatPolicyChange, CommitteeVisibility,
    ExternalBotSeatChange, Name, SenatorKind, SenatorName,
};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct SeatQuery {
    pub(in crate::engine) senator: SenatorName,
}

impl Path {
    async fn human_access(
        self,
        state: &Context,
        person: &Person,
        caller: Option<&CommitteeId>,
        subject: &str,
    ) -> Result<CommitteeId, ApiFailure> {
        let committee = self.admit(state, person)?;
        if caller.is_some() {
            return Err(ApiFailure::forbidden(format!(
                "agents may not change a committee's {subject}"
            )));
        }
        if !state
            .hub
            .roster_now()
            .principal(&person.0)
            .is_some_and(|p| p.kind.is_person())
        {
            return Err(ApiFailure::forbidden(format!(
                "only a human principal may change a committee's {subject}"
            )));
        }
        state
            .require_committee_access(person, &committee, None)
            .await?;
        Ok(committee)
    }
}

#[cfg(feature = "host")]
macro_rules! host {
    ($name:ident => $handler:ident, $reply:ty $(, $arg:ident: $input:ty)?) => {
        pub async fn $name(
            state: Context,
            person: Person,
            caller: Option<CommitteeId>,
            path: Result<String, ApiFailure>,
            $( $arg: Result<$input, ApiFailure>,)?
        ) -> Result<$reply, ApiFailure> {
            $handler(&state, &person, caller.as_ref(), Path::Raw(path) $(, $arg)?).await
        }
    };
}

fn is_speaker_in_person(state: &Context, person: &Person) -> bool {
    state.hub.roster_now().office().is_some_and(|office| {
        office.kind == SenatorKind::Person && office.speaker.name().name() == &person.0
    })
}

#[cfg(feature = "host")]
host!(get_seat => read_seat, CommitteeSeatStatus, params: SeatQuery);

pub(in crate::engine) async fn read_seat(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
    params: Result<SeatQuery, ApiFailure>,
) -> Result<CommitteeSeatStatus, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    let senator = state.hub.primary_name(&params?.senator, &committee).await?;
    let unseated = state
        .hub
        .is_explicitly_unseated(&committee, &senator)
        .await?;
    Ok(CommitteeSeatStatus { unseated })
}
#[cfg(feature = "host")]
host!(put_seat => change_seat, CommitteeSeatInfo, body: SetCommitteeSeat);

pub(in crate::engine) async fn change_seat(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
    body: Result<SetCommitteeSeat, ApiFailure>,
) -> Result<CommitteeSeatInfo, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    let mut request = body?;
    let action = request.action;
    let mut senator = state.hub.primary_name(&request.senator, &committee).await?;
    let roster = state.hub.roster_now();
    // An unseat by alias releases that alias on the first call. If the client
    // retries with the same `id` and alias name, recover the primary senator
    // from the already-recorded event so idempotent replay still succeeds.
    if !roster.is_agent(&senator)
        && action == crate::CommitteeSeatAction::Unseat
        && let Some(existing) = state.hub.get_by_id(&committee, &request.id).await?
        && let Some(recorded) = CommitteeSeatChange::of(&existing)
        && recorded.action == action
    {
        senator = recorded.senator;
    }
    if !roster.is_agent(&senator) {
        return Err(ApiFailure::bad_request(format!(
            "{} must name an agent of this Senate",
            Address::senator(&senator)
        )));
    }
    let owns = roster.owner_of(&senator) == Some(&person.0);
    // The office's grant counts, and is rechecked at the writer, only when
    // the person does not own the agent.
    let office = !owns
        && request.acted_by.as_ref().is_some_and(|agent| {
            state.hub.built_in() != Some(agent)
                && crate::engine::authority::office(&roster, &person.0, agent)
        });
    let may_unseat_as_admin = action == crate::CommitteeSeatAction::Unseat
        && caller.is_none()
        && state
            .hub
            .may_govern_committee(&person.0, &committee)
            .await?;
    if !(owns || office || may_unseat_as_admin) {
        return Err(ApiFailure::forbidden(format!(
            "{} may change the committee seat of {} only as its owner, a committee/Senate owner, or for the Speaker's office",
            person.0,
            Address::senator(&senator)
        )));
    }
    let change = CommitteeSeatChange {
        senator,
        action,
        by: person.0.clone(),
    };
    // Bind only the effective options. Keep the original lookup name so
    // an unrelated, unknown alias cannot replay a released alias's ID.
    let join = action == crate::CommitteeSeatAction::Join;
    request.acted_by = request.acted_by.filter(|_| office);
    request.keep_alias &= !join;
    request.duty = request
        .duty
        .as_deref()
        .filter(|_| owns && join)
        .map(crate::normalize_duty)
        .filter(|duty| !duty.is_empty());
    let _seat = if join
        && state
            .hub
            .new_seat_request(&committee, &change, &request)
            .await?
    {
        crate::engine::ops::seat_duty::check_seat(
            state,
            person,
            caller,
            &committee,
            &change.senator,
            request.duty.as_deref(),
        )
        .await?
    } else {
        None
    };
    Ok(state
        .hub
        .set_seat_request(&committee, change, request)
        .await?)
}
#[cfg(feature = "host")]
host!(get_seat_policy => read_seat_policy, CommitteeSeatPolicyInfo);

pub(in crate::engine) async fn read_seat_policy(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
) -> Result<CommitteeSeatPolicyInfo, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    let mut info = state.hub.committee_seat_policy(&committee).await?;
    let roster = state.hub.roster_now();
    info.workspace_identity = Some(crate::api::WorkspaceIdentity {
        senate: state.hub.senate_name().clone(),
        display_name: roster
            .principal(&person.0)
            .and_then(|p| p.workspace_display_name())
            .map(str::to_owned),
        person: person.0.clone(),
    });
    Ok(info)
}
#[cfg(feature = "host")]
host!(put_seat_policy => change_seat_policy, CommitteeSeatPolicyInfo, body: SetCommitteeSeatPolicy);

pub(in crate::engine) async fn change_seat_policy(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
    body: Result<SetCommitteeSeatPolicy, ApiFailure>,
) -> Result<CommitteeSeatPolicyInfo, ApiFailure> {
    let committee = path
        .human_access(state, person, caller, "seat policy")
        .await?;
    if !state
        .hub
        .may_govern_committee(&person.0, &committee)
        .await?
    {
        return Err(ApiFailure::forbidden(format!(
            "only a Senate owner (or Speaker in person) or a committee owner may change the seat policy of `{committee}`; {} is not",
            person.0
        )));
    }
    let SetCommitteeSeatPolicy { policy, id } = body?;
    let change = CommitteeSeatPolicyChange {
        policy,
        by: person.0.clone(),
    };
    Ok(state
        .hub
        .set_committee_seat_policy(&committee, change, id)
        .await?)
}
#[cfg(feature = "host")]
host!(get_bot_seats => read_bot_seats, ExternalBotSeatsPage);

pub(in crate::engine) async fn read_bot_seats(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
) -> Result<ExternalBotSeatsPage, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    let fold = state.hub.external_bot_seats(&committee).await?;
    Ok(ExternalBotSeatsPage {
        committee,
        seats: fold.seats().cloned().collect(),
    })
}
#[cfg(feature = "host")]
host!(put_bot_seat => change_bot_seat, ExternalBotSeatInfo, body: SetExternalBotSeat);

pub(in crate::engine) async fn change_bot_seat(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
    body: Result<SetExternalBotSeat, ApiFailure>,
) -> Result<ExternalBotSeatInfo, ApiFailure> {
    let committee = path
        .human_access(state, person, caller, "external bot seats")
        .await?;
    let SetExternalBotSeat { change, id } = body?;
    let change = match change {
        ExternalBotSeatChange::Register(mut seat) => {
            seat.registered_by = person.0.clone();
            ExternalBotSeatChange::Register(seat)
        }
        ExternalBotSeatChange::Unseat {
            platform, bot_id, ..
        } => ExternalBotSeatChange::Unseat {
            platform,
            bot_id,
            by: person.0.clone(),
        },
    };
    Ok(state
        .hub
        .set_external_bot_seat(&committee, change, id)
        .await?)
}
#[cfg(feature = "host")]
pub async fn put_archive(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<SetCommitteeArchive, ApiFailure>,
) -> Result<CommitteeArchiveInfo, ApiFailure> {
    change_archive(&state, &person, Path::Raw(path), body).await
}

pub(in crate::engine) async fn change_archive(
    state: &Context,
    person: &Person,
    path: Path,
    body: Result<SetCommitteeArchive, ApiFailure>,
) -> Result<CommitteeArchiveInfo, ApiFailure> {
    let committee = path.admit(state, person)?;
    let SetCommitteeArchive { archived, id } = body?;
    let speaker_in_person = is_speaker_in_person(state, person);
    if !speaker_in_person {
        return Err(ApiFailure::forbidden(format!(
            "only the Speaker in person archives or unarchives a committee; {} is not",
            person.0
        )));
    }
    let known = state.hub.committees_by_archive().await?;
    if !known.0.contains(&committee) && !known.1.contains(&committee) {
        return Err(ApiFailure::bad_request(format!(
            "unknown committee {committee}"
        )));
    }
    let change = CommitteeArchive {
        archived,
        by: person.0.clone(),
    };
    Ok(state
        .hub
        .set_committee_archive(&committee, change, id)
        .await?)
}
#[cfg(feature = "host")]
host!(get_visibility => read_visibility, CommitteeVisibilityInfo);

pub(in crate::engine) async fn read_visibility(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
) -> Result<CommitteeVisibilityInfo, ApiFailure> {
    let committee = path.admit(state, person)?;
    if !state.hub.committee_exists(&committee).await? {
        return Err(ApiFailure::not_found(format!(
            "unknown committee {committee}"
        )));
    }
    let info = state.hub.committee_visibility(&committee).await?;
    if info.private {
        if let Some(src) = caller
            && src != &committee
        {
            return Err(ApiFailure::not_found(format!(
                "unknown committee {committee}"
            )));
        }
        let is_member = info.members.contains(&person.0) || info.owner.as_ref() == Some(&person.0);
        let is_speaker = caller.is_none() && is_speaker_in_person(state, person);
        if !is_member && !is_speaker {
            return Err(ApiFailure::not_found(format!(
                "unknown committee {committee}"
            )));
        }
    } else {
        state.require_read_committee(person, &committee)?;
    }
    Ok(info)
}
#[cfg(feature = "host")]
host!(put_visibility => change_visibility, CommitteeVisibilityInfo, body: SetCommitteeVisibility);

pub(in crate::engine) async fn change_visibility(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
    body: Result<SetCommitteeVisibility, ApiFailure>,
) -> Result<CommitteeVisibilityInfo, ApiFailure> {
    let committee = path.admit(state, person)?;
    let SetCommitteeVisibility {
        private,
        members,
        id,
    } = body?;
    if caller.is_some() {
        return Err(ApiFailure::forbidden(
            "agents may not change committee visibility",
        ));
    }
    let roster = state.hub.roster_now();
    let is_human = roster
        .principal(&person.0)
        .is_some_and(|p| p.kind.is_person());
    if !is_human {
        return Err(ApiFailure::forbidden(format!(
            "only a person may change committee visibility; {} is not",
            person.0
        )));
    }
    let speaker_in_person = is_speaker_in_person(state, person);
    let exists = state.hub.committee_exists(&committee).await?;
    let current = state.hub.committee_visibility(&committee).await?;
    let seen = VisibilitySeen {
        exists,
        changed_at: current.seq,
    };

    if let Some(ref list) = members {
        for member in list {
            if !roster.principal(member).is_some_and(|p| p.kind.is_person()) {
                return Err(ApiFailure::bad_request(format!(
                    "unknown person in private committee members: {member}"
                )));
            }
        }
    }

    let change = if !exists || !current.private {
        if !private {
            if !exists {
                return Err(ApiFailure::not_found(format!(
                    "unknown committee {committee}"
                )));
            }
            state.require_read_committee(person, &committee)?;
            return Ok(state
                .hub
                .check_public_visibility(&committee, person.0.clone(), id)
                .await?);
        }
        if exists && !speaker_in_person {
            return Err(ApiFailure::forbidden(format!(
                "only the Speaker in person may make an existing public committee private; {} is not",
                person.0
            )));
        }
        if !exists {
            state.require_read_committee(person, &committee)?;
        }
        private_visibility(person, person.0.clone(), members.unwrap_or_default())
    } else {
        let is_owner = current.owner.as_ref() == Some(&person.0);
        if !is_owner && !speaker_in_person {
            return Err(ApiFailure::not_found(format!(
                "unknown committee {committee}"
            )));
        }
        if private {
            private_visibility(
                person,
                current.owner.unwrap_or_else(|| person.0.clone()),
                members.unwrap_or(current.members),
            )
        } else {
            CommitteeVisibility {
                private: false,
                owner: current.owner,
                members: Vec::new(),
                by: person.0.clone(),
            }
        }
    };

    Ok(state
        .hub
        .set_committee_visibility(&committee, change, seen, id)
        .await?)
}

fn private_visibility(person: &Person, owner: Name, mut members: Vec<Name>) -> CommitteeVisibility {
    if !members.contains(&owner) {
        members.push(owner.clone());
    }
    CommitteeVisibility {
        private: true,
        owner: Some(owner),
        members,
        by: person.0.clone(),
    }
}
