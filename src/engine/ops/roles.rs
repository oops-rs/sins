use super::{ApiFailure, Context, Person, committee_id};
#[cfg(feature = "host")]
pub use crate::engine::hub::personal_api::{
    appoint_chair, list_secretary_scopes, set_secretary_scope,
};
#[cfg(feature = "host")]
use crate::{
    Name,
    api::{ChildSeats, ChildSenate, RegisterChild},
};

use crate::api::{ChairInfo, Secretaries, SetChair, SetSecretaries};
use crate::{Address, CommitteeId, DocketPage, SenatorName};
use serde::Deserialize;

#[derive(Debug, Default, Deserialize)]
pub struct DocketQuery {
    /// `speaker` (the default): the Speaker's desk. `chair`: what awaits
    /// the committee's chair.
    #[serde(default)]
    pub(in crate::engine) role: Option<String>,
}

#[derive(Deserialize)]
pub struct ChairAuthority {
    pub(in crate::engine) acted_by: Option<SenatorName>,
}

#[cfg(feature = "host")]
fn child_name(path: Result<String, ApiFailure>) -> Result<Name, ApiFailure> {
    let raw = path?;
    crate::senate::senate_name(&raw).map_err(|e| ApiFailure::bad_request(e.to_string()))
}

pub async fn docket(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<DocketQuery, ApiFailure>,
) -> Result<DocketPage, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    match params?.role.as_deref() {
        None | Some("speaker") => Ok(state.hub.docket(&committee).await?),
        Some("chair") => Ok(state.hub.chair_docket(&committee).await?),
        Some(other) => Err(ApiFailure::bad_request(format!(
            "role is speaker or chair, not {other:?}"
        ))),
    }
}
pub async fn get_chair(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<ChairInfo, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(state.hub.chair(&committee).await?)
}
pub async fn put_chair(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<ChairAuthority, ApiFailure>,
    body: Result<SetChair, ApiFailure>,
) -> Result<ChairInfo, ApiFailure> {
    person.check(&state)?;
    let committee: CommitteeId = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let SetChair { senator } = body?;
    let roster = state.hub.roster_now();
    let Some(principal) = roster.principal(&person.0) else {
        return Err(ApiFailure::forbidden(format!(
            "{} is not a principal of this Senate: a principal or the Speaker's office sets a chair",
            person.0
        )));
    };
    let by = match params?.acted_by {
        Some(actor) => {
            if !crate::engine::authority::office(&roster, &person.0, &actor)
                || roster
                    .office()
                    .is_some_and(|office| office.built_in.as_ref() == Some(&actor))
            {
                return Err(ApiFailure::forbidden(format!(
                    "{} may not set the chair as {}: only the Speaker or its secretary may act for the office",
                    person.0,
                    Address::senator(&actor)
                )));
            }
            actor
        }
        None => principal.path(),
    };
    Ok(state
        .hub
        .set_chair_as(&committee, senator, Address::senator(&by))
        .await?)
}
pub async fn secretaries(state: Context, _person: Person) -> Result<Secretaries, ApiFailure> {
    _person.check(&state)?;
    Ok(state.hub.secretaries())
}
pub async fn put_secretaries(
    add: bool,
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<SetSecretaries, ApiFailure>,
) -> Result<Secretaries, ApiFailure> {
    person.check(&state)?;
    let raw = path?;
    let senator: SenatorName = raw
        .parse()
        .map_err(|e: crate::SenatorNameError| ApiFailure::bad_request(e.to_string()))?;
    let senator = state.hub.primary_name_for(&senator, &person.0).await?;
    let SetSecretaries {
        mut secretaries,
        mut execution_proxies,
        acted_by,
    } = body?;
    let roster = state.hub.roster_now();
    for name in &mut secretaries {
        *name = state.hub.primary_name_for(name, &person.0).await?;
    }
    let itself = senator == person.0;
    let runs_it = roster.owner_of(&senator) == Some(&person.0);
    let office = || {
        acted_by.as_ref().is_some_and(|acted_by| {
            state.hub.built_in() != Some(acted_by)
                && crate::engine::authority::office(&roster, &person.0, acted_by)
        })
    };
    if !(itself || runs_it || office()) {
        return Err(ApiFailure::forbidden(format!(
            "{} may not register secretaries for {}: the senator itself, the principal that runs it, or the Speaker's office does",
            person.0,
            Address::senator(&senator)
        )));
    }
    let is_human = roster
        .principal(&person.0)
        .is_some_and(|principal| principal.kind.is_person());
    if let Some(ref mut grants) = execution_proxies {
        if !(itself && acted_by.is_none() && is_human) {
            return Err(ApiFailure::forbidden(
                "only the human principal in person may grant or revoke execution proxy rights",
            ));
        }
        for grant in grants.iter_mut() {
            grant.secretary = state
                .hub
                .primary_name_for(&grant.secretary, &person.0)
                .await?;
            if state.hub.built_in() == Some(&grant.secretary) {
                return Err(ApiFailure::bad_request(
                    "the built-in session cannot hold a secretary execution proxy",
                ));
            }
        }
    }
    // A secretary not seated yet (a daemon-provided one, say) is seated now,
    // run by whoever registers it, when they may act as it.
    for secretary in &secretaries {
        let fresh = !roster.knows(secretary) && state.hub.built_in() != Some(secretary);
        if fresh {
            state
                .hub
                .act_as(&person.0, secretary)
                .await
                .map_err(|e| ApiFailure::forbidden(e.to_string()))?;
        }
    }
    let result = if add {
        state
            .hub
            .add_secretaries_with_proxies(senator, secretaries, execution_proxies)
            .await?
    } else {
        state
            .hub
            .set_secretaries_with_proxies(senator, secretaries, execution_proxies)
            .await?
    };
    Ok(result)
}
#[cfg(feature = "host")]
pub async fn children(state: Context, _person: Person) -> Result<Vec<ChildSenate>, ApiFailure> {
    _person.check(&state)?;
    Ok(state.hub.children())
}
#[cfg(feature = "host")]
pub async fn get_child(
    state: Context,
    _person: Person,
    path: Result<String, ApiFailure>,
) -> Result<ChildSenate, ApiFailure> {
    _person.check(&state)?;
    let name = child_name(path)?;
    state
        .hub
        .child(&name)
        .ok_or_else(|| ApiFailure::not_found(format!("no child Senate {name} is registered here")))
}
#[cfg(feature = "host")]
pub async fn put_child_seats(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<ChildSeats, ApiFailure>,
) -> Result<ChildSenate, ApiFailure> {
    person.check(&state)?;
    let name = child_name(path)?;
    let ChildSeats { seats } = body?;
    let Some(child) = state.hub.child(&name) else {
        return Err(ApiFailure::not_found(format!(
            "no child Senate {name} is registered here; register it first"
        )));
    };
    if child.speaker != person.0 {
        return Err(ApiFailure::forbidden(format!(
            "{} may not declare the seats of {name}: its Speaker {} does",
            person.0,
            Address::senator(&child.speaker)
        )));
    }
    state
        .hub
        .set_child_seats(&name, seats)
        .await
        .ok_or_else(|| ApiFailure::not_found(format!("no child Senate {name} is registered here")))
}
#[cfg(feature = "host")]
pub async fn put_child(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<RegisterChild, ApiFailure>,
) -> Result<ChildSenate, ApiFailure> {
    person.check(&state)?;
    let name = child_name(path)?;
    let RegisterChild { speaker } = body?;
    if &name == state.hub.senate_name() {
        return Err(ApiFailure::bad_request(format!(
            "{name} is this Senate's own name; a child Senate is named otherwise"
        )));
    }
    let here = state.hub.senate_path();
    if !speaker.senate().is_some_and(|s| s.same_names(&here)) {
        return Err(ApiFailure::bad_request(format!(
            "a child's Speaker is a senator of this Senate, written {here}::senator::<name>; not {speaker}"
        )));
    }
    let roster = state.hub.roster_now();
    let x = speaker.name();
    if roster.is_agent(x) {
        return Err(ApiFailure::forbidden(format!(
            "{speaker} is an agent: an agent as a child Senate's Speaker is not supported yet"
        )));
    }
    if roster.principal(x.name()).is_none() {
        return Err(ApiFailure::bad_request(format!(
            "{speaker} is not on this Senate's roster: a child's Speaker is one of its principals"
        )));
    }
    if x != &person.0 {
        return Err(ApiFailure::forbidden(format!(
            "{} may not register a child Senate whose Speaker is {speaker}: the Speaker registers it",
            person.0
        )));
    }
    if let Some(existing) = state.hub.child(&name)
        && existing.speaker != *x
    {
        return Err(ApiFailure::conflict(format!(
            "the child Senate {name} is already registered with the Speaker {}",
            Address::senator(&existing.speaker)
        )));
    }
    let child = ChildSenate::new(name, x.clone());
    Ok(state.hub.register_child(child).await?)
}
