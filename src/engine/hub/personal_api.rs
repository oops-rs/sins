//! Trusted local host operations for person-appointed sessions.
use super::{Appoint, log_error};
use crate::api::{AppointChair, AppointedChair};
use crate::engine::{
    ops::{self, ApiFailure, Context, Person},
    personal,
};
use crate::secretary_work::SecretaryGrant;
use crate::{Address, EventId, HubError, SenatorName};

fn local(ctx: &Context, person: &Person) -> Result<(), ApiFailure> {
    ops::require_person(ctx, person)?;
    if !person.machine_local() {
        return Err(ApiFailure::forbidden("local person required"));
    }
    Ok(())
}

/// Appoint a chair with authority to assign its committee's work to the agents
/// of the same person, without an approval for each piece.
///
/// The Speaker may, and so may a secretary the Speaker appointed for that
/// committee ([`set_secretary_scope`]), though not itself. `person` is at this
/// machine and is either the Speaker or whoever runs the agent named in
/// [`acted_by`](AppointChair::acted_by).
///
/// The host calls this after confirming it with the Speaker, or after
/// checking that the call comes from that agent's own session. Never let one
/// session act for another: all agents of a person share their token, so SINS
/// cannot tell them apart. [`PutChair`](crate::procedure::PutChair) names a
/// chair without this authority.
///
/// Appointing the sitting chair again keeps its appointment.
pub async fn appoint_chair(
    ctx: &Context,
    person: &Person,
    change: AppointChair,
) -> Result<AppointedChair, ApiFailure> {
    only_a_person(change.unverified, change.acted_by.as_ref())?;
    let by = decided_by(ctx, person, change.acted_by.as_ref()).await?;
    let committee = &change.committee;
    ops::require_committee(committee)?;
    ctx.require_committee_access(person, committee, None)
        .await?;
    let appoint = Appoint {
        id: change.id,
        expected: change.expected,
        unverified: change.unverified,
    };
    Ok(ctx
        .hub
        .appoint_chair(committee, change.senator, Address::senator(&by), appoint)
        .await?)
}

fn only_a_person(unverified: bool, session: Option<&SenatorName>) -> Result<(), ApiFailure> {
    if unverified && session.is_some() {
        return Err(ApiFailure::bad_request(
            "`unverified` is about a person's presence: leave it out when a session decided",
        ));
    }
    Ok(())
}

/// Who decides: `person`, or the session of theirs the host vouches for.
async fn decided_by(
    ctx: &Context,
    person: &Person,
    session: Option<&SenatorName>,
) -> Result<SenatorName, ApiFailure> {
    person.check(ctx)?;
    local(ctx, person)?;
    let roster = ctx.hub.roster_now();
    let Some(session) = session else {
        let principal = roster.principal(&person.0);
        return principal
            .map(|p| p.path())
            .ok_or_else(|| ApiFailure::forbidden("a person of this Senate is required"));
    };
    let session = ctx.hub.primary_name_for(session, &person.0).await?;
    if !roster.is_agent(&session) || roster.owner_of(&session) != Some(&person.0) {
        return Err(ApiFailure::forbidden(format!(
            "{session} is not an agent {} runs",
            person.0
        )));
    }
    Ok(session)
}

/// Make `change.committees` everything `change.secretary` covers. Only the
/// Speaker may: a person here, once the host has confirmed the whole list with
/// them, or a Speaker that is an agent, in its own session.
///
/// Each committee records its part in its own log, removals first. A
/// committee that has not yet is listed in [`SecretaryScope::pending`], and a
/// removal has taken effect only once its committee has left that list. Retry
/// with the same ID to resume; the server also resumes when it starts. Once a
/// later change is stored, an earlier ID is refused.
///
/// A change that names a committee whose writer does not answer is refused
/// with 503, and nothing is stored. Send it again with the same ID.
///
/// With [`SetSecretaryScope::expected`], a change decided on a state that is gone
/// is refused when it first arrives, and nothing is written.
///
/// Removing a secretary keeps the chairs it appointed and lists them.
///
/// [`SecretaryScope::pending`]: crate::api::SecretaryScope::pending
/// [`SetSecretaryScope::expected`]: crate::api::SetSecretaryScope::expected
pub async fn set_secretary_scope(
    ctx: &Context,
    person: &Person,
    change: crate::api::SetSecretaryScope,
) -> Result<crate::api::SecretaryScope, ApiFailure> {
    only_a_person(change.unverified, change.acted_by.as_ref())?;
    let by = speaker_here(ctx, person, change.acted_by.as_ref()).await?;
    let secretary = ctx
        .hub
        .primary_name_for(&change.secretary, &person.0)
        .await?;
    if !change.committees.is_empty()
        && (!ctx.hub.roster_now().is_agent(&secretary) || ctx.hub.built_in() == Some(&secretary))
    {
        return Err(ApiFailure::bad_request(format!(
            "{secretary} is not an agent seated in this Senate"
        )));
    }
    for committee in &change.committees {
        ops::require_committee(committee)?;
        ctx.require_committee_access(person, committee, None)
            .await?;
        if !ctx.hub.committee_exists(committee).await? {
            return Err(ApiFailure::not_found(format!(
                "unknown committee {committee}"
            )));
        }
    }
    let record = crate::engine::registry::ScopeRecord {
        id: change.id,
        by,
        committees: change.committees.into_iter().collect(),
        unverified: change.unverified,
        done: false,
        kept: None,
        earlier: Vec::new(),
    };
    let done = ctx
        .hub
        .set_secretary_scope(secretary, record, change.expected);
    Ok(done.await?)
}

/// Every secretary the Speaker appointed and what it covers now. An
/// appointment whose `by` is not the present Speaker was made by an earlier
/// one: it stands until this Speaker changes it, or confirms it with
/// [`set_secretary_scope`].
pub async fn list_secretary_scopes(
    ctx: &Context,
    person: &Person,
    acted_by: Option<&SenatorName>,
) -> Result<Vec<crate::api::SecretaryScope>, ApiFailure> {
    speaker_here(ctx, person, acted_by).await?;
    Ok(ctx.hub.secretary_scopes().await?)
}

async fn speaker_here(
    ctx: &Context,
    person: &Person,
    acted_by: Option<&SenatorName>,
) -> Result<SenatorName, ApiFailure> {
    let by = decided_by(ctx, person, acted_by).await?;
    crate::engine::authority::speaker(&ctx.hub.roster_now(), &Address::senator(&by))
        .ok_or_else(|| ApiFailure::forbidden("only the Speaker decides what a secretary covers"))
}

/// Retire the grant and all outstanding permits issued under it.
pub async fn revoke_grant(ctx: &Context, person: &Person, id: &EventId) -> Result<(), ApiFailure> {
    local(ctx, person)?;
    let hub = ctx.hub.clone();
    let gate = hub.seats.personal_gate.clone().write_owned().await;
    person.check(ctx)?;
    let (principal, id) = (person.0.clone(), id.clone());
    tokio::spawn(async move {
        let _gate = gate;
        personal::revoke(hub.store.as_ref(), &principal, &id).await
    })
    .await
    .map_err(|e| HubError::Other(e.into()))?
    .map_err(|e| log_error(e).into())
}

/// The calling person's own registered grants, unused ones included. Expired,
/// revoked and dismissed grants are absent, as is an interrupted issue.
///
/// This is a reading, not an authorization. It checks neither the current Chair,
/// seats, committee access nor used slots, and it can be stale once returned.
/// Execution still needs a fresh delegation permit.
pub async fn list_grants(
    ctx: &Context,
    person: &Person,
) -> Result<Vec<SecretaryGrant>, ApiFailure> {
    local(ctx, person)?;
    // Wait for a grant change whose caller has already gone away.
    let _gate = ctx.hub.seats.personal_gate.read().await;
    person.check(ctx)?;
    personal::list(ctx.hub.store.as_ref(), &person.0)
        .await
        .map_err(|e| log_error(e).into())
}
