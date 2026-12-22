//! Trusted local host operations for person-appointed sessions.
use super::log_error;
use crate::engine::{
    ops::{self, ApiFailure, Context, Person},
    personal,
};
use crate::secretary_work::SecretaryGrant;
use crate::{
    Address, DelegationBudget, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind,
    NewEvent, SenatorName, meta,
};
use chrono::{TimeDelta, Utc};

fn local(ctx: &Context, person: &Person) -> Result<(), ApiFailure> {
    ops::require_person(ctx, person)?;
    if !person.machine_local() {
        return Err(ApiFailure::forbidden("local person required"));
    }
    Ok(())
}

/// Install one immutable grant after the host confirms its exact terms with the person.
/// Retrying with the same ID and terms is safe. Use a fresh ID after revocation.
pub async fn issue_grant(
    ctx: &Context,
    person: &Person,
    grant: SecretaryGrant,
) -> Result<(), ApiFailure> {
    local(ctx, person)?;
    ops::require_committee(&grant.committee)?;
    if grant.principal != person.0
        || grant.secretary == grant.chair
        || grant.max_requests == 0
        || grant.expires_at <= Utc::now()
    {
        return Err(ApiFailure::bad_request("invalid personal grant"));
    }
    ctx.require_committee_access(person, &grant.committee, None)
        .await?;
    let hub = ctx.hub.clone();
    if hub.chair(&grant.committee).await?.chair.as_ref() != Some(&grant.chair) {
        return Err(ApiFailure::forbidden("grant requires the current Chair"));
    }
    let gate = hub.seats.personal_gate.clone().write_owned().await;
    person.check(ctx)?;
    let roster = hub.roster_now();
    if roster.owner_of(&grant.chair) != Some(&person.0)
        || roster.owner_of(&grant.secretary) != Some(&person.0)
        || roster.built_in() == Some(&grant.secretary)
    {
        return Err(ApiFailure::forbidden(
            "personal grants require owned agents",
        ));
    }
    // A cancelled caller must not release the lock while SQLite is still writing.
    tokio::spawn(async move {
        let _gate = gate;
        personal::issue(hub.store.as_ref(), &grant).await
    })
    .await
    .map_err(|_| ApiFailure::stopped())?
    .map_err(|e| log_error(e).into())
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
    .map_err(|_| ApiFailure::stopped())?
    .map_err(|e| log_error(e).into())
}

/// The calling person's own registered grants, unused ones included. Expired,
/// revoked and dismissed grants are absent, as is an interrupted issue.
///
/// This is a reading, not an authorization. It checks neither the current Chair,
/// seats, committee access nor used slots, and it can be stale once returned.
/// [`dispatch`] rechecks the grant, and execution still needs a fresh delegation permit.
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

/// Submit a new Chair request on behalf of an authenticated session. The trusted
/// adapter must derive actor from session proof, never from message text.
/// A zero-based slot is also the retry key. The event acknowledges a durable
/// submission. Read a fresh delegation permit at execution time.
pub async fn dispatch(
    ctx: &Context,
    person: &Person,
    actor: &SenatorName,
    id: &EventId,
    slot: u32,
    body: String,
) -> Result<Event, ApiFailure> {
    local(ctx, person)?;
    let hub = &ctx.hub;
    let denied = || ApiFailure::forbidden("personal grant unavailable or out of scope");
    let g = personal::terms(hub.store.as_ref(), actor, id)
        .await
        .map_err(log_error)?
        .ok_or_else(denied)?;
    if g.principal != person.0 || slot >= g.max_requests || body.trim().is_empty() {
        return Err(denied());
    }
    ctx.require_committee_access(person, &g.committee, None)
        .await?;
    let policy = hub.delegation_policy;
    let limit = if policy.ttl_seconds == 0 {
        0
    } else {
        g.max_children.min(policy.max_children)
    };
    let expires_at = if limit == 0 {
        g.expires_at
    } else {
        g.expires_at
            .min(Utc::now() + TimeDelta::seconds(policy.ttl_seconds.into()))
    };
    let auth = ExecutionAuthPayload {
        authorized_by: person.0.clone(),
        target_event_id: None,
        note: None,
        mode: ExecutionAuthMode::PersonalSecretary {
            secretary: actor.clone(),
            grant_id: id.clone(),
            slot,
        },
    };
    let event = NewEvent::new(g.committee, Kind::Request, Address::senator(actor), body)
        .with_id(personal::root_id(id, slot))
        .to(Address::senator(&g.chair))
        .with_meta(meta::EXECUTION_AUTH, auth.value())
        .with_meta(
            meta::DELEGATION_BUDGET,
            serde_json::json!(DelegationBudget { limit, expires_at }),
        );
    // Both new and replayed requests pass through the serialized writer.
    Ok(hub.append(event).await?.event)
}
