//! Trusted local host operations for person-appointed sessions.
use super::{Appoint, CommitteeMsg, log_error};
use crate::api::{AppointChair, AppointedChair};
use crate::engine::authority::RETIRED;
use crate::engine::{
    ops::{self, ApiFailure, Context, Person},
    personal,
};
use crate::secretary_work::SecretaryGrant;
use crate::storage::LogError;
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
    let session = ctx.hub.primary_name(session, None).await?;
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
    let secretary = ctx.hub.primary_name(&change.secretary, None).await?;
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

/// The checks every issue starts with. The Chair read here is the only one
/// for [`issue_grant`], as in 0.4.0, where every use of the grant checks the
/// Chair again. [`issue_tenure_grant`] reads it once more in the writer.
async fn offered(ctx: &Context, person: &Person, grant: &SecretaryGrant) -> Result<(), ApiFailure> {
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
    if ctx.hub.chair(&grant.committee).await?.chair.as_ref() != Some(&grant.chair) {
        return Err(ApiFailure::forbidden("grant requires the current Chair"));
    }
    Ok(())
}

/// Install one immutable grant after the host confirms its exact terms with the person.
/// Retrying with the same ID and terms is safe. Use a fresh ID after revocation.
///
/// Refused for a new grant while appointed authority is on. Appoint a
/// secretary with [`set_secretary_scope`] instead.
pub async fn issue_grant(
    ctx: &Context,
    person: &Person,
    grant: SecretaryGrant,
) -> Result<(), ApiFailure> {
    offered(ctx, person, &grant).await?;
    let hub = ctx.hub.clone();
    let gate = hub.seats.personal_gate.clone().write_owned().await;
    person.check(ctx)?;
    if !personal::owned(&hub.roster_now(), &grant) {
        return Err(ApiFailure::forbidden(personal::UNOWNED));
    }
    if hub.appointed_authority()
        && !personal::issued(hub.store.as_ref(), &grant)
            .await
            .map_err(log_error)?
    {
        return Err(ApiFailure::forbidden(RETIRED));
    }
    // A cancelled caller must not release the lock while SQLite is still writing.
    tokio::spawn(async move {
        let _gate = gate;
        personal::issue(hub.store.as_ref(), &grant, None).await
    })
    .await
    .map_err(|_| ApiFailure::stopped())?
    .map(drop)
    .map_err(|e| log_error(e).into())
}

/// Like [`issue_grant`], for a grant that ends with the Chair's current tenure.
/// Once the Chair changes, no slot of the grant can be used again, even if
/// the same Chair returns. The Chair must hold an explicit appointment.
///
/// The committee's writer reads the Chair and stores the grant in order with
/// every chair change, so the tenure is the one in office when the writer
/// handles the issue, not when the person confirmed the terms.
/// A retry with the same ID and terms keeps the tenure of the first issue and
/// is refused once that tenure has ended. An ID stays the kind it was issued as.
///
/// The writer takes the grant lock, then checks that the caller still waits
/// for the reply, and writes nothing if it does not. A call that is cancelled
/// or times out after that check can still take effect, even when it ends
/// before the first write lands. [`list_grants`] waits for that lock, so
/// reconcile against what it returns. An ID absent from the listing is not
/// usable, but it may still be reserved.
///
/// Refused for a new grant while appointed authority is on, like
/// [`issue_grant`].
pub async fn issue_tenure_grant(
    ctx: &Context,
    person: &Person,
    grant: SecretaryGrant,
) -> Result<(), ApiFailure> {
    offered(ctx, person, &grant).await?;
    let hub = &ctx.hub;
    if !personal::owned(&hub.roster_now(), &grant) {
        return Err(ApiFailure::forbidden(personal::UNOWNED));
    }
    let grant = Box::new(grant);
    hub.ask_writer(&grant.committee, |reply| {
        CommitteeMsg::IssuePersonal(grant.clone(), reply)
    })
    .await?
    .map_err(|e| match e {
        LogError::Invalid(reason)
            if [
                personal::UNOWNED,
                personal::UNAPPOINTED,
                personal::ENDED,
                RETIRED,
            ]
            .contains(&reason.as_str()) =>
        {
            ApiFailure::forbidden(reason)
        }
        e => log_error(e).into(),
    })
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
///
/// While appointed authority is on, only a slot already used is answered, with
/// its stored request. An appointed secretary sends an ordinary request.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Server, ServerConfig, TokenConfig, host, registry};
    use crate::{Name, Principal, RosterConfig, SeatedAgent, Seq};
    use tokio::sync::oneshot::{self, Receiver};

    type Reply<T = ()> = Receiver<Result<T, LogError>>;

    /// Messages reach the writer in the order they are sent here, before any
    /// is handled: the order of a bound issue and a chair change is exact.
    #[tokio::test]
    async fn the_writer_orders_a_bound_issue_with_chair_changes()
    -> Result<(), Box<dyn std::error::Error>> {
        let owner = Name::new("alice")?;
        let [lead, worker, secretary] =
            ["lead", "worker", "codex-assistant"].map(|s| s.parse::<SenatorName>().unwrap());
        let roster = RosterConfig {
            principals: vec![Principal::new(owner.clone())],
            agents: [&lead, &worker, &secretary]
                .map(|s| SeatedAgent::new(s.clone(), owner.clone()))
                .into(),
            ..Default::default()
        };
        let config = ServerConfig::new(
            roster,
            vec![TokenConfig::with_token(owner.clone(), "test-only")],
        );
        let store = crate::storage::connect("memory:").await?;
        let h: host::Hosted<(), ()> = host::launch(
            Server::builder(config, store),
            Some(owner.clone()),
            [owner.clone()].into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let ctx = &h.requests;
        let person = h.local.as_ref().unwrap().identify(ctx)?;
        let hub = &ctx.hub;
        let committee: crate::CommitteeId = "ios".parse()?;
        for agent in [&lead, &worker] {
            let from = Address::senator(agent);
            hub.append(NewEvent::new(committee.clone(), Kind::Note, from, "ready"))
                .await?;
        }
        hub.set_chair(&committee, lead.clone()).await?;
        let team = std::slice::from_ref(&secretary);
        registry::put_team_members(hub.store.as_ref(), &"alice".parse()?, team).await?;
        let grant = || SecretaryGrant {
            id: EventId::new(),
            principal: owner.clone(),
            secretary: secretary.clone(),
            committee: committee.clone(),
            chair: lead.clone(),
            expires_at: Utc::now() + TimeDelta::hours(1),
            max_requests: 1,
            max_children: 0,
        };
        let writer = hub.writer(&committee).await?;
        let seat = |senator: &SenatorName| -> Reply<Seq> {
            let (reply, done) = oneshot::channel();
            let (senator, by) = (senator.clone(), Address::Committee);
            let (locale, reply) = (hub.locale, reply.into());
            let message = CommitteeMsg::SetChair {
                senator,
                by,
                appoint: None,
                locale,
                reply,
            };
            writer.cast(message).unwrap();
            done
        };
        let issue = |grant: &SecretaryGrant| -> Reply {
            let (reply, done) = oneshot::channel();
            let message = CommitteeMsg::IssuePersonal(Box::new(grant.clone()), reply.into());
            writer.cast(message).unwrap();
            done
        };
        let submit = async |g: &SecretaryGrant| {
            dispatch(ctx, &person, &g.secretary, &g.id, 0, "work".into()).await
        };
        let refusal = |reply: Result<(), LogError>| match reply {
            Err(LogError::Invalid(reason)) => reason,
            other => panic!("not a refusal: {other:?}"),
        };

        // The caller's checks pass, then the Chair changes ahead of the issue.
        let late = grant();
        offered(ctx, &person, &late).await?;
        let (change, issued) = (seat(&worker), issue(&late));
        change.await??;
        assert_eq!(refusal(issued.await?), personal::UNAPPOINTED);

        // The Chair returns ahead of the issue: the grant belongs to the new tenure.
        let returned = grant();
        let (change, issued) = (seat(&lead), issue(&returned));
        change.await??;
        issued.await??;
        // A refused issue reserved nothing, so its ID can still be issued.
        issue(&late).await??;

        // The issue is ahead of a change and a return: the grant is over.
        let early = grant();
        let (issued, change, back) = (issue(&early), seat(&worker), seat(&lead));
        issued.await??;
        change.await??;
        back.await??;
        assert_eq!(submit(&early).await.unwrap_err().status(), 403);
        assert_eq!(refusal(issue(&early).await?), personal::ENDED);
        for old in [&late, &returned] {
            assert_eq!(submit(old).await.unwrap_err().status(), 403);
        }

        // Another call holds the gate. The writer stops at the gate inside
        // the bound issue with the chair change behind it. The lock is fair:
        // it gives out no new read once the writer waits for it.
        let waiting = async || {
            let queued = async {
                while hub.seats.personal_gate.try_read().is_ok() {
                    tokio::task::yield_now().await;
                }
            };
            // The lock decides the order. The limit only ends a broken run.
            tokio::time::timeout(std::time::Duration::from_secs(5), queued)
                .await
                .expect("the writer reaches the gate");
        };
        let held = grant();
        let gate = hub.seats.personal_gate.clone().read_owned().await;
        let (issued, change) = (issue(&held), seat(&worker));
        waiting().await;
        drop(gate);
        issued.await??;
        change.await??;
        seat(&lead).await??;
        assert_eq!(submit(&held).await.unwrap_err().status(), 403);
        let fresh = grant();
        issue(&fresh).await??;
        submit(&fresh).await?;

        // A caller that goes away while its issue waits gets no grant, whether
        // it was dropped or its call to the writer timed out. `ask_writer`
        // makes the same call with a longer timeout.
        let (dropped, timed_out) = (grant(), grant());
        let gate = hub.seats.personal_gate.clone().read_owned().await;
        drop(issue(&dropped));
        waiting().await;
        let call = writer
            .call(
                |reply| CommitteeMsg::IssuePersonal(Box::new(timed_out.clone()), reply),
                Some(std::time::Duration::from_millis(1)),
            )
            .await;
        assert!(matches!(call, Ok(ractor::rpc::CallResult::Timeout)));
        drop(gate);
        // The same Chair again: no tenure ends, and both issues are behind.
        seat(&lead).await??;
        for lost in [&dropped, &timed_out] {
            assert!(
                personal::load(hub.store.as_ref(), &lost.id)
                    .await?
                    .is_none()
            );
            let unknown = revoke_grant(ctx, &person, &lost.id).await.unwrap_err();
            assert_eq!(unknown.status(), 400);
            assert_eq!(submit(lost).await.unwrap_err().status(), 403);
            // The ID was never reserved, so it can still be issued.
            issue(lost).await??;
            submit(lost).await?;
        }
        h.runtime.shutdown().await?;
        Ok(())
    }
}
