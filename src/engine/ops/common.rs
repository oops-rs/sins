use super::seat_duty;
use super::{ApiFailure, Context, Person, committee_id};
use crate::api::*;
use crate::{Address, Brief, CheckpointRecord, CommitteeId, SenatorName, alias::CommitteeAliases};

// Keep host ownership and delayed path errors at the transport boundary.
// Both callers validate the principal first. Typed IDs still need the
// conference-stream guard even though they already passed syntax checks.
pub(in crate::engine) enum Path {
    Id(CommitteeId),
    #[cfg(feature = "host")]
    Raw(Result<String, ApiFailure>),
}

impl Path {
    pub(super) fn admit(self, state: &Context, person: &Person) -> Result<CommitteeId, ApiFailure> {
        person.check(state)?;
        match self {
            Self::Id(id) => {
                super::require_committee(&id)?;
                Ok(id)
            }
            #[cfg(feature = "host")]
            Self::Raw(path) => committee_id(&path?),
        }
    }

    pub(super) async fn access(
        self,
        state: &Context,
        person: &Person,
        caller: Option<&CommitteeId>,
    ) -> Result<CommitteeId, ApiFailure> {
        let committee = self.admit(state, person)?;
        state
            .require_committee_access(person, &committee, caller)
            .await?;
        Ok(committee)
    }
}

fn cursor_name(raw: &str) -> Result<&str, ApiFailure> {
    let valid = !raw.is_empty()
        && raw.len() <= 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if valid {
        Ok(raw)
    } else {
        Err(ApiFailure::bad_request(format!(
            "cursor name must be 1-64 chars of [A-Za-z0-9_-]: {raw:?}"
        )))
    }
}

fn cursor_path(
    path: Result<(String, String), ApiFailure>,
) -> Result<(CommitteeId, String), ApiFailure> {
    let (committee, name) = path?;
    let name = cursor_name(&name)?.to_string();
    Ok((committee_id(&committee)?, name))
}

async fn filtered_aliases(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
) -> Result<CommitteeAliases, ApiFailure> {
    let mut aliases = state.hub.aliases().await;
    let committees: Vec<CommitteeId> = aliases
        .iter()
        .map(|q| q.committee)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut allowed = std::collections::BTreeSet::new();
    for committee in committees {
        if state
            .hub
            .can_access_committee(&person.0, &committee, caller)
            .await?
        {
            allowed.insert(committee);
        }
    }
    aliases.retain_committees(|c| allowed.contains(c));
    Ok(aliases)
}
#[derive(serde::Deserialize)]
pub struct DelegationQuery {
    pub(in crate::engine) seq: crate::Seq,
}
pub async fn list_aliases(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
) -> Result<crate::api::SenatorAliases, ApiFailure> {
    person.check(&state)?;
    let aliases = filtered_aliases(&state, &person, caller.as_ref()).await?;
    Ok(aliases.flat())
}
pub async fn committee_aliases(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
) -> Result<CommitteeAliases, ApiFailure> {
    person.check(&state)?;
    filtered_aliases(&state, &person, caller.as_ref()).await
}
pub async fn set_alias(
    state: Context,
    person: Person,
    primary: SenatorName,
    body: Result<crate::api::SetAlias, ApiFailure>,
) -> Result<SenatorName, ApiFailure> {
    person.check(&state)?;
    let request = body?;
    if !primary.is_session_name() || primary == person.0 {
        return Err(ApiFailure::bad_request(
            "an alias needs a coding session's primary senator ID",
        ));
    }
    let roster = state.hub.roster_now();
    let runs_it = roster.may_act_as(&person.0, &primary);
    // Only when the person does not run it does the office's grant count.
    let office = || {
        request.acted_by.as_ref().is_some_and(|agent| {
            state.hub.built_in() != Some(agent)
                && crate::engine::authority::office(&roster, &person.0, agent)
        })
    };
    if let Err(error) = &runs_it
        && !office()
    {
        return Err(ApiFailure::forbidden(error.to_string()));
    }
    let set = state
        .hub
        .set_alias(&person.0, &primary, request, runs_it.is_ok())
        .await?;
    Ok(set.alias)
}
pub async fn remove_alias(
    state: Context,
    person: Person,
    primary: SenatorName,
    alias: SenatorName,
    params: Result<crate::api::RemoveAlias, ApiFailure>,
) -> Result<(), ApiFailure> {
    person.check(&state)?;
    let params = params?;
    if !state
        .hub
        .may_remove_alias(&person.0, &primary, params.acted_by.as_ref())
    {
        return Err(ApiFailure::forbidden(format!(
            "{} cannot remove an alias for {primary}",
            person.0
        )));
    }
    state
        .hub
        .remove_alias(
            &person.0,
            &primary,
            &alias,
            params.committee.as_ref(),
            params.acted_by.as_ref(),
        )
        .await?;
    Ok(())
}
pub async fn batch_context(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<crate::BatchContextQuery, ApiFailure>,
) -> Result<crate::BatchContext, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let params = params?;
    let roster = state.hub.roster().await?;
    Ok(crate::BatchContext {
        plan_thread: state.hub.thread(&committee, params.plan_root).await?,
        dispatch_thread: state.hub.thread(&committee, params.dispatch).await?,
        people: roster.human_people(),
        agents: roster.agents(),
    })
}
pub async fn delegation_preview(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<DelegationQuery, ApiFailure>,
) -> Result<crate::delegation::AuthorizationPreview, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let event = state
        .hub
        .get(&committee, params?.seq)
        .await?
        .ok_or_else(|| ApiFailure::bad_request("no such thread"))?;
    let history = state
        .hub
        .thread(&committee, event.thread.unwrap_or(event.seq))
        .await?;
    let root = history
        .first()
        .ok_or_else(|| ApiFailure::bad_request("no root"))?;
    let budget = if let Some(prior) = history
        .iter()
        .find(|e| crate::ExecutionAuthPayload::grant_of(e).is_some())
    {
        prior
            .meta
            .get(crate::meta::DELEGATION_BUDGET)
            .and_then(|v| serde_json::from_value(v.clone()).ok())
    } else {
        crate::engine::delegation::offered_budget(
            &state.hub,
            root,
            &state.hub.roster().await?,
            &person.0,
        )
        .await?
    };
    Ok(crate::delegation::AuthorizationPreview {
        root_id: root.id.clone(),
        budget,
    })
}
pub(in crate::engine) async fn read_handoff(
    state: &Context,
    person: &Person,
    caller: Option<&crate::CommitteeId>,
    committee: crate::CommitteeId,
    root: crate::Seq,
) -> Result<Option<crate::api::HandoffInfo>, ApiFailure> {
    person.check(state)?;
    super::require_committee(&committee)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    super::chair_discussion::handoff_info(&state.hub, &committee, root).await
}
pub(in crate::engine) async fn accept_handoff(
    state: &Context,
    person: &Person,
    caller: Option<&crate::CommitteeId>,
    committee: crate::CommitteeId,
    root: crate::Seq,
    chair: crate::SenatorName,
) -> Result<crate::api::AppendResponse, ApiFailure> {
    person.check(state)?;
    super::require_committee(&committee)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    state.act_as(person, &chair).await?;
    let accepted = state.hub.accept_handoff(&committee, root, chair).await?;
    Ok(crate::api::AppendResponse {
        event: accepted.event,
        duplicate: accepted.duplicate,
    })
}
pub async fn delegation(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<DelegationQuery, ApiFailure>,
) -> Result<Option<crate::DelegationPermit>, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(state
        .hub
        .delegation(&committee, params?.seq, &person.0)
        .await?)
}
#[cfg(feature = "host")]
pub async fn seat_grants(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<crate::SeatGrantsPage, ApiFailure> {
    read_seat_grants(&state, &person, caller.as_ref(), Path::Raw(path)).await
}

pub(in crate::engine) async fn read_seat_grants(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
) -> Result<crate::SeatGrantsPage, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    let roster = state.hub.roster().await?;
    let fold = state.hub.seat_grants(&committee).await?;
    Ok(crate::SeatGrantsPage {
        committee,
        head: fold.head(),
        grants: fold.records_with_roster(&roster),
    })
}
pub async fn get_cursor(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    params: Result<CursorQuery, ApiFailure>,
) -> Result<Cursor, ApiFailure> {
    person.check(&state)?;
    let (committee, name) = cursor_path(path)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let params = params?;
    let owner = if params.peek {
        let owner = params.senator.unwrap_or(
            SenatorName::new(person.0.clone()).map_err(|e| ApiFailure::forbidden(e.to_string()))?,
        );
        state
            .hub
            .roster_now()
            .may_act_as(&person.0, &owner)
            .map_err(|e| ApiFailure::forbidden(e.to_string()))?;
        owner
    } else {
        let owner = state.act_as_or_self(&person, params.senator).await?;
        seat_duty::check_seat(&state, &committee, &owner, None).await?;
        state.hub.take_seat(&committee, &owner).await;
        owner
    };
    let seq = state.hub.owned_cursor(&committee, &owner, &name).await?;
    Ok(Cursor { seq })
}
pub async fn put_cursor(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    params: Result<CursorQuery, ApiFailure>,
    body: Result<Cursor, ApiFailure>,
) -> Result<Cursor, ApiFailure> {
    person.check(&state)?;
    let (committee, name) = cursor_path(path)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let owner = state.act_as_or_self(&person, params?.senator).await?;
    let cursor = body?;
    seat_duty::check_seat(&state, &committee, &owner, None).await?;
    state.hub.take_seat(&committee, &owner).await;
    state
        .hub
        .set_owned_cursor(&committee, &owner, &name, cursor.seq)
        .await?;
    Ok(cursor)
}
pub async fn heartbeat(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    body: Result<Heartbeat, ApiFailure>,
) -> Result<(), ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let beat = body?;
    if state.hub.roster_now().is_person(&beat.agent) {
        return Err(ApiFailure::bad_request(format!(
            "a heartbeat is an agent's, and {} is a person",
            beat.agent
        )));
    }
    state.connect_as(&person, &beat.agent).await?;
    if !beat.left {
        // Leaving takes no seat.
        seat_duty::check_seat(&state, &committee, &beat.agent, None).await?;
    }
    state.hub.record_heartbeat(&committee, beat).await?;
    Ok(())
}
pub async fn search(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<SearchQuery, ApiFailure>,
) -> Result<SearchResults, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let params = params?;
    if params.q.trim().is_empty() {
        return Err(ApiFailure::bad_request("q must name at least one term"));
    }
    let limit = params.limit.unwrap_or(DEFAULT_SEARCH).clamp(1, MAX_SEARCH);
    let events = state.hub.search(&committee, &params.q, limit).await?;
    Ok(SearchResults { events })
}
pub async fn brief(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<Brief, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(state.hub.brief(&committee).await?)
}
#[cfg(feature = "host")]
pub async fn presence(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<PresencePage, ApiFailure> {
    read_presence(&state, &person, caller.as_ref(), Path::Raw(path)).await
}

pub(in crate::engine) async fn read_presence(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    path: Path,
) -> Result<PresencePage, ApiFailure> {
    let committee = path.access(state, person, caller).await?;
    Ok(state.hub.presence(&committee).await?)
}
pub async fn latest_checkpoint(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<CheckpointQuery, ApiFailure>,
) -> Result<CheckpointRecord, ApiFailure> {
    person.check(&state)?;
    let committee = committee_id(&path?)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    let agent = state
        .hub
        .primary_name(&params?.agent, Some(&committee))
        .await?;
    state
        .hub
        .latest_checkpoint(&committee, &agent)
        .await?
        .ok_or_else(|| {
            ApiFailure::not_found(format!(
                "{} has no checkpoint on {committee}",
                Address::senator(&agent)
            ))
        })
}
pub async fn resolve(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    params: Result<ResolveQuery, ApiFailure>,
) -> Result<Resolved, ApiFailure> {
    person.check(&state)?;
    let params = params?;
    let resolved = state
        .hub
        .resolve(&params.name, params.committee.as_ref())
        .await?;
    let resolved = match resolved {
        Resolved::Here { ref committee, .. }
            if !state
                .hub
                .can_access_committee(&person.0, committee, caller.as_ref())
                .await? =>
        {
            Resolved::Unknown {
                reason: format!("unknown committee {committee}"),
            }
        }
        other => other,
    };
    Ok(resolved)
}
