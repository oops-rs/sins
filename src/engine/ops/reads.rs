//! A committee's task board and memory, as a reader with access sees them.

use std::collections::BTreeSet;

use crate::api::{
    DEFAULT_SEARCH, MAX_SEARCH, MemoryQuery, MemoryResults, ThreadsPage, ThreadsQuery,
};
use crate::{CommitteeId, ThreadSummary};

use super::{ApiFailure, Context, Person};

/// `GET .../threads`: `committee`'s task threads, longest in their state
/// first, with the state of work linked downstream into committees the
/// reader may also read from `caller`. `params` is checked only once the
/// committee is known to be readable.
pub async fn threads(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    params: Result<ThreadsQuery, ApiFailure>,
) -> Result<ThreadsPage, ApiFailure> {
    person.check(state)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    let mut readable = BTreeSet::new();
    for c in state.hub.committees().await? {
        if state
            .hub
            .can_access_committee(&person.0, &c, caller)
            .await?
        {
            readable.insert(c);
        }
    }
    let params = params?;
    if params.include_discussions && params.agent.is_none() {
        return Ok(state
            .hub
            .committee_threads(&committee, &params, |dst| readable.contains(dst))
            .await?);
    }
    let board = state.hub.tasks(&committee).await?;
    let mut threads: Vec<ThreadSummary> = match &params.agent {
        Some(agent) => board
            .threads_for(
                &state.hub.primary_name(agent, Some(&committee)).await?,
                params.state,
            )
            .into_iter()
            .cloned()
            .collect(),
        None => board.threads(params.state).into_iter().cloned().collect(),
    };
    state
        .hub
        .project_linked_downstream(&board, &mut threads, |dst| readable.contains(dst))
        .await;
    Ok(ThreadsPage {
        threads,
        head: board.head(),
    })
}

/// `GET .../memory`: `committee`'s memory points matching `params.q`
/// (all in force when empty; retired ones too with `params.all`).
pub async fn memory(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    params: Result<MemoryQuery, ApiFailure>,
) -> Result<MemoryResults, ApiFailure> {
    person.check(state)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    let params = params?;
    let limit = params.limit.unwrap_or(DEFAULT_SEARCH).clamp(1, MAX_SEARCH);
    let points = state
        .hub
        .memory_search(&committee, &params.q, limit, params.all)
        .await?;
    Ok(MemoryResults { points })
}
