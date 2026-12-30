//! Resolving a proposal (see `crate::api::governance`).

use crate::api::{ResolveProposalRequest, ResolveProposalResponse};
use crate::{CommitteeId, Seq};

use super::{ApiFailure, Context, Person};
use crate::engine::hub::GovernanceError;

/// A principal of kind person: never a team, a service, an agent or a
/// guest.
pub fn require_person(state: &Context, person: &Person) -> Result<(), ApiFailure> {
    person.check(state)?;
    if state
        .hub
        .roster_now()
        .principal(&person.0)
        .is_some_and(|p| p.kind.is_person())
    {
        return Ok(());
    }
    Err(ApiFailure::forbidden(format!(
        "{} is not a person: only a person does this",
        person.0
    )))
}

/// `POST .../proposals/{root}/resolve`: approve or reject one revision, as
/// the person calling: the same resolution as every other surface
/// (`ServerHub::resolve_governance`), its refusals answered 400, 403, 404
/// or 409. A standing order it enacts wakes the order engine.
pub async fn resolve_proposal(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    root: Seq,
    request: ResolveProposalRequest,
) -> Result<ResolveProposalResponse, ApiFailure> {
    person.check(state)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    require_person(state, person)?;
    let how = state.decides(person)?;
    let (resolved, enacted) = state
        .hub
        .resolve_governance(&person.0, how, &committee, root, request)
        .await?;
    if enacted {
        state.hub.wake_orders();
    }
    Ok(resolved)
}

impl From<GovernanceError> for ApiFailure {
    fn from(error: GovernanceError) -> Self {
        match error {
            GovernanceError::BadRequest(message) => Self::bad_request(message),
            GovernanceError::Forbidden(message) => Self::forbidden(message),
            GovernanceError::NotInPerson => Self::not_in_person(),
            GovernanceError::NotFound(message) => Self::not_found(message),
            GovernanceError::Conflict(message) => Self::conflict(message),
            GovernanceError::Hub(error) => error.into(),
        }
    }
}
