use super::{ApiFailure, Context, Person, committee_id};
#[cfg(feature = "host")]
use crate::api::{ResolveProposalRequest, ResolveProposalResponse};

use crate::api::{AgendasPage, ProposalDetail, ProposalsPage, ProposalsQuery, PutAgendaRequest};
use crate::{AgendaRecord, Name, Seq};

pub(super) use crate::engine::ops::require_person;

fn seq_path(raw: &str) -> Result<Seq, ApiFailure> {
    raw.parse::<u64>()
        .map(Seq)
        .map_err(|_| ApiFailure::bad_request(format!("{raw:?} is not a seq")))
}

fn name_path(raw: &str) -> Result<Name, ApiFailure> {
    Name::new(raw).map_err(|e| ApiFailure::bad_request(e.to_string()))
}

pub async fn list(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
    params: Result<ProposalsQuery, ApiFailure>,
) -> Result<ProposalsPage, ApiFailure> {
    person.check(&state)?;
    let raw = path?;
    let committee = committee_id(&raw)?;
    let params = params?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(state.hub.proposals(&committee, params.state).await?)
}

pub async fn get(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
) -> Result<ProposalDetail, ApiFailure> {
    person.check(&state)?;
    let (raw, root) = path?;
    let committee = committee_id(&raw)?;
    let root = seq_path(&root)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    state
        .hub
        .proposal(&committee, root)
        .await?
        .ok_or_else(|| ApiFailure::not_found(format!("no proposal at seq {root} on {committee}")))
}
#[cfg(feature = "host")]
pub async fn resolve(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    body: Result<ResolveProposalRequest, ApiFailure>,
) -> Result<ResolveProposalResponse, ApiFailure> {
    person.check(&state)?;
    let (raw, root) = path?;
    let committee = committee_id(&raw)?;
    let root = seq_path(&root)?;
    let request = body?;
    crate::engine::ops::resolve_proposal(&state, &person, caller.as_ref(), committee, root, request)
        .await
}
pub async fn agendas(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<String, ApiFailure>,
) -> Result<AgendasPage, ApiFailure> {
    person.check(&state)?;
    let raw = path?;
    let committee = committee_id(&raw)?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    Ok(state.hub.agendas(&committee).await?)
}

pub async fn put_agenda(
    state: Context,
    person: Person,
    caller: Option<crate::CommitteeId>,
    path: Result<(String, String), ApiFailure>,
    body: Result<PutAgendaRequest, ApiFailure>,
) -> Result<AgendaRecord, ApiFailure> {
    person.check(&state)?;
    let (raw, name) = path?;
    let committee = committee_id(&raw)?;
    let name = name_path(&name)?;
    let request = body?;
    state
        .require_committee_access(&person, &committee, caller.as_ref())
        .await?;
    require_person(&state, &person)?;
    let how = state.decides(&person)?;
    Ok(state
        .hub
        .write_agenda(&person.0, how, &committee, &name, request)
        .await?)
}
