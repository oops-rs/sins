use super::{ApiFailure, Context, Person, committee_id};
#[cfg(feature = "host")]
use crate::api::{ResolveProposalRequest, ResolveProposalResponse};

use crate::api::{
    AgendasPage, ProposalDetail, ProposalStateFilter, ProposalsPage, ProposalsQuery,
    PutAgendaRequest,
};
use crate::{
    Address, AgendaRecord, AgendaSpec, CommitteeId, Kind, Name, NewEvent, ProposalState, Seq, meta,
};

pub(super) use crate::engine::ops::require_person;

fn seq_path(raw: &str) -> Result<Seq, ApiFailure> {
    raw.parse::<u64>()
        .map(Seq)
        .map_err(|_| ApiFailure::bad_request(format!("{raw:?} is not a seq")))
}

fn name_path(raw: &str) -> Result<Name, ApiFailure> {
    Name::new(raw).map_err(|e| ApiFailure::bad_request(e.to_string()))
}

async fn detail(
    state: &Context,
    committee: &CommitteeId,
    root: Seq,
) -> Result<ProposalDetail, ApiFailure> {
    state
        .hub
        .with_governance(committee, |g| g.proposals().get(root).cloned())
        .await?
        .ok_or_else(|| ApiFailure::not_found(format!("no proposal at seq {root} on {committee}")))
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
    let (head, proposals) = state
        .hub
        .with_governance(&committee, |g| {
            let proposals = g
                .proposals()
                .all()
                .rev()
                .filter(|p| match params.state {
                    ProposalStateFilter::All => true,
                    ProposalStateFilter::Open => p.state == ProposalState::Open,
                    ProposalStateFilter::Approved => p.state == ProposalState::Approved,
                    ProposalStateFilter::Rejected => p.state == ProposalState::Rejected,
                })
                .map(|p| p.summary())
                .collect();
            (g.head(), proposals)
        })
        .await?;
    Ok(ProposalsPage {
        committee,
        head,
        proposals,
    })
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
    detail(&state, &committee, root).await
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
    let agendas = state
        .hub
        .with_governance(&committee, |g| {
            g.agendas().all().into_iter().cloned().collect()
        })
        .await?;
    Ok(AgendasPage { committee, agendas })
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
    if !state.hub.may_enact_rules(&person.0, &committee).await? {
        return Err(ApiFailure::forbidden(format!(
            "{} may not set agendas on {committee}",
            person.0
        )));
    }
    let spec = AgendaSpec {
        name: name.clone(),
        title: request.title,
        state: request.state,
        body: request.body,
    };
    spec.validate().map_err(ApiFailure::bad_request)?;
    let record = AgendaRecord::new(spec, person.0.clone(), None);
    let event = NewEvent::new(
        committee.clone(),
        Kind::Note,
        Address::senior(&person.0),
        format!("Agenda {name}: {}", record.title),
    )
    .with_meta(meta::AGENDA, record.value());
    let _gate = state.hub.governance_gate.lock().await;
    let appended = state.hub.commit_server(event).await?;
    AgendaRecord::of(&appended.event)
        .ok_or_else(|| ApiFailure::bad_request("the agenda did not read back"))
}
