//! Proposals, agendas and office assignments under the existing roster rules.
use super::ops;
use crate::api::{
    AgendasPage, ChairInfo, ProposalDetail, ProposalsPage, ProposalsQuery, PutAgendaRequest,
    ResolveProposalRequest, ResolveProposalResponse, Secretaries, SetChair, SetSecretaries,
};
use crate::{AgendaRecord, CommitteeId, DocketPage, Name, SenatorName, Seq};

pub struct ListProposals(pub CommitteeId, pub ProposalsQuery);
procedure!(ListProposals => ProposalsPage, |input, ctx, p, caller|
    ops::decisions::list(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);

pub struct GetProposal(pub CommitteeId, pub Seq);
procedure!(GetProposal => ProposalDetail, |input, ctx, p, caller|
    ops::decisions::get(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok((input.0.to_string(), input.1.to_string())),
    )
);

/// Only a person can resolve a proposal at its expected revision.
pub struct ResolveProposal(pub CommitteeId, pub Seq, pub ResolveProposalRequest);
procedure!(ResolveProposal => ResolveProposalResponse, |input, ctx, p, caller|
    ops::resolve_proposal(ctx, p, caller, input.0, input.1, input.2)
);

pub struct ListAgendas(pub CommitteeId);
procedure!(ListAgendas => AgendasPage, |input, ctx, p, caller|
    ops::decisions::agendas(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
    )
);

pub struct PutAgenda(pub CommitteeId, pub Name, pub PutAgendaRequest);
procedure!(PutAgenda => AgendaRecord, |input, ctx, p, caller|
    ops::decisions::put_agenda(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok((input.0.to_string(), input.1.to_string())),
        Ok(input.2),
    )
);

pub enum DocketRole {
    Speaker,
    Chair,
}
pub struct ReadDocket(pub CommitteeId, pub DocketRole);
procedure!(ReadDocket => DocketPage, |input, ctx, p, caller|
    ops::roles::docket(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
        Ok(ops::roles::DocketQuery {
            role: match input.1 {
                DocketRole::Speaker => None,
                DocketRole::Chair => Some("chair".into()),
            },
        }),
    )
);

pub struct GetChair(pub CommitteeId);
procedure!(GetChair => ChairInfo, |input, ctx, p, caller|
    ops::roles::get_chair(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.0.to_string()),
    )
);

pub struct PutChair {
    pub committee: CommitteeId,
    pub senator: SenatorName,
    /// Supply an actor only when acting for the Speaker's office.
    pub acted_by: Option<SenatorName>,
}
procedure!(PutChair => ChairInfo, |input, ctx, p, caller|
    ops::roles::put_chair(
        ctx.clone(),
        p.for_call(),
        caller.cloned(),
        Ok(input.committee.to_string()),
        Ok(ops::roles::ChairAuthority {
            acted_by: input.acted_by,
        }),
        Ok(SetChair {
            senator: input.senator,
        }),
    )
);

pub struct ListSecretaries;
procedure!(ListSecretaries => Secretaries, |_input, ctx, p, _caller|
    ops::roles::secretaries(ctx.clone(), p.for_call())
);

pub struct AddSecretaries(pub SenatorName, pub SetSecretaries);
procedure!(AddSecretaries => Secretaries, |input, ctx, p, _caller|
    ops::roles::put_secretaries(
        true,
        ctx.clone(),
        p.for_call(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);

pub struct ReplaceSecretaries(pub SenatorName, pub SetSecretaries);
procedure!(ReplaceSecretaries => Secretaries, |input, ctx, p, _caller|
    ops::roles::put_secretaries(
        false,
        ctx.clone(),
        p.for_call(),
        Ok(input.0.to_string()),
        Ok(input.1),
    )
);
