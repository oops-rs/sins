//! What the governance endpoints and the order engine read and write
//! through the hub: the committee's [`GovernanceFold`] and who may enact
//! what.

use crate::action::{ActionDispatchPayload, attestation_refusal};
use crate::api::{
    AgendasPage, OFFICE_COMMITTEE, OrderStateChange, ProposalAction, ProposalDetail,
    ProposalStateFilter, ProposalsPage, PutAgendaRequest, ResolveProposalRequest,
    ResolveProposalResponse,
};
use crate::proposal::MAX_REJECTION_REASON_CHARS;
use crate::{
    Address, AgendaRecord, AgendaSpec, Appended, CommitteeId, GovernanceFold, HubError, InPerson,
    Kind, Name, NewEvent, OrderState, ProposalEffect, ProposalState, ProposalVote, Seq,
    StandingOrderRecord, meta,
};
use chrono::Utc;
use serde_json::json;

use super::ServerHub;

/// Governance refusals shared by agenda writes and proposal resolution.
#[derive(Debug)]
pub(in crate::engine) enum GovernanceError {
    /// 400: the request itself is malformed.
    BadRequest(String),
    /// 403: the caller may not perform this operation.
    Forbidden(String),
    /// 403: the action needs the person's own word, which a token is not.
    NotInPerson,
    /// 404: no such proposal.
    NotFound(String),
    /// 409: the proposal is not (or no longer) in a state to be resolved
    /// so: resolved already, another revision, legacy, an action whose
    /// seat is gone, that expired, or whose commit is not attested.
    Conflict(String),
    Hub(HubError),
}

impl From<HubError> for GovernanceError {
    fn from(error: HubError) -> Self {
        Self::Hub(error)
    }
}

impl From<GovernanceError> for HubError {
    fn from(error: GovernanceError) -> Self {
        match error {
            GovernanceError::BadRequest(message)
            | GovernanceError::Forbidden(message)
            | GovernanceError::Conflict(message) => HubError::Rejected(message),
            GovernanceError::NotInPerson => {
                HubError::Rejected("this action needs the person's own word".into())
            }
            GovernanceError::NotFound(message) => HubError::NotFound(message),
            GovernanceError::Hub(error) => error,
        }
    }
}

impl ServerHub {
    /// Read the committee's proposals, agendas and standing orders, folded
    /// up to its head.
    pub(crate) async fn with_governance<R>(
        &self,
        committee: &CommitteeId,
        read: impl FnOnce(&GovernanceFold) -> R,
    ) -> Result<R, HubError> {
        let cached = self.folded(&self.governance, committee).await?;
        Ok(read(&cached))
    }

    /// Commit an event the server itself writes (a resolution, an agenda,
    /// an order's run): straight to the committee's writer, past the rules
    /// that keep these keys from everyone else.
    pub(crate) async fn commit_server(&self, event: NewEvent) -> Result<Appended, HubError> {
        self.commit(event).await
    }

    /// The gate of a decision on `committee`'s governance log. Take it before
    /// reading that log. A write whose call timed out or whose caller left
    /// has let go of the gate and may still wait for the committee's writer,
    /// which answers in order: once it answers here, the log holds that write.
    pub(crate) async fn governance_lock(
        &self,
        committee: &CommitteeId,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, HubError> {
        let gate = self.governance_gate.lock().await;
        self.committee_visibility(committee).await?;
        Ok(gate)
    }

    /// Whether `person` is a person who owns this Senate: a configured
    /// owner, or the Speaker in person.
    pub(crate) fn may_govern_senate(&self, person: &Name) -> bool {
        let roster = self.seats.snapshot();
        if !roster.principal(person).is_some_and(|p| p.kind.is_person()) {
            return false;
        }
        self.owners.contains(person)
            || roster.office().is_some_and(|office| {
                office.kind == crate::SenatorKind::Person && office.speaker.name().name() == person
            })
    }

    /// Whether `person` may set agendas and standing orders on
    /// `committee`: on `office`, a Senate owner alone; elsewhere, whoever
    /// governs the committee.
    pub(crate) async fn may_enact_rules(
        &self,
        person: &Name,
        committee: &CommitteeId,
    ) -> Result<bool, HubError> {
        if committee.as_str() == OFFICE_COMMITTEE {
            return Ok(self.may_govern_senate(person));
        }
        self.may_govern_committee(person, committee).await
    }

    /// Whether `person` (a person, checked by the caller) may approve or
    /// reject a proposal with `effect`: a decision is any person's who may
    /// write to the committee; an agenda, a standing order or an action is
    /// [`ServerHub::may_enact_rules`].
    pub(crate) async fn may_resolve(
        &self,
        person: &Name,
        committee: &CommitteeId,
        effect: &ProposalEffect,
    ) -> Result<bool, HubError> {
        match effect {
            ProposalEffect::Decision => self.can_access_committee(person, committee, None).await,
            ProposalEffect::Agenda { .. }
            | ProposalEffect::StandingOrder { .. }
            | ProposalEffect::Action { .. } => self.may_enact_rules(person, committee).await,
        }
    }
}

// The administrator supplies an explicit person. Client procedures check
// person and scoped committee access before calling the common operations.

impl ServerHub {
    /// `actor` is a principal of kind person: never a team, a service, an
    /// agent, a guest or a bot.
    pub(crate) fn require_person_actor(&self, actor: &Name) -> Result<(), HubError> {
        if self
            .roster_now()
            .principal(actor)
            .is_some_and(|p| p.kind.is_person())
        {
            return Ok(());
        }
        Err(HubError::Rejected(format!(
            "{actor} is not a person: only a person does this"
        )))
    }

    /// `actor` is a person who may read `committee`.
    pub(crate) async fn require_person_access(
        &self,
        actor: &Name,
        committee: &CommitteeId,
    ) -> Result<(), HubError> {
        self.require_person_actor(actor)?;
        if self.can_access_committee(actor, committee, None).await? {
            return Ok(());
        }
        Err(HubError::Rejected(format!(
            "{actor} may not read committee {committee}"
        )))
    }

    pub(in crate::engine) async fn proposals(
        &self,
        committee: &CommitteeId,
        state: ProposalStateFilter,
    ) -> Result<ProposalsPage, HubError> {
        let (head, proposals) = self
            .with_governance(committee, |g| {
                let proposals = g
                    .proposals()
                    .all()
                    .rev()
                    .filter(|p| match state {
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
            committee: committee.clone(),
            head,
            proposals,
        })
    }

    pub(in crate::engine) async fn proposal(
        &self,
        committee: &CommitteeId,
        root: Seq,
    ) -> Result<Option<ProposalDetail>, HubError> {
        self.with_governance(committee, |g| g.proposals().get(root).cloned())
            .await
    }

    pub(in crate::engine) async fn resolve_proposal(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        root: Seq,
        request: ResolveProposalRequest,
    ) -> Result<ResolveProposalResponse, HubError> {
        self.require_person_access(actor, committee).await?;
        // The host is all there is to go by.
        let how = Some(InPerson::Unverified);
        let (resolved, enacted) = self
            .resolve_governance(actor, how, committee, root, request)
            .await?;
        if enacted {
            self.wake_orders();
        }
        Ok(resolved)
    }

    /// The one resolve path (HTTP, CLI, apps and the Speaker's chat all
    /// come here): approve or reject one revision as `actor`, whose
    /// personhood and access the caller checked, and `how` the host knows that
    /// it is their own decision. One event in the
    /// proposal's thread, checked and written under the governance gate;
    /// approving an action also writes its dispatch, a root `request` to
    /// the seat with the derived id. `true` with it when a standing order
    /// was enacted, so the scheduler looks again.
    pub(in crate::engine) async fn resolve_governance(
        &self,
        actor: &Name,
        how: Option<InPerson>,
        committee: &CommitteeId,
        root: Seq,
        request: ResolveProposalRequest,
    ) -> Result<(ResolveProposalResponse, bool), GovernanceError> {
        if let ProposalAction::Reject {
            reason: Some(reason),
        } = &request.action
        {
            crate::governance::check_block("reason", reason, MAX_REJECTION_REASON_CHARS)
                .map_err(GovernanceError::BadRequest)?;
        }
        let gate = self.governance_lock(committee).await?;
        let (proposal, next_rev, attestation) = self
            .with_governance(committee, |g| {
                g.proposals().get(root).cloned().map(|p| {
                    let next = match &p.effect {
                        ProposalEffect::StandingOrder { spec } => {
                            g.orders().next_revision(&spec.name)
                        }
                        _ => 0,
                    };
                    let attestation = attestation_refusal(g.actions(), &p);
                    (p, next, attestation)
                })
            })
            .await?
            .ok_or_else(|| {
                GovernanceError::NotFound(format!("no proposal at seq {root} on {committee}"))
            })?;
        if proposal.legacy {
            return Err(GovernanceError::Conflict(format!(
                "proposal #{root} is in the older form: the Speaker asks people to confirm it"
            )));
        }
        if proposal.state.is_terminal() {
            return Err(GovernanceError::Conflict(format!(
                "proposal #{root} is already {:?}",
                proposal.state
            )));
        }
        if proposal.revision != request.expected_revision {
            return Err(GovernanceError::Conflict(format!(
                "proposal #{root} is at revision {}, not {}: read it again",
                proposal.revision, request.expected_revision
            )));
        }
        if !self.may_resolve(actor, committee, &proposal.effect).await? {
            return Err(GovernanceError::Forbidden(format!(
                "{actor} may not resolve a {} proposal on {committee}",
                proposal.effect.kind()
            )));
        }
        if let ProposalEffect::Action { spec } = &proposal.effect
            && how.is_none()
            && self.needs_in_person(&spec.action)
        {
            return Err(GovernanceError::NotInPerson);
        }
        let by = Address::senior(actor);
        let revision = request.expected_revision.clone();
        let mut dispatch = None;
        let mut event = match request.action {
            ProposalAction::Reject { reason } => {
                let mut body = format!("Rejected proposal #{root}: {}", proposal.title);
                if let Some(reason) = &reason {
                    body.push_str("\n\n");
                    body.push_str(reason.trim());
                }
                NewEvent::new(committee.clone(), Kind::Note, by.clone(), body).with_meta(
                    meta::PROPOSAL_VOTE,
                    ProposalVote::Rejected {
                        by: actor.clone(),
                        revision,
                        reason,
                    }
                    .value(),
                )
            }
            ProposalAction::Approve => {
                let vote = ProposalVote::Approved {
                    by: actor.clone(),
                    revision,
                }
                .value();
                match &proposal.effect {
                    ProposalEffect::Decision => {
                        let mut event = NewEvent::new(
                            committee.clone(),
                            Kind::Decision,
                            by.clone(),
                            format!("{} (proposal #{root})", proposal.resolution.trim()),
                        )
                        .with_meta(meta::PROPOSAL_VOTE, vote)
                        .with_meta(meta::PROPOSED_BY, json!(proposal.author.to_string()));
                        if let Some(old) = proposal.supersedes {
                            event = event.with_meta(meta::SUPERSEDES, json!(old.0));
                        }
                        event
                    }
                    ProposalEffect::Agenda { spec } => {
                        let record = AgendaRecord::new(spec.clone(), actor.clone(), Some(root));
                        NewEvent::new(
                            committee.clone(),
                            Kind::Note,
                            by.clone(),
                            format!("Agenda {}: {} (proposal #{root})", spec.name, spec.title),
                        )
                        .with_meta(meta::AGENDA, record.value())
                        .with_meta(meta::PROPOSAL_VOTE, vote)
                    }
                    ProposalEffect::StandingOrder { spec } => {
                        let record = StandingOrderRecord {
                            spec: spec.clone(),
                            revision: next_rev,
                            approved_by: actor.clone(),
                            proposal: root,
                            state_changed_by: None,
                            seq: Seq::ZERO,
                            updated_at: chrono::DateTime::default(),
                        };
                        NewEvent::new(
                            committee.clone(),
                            Kind::Note,
                            by.clone(),
                            format!(
                                "Standing order {} enacted at revision {next_rev}: {} (proposal #{root})",
                                spec.name, spec.title
                            ),
                        )
                        .with_meta(meta::STANDING_ORDER, record.value())
                        .with_meta(meta::PROPOSAL_VOTE, vote)
                    }
                    ProposalEffect::Action { spec } => {
                        let refused = self.action_refusal(committee, spec, Utc::now());
                        if let Some(why) = refused.await? {
                            return Err(GovernanceError::Conflict(format!(
                                "proposal #{root} cannot be approved: {why}"
                            )));
                        }
                        if let Some(why) = attestation {
                            return Err(GovernanceError::Conflict(format!(
                                "proposal #{root} cannot be approved: {why}"
                            )));
                        }
                        dispatch = ActionDispatchPayload::for_proposal(&proposal, actor.clone());
                        NewEvent::new(
                            committee.clone(),
                            Kind::Note,
                            by.clone(),
                            format!(
                                "Approved action proposal #{root}: {}\n\n{}",
                                proposal.title,
                                spec.render_canonical()
                            ),
                        )
                        .with_meta(meta::PROPOSAL_VOTE, vote)
                    }
                }
            }
        };
        event = event.in_thread(root).decided(how);
        if matches!(proposal.author, Address::Senator(_)) && proposal.author != by {
            event = event.to(proposal.author.clone());
        }
        // By the command chain, whoever put it to the person has to know too.
        if self.command_chain()
            && let Some(asked) = self.get_by_id(committee, &proposal.revision).await?
            && matches!(asked.from, Address::Senator(_) | Address::Speaker)
            && asked.from != by
            && !event.to.contains(&asked.from)
        {
            event = event.to(asked.from);
        }
        let appended = self.commit_server(event).await?;
        // The vote is in the log; the dispatch follows under the same
        // gate. Should it fail, the recovery sweep writes it with the same
        // derived id.
        let dispatch_seq = match dispatch {
            Some(dispatch) => {
                let dispatch = dispatch.event(committee.clone()).decided(how);
                match self.commit_server(dispatch).await {
                    Ok(appended) => Some(appended.event.seq),
                    Err(error) => {
                        tracing::warn!(%committee, %root, %error, "action dispatch not written; the sweep retries it");
                        None
                    }
                }
            }
            None => None,
        };
        drop(gate);
        let enacted = matches!(proposal.effect, ProposalEffect::StandingOrder { .. });
        let proposal = self.proposal(committee, root).await?.ok_or_else(|| {
            GovernanceError::NotFound(format!("no proposal at seq {root} on {committee}"))
        })?;
        Ok((
            ResolveProposalResponse {
                event_seq: appended.event.seq,
                proposal,
                dispatch_seq,
            },
            enacted,
        ))
    }

    pub(in crate::engine) async fn agendas(
        &self,
        committee: &CommitteeId,
    ) -> Result<AgendasPage, HubError> {
        let agendas = self
            .with_governance(committee, |g| {
                g.agendas().all().into_iter().cloned().collect()
            })
            .await?;
        Ok(AgendasPage {
            committee: committee.clone(),
            agendas,
        })
    }

    /// Set an agenda directly as `actor`: a person who governs the
    /// committee (on `office`, a Senate owner).
    pub(in crate::engine) async fn put_agenda(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        request: PutAgendaRequest,
    ) -> Result<AgendaRecord, HubError> {
        self.require_person_access(actor, committee).await?;
        // The host is all there is to go by.
        let how = Some(InPerson::Unverified);
        Ok(self
            .write_agenda(actor, how, committee, name, request)
            .await?)
    }

    /// Both callers check person and committee access in their own scope first,
    /// and `how` the host knows that it is the person's own decision.
    pub(in crate::engine) async fn write_agenda(
        &self,
        actor: &Name,
        how: Option<InPerson>,
        committee: &CommitteeId,
        name: &Name,
        request: PutAgendaRequest,
    ) -> Result<AgendaRecord, GovernanceError> {
        // Asked after the wait: the actor may lose the committee meanwhile.
        let _gate = self.governance_gate.lock().await;
        if !self.may_enact_rules(actor, committee).await? {
            return Err(GovernanceError::Forbidden(format!(
                "{actor} may not set agendas on {committee}"
            )));
        }
        let spec = AgendaSpec {
            name: name.clone(),
            title: request.title,
            state: request.state,
            body: request.body,
        };
        spec.validate().map_err(GovernanceError::BadRequest)?;
        let record = AgendaRecord::new(spec, actor.clone(), None);
        let event = NewEvent::new(
            committee.clone(),
            Kind::Note,
            Address::senior(actor),
            format!("Agenda {name}: {}", record.title),
        )
        .with_meta(meta::AGENDA, record.value())
        .decided(how);
        let appended = self.commit_server(event).await?;
        AgendaRecord::of(&appended.event)
            .ok_or_else(|| GovernanceError::BadRequest("the agenda did not read back".into()))
    }

    /// Pause, resume or revoke as `actor`: a note carrying the order's
    /// record with its new state (same revision).
    pub(in crate::engine) async fn put_order_state(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        change: OrderStateChange,
    ) -> Result<StandingOrderRecord, HubError> {
        self.require_person_access(actor, committee).await?;
        let _gate = self.governance_lock(committee).await?;
        if !self.may_enact_rules(actor, committee).await? {
            return Err(HubError::Rejected(format!(
                "{actor} may not change standing orders on {committee}"
            )));
        }
        let current = self
            .with_governance(committee, |g| g.orders().get(name).cloned())
            .await?
            .ok_or_else(|| {
                HubError::NotFound(format!("no standing order {name} on {committee}"))
            })?;
        let next = match (current.spec.state, change) {
            (OrderState::Revoked, _) => {
                return Err(HubError::Rejected(format!(
                    "standing order {name} is revoked; a new proposal enacts it again"
                )));
            }
            (_, OrderStateChange::Pause) => OrderState::Paused,
            (_, OrderStateChange::Resume) => OrderState::Active,
            (_, OrderStateChange::Revoke) => OrderState::Revoked,
        };
        if next == current.spec.state {
            return Ok(current);
        }
        let mut record = current.clone();
        record.spec.state = next;
        record.state_changed_by = Some(actor.clone());
        let event = NewEvent::new(
            committee.clone(),
            Kind::Note,
            Address::senior(actor),
            format!("Standing order {name}: {next:?}"),
        )
        .in_thread(current.proposal)
        .with_meta(meta::STANDING_ORDER, record.value())
        .decided(Some(InPerson::Unverified));
        let appended = self.commit_server(event).await?;
        let record = StandingOrderRecord::of(&appended.event)
            .ok_or_else(|| HubError::Rejected("the order did not read back".into()))?;
        drop(_gate);
        self.wake_orders();
        Ok(record)
    }
}
