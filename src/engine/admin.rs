//! Instance-bound handles for the trusted program that starts an engine.
//! No conversion exists from a client, observer, or request context.
use super::{hub::ServerHub, registry};
use crate::{
    Appended, Brief, CheckpointRecord, CommitteeId, DelegationPresence, Event, HubError, MemoryHit,
    MirrorRef, Name, NewEvent, Office, Roster, SenatePath, SenatorName, Seq, SpeakerSeat,
    TaskBoard, TriagePayload, api::PresencePage,
};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{broadcast, watch};

#[cfg(feature = "fixture")]
mod fixtures;

/// Select at startup. Governance alone does not confer system-event authority.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Administration {
    Governance,
    Services,
    ServicesAndGovernance,
}

pub struct Admin {
    live: Option<Arc<ServerHub>>,
    #[cfg(feature = "fixture")]
    fixture: Option<Arc<dyn crate::hub::FixtureBackend>>,
    stopped: Option<watch::Receiver<bool>>,
    grant: Administration,
}
// Keep the permission check at poll time and box the full future. This
// bounds the stack cost of composing many operations inside a Speaker turn.
macro_rules! dispatch {
    ($handle:ident, $check:ident, $method:ident($($arg:ident),* $(,)?)) => {
        Box::pin(async move {
            $handle.$check()?;
            #[cfg(feature="fixture")]
            if let Some(mock)=&$handle.fixture {
                return mock.$method($($arg),*).await;
            }
            let engine=$handle.live.as_ref().ok_or_else(|| HubError::Unavailable("no running kernel".into()))?;
            engine.$method($($arg),*).await
        })
    };
}
impl Admin {
    /// Replace the people of this Senate. The engine still owns seat and roster
    /// validation: people it refuses change nothing. The same is true if the
    /// aliases of those who leave cannot be released, so repeat the call then.
    pub async fn set_principals(&self, principals: Vec<crate::Principal>) -> Result<(), HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .set_principals(principals)
            .await
    }
    /// Let chairs the Speaker appoints authorize work on their committees
    /// without an approval for each piece, or stop them.
    ///
    /// Switch it on only once every client of this Senate is 0.6 or later:
    /// older ones cannot decode a task view that holds such work. It is off
    /// until then, and the choice is stored. Switching it on gives no sitting
    /// chair authority; the Speaker appoints each one to do that.
    /// Switching it off ends every permit under an appointment and keeps the
    /// history. Stop that work before going back to an older version.
    pub async fn set_appointed_authority(&self, on: bool) -> Result<(), HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .set_appointed_authority(on)
            .await
    }
    /// Let work go down and questions go up one level at a time, or stop that:
    /// an agent's superior is the appointed chair of its committee, the chair's
    /// is the Speaker, and an agent Speaker's is its person. See the command
    /// chain in `docs/architecture.md`.
    ///
    /// It needs appointed authority and ends with it. Switch it on only once
    /// every client of this Senate is 0.10 or later. It is off until then, and
    /// the choice is stored. What was decided before keeps its place either way.
    pub async fn set_command_chain(&self, on: bool) -> Result<(), HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .set_command_chain(on)
            .await
    }
    /// Name the actions that count only if a person approves them in person, for
    /// example `publish` or `delete-repo`. The kernel does not know what they do.
    /// It refuses to approve a proposal of one by a token alone
    /// ([`code::IN_PERSON`](crate::api::code::IN_PERSON)), and to record that one
    /// started whose approval was not in person
    /// ([`Event::in_person`](crate::Event::in_person)). Clients read the list from
    /// [`Me::in_person_actions`](crate::api::Me::in_person_actions).
    ///
    /// The list is stored, replaces the former one and is empty at first. It does
    /// not depend on the command chain, which wants every decision of a person in
    /// person. Like the switches above, the people of this Senate and its Speaker,
    /// only the host can change it: confirm it with whoever leads the Senate.
    pub async fn set_in_person_actions(
        &self,
        actions: std::collections::BTreeSet<Name>,
    ) -> Result<(), HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .set_in_person_actions(actions)
            .await
    }
    /// The same credentials for one call that the person makes themselves, as
    /// this host knows. Say so once it has shown them what they decide by the
    /// call, and never for a call that it passes on for an agent. See
    /// [`InPerson`](crate::InPerson).
    pub fn in_person(
        &self,
        who: &super::Credentials,
        how: crate::InPerson,
    ) -> Result<super::Credentials, HubError> {
        self.govern()?;
        Ok(who.clone().in_person(how))
    }
    /// Set the chair as the host. This is no appointment: the chair
    /// coordinates, and it cannot replace one the Speaker appointed.
    pub async fn set_chair(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
    ) -> Result<crate::api::ChairInfo, HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .set_chair(committee, senator)
            .await
    }
    /// Appoint `senator` chair of `committee` for a Speaker that is a service:
    /// nobody else decides for it. The chair may then give work to the other
    /// agents of whoever runs it.
    ///
    /// A person who is Speaker decides themselves, and so does an agent. The
    /// host asks them and passes their word on with `ops::roles::appoint_chair`
    /// of the `host` feature.
    ///
    /// Appointing the sitting chair again keeps its appointment and writes
    /// nothing, so a service may do it at every start.
    pub async fn appoint_chair(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
    ) -> Result<crate::api::AppointedChair, HubError> {
        self.govern()?;
        self.live
            .as_ref()
            .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
            .appoint_chair_for_service(committee, senator)
            .await
    }

    #[cfg(feature = "log")]
    /// Offline migration of an existing database selected by its filesystem owner.
    /// No running Admin or Client can release the lease to make this succeed.
    pub async fn migrate(
        path: impl AsRef<std::path::Path>,
    ) -> Result<(), crate::storage::LogError> {
        crate::storage::SqliteStore::upgrade(path.as_ref()).await
    }

    /// Reduce the startup grant before handing a handle to a component.
    /// No handle can increase its grant or attach itself to a different kernel.
    pub fn restrict(&self, grant: Administration) -> Result<Arc<Self>, HubError> {
        self.check()?;
        if self.grant != grant && self.grant != Administration::ServicesAndGovernance {
            return Err(HubError::Rejected(
                "cannot increase administrative authority".into(),
            ));
        }
        Ok(Arc::new(Self {
            live: self.live.clone(),
            #[cfg(feature = "fixture")]
            fixture: self.fixture.clone(),
            stopped: self.stopped.clone(),
            grant,
        }))
    }

    pub(super) fn issue(ctx: &super::ops::Context, grant: Administration) -> Self {
        Self {
            live: Some(ctx.hub.clone()),
            #[cfg(feature = "fixture")]
            fixture: None,
            stopped: ctx.stopped.clone(),
            grant,
        }
    }
    /// Offline component probes have no connection to any running kernel.
    pub fn detached() -> Arc<Self> {
        Arc::new(Self {
            live: None,
            #[cfg(feature = "fixture")]
            fixture: None,
            stopped: None,
            grant: Administration::Services,
        })
    }
    #[cfg(feature = "fixture")]
    pub fn fixture(backend: Arc<dyn crate::hub::FixtureBackend>) -> Arc<Self> {
        Arc::new(Self {
            live: None,
            fixture: Some(backend),
            stopped: None,
            grant: Administration::ServicesAndGovernance,
        })
    }
    fn active(&self) -> bool {
        !self.stopped.as_ref().is_some_and(|rx| *rx.borrow())
    }
    fn check(&self) -> Result<(), HubError> {
        self.active()
            .then_some(())
            .ok_or_else(|| HubError::Unavailable(crate::engine::ops::STOPPED.into()))
    }
    fn service(&self) -> Result<(), HubError> {
        self.check()?;
        if self.grant == Administration::Governance {
            return Err(HubError::Rejected("service authority required".into()));
        }
        Ok(())
    }
    fn govern(&self) -> Result<(), HubError> {
        self.check()?;
        if self.grant == Administration::Services {
            return Err(HubError::Rejected("governance authority required".into()));
        }
        Ok(())
    }
    #[cfg(feature = "fixture")]
    fn live(&self) -> &ServerHub {
        self.live.as_deref().expect("running service required")
    }
    // Keep operation futures off the caller's stack, including in deeply
    // nested Speaker turns. The former async-trait boundary boxed them.
    pub fn append(
        &self,
        event: NewEvent,
    ) -> impl std::future::Future<Output = Result<Appended, HubError>> + Send {
        dispatch!(self, service, append(event))
    }
    pub fn read(
        &self,
        committee: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> impl std::future::Future<Output = Result<Vec<Event>, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.read(committee, after, limit).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(vec![]);
            };
            engine.read(committee, after, limit).await
        })
    }
    pub fn get(
        &self,
        committee: &CommitteeId,
        seq: Seq,
    ) -> impl std::future::Future<Output = Result<Option<Event>, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.get(committee, seq).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(None);
            };
            engine.get(committee, seq).await
        })
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        if !self.active() {
            return broadcast::channel(1).1;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.subscribe();
        }
        let Some(engine) = self.live.as_ref() else {
            return broadcast::channel(1).1;
        };
        engine.subscribe()
    }
    pub fn subscribe_joins(&self) -> Option<broadcast::Receiver<(CommitteeId, SenatorName)>> {
        if !self.active() {
            return None;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.subscribe_joins();
        }
        let engine = self.live.as_ref()?;
        engine.subscribe_joins()
    }
    pub fn committees(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<CommitteeId>, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.committees().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(vec![]);
            };
            engine.committees().await
        })
    }
    pub fn roster(&self) -> impl std::future::Future<Output = Result<Roster, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.roster().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(Roster::default());
            };
            engine.roster().await.map(Arc::unwrap_or_clone)
        })
    }
    pub fn is_agent_connected(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> impl std::future::Future<Output = bool> + Send {
        Box::pin(async move {
            if !self.active() {
                return false;
            }
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.is_agent_connected(committee, agent).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return false;
            };
            engine.is_agent_connected(committee, agent).await
        })
    }
    pub fn cursor(
        &self,
        committee: &CommitteeId,
        name: &str,
    ) -> impl std::future::Future<Output = Result<Seq, HubError>> + Send {
        dispatch!(self, check, cursor(committee, name))
    }
    pub fn set_cursor(
        &self,
        committee: &CommitteeId,
        name: &str,
        seq: Seq,
    ) -> impl std::future::Future<Output = Result<(), HubError>> + Send {
        dispatch!(self, service, set_cursor(committee, name, seq))
    }
    pub fn epoch(&self) -> impl std::future::Future<Output = Result<String, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.epoch().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok("empty".into());
            };
            engine.epoch().await
        })
    }
    pub fn put_mirror(
        &self,
        mirror: MirrorRef,
    ) -> impl std::future::Future<Output = Result<(), HubError>> + Send {
        dispatch!(self, service, put_mirror(mirror))
    }
    pub fn mirrors_of_seq(
        &self,
        committee: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> impl std::future::Future<Output = Result<Vec<MirrorRef>, HubError>> + Send {
        dispatch!(self, check, mirrors_of_seq(committee, seq, platform))
    }
    pub fn mirror_of_message(
        &self,
        platform: &str,
        message_ref: &str,
    ) -> impl std::future::Future<Output = Result<Option<MirrorRef>, HubError>> + Send {
        dispatch!(self, check, mirror_of_message(platform, message_ref))
    }
    pub fn committee_agents(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<Vec<SenatorName>, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.committee_agents(committee).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(vec![]);
            };
            engine.committee_agents(committee).await
        })
    }
    pub fn children(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<crate::api::ChildSenate>, HubError>> + Send
    {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.children().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Err(HubError::Unavailable("no running kernel".into()));
            };
            Ok(engine.children())
        })
    }
    pub fn aliases(
        &self,
    ) -> impl std::future::Future<Output = Result<crate::alias::CommitteeAliases, HubError>> + Send
    {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.aliases().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Err(HubError::Unavailable("no running kernel".into()));
            };
            Ok(engine.aliases().await)
        })
    }
    pub fn senate_path(&self) -> Option<crate::senate::SenatePath> {
        if !self.active() {
            return None;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.senate_path();
        }
        let engine = self.live.as_ref()?;
        Some(engine.senate_path())
    }
    pub fn seat_duty_policy(&self) -> crate::SeatDutyPolicy {
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.seat_duty_policy();
        }
        let Some(engine) = self.live.as_ref() else {
            return Default::default();
        };
        engine.seat_duty_policy()
    }
    pub fn set_built_in_triage(&self, _enabled: bool) {
        if self.service().is_err() {
            return;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.set_built_in_triage(_enabled);
        }
        let Some(engine) = self.live.as_ref() else {
            return;
        };
        engine.set_built_in_triage(_enabled)
    }
    pub fn set_built_in_committee_triage(&self, _committee: &CommitteeId, _enabled: bool) {
        if self.service().is_err() {
            return;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.set_built_in_committee_triage(_committee, _enabled);
        }
        let Some(engine) = self.live.as_ref() else {
            return;
        };
        engine.set_built_in_committee_triage(_committee, _enabled)
    }
    pub fn is_committee_private(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<bool, HubError>> + Send {
        dispatch!(self, check, is_committee_private(committee))
    }
    pub fn set_committee_seat(
        &self,
        committee: &CommitteeId,
        change: crate::CommitteeSeatChange,
        id: crate::EventId,
        keep_alias: bool,
    ) -> impl std::future::Future<Output = Result<crate::api::CommitteeSeatInfo, HubError>> + Send
    {
        dispatch!(
            self,
            govern,
            set_committee_seat(committee, change, id, keep_alias)
        )
    }
    pub fn workspace_display_template(
        &self,
    ) -> Option<&crate::committee_seat::WorkspaceDisplayTemplate> {
        if !self.active() {
            return None;
        }
        #[cfg(feature = "fixture")]
        if let Some(mock) = &self.fixture {
            return mock.workspace_display_template();
        }
        let engine = self.live.as_ref()?;
        engine.workspace_display_template()
    }
    pub fn committee_seat_policy(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<crate::api::CommitteeSeatPolicyInfo, HubError>> + Send
    {
        dispatch!(self, check, committee_seat_policy(committee))
    }
    pub fn set_committee_seat_policy(
        &self,
        committee: &CommitteeId,
        change: crate::CommitteeSeatPolicyChange,
        id: crate::EventId,
    ) -> impl std::future::Future<Output = Result<crate::api::CommitteeSeatPolicyInfo, HubError>> + Send
    {
        dispatch!(
            self,
            govern,
            set_committee_seat_policy(committee, change, id)
        )
    }
    pub fn may_govern_committee(
        &self,
        person: &crate::Name,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<bool, HubError>> + Send {
        dispatch!(self, check, may_govern_committee(person, committee))
    }
    pub fn external_bot_seats(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<crate::ExternalBotSeatFold, HubError>> + Send
    {
        dispatch!(self, check, external_bot_seats(committee))
    }
    pub fn set_external_bot_seat(
        &self,
        committee: &CommitteeId,
        change: crate::ExternalBotSeatChange,
        id: crate::EventId,
    ) -> impl std::future::Future<Output = Result<crate::api::ExternalBotSeatInfo, HubError>> + Send
    {
        dispatch!(self, govern, set_external_bot_seat(committee, change, id))
    }
    pub fn committee_chair(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<Option<SenatorName>, HubError>> + Send {
        dispatch!(self, check, committee_chair(committee))
    }
    pub fn resolve_and_append(
        &self,
        event: NewEvent,
    ) -> impl std::future::Future<Output = Result<Appended, HubError>> + Send {
        dispatch!(self, service, resolve_and_append(event))
    }
    pub fn delegation_presence(
        &self,
        committee: &CommitteeId,
        owner: &Name,
    ) -> impl std::future::Future<Output = Result<DelegationPresence, HubError>> + Send {
        dispatch!(self, check, delegation_presence(committee, owner))
    }
    pub fn thread(
        &self,
        committee: &CommitteeId,
        root: Seq,
    ) -> impl std::future::Future<Output = Result<Vec<Event>, HubError>> + Send {
        dispatch!(self, check, thread(committee, root))
    }
    pub fn bindings(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<Event>, HubError>> + Send {
        Box::pin(async move {
            self.check()?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.bindings().await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Ok(vec![]);
            };
            engine.bindings().await
        })
    }
    pub fn search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
    ) -> impl std::future::Future<Output = Result<Vec<Event>, HubError>> + Send {
        dispatch!(self, check, search(committee, query, limit))
    }
    pub fn memory_search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
        all: bool,
    ) -> impl std::future::Future<Output = Result<Vec<MemoryHit>, HubError>> + Send {
        dispatch!(self, check, memory_search(committee, query, limit, all))
    }
    pub fn brief(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<Brief, HubError>> + Send {
        dispatch!(self, check, brief(committee))
    }
    pub fn tasks(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<TaskBoard, HubError>> + Send {
        dispatch!(self, check, tasks(committee))
    }
    pub fn presence(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<PresencePage, HubError>> + Send {
        dispatch!(self, check, presence(committee))
    }
    pub fn latest_checkpoint(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> impl std::future::Future<Output = Result<Option<CheckpointRecord>, HubError>> + Send {
        dispatch!(self, check, latest_checkpoint(committee, agent))
    }
    pub fn mark_taken_over(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> impl std::future::Future<Output = Result<Option<Event>, HubError>> + Send {
        dispatch!(self, service, mark_taken_over(committee, agent))
    }
    pub fn reassign(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
        new_owner: &SenatorName,
        by: &Name,
    ) -> impl std::future::Future<Output = Result<Option<Event>, HubError>> + Send {
        dispatch!(self, service, reassign(committee, agent, new_owner, by))
    }
    pub fn proposals(
        &self,
        committee: &CommitteeId,
        state: crate::api::ProposalStateFilter,
    ) -> impl std::future::Future<Output = Result<crate::api::ProposalsPage, HubError>> + Send {
        dispatch!(self, check, proposals(committee, state))
    }
    pub fn proposal(
        &self,
        committee: &CommitteeId,
        root_seq: Seq,
    ) -> impl std::future::Future<Output = Result<Option<crate::api::ProposalDetail>, HubError>> + Send
    {
        dispatch!(self, check, proposal(committee, root_seq))
    }
    pub fn resolve_proposal(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        root_seq: Seq,
        req: crate::api::ResolveProposalRequest,
    ) -> impl std::future::Future<Output = Result<crate::api::ResolveProposalResponse, HubError>> + Send
    {
        dispatch!(
            self,
            govern,
            resolve_proposal(actor, committee, root_seq, req)
        )
    }
    pub fn agendas(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<crate::api::AgendasPage, HubError>> + Send {
        dispatch!(self, check, agendas(committee))
    }
    pub fn put_agenda(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        req: crate::api::PutAgendaRequest,
    ) -> impl std::future::Future<Output = Result<crate::AgendaRecord, HubError>> + Send {
        dispatch!(self, govern, put_agenda(actor, committee, name, req))
    }
    pub fn orders(
        &self,
        committee: &CommitteeId,
    ) -> impl std::future::Future<Output = Result<crate::api::OrdersPage, HubError>> + Send {
        dispatch!(self, check, orders(committee))
    }
    pub fn run_order(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        req: crate::api::RunOrderRequest,
    ) -> impl std::future::Future<Output = Result<crate::api::RunOrderResponse, HubError>> + Send
    {
        dispatch!(self, govern, run_order(actor, committee, name, req))
    }
    pub fn put_order_state(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        change: crate::api::OrderStateChange,
    ) -> impl std::future::Future<Output = Result<crate::StandingOrderRecord, HubError>> + Send
    {
        dispatch!(
            self,
            govern,
            put_order_state(actor, committee, name, change)
        )
    }
    pub fn order_matters(
        &self,
        committee: &CommitteeId,
        name: &Name,
    ) -> impl std::future::Future<Output = Result<crate::api::PendingMattersPage, HubError>> + Send
    {
        dispatch!(self, check, order_matters(committee, name))
    }
    pub fn delete_order_matter(
        &self,
        actor: &Name,
        committee: &CommitteeId,
        name: &Name,
        matter: &str,
    ) -> impl std::future::Future<Output = Result<bool, HubError>> + Send {
        dispatch!(
            self,
            govern,
            delete_order_matter(actor, committee, name, matter)
        )
    }

    pub fn speaker_seat(&self) -> Option<&SpeakerSeat> {
        if !self.active() {
            return None;
        }
        self.live.as_ref()?.speaker_seat()
    }
    pub fn office(&self) -> Option<Office> {
        if !self.active() {
            return None;
        }
        self.live.as_ref()?.office()
    }
    pub fn parent(&self) -> Option<SenatePath> {
        if !self.active() {
            return None;
        }
        self.live.as_ref()?.parent()
    }
    pub fn roster_now(&self) -> Roster {
        if !self.active() {
            return Roster::default();
        }
        self.live
            .as_ref()
            .map(|s| Arc::unwrap_or_clone(s.roster_now()))
            .unwrap_or_default()
    }
    pub fn committees_by_archive(
        &self,
    ) -> impl std::future::Future<Output = Result<(Vec<CommitteeId>, Vec<CommitteeId>), HubError>> + Send
    {
        Box::pin(async move {
            self.check()?;
            self.live
                .as_ref()
                .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
                .committees_by_archive()
                .await
        })
    }
    pub fn set_parent(&self, parent: SenatePath) -> bool {
        self.service().is_ok() && self.live.as_ref().is_some_and(|h| h.set_parent(parent))
    }
    pub fn triage_deterministic_root(
        &self,
        event: &Event,
    ) -> impl std::future::Future<Output = Result<Option<TriagePayload>, HubError>> + Send {
        Box::pin(async move {
            self.service()?;
            self.live
                .as_ref()
                .ok_or_else(|| HubError::Unavailable("no running kernel".into()))?
                .triage_root(event, false)
                .await
        })
    }
    fn state_key(&self, key: &str) -> Result<(), HubError> {
        self.service()?;
        let host = key
            .strip_prefix(registry::HOST)
            .and_then(|rest| rest.split_once(':'))
            .is_some_and(|(name, _)| !name.is_empty());
        if host
            || [
                "speaker:direct-approval:v1:",
                "presence-card:",
                "uplink:",
                "gateway:bind:v1:",
                "gateway:pending-bind:v1:",
            ]
            .iter()
            .any(|p| key.starts_with(p))
        {
            Ok(())
        } else {
            Err(HubError::Rejected("not a service checkpoint".into()))
        }
    }
    /// Checkpoints whose key starts with `prefix`. See
    /// [`save_checkpoint`](Self::save_checkpoint) for the keys allowed.
    pub fn checkpoints(
        &self,
        prefix: &str,
    ) -> impl std::future::Future<Output = Result<Vec<(String, Value)>, HubError>> + Send {
        Box::pin(async move {
            self.state_key(prefix)?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.registry(prefix).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Err(HubError::Unavailable("no running kernel".into()));
            };
            engine.registry(prefix).await
        })
    }
    /// Keep `value` beside the log, or remove it with `None`. It is no event
    /// and carries no authority.
    ///
    /// Name a checkpoint of your own `host:<name>:<key>`, where `<name>` is the
    /// component it belongs to. SINS never uses keys that start with `host:`.
    /// Any other key is refused, except a few names from earlier versions.
    pub fn save_checkpoint(
        &self,
        key: &str,
        value: Option<Value>,
    ) -> impl std::future::Future<Output = Result<(), HubError>> + Send {
        Box::pin(async move {
            self.state_key(key)?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                return mock.put_registry(key, value).await;
            }
            let Some(engine) = self.live.as_ref() else {
                return Err(HubError::Unavailable("no running kernel".into()));
            };
            engine.put_registry(key, value).await
        })
    }
    /// The checkpoint under exactly `key`. No other key is read.
    pub fn checkpoint(
        &self,
        key: &str,
    ) -> impl std::future::Future<Output = Result<Option<Value>, HubError>> + Send {
        Box::pin(async move {
            self.state_key(key)?;
            #[cfg(feature = "fixture")]
            if let Some(mock) = &self.fixture {
                let entries = mock.registry(key).await?;
                return Ok(entries.into_iter().find(|(k, _)| k == key).map(|(_, v)| v));
            }
            let Some(engine) = self.live.as_ref() else {
                return Err(HubError::Unavailable("no running kernel".into()));
            };
            engine.registry_value(key).await
        })
    }
}
