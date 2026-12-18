//! Read-only projection owned by the host. Feed signals never carry events.
use super::ServerHub;
use crate::api::{ChairInfo, ChildSenate, PresencePage, ThreadsPage, ThreadsQuery};
use crate::{CommitteeId, DocketPage, Event, HubError, Name, Office, SenatePath, SenatorName, Seq};
use std::{collections::BTreeSet, sync::Arc};
#[cfg(feature = "host")]
use tokio::sync::broadcast;
use tokio::sync::watch;

#[cfg(feature = "host")]
pub struct Observation {
    hub: std::sync::Weak<ServerHub>,
    stop: watch::Receiver<bool>,
}
#[cfg(feature = "host")]
impl Observation {
    pub(crate) fn new(hub: &Arc<ServerHub>, stop: watch::Receiver<bool>) -> Self {
        Self {
            hub: Arc::downgrade(hub),
            stop,
        }
    }
    pub fn reader(&self, allow: Option<&BTreeSet<CommitteeId>>, topology: bool) -> Option<Reader> {
        if *self.stop.borrow() {
            return None;
        }
        Some(Reader {
            hub: self.hub.upgrade()?,
            stop: self.stop.clone(),
            allow: allow.cloned(),
            topology,
        })
    }
    /// Subscribe synchronously before the snapshot to avoid a gap. Lag
    /// requires refresh just as a normal change does.
    pub fn changes(&self, allow: Option<&BTreeSet<CommitteeId>>) -> broadcast::Receiver<()> {
        let (tx, rx) = broadcast::channel(1);
        let Some(hub) = self.hub.upgrade() else {
            return rx;
        };
        let mut input = hub.subscribe();
        let mut stop = self.stop.clone();
        let allow = allow.cloned();
        tokio::spawn(async move {
            while !*stop.borrow() {
                tokio::select! {
                    _=tx.closed()=>break,
                    _=stop.changed()=>break,
                    change=input.recv()=>match change {
                        Err(broadcast::error::RecvError::Closed)=>break,
                        Ok(event) if allow.as_ref().is_some_and(|a|!a.contains(&event.committee))=>continue,
                        _=>{if tx.send(()).is_err(){break;}}
                    }
                }
            }
        });
        rx
    }
}
pub struct Reader {
    hub: Arc<ServerHub>,
    stop: watch::Receiver<bool>,
    allow: Option<BTreeSet<CommitteeId>>,
    topology: bool,
}
impl Reader {
    pub(super) fn for_owner(
        ctx: &super::ops::Context,
        allow: Option<BTreeSet<CommitteeId>>,
        topology: bool,
    ) -> Self {
        Self {
            hub: ctx.hub.clone(),
            stop: ctx.stopped.clone().expect("running kernel"),
            allow,
            topology,
        }
    }
    fn allowed(&self, id: &CommitteeId) -> bool {
        !*self.stop.borrow() && self.allow.as_ref().is_none_or(|set| set.contains(id))
    }
    pub async fn is_committee_private(&self, id: &CommitteeId) -> Result<bool, HubError> {
        Ok(!self.allowed(id) || self.hub.is_committee_private(id).await? || *self.stop.borrow())
    }
    async fn admit(&self, id: &CommitteeId) -> Result<(), HubError> {
        if self.is_committee_private(id).await? {
            return Err(HubError::Rejected("observation scope changed".into()));
        }
        Ok(())
    }
    pub async fn committees_by_archive(
        &self,
    ) -> Result<(Vec<CommitteeId>, Vec<CommitteeId>), HubError> {
        let (open, archived) = self.hub.committees_by_archive().await?;
        let mut visible = (Vec::new(), Vec::new());
        for id in open {
            if !self.is_committee_private(&id).await? {
                visible.0.push(id);
            }
        }
        for id in archived {
            if !self.is_committee_private(&id).await? {
                visible.1.push(id);
            }
        }
        Ok(visible)
    }
    pub fn has_desk(&self) -> bool {
        !*self.stop.borrow() && self.hub.office().is_some_and(|o| o.desk_owner().is_some())
    }
    pub fn is_person(&self, name: &SenatorName) -> bool {
        !*self.stop.borrow() && self.hub.roster_now().is_person(name)
    }
    pub fn office(&self) -> Option<Office> {
        if self.topology && !*self.stop.borrow() {
            self.hub.office()
        } else {
            None
        }
    }
    pub fn senate_name(&self) -> &Name {
        self.hub.senate_name()
    }
    pub fn parent(&self) -> Option<SenatePath> {
        if self.topology && !*self.stop.borrow() {
            self.hub.parent()
        } else {
            None
        }
    }
    pub fn children(&self) -> Vec<ChildSenate> {
        if self.topology && !*self.stop.borrow() {
            self.hub.children()
        } else {
            vec![]
        }
    }
    pub async fn aliases(&self) -> Result<crate::alias::CommitteeAliases, HubError> {
        let mut aliases = self.hub.aliases().await;
        let mut visible = BTreeSet::new();
        let candidates = aliases.iter().map(|a| a.committee).collect::<BTreeSet<_>>();
        for id in candidates {
            if !self.is_committee_private(&id).await? {
                visible.insert(id);
            }
        }
        aliases.retain_committees(|id| visible.contains(id));
        Ok(aliases)
    }
    pub async fn read(
        &self,
        id: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Event>, HubError> {
        self.admit(id).await?;
        let result = self.hub.read(id, after, limit).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn get(&self, id: &CommitteeId, seq: Seq) -> Result<Option<Event>, HubError> {
        self.admit(id).await?;
        let result = self.hub.get(id, seq).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn head(&self, id: &CommitteeId) -> Result<Seq, HubError> {
        self.admit(id).await?;
        let result = self.hub.head(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn presence(&self, id: &CommitteeId) -> Result<PresencePage, HubError> {
        self.admit(id).await?;
        let result = self.hub.presence(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn committee_agents(&self, id: &CommitteeId) -> Result<Vec<SenatorName>, HubError> {
        self.admit(id).await?;
        let result = self.hub.committee_agents(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn retired_seats(
        &self,
        id: &CommitteeId,
    ) -> Result<Vec<(SenatorName, Seq)>, HubError> {
        self.admit(id).await?;
        let result = self.hub.retired_seats(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn chair(&self, id: &CommitteeId) -> Result<ChairInfo, HubError> {
        self.admit(id).await?;
        let result = self.hub.chair(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn docket(&self, id: &CommitteeId) -> Result<DocketPage, HubError> {
        self.admit(id).await?;
        let result = self.hub.docket(id).await?;
        self.admit(id).await?;
        Ok(result)
    }
    pub async fn committee_threads(
        &self,
        id: &CommitteeId,
        query: &ThreadsQuery,
    ) -> Result<ThreadsPage, HubError> {
        self.admit(id).await?;
        let result = self.hub.committee_threads(id, query, |_| false).await?;
        self.admit(id).await?;
        Ok(result)
    }
}
