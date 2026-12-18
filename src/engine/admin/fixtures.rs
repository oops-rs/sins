//! Test controls are absent from the normal dependency graph.
use super::*;
use crate::engine::hub::{ActionSweep, LiveStream, NewIntelligentTask};
use crate::{
    DigestTrigger, DocketPage, Locale, RosterError,
    api::{ChairInfo, ChildSeat, ChildSenate, ExecutionProxyGrant, Heartbeat, Secretaries},
    secretary_work::IntelligentTaskItem,
};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
impl Admin {
    pub async fn fixture_registry(&self, prefix: &str) -> Result<Vec<(String, Value)>, HubError> {
        self.check()?;
        self.live().registry(prefix).await
    }
    pub async fn fixture_put_registry(
        &self,
        key: &str,
        value: Option<Value>,
    ) -> Result<(), HubError> {
        self.check()?;
        self.live().put_registry(key, value).await
    }

    pub fn child_snapshot(&self) -> Vec<ChildSenate> {
        ServerHub::children(self.live())
    }
    pub async fn set_secretaries(
        &self,
        principal: SenatorName,
        secretaries: Vec<SenatorName>,
    ) -> Result<Secretaries, HubError> {
        ServerHub::set_secretaries(self.live(), principal, secretaries).await
    }
    pub async fn docket(&self, id: &CommitteeId) -> Result<DocketPage, HubError> {
        ServerHub::docket(self.live(), id).await
    }
    pub fn built_in(&self) -> Option<&SenatorName> {
        ServerHub::built_in(self.live())
    }
    pub fn set_external_triager(&self, senator: SenatorName, enabled: bool) {
        ServerHub::set_external_triager(self.live(), senator, enabled)
    }
    pub fn is_triaged(&self, committee: Option<&CommitteeId>) -> bool {
        ServerHub::is_triaged(self.live(), committee)
    }
    pub fn notes(&self) -> &[String] {
        ServerHub::notes(self.live())
    }
    pub async fn register_child(&self, child: ChildSenate) -> Result<ChildSenate, HubError> {
        ServerHub::register_child(self.live(), child).await
    }
    pub async fn set_child_seats(&self, name: &Name, seats: Vec<ChildSeat>) -> Option<ChildSenate> {
        ServerHub::set_child_seats(self.live(), name, seats).await
    }
    pub fn secretaries(&self) -> Secretaries {
        ServerHub::secretaries(self.live())
    }
    pub async fn set_secretaries_with_proxies(
        &self,
        principal: SenatorName,
        secretaries: Vec<SenatorName>,
        execution_proxies: Option<Vec<ExecutionProxyGrant>>,
    ) -> Result<Secretaries, HubError> {
        ServerHub::set_secretaries_with_proxies(
            self.live(),
            principal,
            secretaries,
            execution_proxies,
        )
        .await
    }
    pub async fn duties(
        &self,
        committee: &CommitteeId,
    ) -> Result<BTreeMap<SenatorName, String>, HubError> {
        ServerHub::duties(self.live(), committee).await
    }
    pub async fn chair(&self, committee: &CommitteeId) -> Result<ChairInfo, HubError> {
        ServerHub::chair(self.live(), committee).await
    }
    pub fn senate_name(&self) -> &Name {
        ServerHub::senate_name(self.live())
    }
    pub async fn chair_docket(&self, committee: &CommitteeId) -> Result<DocketPage, HubError> {
        ServerHub::chair_docket(self.live(), committee).await
    }
    pub async fn head(&self, committee: &CommitteeId) -> Result<Seq, HubError> {
        ServerHub::head(self.live(), committee).await
    }
    pub fn locale(&self) -> Locale {
        ServerHub::locale(self.live())
    }
    pub async fn act_as(&self, person: &Name, senator: &SenatorName) -> Result<bool, RosterError> {
        ServerHub::act_as(self.live(), person, senator).await
    }
    pub async fn take_seat(&self, committee: &CommitteeId, senator: &SenatorName) {
        ServerHub::take_seat(self.live(), committee, senator).await
    }
    pub async fn open_stream(
        &self,
        committee: &CommitteeId,
        agent: Option<&SenatorName>,
        person: Option<&Name>,
    ) -> Result<LiveStream, HubError> {
        ServerHub::open_stream(self.live(), committee, agent, person).await
    }
    pub async fn owned_cursor(
        &self,
        committee: &CommitteeId,
        owner: &SenatorName,
        name: &str,
    ) -> Result<Seq, HubError> {
        ServerHub::owned_cursor(self.live(), committee, owner, name).await
    }
    pub async fn record_heartbeat(
        &self,
        committee: &CommitteeId,
        heartbeat: Heartbeat,
    ) -> Result<(), HubError> {
        ServerHub::record_heartbeat(self.live(), committee, heartbeat).await
    }
    pub async fn committee_visibility(
        &self,
        committee: &CommitteeId,
    ) -> Result<crate::api::CommitteeVisibilityInfo, HubError> {
        ServerHub::committee_visibility(self.live(), committee).await
    }
    pub async fn close_gone_seat_questions(
        &self,
        committee: &CommitteeId,
    ) -> Result<usize, HubError> {
        ServerHub::close_gone_seat_questions(self.live(), committee).await
    }
    pub async fn last_heartbeat(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<crate::storage::HeartbeatRecord>, HubError> {
        ServerHub::last_heartbeat(self.live(), committee, agent).await
    }
    pub async fn enqueue_intelligent_task(
        &self,
        spec: NewIntelligentTask,
    ) -> Result<(IntelligentTaskItem, bool), HubError> {
        ServerHub::enqueue_intelligent_task(self.live(), spec).await
    }
    pub async fn scan_due_memory_tasks(
        &self,
        committee: Option<&CommitteeId>,
        trigger: DigestTrigger,
    ) -> Result<Vec<IntelligentTaskItem>, HubError> {
        ServerHub::scan_due_memory_tasks(self.live(), committee, trigger).await
    }
    pub async fn sweep_actions(
        &self,
        committee: &CommitteeId,
        now: DateTime<Utc>,
    ) -> Result<ActionSweep, HubError> {
        ServerHub::sweep_actions(self.live(), committee, now).await
    }

    pub async fn run_watchdog(
        &self,
        config: &crate::engine::WatchdogConfig,
        now: DateTime<Utc>,
    ) -> Result<crate::engine::watchdog::WatchdogReport, HubError> {
        crate::engine::watchdog::Watchdog::run_once(self.live(), config, now).await
    }
}
