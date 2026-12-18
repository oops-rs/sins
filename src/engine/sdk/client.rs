use crate::api::{ChairInfo, Heartbeat};
use crate::engine::{ApiFailure, Client, Credentials, ops};
use crate::procedure::{PutChair, RunServiceTask, SendHeartbeat, ServiceRun};
use crate::{EventId, SenatorName, Seq};

impl Client {
    /// Explicitly announce one local session at cursor zero, then appoint
    /// its agent as chair. Both calls check the caller's current authority.
    ///
    /// These steps are not atomic. If appointment fails, the heartbeat
    /// still stands. Use [SendHeartbeat] directly for an existing session
    /// with its own cursor or to refresh presence.
    pub async fn join_as_chair(
        &self,
        who: &Credentials,
        committee: &str,
        agent: &str,
    ) -> Result<ChairInfo, ApiFailure> {
        let committee = ops::committee_id(committee)?;
        let senator = agent
            .parse::<SenatorName>()
            .map_err(|e| ApiFailure::bad_request(e.to_string()))?;
        let beat = Heartbeat {
            agent: senator.clone(),
            sessions: 1,
            cursor: Seq::ZERO,
            dir: None,
            branch: None,
            left: false,
            paused: false,
            hosted: None,
        };
        self.invoke(who, SendHeartbeat(committee.clone(), beat))
            .await?;
        self.invoke(
            who,
            PutChair {
                committee,
                senator,
                acted_by: None,
            },
        )
        .await
    }

    /// Invoke a preconfigured service task. Retry with the same zero-based
    /// slot to inspect its status without repeating the work.
    pub async fn run_service_task(
        &self,
        who: &Credentials,
        policy_id: &EventId,
        slot: u8,
    ) -> Result<ServiceRun, ApiFailure> {
        self.invoke(
            who,
            RunServiceTask {
                policy_id: policy_id.clone(),
                slot,
            },
        )
        .await
    }
}
