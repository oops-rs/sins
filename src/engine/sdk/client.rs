use crate::api::{ChairInfo, Heartbeat};
use crate::engine::{ApiFailure, Client, Credentials, ops};
use crate::procedure::{PutChair, RunServiceTask, SendHeartbeat, ServiceRun};
use crate::{EventId, SenatorName, Seq};

impl Client {
    /// Explicitly announce one local session at cursor zero, then name its
    /// agent as chair. Both calls check the caller's current authority.
    ///
    /// This is no appointment. The chair coordinates, and gets no authority to
    /// assign work to other agents.
    ///
    /// Naming the agent that was named last writes nothing, so a service may do
    /// this at every start.
    ///
    /// These steps are not atomic. If naming the chair fails, the heartbeat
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
    ///
    /// The callback runs inside this call. Dropping the call meanwhile, as a
    /// timeout around it does, stops the callback at its next `await`. Its slot
    /// stays spent and [`Claimed`](crate::procedure::ServiceRunStatus::Claimed), and
    /// no retry runs it again. To stop waiting without that, spawn the call and
    /// put the timeout on its task.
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
