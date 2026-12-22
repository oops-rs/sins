use super::{ServerHub, log_error};
use crate::{HubError, joint::JointCommittee};

const PREFIX: &str = "joint:";

impl ServerHub {
    pub(crate) async fn joint_event(
        &self,
        committee: &crate::CommitteeId,
        id: &crate::EventId,
    ) -> Result<Option<crate::Event>, HubError> {
        self.store.get_by_id(committee, id).await.map_err(log_error)
    }

    pub(crate) async fn joints(&self) -> Result<Vec<JointCommittee>, HubError> {
        self.store
            .registry(PREFIX)
            .await
            .map_err(log_error)?
            .into_iter()
            .map(|(_, value)| {
                serde_json::from_value(value).map_err(|e| HubError::Other(Box::new(e)))
            })
            .collect()
    }
}

#[cfg(feature = "host")]
impl ServerHub {
    pub(crate) async fn insert_joint(&self, joint: &JointCommittee) -> Result<bool, HubError> {
        let value = serde_json::to_value(joint).map_err(|e| HubError::Other(Box::new(e)))?;
        self.store
            .insert_registry(&format!("{PREFIX}{}", joint.mandate.name), value)
            .await
            .map_err(log_error)
    }

    pub(crate) async fn save_joint(&self, joint: &JointCommittee) -> Result<(), HubError> {
        let value = serde_json::to_value(joint).map_err(|e| HubError::Other(Box::new(e)))?;
        // A committee's writer relies on a mandate only while holding this.
        let _gate = self.seats.personal_gate.write().await;
        self.store
            .put_registry(&format!("{PREFIX}{}", joint.mandate.name), Some(value))
            .await
            .map_err(log_error)
    }
}
