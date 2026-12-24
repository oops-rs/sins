use super::{ServerHub, finish, log_error};
use crate::{
    CommitteeId, HubError, Kind, engine::registry, joint::JointCommittee, storage::LogError,
};
use std::sync::Arc;

const PREFIX: &str = "joint:";

/// The standing mandates that had not ended when they were read. An end is
/// final and a name is never used again, so only a change calls for reading
/// them again. One that expires meanwhile stays until then.
pub(crate) struct OpenJoints {
    /// Whether any mandate was ever stored, ended ones included.
    pub any: bool,
    pub open: Vec<JointCommittee>,
}

/// Empty until read, and again before each change. Its lock is held while
/// reading and while changing, so a read never misses a change under way.
pub(super) type JointCache = Arc<tokio::sync::Mutex<Option<Arc<OpenJoints>>>>;

pub(super) fn is_joint(key: &str) -> bool {
    key.starts_with(PREFIX)
}

impl ServerHub {
    pub(crate) async fn joint_event(
        &self,
        committee: &crate::CommitteeId,
        id: &crate::EventId,
    ) -> Result<Option<crate::Event>, HubError> {
        self.store.get_by_id(committee, id).await.map_err(log_error)
    }

    /// Every mandate stored, ended ones included.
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

    /// The mandates to choose from. Confirm the choice with
    /// [`Self::first_covering`] before relying on it.
    pub(crate) async fn open_joints(&self) -> Result<Arc<OpenJoints>, HubError> {
        let mut cache = self.open_joints.lock().await;
        if let Some(known) = &*cache {
            return Ok(known.clone());
        }
        let mut open = self.joints().await?;
        let any = !open.is_empty();
        let now = chrono::Utc::now();
        open.retain(|joint| joint.ended(now).is_none());
        Ok(cache.insert(Arc::new(OpenJoints { any, open })).clone())
    }

    /// The first of `candidates` that, as stored now, covers a message of
    /// this kind between the two committees.
    pub(crate) async fn first_covering(
        &self,
        candidates: Vec<&JointCommittee>,
        from: &CommitteeId,
        to: &CommitteeId,
        kind: &Kind,
    ) -> Result<Option<JointCommittee>, HubError> {
        for known in candidates {
            let stored = registry::joint(self.store.as_ref(), &known.mandate.name)
                .await
                .map_err(log_error)?;
            if let Some(joint) = stored
                && joint.covers(from, to, kind, chrono::Utc::now())
            {
                return Ok(Some(joint));
            }
        }
        Ok(None)
    }

    /// Run a write that changes a mandate. It finishes even if the caller
    /// goes away, so that no read falls between it and its effect.
    pub(super) async fn change_joints<T: Send + 'static>(
        &self,
        write: impl Future<Output = Result<T, LogError>> + Send + 'static,
    ) -> Result<T, HubError> {
        let cache = self.open_joints.clone();
        finish(async move {
            let mut cache = cache.lock().await;
            *cache = None;
            write.await
        })
        .await
    }
}

#[cfg(feature = "host")]
impl ServerHub {
    /// The mandate `name`, whether or not it has ended.
    pub(crate) async fn joint(
        &self,
        name: &CommitteeId,
    ) -> Result<Option<JointCommittee>, HubError> {
        registry::joint(self.store.as_ref(), name)
            .await
            .map_err(log_error)
    }

    pub(crate) async fn insert_joint(&self, joint: &JointCommittee) -> Result<bool, HubError> {
        let value = serde_json::to_value(joint).map_err(|e| HubError::Other(Box::new(e)))?;
        let key = format!("{PREFIX}{}", joint.mandate.name);
        let store = self.store.clone();
        self.change_joints(async move { store.insert_registry(&key, value).await })
            .await
    }

    /// The gate every change of a mandate holds from its read to its save.
    pub(crate) async fn joint_lock(&self) -> super::DecisionGuard {
        Arc::new(self.joint_gate.clone().lock_owned().await)
    }

    /// Store what `gate` orders. The write keeps `gate` until it is done,
    /// also when its caller goes away, so the next change reads this one.
    pub(crate) async fn save_joint(
        &self,
        gate: &super::DecisionGuard,
        joint: &JointCommittee,
    ) -> Result<(), HubError> {
        let value = serde_json::to_value(joint).map_err(|e| HubError::Other(Box::new(e)))?;
        let key = format!("{PREFIX}{}", joint.mandate.name);
        // A committee's writer relies on a mandate only while holding this.
        let personal = self.seats.personal_gate.clone().write_owned().await;
        let (gate, store) = (gate.clone(), self.store.clone());
        self.change_joints(async move {
            let (_gate, _personal) = (gate, personal);
            store.put_registry(&key, Some(value)).await
        })
        .await
    }
}
