use super::{ServerHub, finish, log_error};
#[cfg(feature = "host")]
use crate::{
    Address, EventId, NewEvent,
    conference::Unrecorded,
    engine::{
        auth::consequence,
        hub::closings::{Outcome, Turn},
    },
};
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
type MandateUsers = tokio::sync::OwnedRwLockWriteGuard<()>;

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

    /// Wait for what the committees' writers are storing under a mandate, and
    /// let them store no more until the guard is gone: they rely on a
    /// mandate only while they hold the other side of this lock.
    pub(crate) async fn mandate_users(&self) -> MandateUsers {
        self.seats.authority_gate.clone().write_owned().await
    }

    /// Store what a call decided under `gate` and `users`. A mandate that will
    /// owe a note is marked for the server before the write, which is why a
    /// lost answer or a caller that goes away needs no restart.
    pub(crate) async fn save_joint(
        &self,
        gate: &super::DecisionGuard,
        users: MandateUsers,
        joint: &JointCommittee,
    ) -> Result<(), HubError> {
        if !joint.owed.is_empty() {
            self.mark_mandate(&joint.mandate.name);
        }
        self.store_joint(gate, users, joint).await
    }

    /// Store what `gate` orders. The write keeps `gate` until it is done,
    /// also when its caller goes away, so the next change reads this one.
    async fn store_joint(
        &self,
        gate: &super::DecisionGuard,
        users: MandateUsers,
        joint: &JointCommittee,
    ) -> Result<(), HubError> {
        let value = serde_json::to_value(joint).map_err(|e| HubError::Other(Box::new(e)))?;
        let key = format!("{PREFIX}{}", joint.mandate.name);
        let (gate, store) = (gate.clone(), self.store.clone());
        self.change_joints(async move {
            let (_gate, _users) = (gate, users);
            store.put_registry(&key, Some(value)).await
        })
        .await
    }

    /// The mandates that owe a note, for the start of the server.
    pub(super) async fn mandates_owing(&self) -> Result<Vec<CommitteeId>, HubError> {
        Ok(self
            .joints()
            .await?
            .into_iter()
            .filter(|joint| !joint.owed.is_empty())
            .map(|joint| joint.mandate.name)
            .collect())
    }

    /// Write the note of a dissolution to each member committee that is
    /// still owed it, as the server. Returns the mandate as stored
    /// afterwards, and whether the result of a write is unknown, in which
    /// case the mandate still owes it. `None`: there is no such mandate. See
    /// [`crate::engine::hub::closings`] for the steps and the locks.
    async fn settle_mandate(
        &self,
        name: &CommitteeId,
        turn: Option<Turn<'_>>,
    ) -> Result<Option<(JointCommittee, bool)>, HubError> {
        consequence(async {
            let _turn = self.closings.turn(turn).await;
            let gate = self.joint_lock().await;
            let Some(joint) = self.joint(name).await? else {
                return Ok(None);
            };
            drop(gate);
            let Some(body) = joint.roll_up(joint.summary.as_deref(), self.locale()) else {
                return Ok(Some((joint, false)));
            };
            if joint.owed.is_empty() {
                return Ok(Some((joint, false)));
            }
            let ended = joint
                .dissolved_at
                .map_or(0, |t| t.timestamp_millis().cast_unsigned());
            // The note's text and ID follow from the record, so writing it
            // again stores nothing new. One committee that does not answer
            // costs one timeout, however many there are.
            let notes = joint.owed.iter().map(|committee| {
                let note = NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, &body)
                    .with_id(EventId::derived(
                        ended,
                        &format!("joint-dissolved:{name}:{committee}"),
                    ));
                async move { self.settle_owed(&note).await }
            });
            let outcomes = futures::future::join_all(notes).await;

            let gate = self.joint_lock().await;
            let Some(mut stored) = self.joint(name).await? else {
                return Ok(None);
            };
            let (mut changed, mut unknown) = (false, false);
            for (committee, outcome) in joint.owed.iter().zip(outcomes) {
                if let Outcome::Unknown(error) = &outcome {
                    tracing::warn!(%committee, joint = %name, %error, "closings: a mandate still owes its note");
                    unknown = true;
                    continue;
                }
                changed = true;
                stored.owed.retain(|owed| owed != committee);
                if let Outcome::Refused(reason) = outcome {
                    tracing::warn!(%committee, joint = %name, "the note of the dissolution was refused: {reason}");
                    stored.unrecorded.push(Unrecorded {
                        committee: committee.clone(),
                        reason,
                    });
                }
            }
            if changed {
                let users = self.mandate_users().await;
                self.store_joint(&gate, users, &stored).await?;
            }
            Ok(Some((stored, unknown)))
        })
        .await
    }

    /// Let go of the gate, then write the notes a stored dissolution owes and
    /// answer with the mandate as it stands then. The end is stored, so a
    /// note that could not be written is no error: the mandate lists it as
    /// owed and the task goes on.
    pub(crate) async fn conclude_mandate(
        &self,
        gate: super::DecisionGuard,
        joint: JointCommittee,
    ) -> JointCommittee {
        if joint.owed.is_empty() {
            return joint;
        }
        // Never wait for the closings lock while holding a gate.
        let turn = self.closings.take();
        drop(gate);
        let name = &joint.mandate.name;
        match self.settle_mandate(name, turn).await {
            Ok(Some((stored, unknown))) => {
                if unknown {
                    self.mark_mandate(name);
                }
                stored
            }
            Ok(None) => joint,
            Err(error) => {
                tracing::warn!(joint = %name, %error, "closings: a mandate still owes its note");
                self.mark_mandate(name);
                joint
            }
        }
    }

    /// One look by the task. Whether the mandate needs another: the result
    /// of a write is unknown, or the record could not be read or stored.
    pub(super) async fn look_at_mandate(&self, name: &CommitteeId) -> bool {
        // Under the gate and without the lock, as for a room.
        let owes = async {
            let _gate = self.joint_lock().await;
            Ok(self.joint(name).await?.is_some_and(|j| !j.owed.is_empty()))
        };
        let settled = match owes.await {
            Ok(true) => self.settle_mandate(name, None).await,
            Ok(false) => return false,
            Err(error) => Err(error),
        };
        match settled {
            Ok(settled) => settled.is_some_and(|(_, unknown)| unknown),
            Err(error) => {
                tracing::warn!(joint = %name, %error, "closings: a mandate still owes its note");
                true
            }
        }
    }
}
