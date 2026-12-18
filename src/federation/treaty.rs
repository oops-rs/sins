//! A receiver's local record of one direction of a bilateral agreement.
//! Keep this record private. Verify the peer independently before checking it.

use crate::{
    CommitteeId, EventId, SenateId, SenatorName, is_conference_stream,
    procedure::{GetTask, Procedure, ResolveTask, SubmitTask},
    rpc::{Route, SESSION_EXCHANGE, TASK_EXCHANGE},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Local mapping of one public destination to an internal chair.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Export {
    pub destination: String,
    pub committee: CommitteeId,
    pub agent: SenatorName,
}

impl Export {
    /// Parse the public destination and its local route. Admission still
    /// checks the actual chair and service policy when a request arrives.
    pub fn new(destination: &str, committee: &str, agent: &str) -> Result<Self, TreatyError> {
        let export = Self {
            destination: destination.into(),
            committee: committee.parse().map_err(|_| TreatyError::InvalidExport)?,
            agent: agent.parse().map_err(|_| TreatyError::InvalidExport)?,
        };
        export.validate()?;
        Ok(export)
    }

    fn validate(&self) -> Result<(), TreatyError> {
        let name = self.destination.as_str();
        if name.is_empty()
            || name.len() > 128
            || name.trim() != name
            || name.chars().any(char::is_control)
            || is_conference_stream(&self.committee)
        {
            return Err(TreatyError::InvalidExport);
        }
        Ok(())
    }
}

/// Submit includes the ability to resolve and read the peer's own tickets.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    ReadOnly,
    Submit,
}

#[derive(Debug, thiserror::Error, Clone, Copy, Eq, PartialEq)]
pub enum TreatyError {
    #[error("a treaty requires two distinct organizations")]
    SameParty,
    #[error("a treaty requires a nonempty time interval")]
    InvalidInterval,
    #[error("invalid destination, committee or agent")]
    InvalidExport,
    #[error("unsupported exchange profile")]
    UnsupportedProfile,
}

/// Terms are immutable after ratification. The registry must reject changed
/// terms for an existing ID and retain withdrawal tombstones across restarts.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Treaty {
    id: EventId,
    sender: SenateId,
    receiver: SenateId,
    export: Export,
    scope: Scope,
    profile: String,
    starts_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    revoked: bool,
}

impl Treaty {
    /// Draft a fresh agreement starting now. Keep this draft for retries.
    /// Use [Self::new] for a host-defined ID or scheduled start.
    pub fn for_duration(
        sender: SenateId,
        receiver: SenateId,
        export: Export,
        scope: Scope,
        duration: std::time::Duration,
    ) -> Result<Self, TreatyError> {
        let start = Utc::now();
        let end = chrono::TimeDelta::from_std(duration)
            .ok()
            .and_then(|delta| start.checked_add_signed(delta))
            .ok_or(TreatyError::InvalidInterval)?;
        Self::new(EventId::new(), sender, receiver, export, scope, start, end)
    }

    /// Require durable task exchange unless explicitly configured otherwise.
    pub fn new(
        id: EventId,
        sender: SenateId,
        receiver: SenateId,
        export: Export,
        scope: Scope,
        starts_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, TreatyError> {
        let treaty = Self {
            id,
            sender,
            receiver,
            export,
            scope,
            profile: TASK_EXCHANGE.into(),
            starts_at,
            expires_at,
            revoked: false,
        };
        treaty.validate()?;
        Ok(treaty)
    }

    /// Select a profile while drafting the terms, before ratification.
    pub fn with_profile(mut self, profile: &str) -> Result<Self, TreatyError> {
        self.profile = profile.into();
        self.validate()?;
        Ok(self)
    }

    /// Validate locally persisted terms before accepting them into the registry.
    pub fn validate(&self) -> Result<(), TreatyError> {
        if self.sender == self.receiver {
            return Err(TreatyError::SameParty);
        }
        if self.starts_at >= self.expires_at {
            return Err(TreatyError::InvalidInterval);
        }
        self.export.validate()?;
        if !matches!(self.profile(), TASK_EXCHANGE | SESSION_EXCHANGE) {
            return Err(TreatyError::UnsupportedProfile);
        }
        Ok(())
    }

    pub fn id(&self) -> &EventId {
        &self.id
    }
    pub fn sender(&self) -> SenateId {
        self.sender
    }
    pub fn receiver(&self) -> SenateId {
        self.receiver
    }
    pub fn profile(&self) -> &str {
        &self.profile
    }
    pub fn destination(&self) -> &str {
        &self.export.destination
    }
    pub fn scope(&self) -> Scope {
        self.scope
    }
    pub fn starts_at(&self) -> DateTime<Utc> {
        self.starts_at
    }
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }
    pub fn is_revoked(&self) -> bool {
        self.revoked
    }

    /// Mark the local record withdrawn. Returns true only on the first call.
    pub fn revoke(&mut self) -> bool {
        !std::mem::replace(&mut self.revoked, true)
    }

    /// The host must also authenticate the sender, check the receiver and
    /// constrain the request to this profile and route at admission.
    pub fn permits(&self, method: &str, now: DateTime<Utc>) -> bool {
        self.active_at(now) && self.validate().is_ok() && self.includes(method)
    }

    // The registry validates every record at load. In-flight permits retain
    // immutable terms and must still recheck the time window on every use.
    pub(super) fn active_at(&self, now: DateTime<Utc>) -> bool {
        !self.revoked && self.starts_at <= now && now < self.expires_at
    }

    pub(super) fn includes(&self, method: &str) -> bool {
        let matches =
            |d: Option<crate::procedure::Descriptor>| d.is_some_and(|d| d.method == method);
        method == "sins.discover"
            || matches(GetTask::DESCRIPTOR)
            || matches(ResolveTask::DESCRIPTOR)
            || (self.scope == Scope::Submit && matches(SubmitTask::DESCRIPTOR))
    }

    /// Ticket identity follows the sending organization across key changes.
    pub fn route(&self) -> Route {
        Route {
            peer: self.sender.to_string(),
            destination: self.export.destination.clone(),
            committee: self.export.committee.clone(),
            agent: self.export.agent.clone(),
        }
    }

    /// Stable commitment to the terms, independent of JSON formatting and
    /// withdrawal state. Use a fresh random ID for each new agreement.
    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"sins:treaty:1\0");
        hash.update(self.id.to_string().as_bytes());
        hash.update(self.sender.as_bytes());
        hash.update(self.receiver.as_bytes());
        hash.update([match self.scope {
            Scope::ReadOnly => 0,
            Scope::Submit => 1,
        }]);
        for time in [self.starts_at, self.expires_at] {
            hash.update(time.timestamp().to_be_bytes());
            hash.update(time.timestamp_subsec_nanos().to_be_bytes());
        }
        for field in [
            self.profile(),
            self.destination(),
            self.export.committee.as_str(),
            self.export.agent.as_str(),
        ] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
        hash.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft(scope: Scope) -> Treaty {
        Treaty::new(
            EventId::from_bytes([0; 16]),
            "11".repeat(16).parse().unwrap(),
            "22".repeat(16).parse().unwrap(),
            Export {
                destination: "review".into(),
                committee: "ios".parse().unwrap(),
                agent: "lead".parse().unwrap(),
            },
            scope,
            DateTime::from_timestamp(1, 0).unwrap(),
            DateTime::from_timestamp(2, 0).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn shorthand_preserves_explicit_terms_and_rejects_invalid_inputs() {
        use std::time::Duration;
        let read = draft(Scope::ReadOnly);
        let export = Export::new("review", "ios", "lead").unwrap();
        let make = |duration| {
            Treaty::for_duration(
                read.sender(),
                read.receiver(),
                export.clone(),
                Scope::ReadOnly,
                duration,
            )
        };
        let t = make(Duration::from_secs(60)).unwrap();
        let explicit = Treaty::new(
            t.id().clone(),
            read.sender(),
            read.receiver(),
            read.export.clone(),
            Scope::ReadOnly,
            t.starts_at(),
            t.starts_at() + chrono::Duration::seconds(60),
        )
        .unwrap();
        assert_eq!(t, explicit);
        assert!(!t.permits("task.submit", t.starts_at()));
        for ttl in [Duration::ZERO, Duration::MAX, Duration::from_secs(1 << 45)] {
            assert_eq!(make(ttl), Err(TreatyError::InvalidInterval));
        }
        for (destination, committee, agent) in [
            ("review ", "ios", "lead"),
            ("review", "conf-private", "lead"),
            ("review", "", "lead"),
            ("review", "ios", "speaker"),
        ] {
            assert_eq!(
                Export::new(destination, committee, agent),
                Err(TreatyError::InvalidExport)
            );
        }
    }

    #[test]
    fn scope_and_time_are_checked_again_after_reopening() {
        let read = draft(Scope::ReadOnly);
        let now = read.starts_at();
        for method in ["sins.discover", "task.read", "task.resolve"] {
            assert!(read.permits(method, now));
            assert!(!read.permits(method, now - chrono::Duration::nanoseconds(1)));
            assert!(!read.permits(method, read.expires_at()));
        }
        assert!(!read.permits("task.submit", now));
        let mut submit = draft(Scope::Submit);
        assert!(submit.permits("task.submit", now));
        assert!(!submit.permits("task.execute", now));
        let digest = submit.digest();
        assert_eq!(
            hex::encode(digest),
            "3e7298611572cff6805b19361dd4d2b2ab37a4fca40a6404fe687363dc157e79"
        );
        assert_ne!(read.digest(), digest);
        assert_ne!(
            submit
                .clone()
                .with_profile(SESSION_EXCHANGE)
                .unwrap()
                .digest(),
            digest
        );
        assert!(submit.revoke());
        let mut restored: Treaty =
            serde_json::from_slice(&serde_json::to_vec(&submit).unwrap()).unwrap();
        assert_eq!(restored.digest(), digest);
        assert!(!restored.revoke());
        for method in ["task.read", "task.submit", "task.resolve", "sins.discover"] {
            assert!(!restored.permits(method, now));
        }
    }

    #[test]
    fn reject_ambiguous_terms_before_admission() {
        let original = draft(Scope::Submit);
        for (key, value) in [
            ("receiver", serde_json::json!(original.sender())),
            ("expires_at", serde_json::json!(original.starts_at())),
            ("profile", serde_json::json!("task-exchange/2")),
        ] {
            let mut record = serde_json::to_value(&original).unwrap();
            record[key] = value;
            let changed: Treaty = serde_json::from_value(record).unwrap();
            assert!(changed.validate().is_err());
            assert!(!changed.permits("task.submit", original.starts_at()));
            assert_ne!(original.digest(), changed.digest());
        }
        let mut changed = original.clone();
        changed.export.committee = "conf-private".parse().unwrap();
        assert_eq!(changed.validate(), Err(TreatyError::InvalidExport));
        changed = original.clone();
        changed.export.destination = "review ".to_owned();
        assert_eq!(changed.validate(), Err(TreatyError::InvalidExport));
        changed = original.clone();
        changed.export.agent = "other".parse().unwrap();
        assert_ne!(changed.digest(), original.digest());
    }
}
