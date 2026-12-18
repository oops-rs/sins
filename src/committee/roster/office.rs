//! Speaker identity, secretaries and execution proxies.

use super::*;

/// The Speaker as configuration names it: a senator id
/// (`senator::wendell`, `/acme::senator::wendell`), or, read for
/// compatibility, a bare name (`wendell`), which is a senator of this
/// Senate for a root and the parent's senator of that name for a child
/// (the caller that knows the parent decides, and says which it assumed).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SpeakerName {
    pub id: SenatorId,
    /// Written as a bare name.
    pub bare: bool,
}

impl SpeakerName {
    /// The Speaker `id`, written in full.
    pub fn id(id: SenatorId) -> Self {
        Self { id, bare: false }
    }
}

impl From<SenatorName> for SpeakerName {
    /// A bare name, as an older configuration wrote it.
    fn from(name: SenatorName) -> Self {
        Self {
            id: SenatorId::here(name),
            bare: true,
        }
    }
}

impl std::fmt::Display for SpeakerName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.bare {
            write!(f, "{}", self.id.name())
        } else {
            write!(f, "{}", self.id)
        }
    }
}

impl std::str::FromStr for SpeakerName {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.contains("::") {
            return s
                .parse::<SenatorId>()
                .map(Self::id)
                .map_err(|e| e.to_string());
        }
        s.parse::<SenatorName>()
            .map(Self::from)
            .map_err(|e| e.to_string())
    }
}

impl Serialize for SpeakerName {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for SpeakerName {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// A Speaker's explicit execution proxy grant to one of its secretaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionProxyGrant {
    pub secretary: SenatorName,
    /// Optional UTC expiry (TTL); `None` stays active until explicitly revoked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl ExecutionProxyGrant {
    /// Whether this grant is active at `now`.
    pub fn is_active(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.expires_at.is_none_or(|exp| exp > now)
    }
}

/// The Speaker's office of one Senate: who the Speaker is, and who works
/// its desk.
///
/// The desk is everything addressed to `speaker`. Its workers, in order:
/// the Speaker itself when it is an agent or the built-in session (it is
/// "present" with a live session), then the Speaker's secretaries; the
/// first present acts. A person Speaker is never assumed present: the
/// secretaries work the desk and leave the rest for them. With no worker
/// present the desk waits on the Speaker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Office {
    /// The Speaker.
    pub speaker: SenatorId,
    /// What kind of senator the Speaker is.
    pub kind: SenatorKind,
    /// Who works the desk, in order.
    #[serde(default)]
    pub desk: Vec<SenatorName>,
    /// Execution proxy grants currently held by secretaries on the desk.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub execution_proxies: Vec<ExecutionProxyGrant>,
    /// The daemon's built-in session, by name, when it runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub built_in: Option<SenatorName>,
}

impl Office {
    /// The Speaker's name, when it is a senator of this Senate.
    pub fn speaker_here(&self) -> Option<&SenatorName> {
        self.speaker.senate().is_none().then(|| self.speaker.name())
    }

    /// The senator this Senate keeps the Speaker's desk under: whose
    /// secretaries work it, and who a matter the desk cannot settle goes
    /// to. The Speaker when it is a senator here; a person Speaker of the
    /// Senate above too, by the same handle (a person is recognised by the
    /// same handle across a tree of Senates, and a child keeps that
    /// person's desk for itself, in its own roster). `None` for an agent
    /// of another Senate: its desk is where it is seated.
    pub fn desk_owner(&self) -> Option<&SenatorName> {
        (self.speaker.senate().is_none() || self.kind.is_principal()).then(|| self.speaker.name())
    }

    /// Whether `secretary` currently works this desk AND holds an active,
    /// unexpired execution proxy grant at `now`.
    pub fn has_active_execution_proxy(
        &self,
        secretary: &SenatorName,
        now: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        self.works_desk(secretary)
            && self
                .execution_proxies
                .iter()
                .any(|grant| &grant.secretary == secretary && grant.is_active(now))
    }

    /// Whether `senator` works the desk (the Speaker itself when it is an
    /// agent, or one of its secretaries).
    pub fn works_desk(&self, senator: &SenatorName) -> bool {
        self.desk.contains(senator)
    }

    /// Whether the built-in session works the desk: it judges task roots
    /// (triage), so a bridge holds a root for its verdict.
    pub fn triages(&self) -> bool {
        self.built_in
            .as_ref()
            .is_some_and(|b| self.desk.contains(b))
    }

    /// The desk's agent workers: those a session can be (every worker but
    /// the built-in session).
    pub fn agent_workers(&self) -> impl Iterator<Item = &SenatorName> {
        self.desk
            .iter()
            .filter(|w| Some(*w) != self.built_in.as_ref())
    }
}
