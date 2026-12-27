//! Who sits in one Senate.
//!
//! A [`Roster`] lists the people the Senate knows and the agents seated in
//! it. The rules it keeps:
//!
//! - **A senator is one flat name.** People's handles and agents' names
//!   are senator names of this Senate and share one namespace: no name is
//!   both a person's and an agent's ([`RosterError::NameTaken`]). Nothing
//!   nests inside a name; only Senates nest.
//! - **No agent without a person.** An agent is seated by the person who
//!   first acts as it, and that person answers for it ([`Roster::owner_of`]).
//!   Nobody else acts as it.
//!
//! Who owns and answers for an agent, and how many principals a Senate has,
//! are being revised; this module keeps the rule above (the person who
//! seats an agent owns it) until then.
//!
//! # Who holds the Speaker's seat
//!
//! Every Senate has at most one Speaker ([`SpeakerSeat`]), and a Speaker is
//! always backed by a model: the built-in Speaker when the daemon runs it;
//! else the agent the roster names ([`Roster::named_speaker`], a Senate used
//! alone on one machine); else nobody, and the server only serves the log.
//! Both at once is refused. [`Roster::speaker_seat`] applies these rules; a
//! seat held by a senator is held by that agent's person
//! ([`Roster::seat_held_by`]).
//!
//! # Where a roster comes from
//!
//! People come from configuration ([`RosterConfig`], which is also how a
//! [`Roster`] is serialized). Agents may be listed there too, each with its
//! person, and are otherwise seated as they connect ([`Roster::seat`]): a
//! developer machine authenticates as a person, names the agent it speaks
//! as, and the server seats that agent on first contact if
//! [`Roster::may_act_as`] allows it.
//!
//! # Whichever agent
//!
//! `senator::*` is "whichever agent on this committee": a lookup with three
//! outcomes ([`Roster::any_agent_among`]), never a guess. One agent: it.
//! Several: an agent sender is refused with the candidates, a person's
//! message is put to the Speaker to pick. None: the Senate's person, when
//! it has one; else it is refused.

mod office;
pub use office::*;

mod lookup;

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::address::Address;
use crate::ids::Name;
use crate::senate::check_not_keyword;
use crate::senator::SenatorName;
use crate::senator_id::SenatorId;

/// The name a Senate goes by when its configuration gives none.
pub const DEFAULT_SENATE_NAME: &str = "senate";

/// A person's identity on an outside platform: a chat platform's user id, an
/// identity provider's subject.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Account {
    pub platform: String,
    pub id: String,
}

/// The handles of a Senate's people: what a fold of the log needs to tell a
/// person's address from an agent's, now that both are one flat name
/// ([`Roster::people`]; [`Me::people`](crate::api::Me::people) on the
/// wire). Every `senator::` address that is not one of them is an agent's.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct People(BTreeSet<Name>);

impl People {
    pub fn new(handles: impl IntoIterator<Item = Name>) -> Self {
        Self(handles.into_iter().collect())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether `handle` is listed as a principal handle in this Senate.
    pub fn contains(&self, handle: &Name) -> bool {
        self.0.contains(handle)
    }

    pub fn is_person(&self, senator: &SenatorName) -> bool {
        self.0.contains(senator.name())
    }

    /// Whether `address` names a person.
    pub fn is_person_address(&self, address: &Address) -> bool {
        address.as_senator().is_some_and(|s| self.is_person(s))
    }

    /// The agent `address` names: a senator that is not a person.
    pub fn as_agent<'a>(&self, address: &'a Address) -> Option<&'a SenatorName> {
        address.as_senator().filter(|s| !self.is_person(s))
    }

    /// Whether `address` names an agent.
    pub fn is_agent_address(&self, address: &Address) -> bool {
        self.as_agent(address).is_some()
    }

    pub fn handles(&self) -> impl Iterator<Item = &Name> {
        self.0.iter()
    }
}

/// What people call the Senate's principals, where that differs from the
/// handle: `weidehong` → `魏德宏` ([`Principal::display_name`];
/// [`Roster::person_names`]; [`Me::person_names`](crate::api::Me::person_names)
/// on the wire). A principal with no such name is not listed: its handle is
/// what it is called.
///
/// The handle stays the address. A display name is only ever shown, in chat
/// in place of the handle and to agents beside it; nothing resolves one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PersonNames(BTreeMap<Name, String>);

impl PersonNames {
    pub fn new(names: impl IntoIterator<Item = (Name, String)>) -> Self {
        Self(names.into_iter().collect())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The display name of the principal with `handle`.
    pub fn get(&self, handle: &Name) -> Option<&str> {
        self.0.get(handle).map(String::as_str)
    }

    /// The display name of `senator`, when it is a principal that has one.
    pub fn of(&self, senator: &SenatorName) -> Option<&str> {
        self.get(senator.name())
    }

    /// Every display name.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.values().map(String::as_str)
    }
}

/// What kind of principal a principal is. Only a person confirms decisions
/// and counts as "a person" wherever a rule says so; a team or a service
/// authenticates and runs agents like a person does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalKind {
    #[default]
    Person,
    Team,
    Service,
}

impl PrincipalKind {
    pub fn is_person(self) -> bool {
        matches!(self, Self::Person)
    }

    pub fn is_person_ref(&self) -> bool {
        self.is_person()
    }
}

fn is_default_kind(kind: &PrincipalKind) -> bool {
    kind.is_person()
}

/// A principal of a Senate: who a token names. A person, or a team or a
/// service ([`PrincipalKind`]). A principal may run agents; the agent's
/// seat records which principal runs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    pub handle: Name,
    #[serde(default, skip_serializing_if = "is_default_kind")]
    pub kind: PrincipalKind,
    /// Other names people use for this person in chat ("Alice", "爱丽丝").
    /// Matched case-insensitively, as is the handle itself.
    #[serde(default)]
    pub names: Vec<String>,
    #[serde(default)]
    pub accounts: Vec<Account>,
    /// Optional committee read/write scope. `None` allows all committees (legacy default).
    /// Nobody opens a new committee outside their own scope either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committees: Option<BTreeSet<crate::CommitteeId>>,
}

impl Principal {
    /// A person.
    pub fn new(handle: Name) -> Self {
        Self {
            handle,
            kind: PrincipalKind::Person,
            names: Vec::new(),
            accounts: Vec::new(),
            committees: None,
        }
    }

    /// A principal of `kind`.
    pub fn of_kind(handle: Name, kind: PrincipalKind) -> Self {
        Self {
            kind,
            ..Self::new(handle)
        }
    }

    /// Restrict this principal's committee access list.
    pub fn with_committees(
        mut self,
        committees: impl IntoIterator<Item = crate::CommitteeId>,
    ) -> Self {
        self.committees = Some(committees.into_iter().collect());
        self
    }

    /// What people call this principal, when it is not its handle: the
    /// first of its [`names`](Self::names). `None` when it has none, when
    /// that name is its handle (ignoring case), or when the name could not
    /// stand safely in a line of text: a line break or other control
    /// character, a bracket (it would read as part of a mention), `│` (a
    /// pushed body's fence) or ` · ` (a header's separator).
    pub fn display_name(&self) -> Option<&str> {
        self.workspace_display_name()
            .filter(|name| !name.eq_ignore_ascii_case(self.handle.as_str()))
    }

    /// Workspace labels keep the spelling supplied by the roster, including
    /// a capitalization-only difference such as Alice for the handle alice.
    pub fn workspace_display_name(&self) -> Option<&str> {
        let name = self.names.first()?.trim();
        let unsafe_char = |c: char| {
            crate::worker::is_display_control(c)
                || matches!(c, '[' | ']' | '│' | '\u{2028}' | '\u{2029}')
        };
        (!name.is_empty() && !name.chars().any(unsafe_char) && !name.contains(" · "))
            .then_some(name)
    }

    /// The principal as a senator.
    pub fn path(&self) -> SenatorName {
        SenatorName::new(self.handle.clone())
            .unwrap_or_else(|_| unreachable!("a listed person's handle is checked"))
    }

    /// This person's ids on `platform`, in the order listed: who to invite
    /// or mention there.
    pub fn account_ids<'a>(&'a self, platform: &'a str) -> impl Iterator<Item = &'a str> {
        self.accounts
            .iter()
            .filter(move |a| a.platform == platform)
            .map(|a| a.id.as_str())
    }
}

/// An agent seated in a Senate, and the person who answers for it.
///
/// On the wire and in configuration: `{ "name": "claude", "owner": "alice" }`.
/// An absent `owner` reserves an established name whose ownership could
/// not be recovered. A trusted roster must supply the missing owner.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SeatedAgent {
    pub name: SenatorName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Name>,
}

impl SeatedAgent {
    pub fn new(name: SenatorName, owner: Name) -> Self {
        Self {
            name,
            owner: Some(owner),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RosterError {
    #[error("{0} is listed twice")]
    Duplicate(Name),
    #[error(
        "{name} is already {taken} in this Senate; a person's handle and an agent's name share one namespace"
    )]
    NameTaken { name: Name, taken: &'static str },
    #[error("{0} is a person; only agents are seated")]
    NotAnAgent(SenatorName),
    #[error("{agent} has no person: {owner} is not listed")]
    NoSenior { agent: SenatorName, owner: Name },
    #[error("{0} is not a person this Senate knows")]
    UnknownSenior(Name),
    #[error("{person} may not act as {senator}: {reason}")]
    NotYours {
        person: Name,
        senator: SenatorName,
        reason: &'static str,
    },
    #[error("the Speaker is always backed by a model, and {0} is a person")]
    SpeakerIsAPerson(SenatorName),
    #[error("list the Speaker {0} under agents with an explicit owner")]
    SpeakerWithoutOwner(SenatorName),
    #[error("a Senate has one Speaker: {0} is named, and the built-in Speaker runs too")]
    TwoSpeakers(SenatorName),
    #[error("{0}")]
    Keyword(String),
    #[error("{0} cannot be its own secretary")]
    OwnSecretary(SenatorName),
    #[error("{0} is a principal; a secretary is an agent or the built-in session")]
    SecretaryIsAPrincipal(SenatorName),
    #[error("{0} is not a registered secretary of this principal")]
    ExecutionProxyNotSecretary(SenatorName),
}

/// Who holds the Speaker's seat of one Senate.
///
/// On the wire: `"built_in"`, or `{"senator": "claude"}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeakerSeat {
    /// The built-in Speaker (`senate-speaker`), in process with the server.
    BuiltIn,
    /// A senator: the agent a Senate used alone names. Its session does the
    /// Speaker's work and writes as `speaker`.
    Senator(SenatorName),
}

impl SpeakerSeat {
    /// The senator holding the seat; `None` for the built-in Speaker.
    pub fn senator(&self) -> Option<&SenatorName> {
        match self {
            Self::BuiltIn => None,
            Self::Senator(name) => Some(name),
        }
    }

    pub fn is_built_in(&self) -> bool {
        matches!(self, Self::BuiltIn)
    }

    /// Whether this Speaker judges task roots, so a bridge holds a root for
    /// its verdict ([`Me::triaged`](crate::api::Me::triaged)).
    ///
    /// Only the built-in Speaker does. A senator-held seat has no triage
    /// duty (its duties are to pick, cover and escalate), and the session
    /// holding it may be closed at any moment: a bridge that waited for its
    /// verdict would hold every question for nothing. So a Senate presided
    /// over by a senator delivers every root at once, and with nobody
    /// presiding nothing changes.
    pub fn triages(&self) -> bool {
        self.is_built_in()
    }
}

/// Why `senator::*` could not be turned into stored addresses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResolveError {
    /// Several agents could get it. An agent sender is refused with the
    /// candidates and must name one; for a sender that cannot know, the
    /// Speaker picks among them, and asks the person when unsure.
    #[error("several agents could get this; name one of: {}", list(.candidates))]
    Ambiguous { candidates: Vec<SenatorName> },
    /// No agent is on the committee and the Senate has no one person to
    /// receive it instead.
    #[error("no agent is on this committee; name a person instead")]
    NoAgent,
}

fn list(names: &[SenatorName]) -> String {
    names
        .iter()
        .map(|p| Address::senator(p).to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// What kind of senator the Speaker (or any senator) is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SenatorKind {
    Person,
    Team,
    Service,
    Agent,
    /// The daemon's built-in session (the engine on a model).
    BuiltIn,
}

impl SenatorKind {
    /// Whether this senator is a principal (`person`, `team`, or `service`).
    pub fn is_principal(self) -> bool {
        matches!(self, Self::Person | Self::Team | Self::Service)
    }

    /// Whether this senator is a human person (`PrincipalKind::Person`).
    pub fn is_human_person(self) -> bool {
        matches!(self, Self::Person)
    }
}

impl From<PrincipalKind> for SenatorKind {
    fn from(kind: PrincipalKind) -> Self {
        match kind {
            PrincipalKind::Person => Self::Person,
            PrincipalKind::Team => Self::Team,
            PrincipalKind::Service => Self::Service,
        }
    }
}

/// A roster as it is written in configuration and on the wire: the people,
/// optionally agents already seated, and the agent named Speaker. It is
/// unchecked; [`Roster::try_from`] applies the rules.
///
/// ```toml
/// speaker = "claude"
/// agents = [{ name = "claude", owner = "wendell" }]
///
/// [[principals]]
/// handle = "wendell"
/// names = ["Wendell"]
/// accounts = [{ platform = "chat", id = "u_1" }]
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterConfig {
    /// The Speaker: a senator id (`senator::alice`, or for a child Senate
    /// `/<parent>::senator::alice`), or a bare name read for compatibility.
    /// See [`Roster::office`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speaker: Option<SpeakerName>,
    /// The secretaries registered for a senator, in order: principal →
    /// secretaries. The Speaker's work its desk.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secretaries: BTreeMap<SenatorName, Vec<SenatorName>>,
    /// Execution proxy grants registered for a principal's secretaries.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub execution_proxies: BTreeMap<SenatorName, Vec<ExecutionProxyGrant>>,
    #[serde(default, alias = "seniors")]
    pub principals: Vec<Principal>,
    /// Agents seated from the start, each with its person. The rest are
    /// seated as they connect.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<SeatedAgent>,
}

/// Which agent a message for "whichever agent" reaches when the sender did
/// not say which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentOf {
    /// One agent could get it: it is the one.
    One(SenatorName),
    /// Several could. The sender must name one; a sender that cannot leaves
    /// the choice to the Speaker, who asks the person when unsure.
    Several(Vec<SenatorName>),
    /// None could: it goes to the person, when there is one person.
    None(Option<SenatorName>),
}

/// Whether a person's agents can be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegationPresence {
    /// At least one of the person's agents is present.
    Present,
    /// The person has agents here and none is present.
    Absent,
    /// The person has no agent here.
    NoAgents,
}

/// Serialized as a [`RosterConfig`]; decoding one applies the rules, so a
/// decoded roster is always a valid one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RosterConfig", into = "RosterConfig")]
pub struct Roster {
    speaker: Option<SpeakerName>,
    /// Configuration may infer a new agent Speaker before the server has
    /// recovered any seats. Keep that default distinct from an explicit owner.
    #[serde(skip)]
    inferred_speaker: bool,
    principals: Vec<Principal>,
    agents: Vec<SeatedAgent>,
    secretaries: BTreeMap<SenatorName, Vec<SenatorName>>,
    execution_proxies: BTreeMap<SenatorName, Vec<ExecutionProxyGrant>>,
    /// The daemon's built-in session, by name, when it runs. Not
    /// configuration: the server says.
    #[serde(skip)]
    built_in: Option<SenatorName>,
}

impl Roster {
    /// The roster of a Senate: its people, and agents already seated.
    pub fn new(principals: Vec<Principal>, agents: Vec<SeatedAgent>) -> Result<Self, RosterError> {
        let mut roster = Self {
            speaker: None,
            inferred_speaker: false,
            principals: Vec::with_capacity(principals.len()),
            agents: Vec::with_capacity(agents.len()),
            secretaries: BTreeMap::new(),
            execution_proxies: BTreeMap::new(),
            built_in: None,
        };
        for senior in principals {
            check_not_keyword(senior.handle.as_str(), "a person")
                .map_err(|e| RosterError::Keyword(e.to_string()))?;
            if roster.principals.iter().any(|s| s.handle == senior.handle) {
                return Err(RosterError::Duplicate(senior.handle));
            }
            roster.principals.push(senior);
        }
        for agent in agents {
            let name = agent.name.clone();
            let seated = match &agent.owner {
                Some(owner) => roster.seat(name.clone(), owner)?,
                None => roster.seat_again(name.clone())?,
            };
            if !seated {
                return Err(RosterError::Duplicate(name.name().clone()));
            }
        }
        Ok(roster)
    }

    /// A Senate of one person and no agent yet.
    pub fn of_person(person: Name) -> Self {
        Self::new(vec![Principal::new(person)], Vec::new())
            .unwrap_or_else(|_| unreachable!("one person is a valid roster"))
    }

    /// A view of this roster keeping only the principals matching `keep` and
    /// the agents owned by them.
    pub fn filter_principals(&self, keep: impl Fn(&Principal) -> bool) -> Self {
        let principals: Vec<Principal> = self
            .principals
            .iter()
            .filter(|p| keep(p))
            .cloned()
            .collect();
        let agents: Vec<SeatedAgent> = self
            .agents
            .iter()
            .filter(|a| {
                a.owner
                    .as_ref()
                    .is_some_and(|owner| principals.iter().any(|p| &p.handle == owner))
            })
            .cloned()
            .collect();
        Self {
            speaker: self.speaker.clone(),
            inferred_speaker: self.inferred_speaker,
            principals,
            agents,
            secretaries: self.secretaries.clone(),
            execution_proxies: self.execution_proxies.clone(),
            built_in: self.built_in.clone(),
        }
    }

    /// Name `speaker` this Senate's Speaker, under [`Roster::name_speaker`]'s
    /// rules.
    pub fn with_speaker(mut self, speaker: impl Into<SpeakerName>) -> Result<Self, RosterError> {
        self.name_speaker(Some(speaker.into()))?;
        Ok(self)
    }

    /// Name this Senate's Speaker, or `None`. A Speaker of this Senate (no
    /// Senate path) is a principal here, an agent of this Senate (an
    /// unattended root: seated now under the only principal when it is not
    /// seated), or the built-in session. A Speaker named with a Senate path
    /// is the parent's senator: the Senate above checks it when this one
    /// registers there.
    pub fn name_speaker(&mut self, speaker: Option<SpeakerName>) -> Result<(), RosterError> {
        let mut inferred = false;
        if let Some(speaker) = &speaker
            && speaker.id.senate().is_none()
        {
            let name = speaker.id.name();
            let principal = self.principal(name.name()).is_some();
            let built_in = self.built_in.as_ref() == Some(name);
            if !principal && !built_in && self.owner_of(name).is_none() {
                match self.principals.as_slice() {
                    [only] if !self.is_agent(name) => {
                        let owner = only.handle.clone();
                        self.seat(name.clone(), &owner)?;
                        inferred = true;
                    }
                    _ => return Err(RosterError::SpeakerWithoutOwner(name.clone())),
                }
            } else {
                inferred = self.inferred_speaker && self.named_speaker() == Some(name);
            }
        }
        self.inferred_speaker = inferred;
        self.speaker = speaker;
        Ok(())
    }

    /// Defer the one-principal default until after ownership recovery.
    /// The Speaker stays named. The server must check the returned claim
    /// against the recovered roster before serving any requests.
    pub fn defer_inferred_speaker(&mut self) -> Option<(SenatorName, Name)> {
        if !self.inferred_speaker {
            return None;
        }
        let agent = self.named_speaker()?.clone();
        let owner = self.owner_of(&agent)?.clone();
        self.unseat(&agent);
        Some((agent, owner))
    }

    /// The Speaker as configured.
    pub fn speaker(&self) -> Option<&SpeakerName> {
        self.speaker.as_ref()
    }

    /// The Speaker's name, when the Speaker is a senator of this Senate.
    pub fn named_speaker(&self) -> Option<&SenatorName> {
        self.speaker
            .as_ref()
            .filter(|s| s.id.senate().is_none())
            .map(|s| s.id.name())
    }

    /// Say that the daemon runs the built-in session under `name`: it is
    /// seated as an agent, run by the Speaker's principal when it is one
    /// here, else by the only principal.
    pub fn with_built_in(mut self, name: SenatorName) -> Result<Self, RosterError> {
        if self.principal(name.name()).is_some() {
            return Err(RosterError::NameTaken {
                name: name.name().clone(),
                taken: "a person",
            });
        }
        let owner = self
            .named_speaker()
            .filter(|s| self.principal(s.name()).is_some())
            .map(|s| s.name().clone())
            .or_else(|| self.only_person().map(|p| p.handle.clone()));
        match owner {
            Some(owner) => {
                self.seat(name.clone(), &owner)?;
            }
            None => {
                self.seat_again(name.clone())?;
            }
        }
        self.built_in = Some(name);
        Ok(self)
    }

    /// The built-in session's name, when the daemon runs it.
    pub fn built_in(&self) -> Option<&SenatorName> {
        self.built_in.as_ref()
    }

    /// What kind of senator `name` is here: a principal's kind, the
    /// built-in session, or an agent.
    pub fn kind_of(&self, name: &SenatorName) -> SenatorKind {
        if self.built_in.as_ref() == Some(name) {
            return SenatorKind::BuiltIn;
        }
        match self.principal(name.name()) {
            Some(p) => p.kind.into(),
            None => SenatorKind::Agent,
        }
    }

    /// The secretaries registered for `principal`, in order.
    pub fn secretaries_of(&self, principal: &SenatorName) -> &[SenatorName] {
        self.secretaries
            .get(principal)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    /// Every secretary relation: principal → its secretaries, in order.
    pub fn secretaries(&self) -> &BTreeMap<SenatorName, Vec<SenatorName>> {
        &self.secretaries
    }

    /// Register `principal`'s secretaries, in order (empty: none). A senator
    /// is never its own secretary, a secretary is an agent of this Senate
    /// or the built-in session (never a principal), and a name appears
    /// once. Chains are not followed: a secretary's own secretaries do not
    /// act for `principal`.
    pub fn set_secretaries(
        &mut self,
        principal: SenatorName,
        secretaries: Vec<SenatorName>,
    ) -> Result<(), RosterError> {
        for (i, secretary) in secretaries.iter().enumerate() {
            if secretary == &principal {
                return Err(RosterError::OwnSecretary(principal));
            }
            if self.principal(secretary.name()).is_some() {
                return Err(RosterError::SecretaryIsAPrincipal(secretary.clone()));
            }
            if secretaries[..i].contains(secretary) {
                return Err(RosterError::Duplicate(secretary.name().clone()));
            }
        }
        if secretaries.is_empty() {
            self.secretaries.remove(&principal);
            self.execution_proxies.remove(&principal);
        } else {
            if let Some(grants) = self.execution_proxies.get_mut(&principal) {
                grants.retain(|grant| secretaries.contains(&grant.secretary));
                if grants.is_empty() {
                    self.execution_proxies.remove(&principal);
                }
            }
            self.secretaries.insert(principal, secretaries);
        }
        Ok(())
    }

    /// Execution proxy grants registered for `principal`.
    pub fn execution_proxies_of(&self, principal: &SenatorName) -> &[ExecutionProxyGrant] {
        self.execution_proxies
            .get(principal)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    /// Every principal's execution proxy grants.
    pub fn execution_proxies(&self) -> &BTreeMap<SenatorName, Vec<ExecutionProxyGrant>> {
        &self.execution_proxies
    }

    /// Set `principal`'s execution proxy grants (must be a subset of its
    /// registered secretaries, with no duplicates).
    pub fn set_execution_proxies(
        &mut self,
        principal: SenatorName,
        grants: Vec<ExecutionProxyGrant>,
    ) -> Result<(), RosterError> {
        let secretaries = self.secretaries_of(&principal);
        for (i, grant) in grants.iter().enumerate() {
            if self.principal(grant.secretary.name()).is_some() {
                return Err(RosterError::SecretaryIsAPrincipal(grant.secretary.clone()));
            }
            if self.built_in.as_ref() == Some(&grant.secretary)
                || !secretaries.contains(&grant.secretary)
            {
                return Err(RosterError::ExecutionProxyNotSecretary(
                    grant.secretary.clone(),
                ));
            }
            if grants[..i]
                .iter()
                .any(|other| other.secretary == grant.secretary)
            {
                return Err(RosterError::Duplicate(grant.secretary.name().clone()));
            }
        }
        if grants.is_empty() {
            self.execution_proxies.remove(&principal);
        } else {
            self.execution_proxies.insert(principal, grants);
        }
        Ok(())
    }

    /// Whether `secretary` currently holds an active execution proxy grant
    /// from this Senate's Speaker office at `now`.
    pub fn is_active_execution_proxy(
        &self,
        secretary: &SenatorName,
        now: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        self.office()
            .is_some_and(|office| office.has_active_execution_proxy(secretary, now))
    }

    /// The Speaker's office: who the Speaker is and who works its desk.
    /// `None` when no Speaker is named.
    pub fn office(&self) -> Option<Office> {
        let speaker = self.speaker.as_ref()?.id.clone();
        let here = speaker.senate().is_none();
        let name = speaker.name().clone();
        let kind = if here {
            self.kind_of(&name)
        } else {
            // A senator of the Senate above: the person whose machine this
            // is, known here by the same handle. One whose handle is no
            // principal here is not a person of this Senate (an agent above,
            // which a machine refuses at start when it can tell): its desk is
            // not kept here ([`Office::desk_owner`]).
            self.principal(name.name())
                .map_or(SenatorKind::Agent, |p| p.kind.into())
        };
        let mut desk = Vec::new();
        if here && matches!(kind, SenatorKind::Agent | SenatorKind::BuiltIn) {
            desk.push(name.clone());
        }
        for secretary in self.secretaries_of(&name) {
            if !desk.contains(secretary) {
                desk.push(secretary.clone());
            }
        }
        let mut execution_proxies = Vec::new();
        for grant in self.execution_proxies_of(&name) {
            if kind.is_human_person()
                && self.owner_of(&grant.secretary).is_some()
                && self.built_in() != Some(&grant.secretary)
                && desk.contains(&grant.secretary)
                && !execution_proxies
                    .iter()
                    .any(|g: &ExecutionProxyGrant| g.secretary == grant.secretary)
            {
                execution_proxies.push(grant.clone());
            }
        }
        Some(Office {
            speaker,
            kind,
            desk,
            execution_proxies,
            built_in: self.built_in.clone(),
        })
    }

    /// Whether `identity` (who a token names) may write for the Speaker's
    /// office as `acted_by`: `acted_by` is the Speaker or works its desk,
    /// and `identity` is it (a principal Speaker) or runs it.
    pub fn may_act_for_office(&self, identity: &Name, acted_by: &SenatorName) -> bool {
        let Some(office) = self.office() else {
            return false;
        };
        let is_speaker = office.speaker.name() == acted_by
            && (office.speaker.senate().is_none() || self.principal(acted_by.name()).is_some());
        if !(is_speaker || office.works_desk(acted_by)) {
            return false;
        }
        self.may_act_as(identity, acted_by).is_ok()
    }

    /// Who works the desk now, as the older single seat: the desk's first
    /// worker (the built-in session as [`SpeakerSeat::BuiltIn`]), `None`
    /// when no one works it. `built_in` says whether the daemon runs the
    /// built-in session; with it and no Speaker named, the built-in session
    /// is the Speaker of an unattended root, as a Senate configured before
    /// Speakers were named had it.
    pub fn speaker_seat(&self, built_in: bool) -> Result<Option<SpeakerSeat>, RosterError> {
        let Some(office) = self.office() else {
            return Ok(built_in.then_some(SpeakerSeat::BuiltIn));
        };
        Ok(office.desk.first().map(|first| {
            if Some(first) == office.built_in.as_ref() {
                SpeakerSeat::BuiltIn
            } else {
                SpeakerSeat::Senator(first.clone())
            }
        }))
    }

    /// Whether the authenticated `person` holds `seat`: it is a desk worker
    /// they run. Nobody holds the built-in session's seat over HTTP.
    pub fn seat_held_by(&self, seat: &SpeakerSeat, person: &Name) -> bool {
        seat.senator()
            .is_some_and(|holder| self.owner_of(holder) == Some(person))
    }

    /// What `name` already is in this Senate, if anything.
    fn taken(&self, name: &Name) -> Option<&'static str> {
        if self.principals.iter().any(|s| &s.handle == name) {
            Some("a person")
        } else if self.agents.iter().any(|a| &a.name == name) {
            Some("an agent")
        } else {
            None
        }
    }

    /// Seat `agent` in this Senate under `owner`. `Ok(true)` when it was
    /// seated now, `Ok(false)` when it already sat here (an agent seated
    /// again from the log with no owner is given this one). Refused when
    /// the name is a person's, the owner is not listed, or another person
    /// answers for it.
    pub fn seat(&mut self, agent: SenatorName, owner: &Name) -> Result<bool, RosterError> {
        if self.is_person(&agent) {
            return Err(RosterError::NotAnAgent(agent));
        }
        if self.principal(owner).is_none() {
            return Err(RosterError::NoSenior {
                agent,
                owner: owner.clone(),
            });
        }
        if let Some(seated) = self.agents.iter_mut().find(|a| a.name == agent) {
            return match &seated.owner {
                Some(existing) if existing != owner => Err(RosterError::NotYours {
                    person: owner.clone(),
                    senator: agent,
                    reason: "another person answers for it",
                }),
                Some(_) => Ok(false),
                None => {
                    seated.owner = Some(owner.clone());
                    Ok(false)
                }
            };
        }
        self.agents.push(SeatedAgent::new(agent, owner.clone()));
        Ok(true)
    }

    /// Reserve an established name without inferring ownership. Even a
    /// single remaining principal may have joined after the original owner.
    /// A trusted roster can later supply the owner through [`Self::seat`].
    pub fn seat_again(&mut self, agent: SenatorName) -> Result<bool, RosterError> {
        if self.is_person(&agent) {
            return Err(RosterError::NotAnAgent(agent));
        }
        if self.agents.iter().any(|a| a.name == agent) {
            return Ok(false);
        }
        self.agents.push(SeatedAgent {
            name: agent,
            owner: None,
        });
        Ok(true)
    }

    /// Remove `agent` from this Senate. Returns whether it sat here. Its
    /// person stays: people are not seated, so they are not unseated.
    pub fn unseat(&mut self, agent: &SenatorName) -> bool {
        if self.named_speaker() == Some(agent) {
            self.inferred_speaker = false;
        }
        let before = self.agents.len();
        self.agents.retain(|a| &a.name != agent);
        self.agents.len() != before
    }

    /// May the authenticated `person` act as `senator` in this Senate?
    ///
    /// - a listed person may act as themselves;
    /// - a listed person may act as an agent they answer for, or register
    ///   a new name on first contact. Replayed names require a known owner.
    ///
    /// Nobody acts as another person, or as another person's agent.
    pub fn may_act_as(&self, person: &Name, senator: &SenatorName) -> Result<(), RosterError> {
        if self.principal(person).is_none() {
            return Err(RosterError::UnknownSenior(person.clone()));
        }
        if senator == person {
            return Ok(());
        }
        let refuse = |reason| {
            Err(RosterError::NotYours {
                person: person.clone(),
                senator: senator.clone(),
                reason,
            })
        };
        if self.is_person(senator) {
            return refuse("it is another person");
        }
        match self.owner_of(senator) {
            None if self.is_agent(senator) => {
                refuse("the agent's owner must be restored in the roster")
            }
            Some(owner) if owner != person => refuse("another person answers for it"),
            _ => Ok(()),
        }
    }

    /// Keep the one-principal default implicit when rebuilding a roster.
    /// Otherwise a round trip would turn inference into an explicit grant.
    pub fn to_config(&self) -> RosterConfig {
        let mut agents = self.agents.clone();
        if self.inferred_speaker {
            agents.retain(|agent| self.named_speaker() != Some(&agent.name));
        }
        RosterConfig {
            speaker: self.speaker.clone(),
            secretaries: self.secretaries.clone(),
            execution_proxies: self.execution_proxies.clone(),
            principals: self.principals.clone(),
            agents,
        }
    }

    /// Whether the name `name` is free for a new agent: neither a person's
    /// nor a seated agent's.
    pub fn name_is_free(&self, name: &Name) -> Result<(), RosterError> {
        match self.taken(name) {
            Some(taken) => Err(RosterError::NameTaken {
                name: name.clone(),
                taken,
            }),
            None => Ok(()),
        }
    }
}

impl TryFrom<RosterConfig> for Roster {
    type Error = RosterError;
    fn try_from(config: RosterConfig) -> Result<Self, Self::Error> {
        let mut roster = Self::new(config.principals, config.agents)?;
        roster.name_speaker(config.speaker)?;
        for (principal, secretaries) in config.secretaries {
            roster.set_secretaries(principal, secretaries)?;
        }
        for (principal, grants) in config.execution_proxies {
            roster.set_execution_proxies(principal, grants)?;
        }
        Ok(roster)
    }
}

impl From<Roster> for RosterConfig {
    fn from(roster: Roster) -> Self {
        roster.to_config()
    }
}

#[cfg(test)]
mod tests;
