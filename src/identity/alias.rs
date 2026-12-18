//! Senator aliases, each kept on the committee it was given in.
//!
//! An alias is a short name for an agent's primary senator ID (`main` for
//! `claude-6d8b…`). It belongs to one committee, so the same alias can stand
//! for different agents on different committees (`nous::main`,
//! `nous-ios::main`). A person's handle is Senate-wide and is never an alias.
//!
//! [`CommitteeAliases`] is the one table, and [`CommitteeAliases::resolve`]
//! the one resolution, the server and the bridge both use:
//!
//! - `committee::alias` looks on that committee only.
//! - A bare alias is matched on every committee. One match (or several
//!   standing for the same agent) resolves. With several agents the result
//!   is [`AliasMatch::Ambiguous`]: the qualified candidates, and the match
//!   on the writer's own committee if there is one. Each caller applies its
//!   rule: a non-interactive one (the server, MCP tools, `ask`/`tell`)
//!   takes the writer's match and otherwise refuses, listing the candidates
//!   ([`AliasMatch::non_interactive`]); an interactive CLI command lets the
//!   person pick among the candidates, even when one is on their own
//!   committee.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::address::SEPARATOR;
use crate::ids::CommitteeId;
use crate::senator::{SenatorName, SenatorNameError};

/// Every committee's aliases: committee → alias → primary senator ID.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommitteeAliases(BTreeMap<CommitteeId, BTreeMap<SenatorName, SenatorName>>);

/// One alias with the committee it is on and the agent it stands for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QualifiedAlias {
    pub committee: CommitteeId,
    pub alias: SenatorName,
    pub primary: SenatorName,
}

impl fmt::Display for QualifiedAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{SEPARATOR}{}", self.committee, self.alias)
    }
}

/// What a name resolves to in [`CommitteeAliases`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AliasMatch {
    /// No alias by this name: the name stands for itself.
    NotAlias,
    /// The agent this alias stands for.
    One(SenatorName),
    /// Several agents have this alias: the qualified candidates, in
    /// committee order, and the agent it stands for on the writer's own
    /// committee, if it is one there.
    Ambiguous {
        candidates: Vec<QualifiedAlias>,
        own: Option<SenatorName>,
    },
}

impl AliasMatch {
    /// The rule for a caller that cannot ask a person: the resolved
    /// primary, the writer's own committee's match when several agents
    /// have the alias, or the name itself when it is no alias. Otherwise
    /// an error listing the candidates.
    pub fn non_interactive(self, name: &SenatorName) -> Result<SenatorName, AmbiguousAlias> {
        match self {
            Self::NotAlias => Ok(name.clone()),
            Self::One(primary)
            | Self::Ambiguous {
                own: Some(primary), ..
            } => Ok(primary),
            Self::Ambiguous {
                candidates,
                own: None,
            } => Err(AmbiguousAlias {
                alias: name.clone(),
                candidates,
            }),
        }
    }
}

/// A bare alias several agents have, and none on the writer's own committee.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{alias} is an alias on several committees; name one: {}", list(.candidates))]
pub struct AmbiguousAlias {
    pub alias: SenatorName,
    pub candidates: Vec<QualifiedAlias>,
}

fn list(candidates: &[QualifiedAlias]) -> String {
    candidates
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Why an alias cannot be set.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AliasError {
    #[error("{alias} is already the alias of another senator on {committee}")]
    Taken {
        committee: CommitteeId,
        alias: SenatorName,
    },
}

impl CommitteeAliases {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.0.values().all(BTreeMap::is_empty)
    }

    pub fn retain_committees(&mut self, mut keep: impl FnMut(&CommitteeId) -> bool) {
        self.0.retain(|c, _| keep(c));
    }

    /// Every alias, by committee then alias.
    pub fn iter(&self) -> impl Iterator<Item = QualifiedAlias> + '_ {
        self.0.iter().flat_map(|(committee, aliases)| {
            aliases.iter().map(|(alias, primary)| QualifiedAlias {
                committee: committee.clone(),
                alias: alias.clone(),
                primary: primary.clone(),
            })
        })
    }

    /// The agent `alias` stands for on `committee`.
    pub fn get(&self, committee: &CommitteeId, alias: &SenatorName) -> Option<&SenatorName> {
        self.0.get(committee)?.get(alias)
    }

    /// The alias `primary` has on `committee`.
    pub fn alias_of(&self, committee: &CommitteeId, primary: &SenatorName) -> Option<&SenatorName> {
        self.0
            .get(committee)?
            .iter()
            .find_map(|(alias, target)| (target == primary).then_some(alias))
    }

    /// Whether `name` is an alias on any committee.
    pub fn is_alias(&self, name: &SenatorName) -> bool {
        self.0.values().any(|aliases| aliases.contains_key(name))
    }

    /// Every committee's alias by this name.
    pub fn matches(&self, alias: &SenatorName) -> Vec<QualifiedAlias> {
        self.iter().filter(|q| &q.alias == alias).collect()
    }

    /// Resolve `name`, written from `writer` (the writer's own committee,
    /// when there is one).
    pub fn resolve(&self, name: &AliasName, writer: Option<&CommitteeId>) -> AliasMatch {
        if let Some(committee) = &name.committee {
            return self
                .get(committee, &name.alias)
                .map_or(AliasMatch::NotAlias, |p| AliasMatch::One(p.clone()));
        }
        let matches = self.matches(&name.alias);
        let Some(first) = matches.first() else {
            return AliasMatch::NotAlias;
        };
        if matches.iter().all(|q| q.primary == first.primary) {
            return AliasMatch::One(first.primary.clone());
        }
        AliasMatch::Ambiguous {
            own: writer.and_then(|c| self.get(c, &name.alias)).cloned(),
            candidates: matches,
        }
    }

    /// Resolve a bare `name` written on `writer`'s committee.
    pub fn resolve_bare(&self, name: &SenatorName, writer: Option<&CommitteeId>) -> AliasMatch {
        self.resolve(&AliasName::bare(name.clone()), writer)
    }

    /// The Senate-wide map older clients read (`GET /v1/aliases`): every
    /// alias that stands for one agent, wherever it is. An alias several
    /// agents have is left out, since no flat entry can say which.
    pub fn flat(&self) -> BTreeMap<SenatorName, SenatorName> {
        let mut flat = BTreeMap::new();
        let mut shared = std::collections::BTreeSet::new();
        for q in self.iter() {
            match flat.get(&q.alias) {
                Some(primary) if *primary != q.primary => {
                    shared.insert(q.alias);
                }
                _ => {
                    flat.insert(q.alias, q.primary);
                }
            }
        }
        flat.retain(|alias, _| !shared.contains(alias));
        flat
    }

    /// Give `primary` the alias `alias` on `committee`, replacing the alias
    /// it had there. The caller checks the name is not a person's handle,
    /// a primary ID or session-shaped.
    pub fn set(
        &mut self,
        committee: &CommitteeId,
        alias: SenatorName,
        primary: SenatorName,
    ) -> Result<(), AliasError> {
        let aliases = self.0.entry(committee.clone()).or_default();
        if aliases.get(&alias).is_some_and(|target| *target != primary) {
            return Err(AliasError::Taken {
                committee: committee.clone(),
                alias,
            });
        }
        aliases.retain(|_, target| *target != primary);
        aliases.insert(alias, primary);
        Ok(())
    }

    /// Remove `alias` from `committee`: the agent it stood for.
    pub fn remove(&mut self, committee: &CommitteeId, alias: &SenatorName) -> Option<SenatorName> {
        let aliases = self.0.get_mut(committee)?;
        let primary = aliases.remove(alias);
        if aliases.is_empty() {
            self.0.remove(committee);
        }
        primary
    }

    /// Keep only the aliases whose agent passes `keep`.
    pub fn retain(&mut self, mut keep: impl FnMut(&SenatorName) -> bool) {
        for aliases in self.0.values_mut() {
            aliases.retain(|_, primary| keep(primary));
        }
        self.0.retain(|_, aliases| !aliases.is_empty());
    }

    /// The table from the Senate-wide aliases kept before aliases were per
    /// committee: each alias goes to every committee its agent sits in
    /// (`sits`). The ones whose agent sits nowhere are returned apart, not
    /// carried over.
    pub fn from_global(
        global: &BTreeMap<SenatorName, SenatorName>,
        mut sits: impl FnMut(&SenatorName) -> Vec<CommitteeId>,
    ) -> (Self, Vec<(SenatorName, SenatorName)>) {
        let mut table = Self::new();
        let mut dropped = Vec::new();
        for (alias, primary) in global {
            let committees = sits(primary);
            if committees.is_empty() {
                dropped.push((alias.clone(), primary.clone()));
            }
            for committee in committees {
                // A global map held one alias per agent and one agent per
                // alias, so nothing here can be taken.
                let _ = table.set(&committee, alias.clone(), primary.clone());
            }
        }
        (table, dropped)
    }
}

/// The aliases a bridge reads from one Senate's server: the per-committee
/// table, or, from a server older than per-committee aliases, its
/// Senate-wide map (`GET /v1/aliases`), resolved as it was then: an alias
/// stands for one agent everywhere, and a committee written with it is not
/// checked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnownAliases {
    Scoped(CommitteeAliases),
    Unscoped(BTreeMap<SenatorName, SenatorName>),
}

impl KnownAliases {
    /// Whether these came from an older server, which keeps them Senate-wide.
    pub fn is_unscoped(&self) -> bool {
        matches!(self, Self::Unscoped(_))
    }

    /// See [`CommitteeAliases::resolve`].
    pub fn resolve(&self, name: &AliasName, writer: Option<&CommitteeId>) -> AliasMatch {
        match self {
            Self::Scoped(table) => table.resolve(name, writer),
            Self::Unscoped(map) => map
                .get(&name.alias)
                .map_or(AliasMatch::NotAlias, |p| AliasMatch::One(p.clone())),
        }
    }

    /// The alias `primary` goes by on `committee` (on an older server, its
    /// one alias).
    pub fn alias_of(&self, committee: &CommitteeId, primary: &SenatorName) -> Option<&SenatorName> {
        match self {
            Self::Scoped(table) => table.alias_of(committee, primary),
            Self::Unscoped(map) => map
                .iter()
                .find_map(|(alias, target)| (target == primary).then_some(alias)),
        }
    }
}

/// A readable fallback for a legacy session identity. Keep ordinary names intact.
pub fn short_name(primary: &SenatorName) -> String {
    let raw = primary.as_str();
    if primary.is_session_name()
        && let Some((runtime, id)) = raw.split_once('-')
        && let Some(first) = id.strip_prefix("h-").unwrap_or(id).get(..8)
        && first.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return format!("{runtime}-{first}");
    }
    raw.to_owned()
}

/// Display a senate identity in a committee, or across the Senate when no
/// committee is in view. Qualify aliases only when they name several agents.
pub fn display_name(
    aliases: Option<&KnownAliases>,
    committee: Option<&CommitteeId>,
    primary: &SenatorName,
) -> String {
    match aliases {
        Some(KnownAliases::Scoped(table)) => table.display_name(committee, primary),
        Some(KnownAliases::Unscoped(map)) => map
            .iter()
            .find_map(|(alias, target)| (target == primary).then(|| alias.to_string()))
            .unwrap_or_else(|| short_name(primary)),
        None => short_name(primary),
    }
}

impl CommitteeAliases {
    pub fn display_name(&self, committee: Option<&CommitteeId>, primary: &SenatorName) -> String {
        if let Some(committee) = committee {
            return self.alias_of(committee, primary).map_or_else(
                || short_name(primary),
                |alias| self.qualified_display(committee, alias),
            );
        }
        let mut seats = self.iter().filter(|q| &q.primary == primary);
        if let Some(first) = seats.next()
            && seats.all(|seat| seat.alias == first.alias)
        {
            return self.qualified_display(&first.committee, &first.alias);
        }
        short_name(primary)
    }

    fn qualified_display(&self, committee: &CommitteeId, alias: &SenatorName) -> String {
        if matches!(self.resolve_bare(alias, None), AliasMatch::Ambiguous { .. }) {
            format!("{committee}{SEPARATOR}{alias}")
        } else {
            alias.to_string()
        }
    }
}

/// Render bracketed mentions without changing the underlying event or IDs.
pub fn display_mentions(
    text: &str,
    aliases: Option<&KnownAliases>,
    committee: Option<&CommitteeId>,
) -> String {
    let mut result = String::new();
    let mut end = 0;
    for found in crate::Mention::scan(text) {
        let shown = match &found.mention {
            crate::Mention::Senator(primary) => display_name(aliases, committee, primary),
            crate::Mention::SpeakerFor(primary) => {
                format!("{} (Speaker)", display_name(aliases, committee, primary))
            }
            _ => continue,
        };
        result.push_str(&text[end..found.range.start]);
        result.push_str(&shown);
        end = found.range.end;
    }
    result.push_str(&text[end..]);
    result
}

/// Render generated push headers and footers, keeping the sender's quoted
/// body and ordinary bracketed identities intact.
pub fn display_event_bylines(
    text: &str,
    aliases: Option<&KnownAliases>,
    committee: &CommitteeId,
) -> String {
    let mut result = String::new();
    for line in text.split_inclusive('\n') {
        if line.starts_with('│') {
            result.push_str(line);
        } else {
            let mut start = 0;
            for found in crate::Mention::scan(line) {
                let (primary, speaker_for) = match &found.mention {
                    crate::Mention::Senator(primary) => (primary, false),
                    crate::Mention::SpeakerFor(primary) => (primary, true),
                    _ => continue,
                };
                let shown = display_name(aliases, Some(committee), primary);
                if shown == primary.as_str() {
                    continue;
                }
                result.push_str(&line[start..found.range.start]);
                if speaker_for {
                    result.push_str("[speaker::");
                    result.push_str(&shown);
                    result.push(']');
                } else {
                    result.push_str(&shown);
                }
                start = found.range.end;
            }
            result.push_str(&line[start..]);
        }
    }
    result
}

/// A name as written where an alias may be: `alias` or `committee::alias`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasName {
    pub committee: Option<CommitteeId>,
    pub alias: SenatorName,
}

impl AliasName {
    pub fn bare(alias: SenatorName) -> Self {
        Self {
            committee: None,
            alias,
        }
    }
}

impl From<SenatorName> for AliasName {
    fn from(alias: SenatorName) -> Self {
        Self::bare(alias)
    }
}

impl fmt::Display for AliasName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.committee {
            Some(committee) => write!(f, "{committee}{SEPARATOR}{}", self.alias),
            None => write!(f, "{}", self.alias),
        }
    }
}

impl Serialize for AliasName {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// A bare alias reads as a plain senator name does, so a field that held a
/// [`SenatorName`] can hold an [`AliasName`] with no change on the wire.
impl<'de> Deserialize<'de> for AliasName {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AliasNameError {
    #[error("{0:?} is not a committee id")]
    Committee(String),
    #[error(transparent)]
    Name(#[from] SenatorNameError),
}

impl FromStr for AliasName {
    type Err = AliasNameError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.split_once(SEPARATOR) {
            Some((committee, alias)) => Ok(Self {
                committee: Some(
                    CommitteeId::new(committee)
                        .map_err(|_| AliasNameError::Committee(committee.to_string()))?,
                ),
                alias: alias.parse()?,
            }),
            None => Ok(Self::bare(s.parse()?)),
        }
    }
}

#[cfg(test)]
mod tests;
