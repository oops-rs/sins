//! What the server keeps in the store's registry beside the log
//! ([`LogStore::registry`]): facts that are no committee's events and must
//! survive a restart.
//!
//! | Key | Value |
//! | --- | --- |
//! | `sins:organization:v1` | stable public organization ID |
//! | `seat:<agent>` | `{"owner": "<principal>"}`: who runs the agent |
//! | `secretaries:<senator>` | `["<secretary>", ...]`, in order |
//! | `secretary-team:<person>` | `["<coding-session>", ...]`, in order |
//! | `secretary-scope:<secretary>` | a [`ScopeRecord`]: the latest change of the committees it covers |
//! | `child:<name>` | a [`ChildSenate`] |
//! | `note:<key>` | `true`: a start note already said once |
//! | `host:<name>:<key>` | a host's own checkpoint; the kernel keeps nothing under `host:` |
//! | `committee-aliases` | `{"<committee>": {"<alias>": "<agent>"}}` ([`CommitteeAliases`]) |
//! | `senator-aliases` | `{"<alias>": "<agent>"}`: the Senate-wide aliases of before, until migrated |
//!
//! `execution-proxies:`, `personal-id:` and `personal-grants:` hold what versions
//! before 0.6 granted. Nothing here reads them. An older version would, so a host
//! cannot write them, and they go when the desk or the team they rest on changes.
//!
//! Configuration seeds the roster; what was registered at runtime is
//! loaded over it at start.

use std::collections::{BTreeMap, BTreeSet};

use crate::alias::CommitteeAliases;
use crate::api::ChildSenate;
use crate::storage::{LogError, LogStore};
use crate::{CommitteeId, EventId, Name, SenatorName};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const ORGANIZATION: &str = "sins:organization:v1";

pub(super) async fn organization_id(
    store: &dyn LogStore,
    expected: Option<crate::SenateId>,
) -> Result<crate::SenateId, LogError> {
    let decode = |value| {
        let stored = serde_json::from_value(value)
            .map_err(|_| LogError::Corrupt("invalid Senate ID".into()))?;
        if expected.is_some_and(|id| id != stored) {
            return Err(LogError::Invalid(
                "Senate ID differs from the stored identity".into(),
            ));
        }
        Ok(stored)
    };
    let stable = store.supports_organization_id();
    if stable && let Some(value) = store.registry_value(ORGANIZATION).await? {
        return decode(value);
    }
    let id = match expected {
        Some(id) => id,
        None => crate::SenateId::generate()
            .map_err(|e| LogError::Io(std::io::Error::other(e.to_string())))?,
    };
    if !stable
        || store
            .insert_registry(ORGANIZATION, Value::String(id.to_string()))
            .await?
    {
        return Ok(id);
    }
    // Another opener won. Never replace or silently regenerate a damaged ID.
    decode(
        store
            .registry_value(ORGANIZATION)
            .await?
            .ok_or_else(|| LogError::Corrupt("missing reserved Senate ID".into()))?,
    )
}

pub(crate) const SEAT: &str = "seat:";
pub(crate) const SECRETARIES: &str = "secretaries:";
const EXECUTION_PROXIES: &str = "execution-proxies:";
const PERSONAL_GRANTS: &str = "personal-grants:";
const SECRETARY_TEAM: &str = "secretary-team:";
pub(crate) const CHILD: &str = "child:";
pub(crate) const NOTE: &str = "note:";
/// Left to hosts: no key of the kernel may start with it.
pub(crate) const HOST: &str = "host:";
pub(crate) const APPEND_RECEIPT: &str = "append-receipt:";
const INTELLIGENT_GRANT: &str = "intelligent-grant:";
const APPOINTED_AUTHORITY: &str = "appointed-authority";
/// Apart from the switch it rests on: an earlier version takes any value of
/// that one but a boolean for damage, and knows nothing of this.
const COMMAND_CHAIN: &str = "command-chain";
const IN_PERSON_ACTIONS: &str = "in-person-actions";
const SECRETARY_SCOPE: &str = "secretary-scope:";
const ALIAS_RELEASE: &str = "alias-release:";

/// These records are written through the server's checked operations. A
/// component's generic Hub storage must not grant or revoke authority.
pub(crate) fn is_privileged(key: &str) -> bool {
    matches!(
        key,
        ORGANIZATION
            | COMMITTEE_ALIASES
            | GLOBAL_ALIASES
            | APPOINTED_AUTHORITY
            | COMMAND_CHAIN
            | IN_PERSON_ACTIONS
    ) || [
        SEAT,
        SECRETARIES,
        EXECUTION_PROXIES,
        SECRETARY_TEAM,
        CHILD,
        APPEND_RECEIPT,
        "sins:federation:",
        INTELLIGENT_GRANT,
        SECRETARY_SCOPE,
        ALIAS_RELEASE,
        "order-intake-grant:",
        "personal-id:",
        PERSONAL_GRANTS,
    ]
    .iter()
    .any(|prefix| key.starts_with(prefix))
}

/// `seat:<agent>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SeatRecord {
    pub owner: Name,
}

/// Keep a valid key even when its value is damaged. Dropping the key
/// could free a taken name or reinstate a configured grant.
async fn entries<K, V>(store: &dyn LogStore, prefix: &str) -> Result<Vec<(K, Option<V>)>, LogError>
where
    K: std::str::FromStr,
    V: serde::de::DeserializeOwned,
{
    let mut out = Vec::new();
    for (key, value) in store.registry(prefix).await? {
        let Some(raw) = key.strip_prefix(prefix) else {
            continue;
        };
        let Ok(k) = raw.parse::<K>() else {
            tracing::warn!(%key, "registry key does not name what it should; skipped");
            continue;
        };
        let decoded = serde_json::from_value::<V>(value).inspect_err(|e| {
            tracing::warn!(%key, "registry entry does not decode: {e}");
        });
        out.push((k, decoded.ok()));
    }
    Ok(out)
}

pub(crate) async fn seats(
    store: &dyn LogStore,
) -> Result<Vec<(SenatorName, Option<Name>)>, LogError> {
    Ok(entries::<SenatorName, SeatRecord>(store, SEAT)
        .await?
        .into_iter()
        .map(|(agent, record)| (agent, record.map(|r| r.owner)))
        .collect())
}

/// Only the first registration can establish ownership. A cancelled
/// request may already have persisted it before publishing to the roster.
pub(crate) async fn put_seat(
    store: &dyn LogStore,
    agent: &SenatorName,
    owner: &Name,
) -> Result<(), LogError> {
    let record = SeatRecord {
        owner: owner.clone(),
    };
    let key = format!("{SEAT}{agent}");
    let value = serde_json::to_value(&record).map_err(|e| LogError::Invalid(e.to_string()))?;
    if store.insert_registry(&key, value).await?
        || store
            .registry_value(&key)
            .await?
            .and_then(|v| serde_json::from_value(v).ok())
            == Some(record)
    {
        return Ok(());
    }
    Err(LogError::Invalid(format!("seat {agent} already reserved")))
}

/// A choice of this Senate, off until it is switched on. A value that cannot be
/// read is an error, never "on".
async fn switch(store: &dyn LogStore, key: &str) -> Result<bool, LogError> {
    match store.registry_value(key).await? {
        None => Ok(false),
        Some(Value::Bool(on)) => Ok(on),
        Some(_) => Err(LogError::Corrupt(format!(
            "the setting {key} is not a boolean"
        ))),
    }
}

/// Whether chairs may authorize work under an appointment.
pub(crate) async fn appointed_authority(store: &dyn LogStore) -> Result<bool, LogError> {
    switch(store, APPOINTED_AUTHORITY).await
}

pub(crate) async fn put_appointed_authority(
    store: &dyn LogStore,
    on: bool,
) -> Result<(), LogError> {
    store
        .put_registry(APPOINTED_AUTHORITY, Some(Value::Bool(on)))
        .await
}

/// Since when the command chain is switched on, if it is. It counts only together
/// with appointed authority.
pub(crate) async fn command_chain(store: &dyn LogStore) -> Result<Option<DateTime<Utc>>, LogError> {
    let since = store.registry_value(COMMAND_CHAIN).await?;
    let since = since.map(serde_json::from_value).transpose();
    since.map_err(|e| LogError::Corrupt(format!("the setting {COMMAND_CHAIN}: {e}")))
}

/// Off leaves nothing behind.
pub(crate) async fn put_command_chain(
    store: &dyn LogStore,
    since: Option<DateTime<Utc>>,
) -> Result<(), LogError> {
    let since = since.map(|since| serde_json::json!(since));
    store.put_registry(COMMAND_CHAIN, since).await
}

/// The actions that a person approves in person only.
pub(crate) async fn in_person_actions(store: &dyn LogStore) -> Result<BTreeSet<Name>, LogError> {
    let Some(listed) = store.registry_value(IN_PERSON_ACTIONS).await? else {
        return Ok(BTreeSet::new());
    };
    serde_json::from_value(listed)
        .map_err(|e| LogError::Corrupt(format!("the setting {IN_PERSON_ACTIONS}: {e}")))
}

/// An empty list leaves nothing behind.
pub(crate) async fn put_in_person_actions(
    store: &dyn LogStore,
    actions: &BTreeSet<Name>,
) -> Result<(), LogError> {
    let listed = (!actions.is_empty()).then(|| serde_json::json!(actions));
    store.put_registry(IN_PERSON_ACTIONS, listed).await
}

fn alias_release(committee: &CommitteeId, unseat: &EventId) -> String {
    format!("{ALIAS_RELEASE}{committee}:{unseat}")
}

/// Record that the event `unseat`, once stored, releases the aliases of the
/// agent it unseats, or that this is done.
pub(crate) async fn put_alias_release(
    store: &dyn LogStore,
    committee: &CommitteeId,
    unseat: &EventId,
    owed: bool,
) -> Result<(), LogError> {
    let value = owed.then(|| serde_json::json!([committee, unseat]));
    store
        .put_registry(&alias_release(committee, unseat), value)
        .await
}

pub(crate) async fn owes_alias_release(
    store: &dyn LogStore,
    committee: &CommitteeId,
    unseat: &EventId,
) -> Result<bool, LogError> {
    let key = alias_release(committee, unseat);
    Ok(store.registry_value(&key).await?.is_some())
}

/// Every unseat that may still owe a release.
pub(crate) async fn alias_releases(
    store: &dyn LogStore,
) -> Result<Vec<(CommitteeId, EventId)>, LogError> {
    let stored = store.registry(ALIAS_RELEASE).await?.into_iter();
    Ok(stored
        .filter_map(|(key, value)| {
            serde_json::from_value(value)
                .inspect_err(|e| tracing::warn!(%key, "registry entry does not decode: {e}"))
                .ok()
        })
        .collect())
}

/// The latest change of the committees one secretary covers, kept so that an
/// interrupted one resumes. Who covers what is read from the logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ScopeRecord {
    pub id: EventId,
    pub by: SenatorName,
    pub committees: BTreeSet<CommitteeId>,
    /// The host did not verify that a person was present.
    #[serde(default)]
    pub unverified: bool,
    /// Every committee has recorded it. Nothing resumes it after that.
    pub done: bool,
    /// Where the secretary was in office when the change was first made. The
    /// change keeps those appointments; one that ends afterwards is not made
    /// again. `None` in a record that does not say: it appoints nobody.
    #[serde(default)]
    pub kept: Option<BTreeSet<CommitteeId>>,
    /// Changes before this one. A late retry of one must not undo this one.
    #[serde(default)]
    pub earlier: Vec<EventId>,
}

pub(crate) async fn scopes(
    store: &dyn LogStore,
) -> Result<Vec<(SenatorName, ScopeRecord)>, LogError> {
    Ok(entries(store, SECRETARY_SCOPE)
        .await?
        .into_iter()
        .filter_map(|(secretary, record)| Some((secretary, record?)))
        .collect())
}

#[cfg(feature = "host")]
pub(crate) async fn scope(
    store: &dyn LogStore,
    secretary: &SenatorName,
) -> Result<Option<ScopeRecord>, LogError> {
    store
        .registry_value(&format!("{SECRETARY_SCOPE}{secretary}"))
        .await?
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| LogError::Corrupt(format!("the scope of {secretary}: {e}")))
}

pub(crate) async fn put_scope(
    store: &dyn LogStore,
    secretary: &SenatorName,
    record: &ScopeRecord,
) -> Result<(), LogError> {
    let value = serde_json::to_value(record).map_err(|e| LogError::Invalid(e.to_string()))?;
    store
        .put_registry(&format!("{SECRETARY_SCOPE}{secretary}"), Some(value))
        .await
}

pub(crate) async fn secretaries(
    store: &dyn LogStore,
) -> Result<Vec<(SenatorName, Vec<SenatorName>)>, LogError> {
    Ok(entries(store, SECRETARIES)
        .await?
        .into_iter()
        .map(|(principal, list)| (principal, list.unwrap_or_default()))
        .collect())
}

pub(crate) async fn put_secretaries(
    store: &dyn LogStore,
    principal: &SenatorName,
    secretaries: &[SenatorName],
) -> Result<(), LogError> {
    // An older version must not pair the new list with a proxy of the old one.
    let proxies = format!("{EXECUTION_PROXIES}{principal}");
    store.put_registry(&proxies, None).await?;
    // An empty list overrides a configured default on restart.
    let value = serde_json::to_value(secretaries).unwrap_or(Value::Null);
    store
        .put_registry(&format!("{SECRETARIES}{principal}"), Some(value))
        .await
}

/// A session was dismissed. An older version must not find what it was granted
/// if it is appointed again.
#[cfg(feature = "host")]
pub(crate) async fn drop_personal_grants(
    store: &dyn LogStore,
    session: &SenatorName,
) -> Result<(), LogError> {
    let key = format!("{PERSONAL_GRANTS}{session}");
    store.put_registry(&key, None).await
}

pub(crate) async fn secretary_teams(
    store: &dyn LogStore,
) -> Result<Vec<(SenatorName, Vec<SenatorName>)>, LogError> {
    Ok(entries(store, SECRETARY_TEAM)
        .await?
        .into_iter()
        .filter_map(|(principal, members)| members.map(|members| (principal, members)))
        .collect())
}

/// A worker grant can outlive the worker's seat record. Preserve the name
/// without decoding the task module's private grant data.
pub(crate) async fn granted_workers(store: &dyn LogStore) -> Result<Vec<SenatorName>, LogError> {
    Ok(entries::<SenatorName, Value>(store, INTELLIGENT_GRANT)
        .await?
        .into_iter()
        .map(|(worker, _)| worker)
        .collect())
}

#[cfg(feature = "host")]
pub(crate) async fn team_members(
    store: &dyn LogStore,
    person: &SenatorName,
) -> Result<Vec<SenatorName>, LogError> {
    let key = format!("{SECRETARY_TEAM}{person}");
    let Some(value) = store.registry_value(&key).await? else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value).map_err(|e| LogError::Invalid(e.to_string()))
}

#[cfg(feature = "host")]
pub(crate) async fn put_team_members(
    store: &dyn LogStore,
    person: &SenatorName,
    members: &[SenatorName],
) -> Result<(), LogError> {
    let value = (!members.is_empty())
        .then(|| serde_json::to_value(members))
        .transpose()
        .map_err(|e| LogError::Invalid(e.to_string()))?;
    store
        .put_registry(&format!("{SECRETARY_TEAM}{person}"), value)
        .await
}

pub(crate) async fn children(
    store: &dyn LogStore,
) -> Result<BTreeMap<Name, ChildSenate>, LogError> {
    Ok(entries::<Name, ChildSenate>(store, CHILD)
        .await?
        .into_iter()
        .filter_map(|(name, child)| child.map(|child| (name, child)))
        .collect())
}

#[cfg(feature = "host")]
pub(crate) async fn put_child(store: &dyn LogStore, child: &ChildSenate) -> Result<(), LogError> {
    store
        .put_registry(
            &format!("{CHILD}{}", child.name),
            Some(serde_json::to_value(child).unwrap_or(Value::Null)),
        )
        .await
}

/// Whether the note `key` was said before; marks it said. A store that
/// keeps no registry says every note at every start.
pub(crate) async fn first_time(store: &dyn LogStore, key: &str) -> bool {
    let key = format!("{NOTE}{key}");
    match store.registry(&key).await {
        Ok(found) if found.iter().any(|(k, _)| k == &key) => false,
        _ => {
            if let Err(e) = store.put_registry(&key, Some(Value::Bool(true))).await {
                tracing::debug!(%key, "the note will be said again next start: {e}");
            }
            true
        }
    }
}

const COMMITTEE_ALIASES: &str = "committee-aliases";
const GLOBAL_ALIASES: &str = "senator-aliases";

/// Every committee's senator aliases. One registry write replaces the whole
/// table, so a changed alias and the release of the one it replaced land
/// together.
pub(crate) async fn aliases(store: &dyn LogStore) -> Result<CommitteeAliases, LogError> {
    match entry(store, COMMITTEE_ALIASES).await? {
        Some(value) => serde_json::from_value(value).map_err(|e| LogError::Invalid(e.to_string())),
        None => Ok(CommitteeAliases::new()),
    }
}

pub(crate) async fn put_aliases(
    store: &dyn LogStore,
    aliases: &CommitteeAliases,
) -> Result<(), LogError> {
    let value = serde_json::to_value(aliases).map_err(|e| LogError::Invalid(e.to_string()))?;
    store.put_registry(COMMITTEE_ALIASES, Some(value)).await
}

/// The Senate-wide aliases kept before aliases were per committee, while
/// they wait to be migrated (see [`crate::engine::hub::ServerHub::migrate_global_aliases`]).
pub(crate) async fn global_aliases(
    store: &dyn LogStore,
) -> Result<Option<BTreeMap<SenatorName, SenatorName>>, LogError> {
    entry(store, GLOBAL_ALIASES)
        .await?
        .map(|value| serde_json::from_value(value).map_err(|e| LogError::Invalid(e.to_string())))
        .transpose()
}

/// Forget the Senate-wide aliases, once the per-committee table holding
/// them is written.
pub(crate) async fn drop_global_aliases(store: &dyn LogStore) -> Result<(), LogError> {
    store.put_registry(GLOBAL_ALIASES, None).await
}

async fn entry(store: &dyn LogStore, key: &str) -> Result<Option<Value>, LogError> {
    store.registry_value(key).await
}

/// The standing mandate `name`, whether or not it has ended.
pub(crate) async fn joint(
    store: &dyn LogStore,
    name: &crate::CommitteeId,
) -> Result<Option<crate::joint::JointCommittee>, LogError> {
    store
        .registry_value(&format!("joint:{name}"))
        .await?
        .map(|value| {
            serde_json::from_value(value)
                .map_err(|e| LogError::Invalid(format!("standing mandate {name}: {e}")))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::is_privileged;

    #[test]
    fn personal_grant_records_are_privileged() {
        // An older version would honour one that a host wrote.
        for key in [
            "personal-id:01J0000000000000000000000",
            "personal-grants:docs",
        ] {
            assert!(is_privileged(key), "{key}");
        }
        assert!(!is_privileged("personal-notes:docs"));
    }

    #[test]
    fn what_only_the_host_decides_has_an_operation_of_its_own() {
        for key in ["appointed-authority", "command-chain", "in-person-actions"] {
            assert!(is_privileged(key), "{key}");
        }
    }
}
