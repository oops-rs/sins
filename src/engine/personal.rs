//! Personal grants live outside any one committee. Callers hold the seats'
//! personal gate across mutations and across final admission in each writer.
//! A permanent ID reservation points at a session. Only its current grant
//! list carries authority. Reserving first makes an interrupted issue inert,
//! and a single list write retires every grant for a dismissed appointment.
//!
//! A reservation is the bare session name, as 0.4.0 wrote it, or names the
//! session with a [`Tenure`]. The binding is part of the first write and no
//! later write changes it. 0.4.0 cannot read a bound reservation, so that ID
//! is refused there and is never treated as an unbound grant.
#[cfg(feature = "host")]
use crate::Name;
use crate::secretary_work::SecretaryGrant;
use crate::storage::{LogError, LogStore};
use crate::{EventId, SenatorName, Seq};
use chrono::Utc;
use serde::{Deserialize, Serialize};

/// Where a tenure-bound grant was issued: the log, and the last event its
/// committee's writer had folded. Like a root, the grant lapses when the
/// Chair changes after that point, so a returning Chair cannot revive it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Tenure {
    pub epoch: String,
    pub head: Seq,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bound {
    secretary: SenatorName,
    tenure: Tenure,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Reservation {
    Open(SenatorName),
    Bound(Bound),
}

pub(crate) fn root_id(id: &EventId, slot: u32) -> EventId {
    EventId::derived(id.timestamp_ms(), &format!("personal-root:v1:{id}:{slot}"))
}

fn reservation(id: &EventId) -> String {
    format!("personal-id:{id}")
}

fn key(worker: &SenatorName) -> String {
    format!("personal-grants:{worker}")
}

fn corrupt(err: serde_json::Error) -> LogError {
    LogError::Corrupt(err.to_string())
}

async fn reserved(
    store: &dyn LogStore,
    id: &EventId,
) -> Result<Option<(SenatorName, Option<Tenure>)>, LogError> {
    let Some(value) = store.registry_value(&reservation(id)).await? else {
        return Ok(None);
    };
    Ok(Some(
        match serde_json::from_value(value).map_err(corrupt)? {
            Reservation::Open(worker) => (worker, None),
            Reservation::Bound(bound) => (bound.secretary, Some(bound.tenure)),
        },
    ))
}

async fn grants(
    store: &dyn LogStore,
    worker: &SenatorName,
) -> Result<Vec<SecretaryGrant>, LogError> {
    let stored = store.registry_value(&key(worker)).await?;
    unexpired(stored, worker, None)
}

/// The grants in a session's stored list that have not expired. Without `at`
/// the clock is read here, after the store has answered, so a grant that ran
/// out during a slow read is already gone. Only [`list`] passes an instant.
fn unexpired(
    stored: Option<serde_json::Value>,
    worker: &SenatorName,
    at: Option<chrono::DateTime<Utc>>,
) -> Result<Vec<SecretaryGrant>, LogError> {
    let Some(value) = stored else {
        return Ok(Vec::new());
    };
    let mut list: Vec<SecretaryGrant> = serde_json::from_value(value).map_err(corrupt)?;
    if list.iter().any(|g| g.secretary != *worker) {
        return Err(LogError::Corrupt("personal grant session mismatch".into()));
    }
    let now = at.unwrap_or_else(Utc::now);
    list.retain(|g| g.expires_at > now);
    Ok(list)
}

async fn member(store: &dyn LogStore, grant: &SecretaryGrant) -> Result<bool, LogError> {
    let who =
        SenatorName::new(grant.principal.clone()).map_err(|e| LogError::Invalid(e.to_string()))?;
    Ok(super::registry::team_members(store, &who)
        .await?
        .contains(&grant.secretary))
}

/// Read the terms for routing only. The writer independently verifies the
/// ID reservation and appointment under the personal gate at admission.
pub(crate) async fn terms(
    store: &dyn LogStore,
    worker: &SenatorName,
    id: &EventId,
) -> Result<Option<SecretaryGrant>, LogError> {
    Ok(grants(store, worker)
        .await?
        .into_iter()
        .find(|g| &g.id == id))
}

/// The current terms, with the tenure the grant is bound to, if any.
pub(crate) async fn load(
    store: &dyn LogStore,
    id: &EventId,
) -> Result<Option<(SecretaryGrant, Option<Tenure>)>, LogError> {
    let Some((worker, tenure)) = reserved(store, id).await? else {
        return Ok(None);
    };
    if let Some(grant) = terms(store, &worker, id).await?
        && member(store, &grant).await?
    {
        return Ok(Some((grant, tenure)));
    }
    Ok(None)
}

pub(crate) async fn privileged(
    store: &dyn LogStore,
    worker: &SenatorName,
) -> Result<bool, LogError> {
    Ok(worker.is_session_name() && !grants(store, worker).await?.is_empty())
}

/// Every grant [`load`] would accept for this principal. Reads only the
/// person's own team and drops terms another person holds on a shared session.
/// An ID was reserved before its terms were saved, so listed terms are reserved.
#[cfg(feature = "host")]
pub(crate) async fn list(
    store: &dyn LogStore,
    principal: &Name,
) -> Result<Vec<SecretaryGrant>, LogError> {
    let who = SenatorName::new(principal.clone()).map_err(|e| LogError::Invalid(e.to_string()))?;
    // One instant for the whole answer, however long the reads take.
    let now = Utc::now();
    let mut out = Vec::new();
    for worker in super::registry::team_members(store, &who).await? {
        let stored = store.registry_value(&key(&worker)).await?;
        let held = unexpired(stored, &worker, Some(now))?;
        out.extend(held.into_iter().filter(|g| &g.principal == principal));
    }
    Ok(out)
}

#[cfg(feature = "host")]
async fn save(
    store: &dyn LogStore,
    worker: &SenatorName,
    list: &[SecretaryGrant],
) -> Result<(), LogError> {
    let value = (!list.is_empty())
        .then(|| serde_json::to_value(list))
        .transpose()
        .map_err(corrupt)?;
    store.put_registry(&key(worker), value).await
}

#[cfg(feature = "host")]
pub(crate) async fn revoke(
    store: &dyn LogStore,
    principal: &Name,
    id: &EventId,
) -> Result<(), LogError> {
    let Some((worker, _)) = reserved(store, id).await? else {
        return Err(LogError::Invalid("unknown personal grant".into()));
    };
    let mut list = grants(store, &worker).await?;
    let Some(index) = list.iter().position(|g| g.id == *id) else {
        return Ok(());
    };
    if &list[index].principal != principal {
        return Err(LogError::Invalid("wrong personal grant owner".into()));
    }
    list.remove(index);
    save(store, &worker, &list).await
}

#[cfg(feature = "host")]
pub(crate) async fn dismiss(
    store: &dyn LogStore,
    principal: &Name,
    worker: &SenatorName,
) -> Result<(), LogError> {
    let mut list = grants(store, worker).await?;
    let before = list.len();
    list.retain(|g| &g.principal != principal);
    if list.len() != before {
        save(store, worker, &list).await?;
    }
    Ok(())
}

#[cfg(all(test, feature = "host"))]
mod tests {
    use super::*;
    use crate::{engine::registry::put_team_members, storage::MemoryStore};

    /// The clock cannot be set, so this takes the stored list as the read
    /// returned it: its grant ran out after a caller would have looked at
    /// the clock before reading. Only the listing's own instant keeps it.
    #[test]
    fn a_grant_that_ran_out_during_the_read_is_gone() {
        let before = Utc::now();
        let grant = SecretaryGrant {
            id: EventId::new(),
            principal: "alice".parse().unwrap(),
            secretary: "codex-docs".parse().unwrap(),
            committee: "docs".parse().unwrap(),
            chair: "lead".parse().unwrap(),
            expires_at: before + chrono::Duration::nanoseconds(1),
            max_requests: 1,
            max_children: 0,
        };
        let worker = &grant.secretary;
        let stored = || Some(serde_json::json!([grant]));
        while Utc::now() <= grant.expires_at {
            std::hint::spin_loop();
        }
        assert!(unexpired(stored(), worker, None).unwrap().is_empty());
        let listed = unexpired(stored(), worker, Some(before)).unwrap();
        assert_eq!(listed, std::slice::from_ref(&grant));
    }

    #[tokio::test]
    async fn a_listing_matches_admission_and_never_crosses_principals() {
        let store = &MemoryStore::new();
        let people: [SenatorName; 2] = ["alice".parse().unwrap(), "bob".parse().unwrap()];
        let sessions: [SenatorName; 2] = [
            "codex-docs".parse().unwrap(),
            "claude-docs".parse().unwrap(),
        ];
        // Both people appoint the shared session. Only Alice appoints the other.
        put_team_members(store, &people[0], &sessions)
            .await
            .unwrap();
        put_team_members(store, &people[1], &sessions[..1])
            .await
            .unwrap();
        let now = Utc::now();
        let mut all = Vec::new();
        for session in &sessions {
            let mut saved = Vec::new();
            for person in &people {
                for hours in [-1, 1] {
                    let grant = SecretaryGrant {
                        id: EventId::new(),
                        principal: person.name().clone(),
                        secretary: session.clone(),
                        committee: "docs".parse().unwrap(),
                        chair: "lead".parse().unwrap(),
                        expires_at: now + chrono::Duration::hours(hours),
                        max_requests: 1,
                        max_children: 0,
                    };
                    let id = reservation(&grant.id);
                    store
                        .put_registry(&id, Some(serde_json::json!(session)))
                        .await
                        .unwrap();
                    saved.push(grant);
                }
            }
            save(store, session, &saved).await.unwrap();
            all.extend(saved);
        }
        for (person, count) in people.iter().zip([2, 1]) {
            let mut admitted = Vec::new();
            for grant in all.iter().filter(|g| &g.principal == person.name()) {
                admitted.extend(load(store, &grant.id).await.unwrap().map(|(g, _)| g));
            }
            assert_eq!(admitted.len(), count);
            assert_eq!(list(store, person.name()).await.unwrap(), admitted);
        }
        let stranger = "carol".parse().unwrap();
        assert!(list(store, &stranger).await.unwrap().is_empty());
        // On a shared session too, only the principal revokes a grant.
        let hers = &list(store, people[0].name()).await.unwrap()[0];
        assert!(revoke(store, people[1].name(), &hers.id).await.is_err());
        assert!(load(store, &hers.id).await.unwrap().is_some());
        revoke(store, people[0].name(), &hers.id).await.unwrap();
        assert!(load(store, &hers.id).await.unwrap().is_none());
        // Unreadable terms are an error, never a shorter list.
        store
            .put_registry(&key(&sessions[1]), Some(serde_json::json!([{}])))
            .await
            .unwrap();
        assert!(list(store, people[0].name()).await.is_err());
    }
}
