//! Personal grants live outside any one committee. Callers hold the seats'
//! personal gate across mutations and across final admission in each writer.
//! A permanent ID reservation points at a session. Only its current grant
//! list carries authority. Reserving first makes an interrupted issue inert,
//! and a single list write retires every grant for a dismissed appointment.
#[cfg(feature = "host")]
use crate::Name;
use crate::secretary_work::SecretaryGrant;
use crate::storage::{LogError, LogStore};
use crate::{EventId, SenatorName};
use chrono::Utc;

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

async fn grants(
    store: &dyn LogStore,
    worker: &SenatorName,
) -> Result<Vec<SecretaryGrant>, LogError> {
    let Some(value) = store.registry_value(&key(worker)).await? else {
        return Ok(Vec::new());
    };
    let mut list: Vec<SecretaryGrant> = serde_json::from_value(value).map_err(corrupt)?;
    if list.iter().any(|g| g.secretary != *worker) {
        return Err(LogError::Corrupt("personal grant session mismatch".into()));
    }
    let now = Utc::now();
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

pub(crate) async fn load(
    store: &dyn LogStore,
    id: &EventId,
) -> Result<Option<SecretaryGrant>, LogError> {
    let Some(value) = store.registry_value(&reservation(id)).await? else {
        return Ok(None);
    };
    let worker = serde_json::from_value(value).map_err(corrupt)?;
    if let Some(grant) = terms(store, &worker, id).await?
        && member(store, &grant).await?
    {
        return Ok(Some(grant));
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
/// `issue` reserves an ID before saving terms, so listed terms are reserved.
#[cfg(feature = "host")]
pub(crate) async fn list(
    store: &dyn LogStore,
    principal: &Name,
) -> Result<Vec<SecretaryGrant>, LogError> {
    let who = SenatorName::new(principal.clone()).map_err(|e| LogError::Invalid(e.to_string()))?;
    let mut out = Vec::new();
    for worker in super::registry::team_members(store, &who).await? {
        let held = grants(store, &worker).await?;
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
pub(crate) async fn issue(store: &dyn LogStore, grant: &SecretaryGrant) -> Result<(), LogError> {
    if !grant.secretary.is_session_name()
        || grant.expires_at <= Utc::now()
        || !member(store, grant).await?
    {
        return Err(LogError::Invalid(
            "active personal appointment required".into(),
        ));
    }
    let id = reservation(&grant.id);
    if let Some(value) = store.registry_value(&id).await? {
        let worker: SenatorName = serde_json::from_value(value).map_err(corrupt)?;
        return if worker == grant.secretary
            && terms(store, &worker, &grant.id).await?.as_ref() == Some(grant)
        {
            Ok(())
        } else {
            Err(LogError::Invalid("personal grant ID already used".into()))
        };
    }
    let mut list = grants(store, &grant.secretary).await?;
    store
        .put_registry(
            &id,
            Some(serde_json::to_value(&grant.secretary).map_err(corrupt)?),
        )
        .await?;
    list.push(grant.clone());
    save(store, &grant.secretary, &list).await
}

#[cfg(feature = "host")]
pub(crate) async fn revoke(
    store: &dyn LogStore,
    principal: &Name,
    id: &EventId,
) -> Result<(), LogError> {
    let Some(value) = store.registry_value(&reservation(id)).await? else {
        return Err(LogError::Invalid("unknown personal grant".into()));
    };
    let worker = serde_json::from_value(value).map_err(corrupt)?;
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

    #[tokio::test]
    async fn reservations_survive_revocation_dismissal_and_interrupted_issue() {
        let store = &MemoryStore::new();
        let owner: SenatorName = "alice".parse().unwrap();
        let grant = SecretaryGrant {
            id: EventId::new(),
            principal: owner.name().clone(),
            secretary: "codex-docs".parse().unwrap(),
            committee: "docs".parse().unwrap(),
            chair: "lead".parse().unwrap(),
            expires_at: Utc::now() + chrono::Duration::hours(1),
            max_requests: 1,
            max_children: 0,
        };
        let worker = &grant.secretary;
        let team = std::slice::from_ref(worker);
        assert!(issue(store, &grant).await.is_err());
        put_team_members(store, &owner, team).await.unwrap();
        issue(store, &grant).await.unwrap();
        issue(store, &grant).await.unwrap();
        assert!(privileged(store, worker).await.unwrap());
        let mut other = grant.clone();
        other.max_requests += 1;
        assert!(issue(store, &other).await.is_err());
        other.id = EventId::new();
        issue(store, &other).await.unwrap();
        revoke(store, owner.name(), &grant.id).await.unwrap();
        assert!(issue(store, &grant).await.is_err());
        assert_eq!(load(store, &other.id).await.unwrap().as_ref(), Some(&other));
        dismiss(store, owner.name(), worker).await.unwrap();
        put_team_members(store, &owner, &[]).await.unwrap();
        put_team_members(store, &owner, team).await.unwrap();
        assert!(issue(store, &other).await.is_err());
        assert!(!privileged(store, worker).await.unwrap());
        other.id = EventId::new();
        store
            .put_registry(&reservation(&other.id), Some(serde_json::json!(worker)))
            .await
            .unwrap();
        assert!(issue(store, &other).await.is_err());
        assert!(load(store, &other.id).await.unwrap().is_none());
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
                admitted.extend(load(store, &grant.id).await.unwrap());
            }
            assert_eq!(admitted.len(), count);
            assert_eq!(list(store, person.name()).await.unwrap(), admitted);
        }
        let stranger = "carol".parse().unwrap();
        assert!(list(store, &stranger).await.unwrap().is_empty());
        // Unreadable terms are an error, never a shorter list.
        store
            .put_registry(&key(&sessions[1]), Some(serde_json::json!([{}])))
            .await
            .unwrap();
        assert!(list(store, people[0].name()).await.is_err());
    }
}
