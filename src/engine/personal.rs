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

#[cfg(feature = "host")]
pub(crate) const UNOWNED: &str = "personal grants require owned agents";
#[cfg(feature = "host")]
pub(crate) const UNAPPOINTED: &str =
    "a tenure-bound grant requires its Chair to hold an explicit appointment";
#[cfg(feature = "host")]
pub(crate) const ENDED: &str = "the Chair tenure of this personal grant has ended";

/// The person owns both seats, and the office's own secretary never qualifies.
#[cfg(feature = "host")]
pub(crate) fn owned(roster: &crate::Roster, grant: &SecretaryGrant) -> bool {
    roster.owner_of(&grant.chair) == Some(&grant.principal)
        && roster.owner_of(&grant.secretary) == Some(&grant.principal)
        && roster.built_in() != Some(&grant.secretary)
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
/// `issue` reserves an ID before saving terms, so listed terms are reserved.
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

/// Whether this very grant was issued already and is still registered.
#[cfg(feature = "host")]
pub(crate) async fn issued(store: &dyn LogStore, grant: &SecretaryGrant) -> Result<bool, LogError> {
    let held = terms(store, &grant.secretary, &grant.id).await?;
    Ok(held.as_ref() == Some(grant))
}

/// Returns the binding the ID holds. A retry must name the same terms and
/// the same kind of grant. It keeps the first binding and ignores `tenure`.
#[cfg(feature = "host")]
pub(crate) async fn issue(
    store: &dyn LogStore,
    grant: &SecretaryGrant,
    tenure: Option<Tenure>,
) -> Result<Option<Tenure>, LogError> {
    if !grant.secretary.is_session_name()
        || grant.expires_at <= Utc::now()
        || !member(store, grant).await?
    {
        return Err(LogError::Invalid(
            "active personal appointment required".into(),
        ));
    }
    if let Some((worker, held)) = reserved(store, &grant.id).await? {
        return if worker == grant.secretary
            && held.is_some() == tenure.is_some()
            && terms(store, &worker, &grant.id).await?.as_ref() == Some(grant)
        {
            Ok(held)
        } else {
            Err(LogError::Invalid("personal grant ID already used".into()))
        };
    }
    let mut list = grants(store, &grant.secretary).await?;
    let secretary = grant.secretary.clone();
    let value = match tenure.clone() {
        Some(tenure) => Reservation::Bound(Bound { secretary, tenure }),
        None => Reservation::Open(secretary),
    };
    store
        .put_registry(
            &reservation(&grant.id),
            Some(serde_json::to_value(value).map_err(corrupt)?),
        )
        .await?;
    list.push(grant.clone());
    save(store, &grant.secretary, &list).await?;
    Ok(tenure)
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
        assert!(issue(store, &grant, None).await.is_err());
        put_team_members(store, &owner, team).await.unwrap();
        issue(store, &grant, None).await.unwrap();
        issue(store, &grant, None).await.unwrap();
        assert!(privileged(store, worker).await.unwrap());
        let mut other = grant.clone();
        other.max_requests += 1;
        assert!(issue(store, &other, None).await.is_err());
        other.id = EventId::new();
        issue(store, &other, None).await.unwrap();
        revoke(store, owner.name(), &grant.id).await.unwrap();
        assert!(issue(store, &grant, None).await.is_err());
        assert_eq!(
            load(store, &other.id).await.unwrap(),
            Some((other.clone(), None))
        );
        dismiss(store, owner.name(), worker).await.unwrap();
        put_team_members(store, &owner, &[]).await.unwrap();
        put_team_members(store, &owner, team).await.unwrap();
        assert!(issue(store, &other, None).await.is_err());
        assert!(!privileged(store, worker).await.unwrap());
        other.id = EventId::new();
        store
            .put_registry(&reservation(&other.id), Some(serde_json::json!(worker)))
            .await
            .unwrap();
        assert!(issue(store, &other, None).await.is_err());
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
                admitted.extend(load(store, &grant.id).await.unwrap().map(|(g, _)| g));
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

    /// The tenure is part of the reservation, the first write. A retry reads
    /// it back and never replaces it, and an ID keeps the kind it was issued as.
    #[tokio::test]
    async fn a_reservation_keeps_its_first_tenure_and_kind() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("history.db").display());
        let open = || crate::storage::connect(&url);
        let owner: SenatorName = "alice".parse().unwrap();
        let grant = || SecretaryGrant {
            id: EventId::new(),
            principal: owner.name().clone(),
            secretary: "codex-docs".parse().unwrap(),
            committee: "docs".parse().unwrap(),
            chair: "lead".parse().unwrap(),
            expires_at: Utc::now() + chrono::Duration::hours(1),
            max_requests: 1,
            max_children: 0,
        };
        let tenure = |head| Tenure {
            epoch: "log".into(),
            head: Seq(head),
        };
        let (plain, bound, cut) = (grant(), grant(), grant());
        let worker = &plain.secretary.clone();
        let db = open().await.unwrap();
        let store = db.as_ref();
        put_team_members(store, &owner, std::slice::from_ref(worker))
            .await
            .unwrap();

        assert_eq!(issue(store, &plain, None).await.unwrap(), None);
        // A default reservation is the value 0.4.0 wrote and reads.
        let stored = store.registry_value(&reservation(&plain.id)).await.unwrap();
        assert_eq!(stored, Some(serde_json::json!(worker)));
        assert!(issue(store, &plain, Some(tenure(7))).await.is_err());
        assert_eq!(
            load(store, &plain.id).await.unwrap(),
            Some((plain.clone(), None))
        );

        let first = issue(store, &bound, Some(tenure(7))).await.unwrap();
        assert_eq!(first, Some(tenure(7)));
        assert_eq!(issue(store, &bound, Some(tenure(9))).await.unwrap(), first);
        assert!(issue(store, &bound, None).await.is_err());

        // Interrupted: the ID and its tenure are stored, the terms are not.
        let held = Reservation::Bound(Bound {
            secretary: worker.clone(),
            tenure: tenure(7),
        });
        store
            .put_registry(&reservation(&cut.id), serde_json::to_value(held).ok())
            .await
            .unwrap();
        db.close().await.unwrap();

        let db = open().await.unwrap();
        let store = db.as_ref();
        assert_eq!(load(store, &bound.id).await.unwrap(), Some((bound, first)));
        assert_eq!(load(store, &plain.id).await.unwrap(), Some((plain, None)));
        for kind in [None, Some(tenure(9))] {
            assert!(issue(store, &cut, kind).await.is_err());
        }
        assert!(load(store, &cut.id).await.unwrap().is_none());
        assert!(terms(store, worker, &cut.id).await.unwrap().is_none());
        // A value this version does not know is refused, never read as unbound.
        let unknown =
            serde_json::json!({"secretary": worker, "tenure": {"epoch": "log", "head": 7, "v": 2}});
        store
            .put_registry(&reservation(&cut.id), Some(unknown))
            .await
            .unwrap();
        assert!(matches!(
            load(store, &cut.id).await,
            Err(LogError::Corrupt(_))
        ));
        db.close().await.unwrap();
    }
}
