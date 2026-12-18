//! A separate, deliberately small authorization domain for desk intake.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq as _;

use crate::storage::LogStore;
use crate::worker::{self, Admin, Identity, Issued, Question, Receipt, Replies, RepliesQuery};
use crate::{Address, CommitteeId, EventId, Guest, Kind, Name, NewEvent, Office, Seq, meta};

use super::{ApiFailure, Context};
const PREFIX: &str = "desk-worker-grant:";
const MAX_QUESTION_BYTES: usize = 16 * 1024;
const PAGE: usize = 200;
const OPEN_LIMIT: usize = 16;
const RATE_LIMIT: usize = 20;
const RATE_WINDOW: Duration = Duration::from_secs(60);

pub(in crate::engine) struct Book {
    store: Arc<dyn LogStore>,
    policy: tokio::sync::RwLock<()>,
    recent: Mutex<BTreeMap<EventId, VecDeque<Instant>>>,
}

impl Book {
    pub(in crate::engine) fn new(store: Arc<dyn LogStore>) -> Self {
        Self {
            store,
            policy: tokio::sync::RwLock::new(()),
            recent: Mutex::new(BTreeMap::new()),
        }
    }

    async fn grant(&self, id: &EventId) -> Result<Option<Grant>, ApiFailure> {
        let key = format!("{PREFIX}{id}");
        let rows = self.store.registry(&key).await.map_err(store_error)?;
        rows.into_iter()
            .find(|(found, _)| found == &key)
            .map(|(_, row)| serde_json::from_value(row).map_err(store_error))
            .transpose()
    }

    async fn authorize(&self, raw: Option<&str>) -> Result<(EventId, Grant), ApiFailure> {
        let raw = raw.ok_or_else(ApiFailure::unauthorized)?;
        let (id, secret) = raw
            .strip_prefix("sw1.")
            .and_then(|raw| raw.split_once('.'))
            .ok_or_else(ApiFailure::unauthorized)?;
        if secret.len() != 64 || !secret.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ApiFailure::unauthorized());
        }
        let id = id.parse().map_err(|_| ApiFailure::unauthorized())?;
        let grant = self
            .grant(&id)
            .await?
            .ok_or_else(ApiFailure::unauthorized)?;
        let digest: [u8; 32] = Sha256::digest(raw.as_bytes()).into();
        if !bool::from(digest.ct_eq(&grant.digest)) {
            return Err(ApiFailure::unauthorized());
        }
        Ok((id, grant))
    }

    async fn issue_secret(&self, id: EventId, mut grant: Grant) -> Result<Issued, ApiFailure> {
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(store_error)?;
        let token = format!("sw1.{id}.{}", hex::encode(secret));
        grant.digest = Sha256::digest(token.as_bytes()).into();
        let value = serde_json::to_value(grant).map_err(store_error)?;
        self.store
            .put_registry(&format!("{PREFIX}{id}"), Some(value))
            .await
            .map_err(store_error)?;
        Ok(Issued { id, token })
    }

    fn reserve_rate(&self, id: &EventId) -> Result<(), ApiFailure> {
        let now = Instant::now();
        let mut recent = self
            .recent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        recent.retain(|_, entries| {
            while entries
                .front()
                .is_some_and(|at| now.duration_since(*at) >= RATE_WINDOW)
            {
                entries.pop_front();
            }
            !entries.is_empty()
        });
        let entries = recent.entry(id.clone()).or_default();
        if entries.len() >= RATE_LIMIT {
            return Err(ApiFailure::new(
                429u16,
                "rate_limited",
                "desk-worker submission limit reached; retry in one minute",
            ));
        }
        entries.push_back(now);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Grant {
    worker: Name,
    committees: BTreeSet<CommitteeId>,
    #[serde(default)]
    desk_inbox: Option<CommitteeId>,
    digest: [u8; 32],
}

fn store_error(_error: impl std::fmt::Display) -> ApiFailure {
    ApiFailure::new(500u16, "internal", "desk-worker credential storage failed")
}

fn worker_address(id: &EventId) -> Result<Address, ApiFailure> {
    Ok(Address::Guest(
        Guest::new(worker::GUEST_PLATFORM, &id.to_string()).map_err(store_error)?,
    ))
}

fn permitted(grant: &Grant, committee: &CommitteeId) -> Result<(), ApiFailure> {
    if grant.committees.contains(committee) {
        Ok(())
    } else {
        Err(ApiFailure::forbidden(
            "the desk-worker grant does not include this committee",
        ))
    }
}

fn desk_sender(address: &Address, office: Option<&Office>) -> bool {
    *address == Address::Speaker
        || address.as_senator().is_some_and(|sender| {
            office.is_some_and(|office| office.agent_workers().any(|worker| worker == sender))
        })
}

pub async fn admin(
    state: &Context,
    local: Option<&crate::engine::host::LocalIdentity>,
    request: Admin,
) -> Result<Option<Issued>, ApiFailure> {
    if !local
        .map(|id| id.identify(state))
        .transpose()?
        .is_some_and(|p| p.machine_local())
    {
        return Err(ApiFailure::not_found("no such route"));
    }
    let book = state
        .resources()?
        .workers
        .as_ref()
        .ok_or_else(|| ApiFailure::not_found("desk-worker API is machine-only"))?;
    let _write = book.policy.write().await;
    match request {
        Admin::Issue {
            worker,
            committees,
            desk_inbox,
        } => {
            let roster = state.hub.roster().await?;
            let name = crate::SenatorName::new(worker.clone())
                .map_err(|_| ApiFailure::bad_request("the worker label is reserved"))?;
            if roster.principal(&worker).is_some() || roster.is_agent(&name) {
                return Err(ApiFailure::bad_request(
                    "the worker label must differ from person and senator names",
                ));
            }
            let known: BTreeSet<_> = state.hub.committees().await?.into_iter().collect();
            if committees.is_empty() && desk_inbox.is_none() {
                return Err(ApiFailure::bad_request(
                    "choose at least one committee or a desk inbox",
                ));
            }
            if !committees.is_subset(&known)
                || desk_inbox
                    .as_ref()
                    .is_some_and(|inbox| !known.contains(inbox))
            {
                return Err(ApiFailure::bad_request(
                    "choose existing committees for the allowlist and desk inbox",
                ));
            }
            let grant = Grant {
                worker,
                committees,
                desk_inbox,
                digest: [0; 32],
            };
            Ok(Some(book.issue_secret(EventId::new(), grant).await?))
        }
        Admin::Rotate { id } => {
            let grant = book
                .grant(&id)
                .await?
                .ok_or_else(|| ApiFailure::not_found("no such desk-worker credential"))?;
            Ok(Some(book.issue_secret(id, grant).await?))
        }
        Admin::Revoke { id } => {
            if book.grant(&id).await?.is_none() {
                return Err(ApiFailure::not_found("no such desk-worker credential"));
            }
            book.store
                .put_registry(&format!("{PREFIX}{id}"), None)
                .await
                .map_err(store_error)?;
            Ok(None)
        }
    }
}

pub async fn identity(state: &Context, token: Option<&str>) -> Result<Identity, ApiFailure> {
    let book = state
        .resources()?
        .workers
        .as_ref()
        .ok_or_else(|| ApiFailure::not_found("desk-worker API is machine-only"))?;
    let _read = book.policy.read().await;
    let (id, grant) = book.authorize(token).await?;
    Ok(Identity {
        id,
        worker: grant.worker,
        senate: state.hub.senate_path().name().clone(),
        epoch: state.hub.epoch().await?,
        committees: grant.committees,
        desk_inbox: grant.desk_inbox,
        office: state.hub.roster().await?.office(),
    })
}

fn caller_label(raw: &str) -> Option<String> {
    let filtered: String = raw
        .chars()
        .map(|ch| {
            if ch.is_alphanumeric() || matches!(ch, ' ' | '-' | '_' | '.' | '@') {
                ch
            } else {
                ' '
            }
        })
        .take(96)
        .collect();
    let label = filtered.split_whitespace().collect::<Vec<_>>().join(" ");
    (!label.is_empty()).then_some(label)
}

pub async fn question(
    state: &Context,
    token: Option<&str>,
    request: Question,
) -> Result<Receipt, ApiFailure> {
    let book = state
        .resources()?
        .workers
        .as_ref()
        .ok_or_else(|| ApiFailure::not_found("desk-worker API is machine-only"))?;
    // Serialize admitting new roots with revocation, rotation and the cap check.
    let _write = book.policy.write().await;
    let (credential, grant) = book.authorize(token).await?;
    let committee = match (request.committee, request.desk_intake) {
        (Some(committee), false) => {
            permitted(&grant, &committee)?;
            committee
        }
        (None, true) => grant.desk_inbox.clone().ok_or_else(|| {
            ApiFailure::forbidden("the desk-worker grant does not include desk intake")
        })?,
        _ => {
            return Err(ApiFailure::bad_request(
                "choose exactly one of committee or desk_intake",
            ));
        }
    };
    let body = worker::display_body(&request.question);
    if body.trim().is_empty() || request.question.len() > MAX_QUESTION_BYTES {
        return Err(ApiFailure::bad_request(
            "question must contain 1–16384 UTF-8 bytes",
        ));
    }
    let caller = request.caller.as_deref().and_then(caller_label);
    let heading = match &caller {
        Some(label) => format!("Asked through {} on behalf of {}:", grant.worker, label),
        None => format!("Asked through {}:", grant.worker),
    };
    let authored = worker_address(&credential)?;
    let mut event = NewEvent::new(
        committee.clone(),
        Kind::Question,
        authored.clone(),
        format!("{heading}\n\n{body}"),
    )
    .to(Address::Speaker)
    .with_id(request.id.clone());
    if request.desk_intake {
        event = event.with_meta(meta::DESK_WORKER_INTAKE, serde_json::Value::Bool(true));
    }
    let expected_body = event.body.clone();
    let stored = match book
        .store
        .get_by_id(&committee, &request.id)
        .await
        .map_err(store_error)?
    {
        Some(existing) => existing,
        None => {
            book.reserve_rate(&credential)?;
            let mut scopes = grant.committees;
            scopes.extend(grant.desk_inbox);
            let office = state.hub.roster().await?.office();
            let mut open = 0;
            for scope in scopes {
                open += state
                    .hub
                    .count_unanswered_questions(&scope, &authored, |by| {
                        desk_sender(by, office.as_ref())
                    })
                    .await?;
                if open >= OPEN_LIMIT {
                    return Err(ApiFailure::conflict(
                        "desk-worker has too many unanswered questions",
                    ));
                }
            }
            state.hub.append(event).await?.event
        }
    };
    if stored.id != request.id
        || stored.committee != committee
        || stored.from != authored
        || stored.kind != Kind::Question
        || worker::display_body(&stored.body) != expected_body
        || stored.to != [Address::Speaker]
        || stored.thread.is_some()
        || worker::is_intake(&stored) != request.desk_intake
    {
        return Err(ApiFailure::conflict(
            "this request ID belongs to a different question",
        ));
    }
    Ok(Receipt {
        id: stored.id,
        committee,
        seq: stored.seq,
        worker: grant.worker,
        caller,
    })
}

pub async fn replies(
    state: &Context,
    token: Option<&str>,
    query: RepliesQuery,
) -> Result<Replies, ApiFailure> {
    let book = state
        .resources()?
        .workers
        .as_ref()
        .ok_or_else(|| ApiFailure::not_found("desk-worker API is machine-only"))?;
    let _read = book.policy.read().await;
    let (credential, grant) = book.authorize(token).await?;
    let direct = grant.committees.contains(&query.committee);
    let intake = grant.desk_inbox.as_ref() == Some(&query.committee);
    if !direct && !intake {
        permitted(&grant, &query.committee)?;
    }
    if query.root == Seq::ZERO {
        return Err(ApiFailure::not_found("no such worker thread"));
    }
    let owner = worker_address(&credential)?;
    let root = state
        .hub
        .read(&query.committee, Seq(query.root.0 - 1), 1)
        .await?
        .into_iter()
        .next()
        .filter(|event| {
            event.seq == query.root
                && event.from == owner
                && worker::is_question(event)
                && if worker::is_intake(event) {
                    intake
                } else {
                    direct
                }
        });
    if root.is_none() {
        return Err(ApiFailure::not_found("no such worker thread"));
    }
    let after = query.after.max(query.root);
    let events = state.hub.read(&query.committee, after, PAGE).await?;
    let next = events.last().map_or(after, |event| event.seq);
    let office = state.hub.roster().await?.office();
    let events = events
        .into_iter()
        .filter(|event| {
            event.kind == Kind::Answer
                && event.thread == Some(query.root)
                && desk_sender(&event.from, office.as_ref())
        })
        .map(|mut event| {
            event.body = worker::display_body(&event.body);
            event.meta.retain(|key, _| key == meta::PROVISIONAL);
            event.refs = None;
            event.source = None;
            event.on_behalf_of = None;
            event
        })
        .collect();
    Ok(Replies { events, next })
}
