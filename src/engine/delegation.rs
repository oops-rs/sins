//! A direct or personal grant with a bounded number of one-use child slots. The parent
//! thread is the source of truth, including after a restart. No inference
//! from the displayed link, prompt, current role alone, or ordinary grants.
use crate::storage::LogError;
use crate::{
    Address, Delegation, DelegationBudget, DelegationPermit, DelegationUsage, Event, EventId,
    ExecutionAuthMode, ExecutionAuthPayload, Kind, Name, NewEvent, Roster, SenatorName, Seq,
    StatusPayload, StatusState, meta,
};
use serde_json::json;
use std::collections::BTreeMap;

use crate::engine::auth::Grant;

pub(crate) const LAPSED: &str = "delegation missing, expired, revoked or out of scope";

/// An assignment must not carry a second path to authorize work or
/// speak for the office. Check the current roster on every handoff.
pub(crate) fn privileged(roster: &Roster, owner: &Name, seat: &SenatorName) -> bool {
    roster
        .secretaries()
        .values()
        .any(|list| list.contains(seat))
        || roster.is_active_execution_proxy(seat, chrono::Utc::now())
        || roster.may_act_for_office(owner, seat)
}

pub(crate) fn eligible(root: &Event, roster: &Roster) -> bool {
    !root.meta.contains_key(meta::EXECUTION_AUTH) && ordinary_request(root, roster)
}

fn ordinary_request(root: &Event, roster: &Roster) -> bool {
    root.thread.is_none()
        && root.kind == Kind::Request
        && root.to.len() == 1
        && !root.is_simulated()
        && !root.is_hosted_approval(&roster.people())
        && ![
            meta::DELEGATION_PENDING,
            meta::BATCH_DISPATCH,
            meta::ACTION_DISPATCH,
            meta::ORDER_RUN,
        ]
        .iter()
        .any(|key| root.meta.contains_key(*key))
}

/// Shared by confirmation and final admission. The writer independently
/// checks the chair and roster when committing an issued budget.
pub(crate) async fn offered_budget(
    hub: &crate::engine::ServerHub,
    root: &Event,
    roster: &Roster,
    person: &Name,
) -> Result<Option<DelegationBudget>, crate::HubError> {
    let policy = hub.delegation_policy;
    if policy.max_children == 0
        || policy.ttl_seconds == 0
        || !eligible(root, roster)
        || !roster.principal(person).is_some_and(|p| p.kind.is_person())
    {
        return Ok(None);
    }
    let Some(chair) = root.to[0].as_senator() else {
        return Ok(None);
    };
    if roster.owner_of(chair) != Some(person)
        || hub.chair(&root.committee).await?.chair.as_ref() != Some(chair)
    {
        return Ok(None);
    }
    Ok(Some(DelegationBudget {
        limit: policy.max_children,
        expires_at: chrono::Utc::now() + chrono::Duration::seconds(policy.ttl_seconds.into()),
    }))
}

pub(crate) struct Mandate<'a> {
    pub root: &'a Event,
    pub grant: &'a Event,
    pub owner: Name,
    pub chair: &'a SenatorName,
    pub budget: DelegationBudget,
    personal: Option<(SenatorName, EventId, u32)>,
}

impl<'a> Mandate<'a> {
    pub(crate) fn personal(&self) -> Option<(SenatorName, EventId, u32)> {
        self.personal.clone()
    }

    /// A personal grant is on the root. Only a direct human decision may
    /// supply the budget in a follow-up. Neither implies current validity.
    pub fn read(history: &'a [Event]) -> Option<Self> {
        let root = history.first()?;
        let chair = root.to.first()?.as_senator()?;
        let (grant, owner, personal) = if root.meta.contains_key(meta::EXECUTION_AUTH) {
            let auth = ExecutionAuthPayload::of(root)?;
            let ExecutionAuthMode::PersonalSecretary {
                secretary,
                grant_id,
                slot,
            } = auth.mode
            else {
                return None;
            };
            if root.thread.is_some()
                || root.kind != Kind::Request
                || root.to.len() != 1
                || auth.target_event_id.is_some()
                || root.from != Address::senator(&secretary)
                || chair == &secretary
                || root.body.trim().is_empty()
            {
                return None;
            }
            (root, auth.authorized_by, Some((secretary, grant_id, slot)))
        } else {
            let grant = history
                .iter()
                .find(|e| ExecutionAuthPayload::grant_of(e).is_some())?;
            let auth = ExecutionAuthPayload::grant_of(grant)?;
            if auth.mode != ExecutionAuthMode::Direct
                || grant.from != Address::senior(&auth.authorized_by)
                || auth.target_event_id.as_ref() != Some(&root.id)
                || grant.thread != Some(root.seq)
                || grant.to != root.to
                || grant.committee != root.committee
            {
                return None;
            }
            (grant, auth.authorized_by, None)
        };
        let budget =
            serde_json::from_value(grant.meta.get(meta::DELEGATION_BUDGET)?.clone()).ok()?;
        Some(Self {
            root,
            grant,
            owner,
            personal,
            chair,
            budget,
        })
    }

    pub fn active(&self, history: &[Event], roster: &Roster) -> bool {
        ordinary_request(self.root, roster)
            && self
                .personal
                .as_ref()
                .map_or(self.budget.limit > 0, |(secretary, _, _)| {
                    roster.owner_of(secretary) == Some(&self.owner)
                })
            && self.grant.ts < self.budget.expires_at
            && !history.iter().any(|e| {
                e.meta.get(meta::DELEGATION_REVOKED) == Some(&json!(self.grant.id))
                    || e.meta.contains_key(meta::EXECUTION_REFUSED)
                    || (matches!(e.from, Address::Speaker)
                        || e.from == Address::senior(&self.owner)
                        || e.from == Address::senator(self.chair))
                        && StatusPayload::of(e).is_some_and(|s| {
                            s.state == StatusState::Archived
                                || s.takeover.is_some()
                                || (e.seq > self.grant.seq && s.state == StatusState::Suspended)
                        })
            })
    }

    pub fn authority(&self, worker: Option<SenatorName>) -> Grant {
        Grant::Delegation {
            owner: self.owner.clone(),
            chair: self.chair.clone(),
            worker,
            expires_at: self.budget.expires_at,
        }
    }

    /// Only the serialized writer allocates slots. A command that arrives
    /// twice reuses the original root and its slot. A held request can
    /// never become authorized merely by replaying it.
    pub fn allocate(
        &self,
        state: &Assignments,
        joined: bool,
        held: bool,
        event: &mut NewEvent,
    ) -> Result<DelegationUsage, LogError> {
        let Some(worker) = event.to.first().and_then(Address::as_senator).cloned() else {
            return Err(LogError::Invalid(LAPSED.into()));
        };
        if self.budget.limit == 0
            || self
                .personal
                .as_ref()
                .is_some_and(|(sec, _, _)| sec == &worker)
            || event.from != Address::senator(self.chair)
            || event.kind != Kind::Request
            || event.thread.is_some()
            || event.to.len() != 1
            || event.body.trim().is_empty()
            || event.meta.len() != 1
        {
            return Err(LogError::Invalid(LAPSED.into()));
        }
        let command_id = event.id.clone();
        let assigned = state.children.iter().find(|c| c.command == command_id);
        let used =
            u8::try_from(state.children.len()).map_err(|_| LogError::Invalid(LAPSED.into()))?;
        let slot = assigned
            .map(|c| c.slot)
            .or_else(|| (joined && !held && used < self.budget.limit).then_some(used));
        if let Some(index) = slot {
            let id = assigned.map(|c| c.id.clone()).unwrap_or_default();
            let auth = ExecutionAuthPayload {
                authorized_by: self.owner.clone(),
                note: None,
                target_event_id: None,
                mode: ExecutionAuthMode::Delegated {
                    parent: self.root.seq,
                    grant_id: self.grant.id.clone(),
                    command_id,
                    slot: index,
                    worker: worker.clone(),
                },
            };
            event.id = id;
            event.meta.remove(meta::DELEGATION_PENDING);
            event.meta.insert(meta::EXECUTION_AUTH.into(), auth.value());
        }
        let used = slot.map_or(used, |i| i + 1);
        let link = Delegation {
            parent: self.root.seq,
            parent_id: self.root.id.clone(),
            scope: if slot.is_some() {
                format!("Local request for {worker}")
            } else {
                "Separate approval required".into()
            },
            slot,
            expires_at: self.budget.expires_at,
        };
        event.meta.insert(meta::DELEGATION.into(), json!(link));
        Ok(DelegationUsage {
            grant_id: self.grant.id.clone(),
            child: Seq::ZERO,
            worker,
            slot,
            used,
            remaining: self.budget.limit - used,
        })
    }

    /// Recheck the stored (or about-to-be-written) binding. The seat and
    /// chair come from the serialized writer, not the sending session.
    pub fn permit(
        &self,
        event: &Event,
        history: &[Event],
        roster: &Roster,
        chair: Option<&SenatorName>,
        joined: impl Fn(&SenatorName) -> bool,
    ) -> Option<DelegationPermit> {
        // Issuing a budget is the person's direct decision, which must not
        // depend on whether the chair has joined yet. Each child still does.
        let issuing = event.id == self.grant.id;
        if chair != Some(self.chair)
            || (!issuing && !joined(self.chair))
            || !self.active(history, roster)
        {
            return None;
        }
        let worker = if issuing {
            if event != self.grant {
                return None;
            }
            None
        } else {
            let auth = ExecutionAuthPayload::of(event)?;
            let ExecutionAuthMode::Delegated {
                parent,
                grant_id,
                slot,
                worker,
                ..
            } = auth.mode
            else {
                return None;
            };
            if event.committee != self.root.committee
                || event.thread.is_some()
                || event.kind != Kind::Request
                || event.from != Address::senator(self.chair)
                || event.to != [Address::senator(&worker)]
                || parent != self.root.seq
                || grant_id != self.grant.id
                || auth.authorized_by != self.owner
                || auth.target_event_id.is_some()
                || self
                    .personal
                    .as_ref()
                    .is_some_and(|(sec, _, _)| sec == &worker)
                || !joined(&worker)
                || slot >= self.budget.limit
                || event.body.trim().is_empty()
            {
                return None;
            }
            Some(worker)
        };
        // A worker promoted to secretary or desk duty after allocation
        // must no longer receive the pending grant.
        self.authority(worker.clone())
            .holds(roster, &self.owner)
            .then(|| DelegationPermit {
                event_id: event.id.clone(),
                grant_id: self.grant.id.clone(),
                owner: self.owner.clone(),
                seat: worker.unwrap_or_else(|| self.chair.clone()),
                expires_at: self.budget.expires_at,
            })
    }
}

pub(crate) fn parent(
    auth: &ExecutionAuthPayload,
    thread: Option<Seq>,
    budget: bool,
    seq: Seq,
) -> Option<Seq> {
    match auth.mode {
        ExecutionAuthMode::Delegated { parent, .. } => Some(parent),
        ExecutionAuthMode::Direct if budget => thread,
        ExecutionAuthMode::PersonalSecretary { .. } if budget && thread.is_none() => Some(seq),
        _ => None,
    }
}

/// Rebuilt in order from the same log that selects the chair. Neither
/// caller-picked IDs nor usage notes reserve slots.
#[derive(Default)]
pub(crate) struct Index(BTreeMap<EventId, Assignments>);

pub(crate) struct Assignments {
    pub parent: Seq,
    owner: Name,
    chair: SenatorName,
    secretary: Option<SenatorName>,
    expires_at: chrono::DateTime<chrono::Utc>,
    children: Vec<Child>,
}

struct Child {
    command: EventId,
    id: EventId,
    slot: u8,
    worker: SenatorName,
}

impl Index {
    pub fn get(&self, id: &EventId) -> Option<&Assignments> {
        self.0.get(id)
    }

    pub fn changed_owners(&self, roster: &Roster) -> Vec<(Seq, EventId)> {
        self.0
            .iter()
            .filter(|(_, a)| {
                !roster
                    .principal(&a.owner)
                    .is_some_and(|p| p.kind.is_person())
                    || a.secretary
                        .as_ref()
                        .is_some_and(|s| roster.owner_of(s) != Some(&a.owner))
                    || roster.owner_of(&a.chair) != Some(&a.owner)
                    || a.children
                        .iter()
                        .any(|c| roster.owner_of(&c.worker) != Some(&a.owner))
            })
            .map(|(id, a)| (a.parent, id.clone()))
            .collect()
    }

    pub fn observe(&mut self, event: &Event) {
        if let Some(id) = event
            .meta
            .get(meta::DELEGATION_REVOKED)
            .and_then(|v| serde_json::from_value::<EventId>(v.clone()).ok())
        {
            self.0.remove(&id);
        }
        if let Some(change) = crate::CommitteeSeatChange::of(event)
            && change.action == crate::CommitteeSeatAction::Unseat
        {
            self.0.retain(|_, a| {
                a.secretary.as_ref() != Some(&change.senator)
                    && a.chair != change.senator
                    && !a.children.iter().any(|c| c.worker == change.senator)
            });
        }
        if !event.meta.contains_key(meta::EXECUTION_AUTH) {
            return;
        }
        if event.meta.contains_key(meta::DELEGATION_BUDGET) {
            let (parent, owner, secretary, chair, budget) = if event.thread.is_none() {
                let Some(root) = Mandate::read(std::slice::from_ref(event)) else {
                    return;
                };
                (
                    event.seq,
                    root.owner,
                    root.personal.map(|(sec, _, _)| sec),
                    root.chair,
                    root.budget,
                )
            } else {
                let (Some(parent), Some(auth), Some(budget), Some(chair)) = (
                    event.thread,
                    ExecutionAuthPayload::grant_of(event),
                    event
                        .meta
                        .get(meta::DELEGATION_BUDGET)
                        .and_then(|v| serde_json::from_value::<DelegationBudget>(v.clone()).ok()),
                    event.to.first().and_then(Address::as_senator),
                ) else {
                    return;
                };
                if auth.mode != ExecutionAuthMode::Direct {
                    return;
                }
                (parent, auth.authorized_by, None, chair, budget)
            };
            self.0.retain(|_, a| a.expires_at > event.ts);
            if budget.expires_at > chrono::Utc::now() {
                self.0.insert(
                    event.id.clone(),
                    Assignments {
                        parent,
                        owner,
                        secretary,
                        chair: chair.clone(),
                        expires_at: budget.expires_at,
                        children: Vec::new(),
                    },
                );
            }
        } else if let Some(ExecutionAuthPayload {
            mode:
                ExecutionAuthMode::Delegated {
                    parent,
                    grant_id,
                    slot,
                    worker,
                    command_id,
                },
            ..
        }) = ExecutionAuthPayload::of(event)
            && let Some(a) = self.0.get_mut(&grant_id)
            && a.parent == parent
        {
            a.children.push(Child {
                command: command_id,
                id: event.id.clone(),
                slot,
                worker,
            });
        }
    }
}
