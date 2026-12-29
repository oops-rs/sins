//! `CommitteeActor`: the single writer of one committee's log.
//!
//! Every append for the committee goes through this actor's mailbox, so appends
//! commit one at a time, in mailbox order. After a commit the actor fans the
//! event out — to each [`AgentProxy`], to every watcher (a stream opened by
//! a person who is only reading, which has no presence), and to the
//! process-wide broadcast behind `Hub::subscribe` — before it handles the next message. That ordering is
//! what makes the SSE replay gap-free: once an `Attach` has been handled,
//! every later commit reaches the new stream, and every earlier one is already
//! in the store.
//!
//! The actor takes in every event of the log once and in order: `fanned` is
//! the last one its views have seen and its streams were sent. An append can
//! fail although the store kept the event. So after a failed append, and when
//! a commit lands beyond the next seq, the actor first reads from the log what
//! it has not taken in. While that read fails it answers nothing, and its
//! streams stay open.
//!
//! The actor keeps no state the store cannot rebuild (the leases included). A
//! restarted writer takes the whole log into its views in `pre_start`. It
//! cannot tell what its predecessor fanned out: the proxies (with their live
//! connections) died with that one, so their clients reconnect and replay from
//! the store.
//!
//! # Presence
//!
//! The writer also owns its committee's leases ([`super::lease`]). Once an
//! agent arrives or a seat is restored, it checks every
//! [`LeaseTiming::tick`], after a heartbeat and after a stream attaches. It
//! asks [`Leases`] which presence transitions are due and commits each as a
//! `presence` event through the same path as an append. Its leases are
//! rebuilt from the log's `presence` events in `pre_start`.
//!
//! [`AgentProxy`]: super::proxy::AgentProxy

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use crate::api::{
    CommitteeArchiveInfo, CommitteeSeatInfo, CommitteeVisibilityInfo, ExternalBotSeatInfo,
    Heartbeat, SetCommitteeSeat,
};
use crate::engine::views::CommitteeViews;
use crate::hub::SCAN_PAGE;
use crate::storage::{LogError, LogStore};
use crate::{
    Address, AgentPresence, Appended, ChairPayload, CommitteeArchive, CommitteeId,
    CommitteeSeatAction, CommitteeSeatChange, CommitteeSeatPolicy, CommitteeSeatPolicyChange,
    CommitteeVisibility, Event, EventId, ExternalBotSeatChange, ExternalBotSeatFold, HubError,
    Kind, Locale, Name, NewEvent, PresenceBoard, PresencePayload, SenatorName, Seq, StatusState,
    VisibilityFold, presence_event, reassign_event,
};
use ractor::{Actor, ActorProcessingErr, ActorRef, MessagingErr, RpcReplyPort, SupervisionEvent};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use super::lease::{LeaseTiming, Leases};
use super::presence::{ConnId, Listing, Presence};
use super::proxy::{AgentProxy, ProxyArgs, ProxyMsg};
use crate::engine::hub::AppendReceipt;
use crate::engine::personal;
use crate::engine::seats::{OwedEnds, Seats};
use crate::procedure::{DelegationLink, TaskRef};

/// What a change of visibility was decided on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VisibilitySeen {
    /// Whether the committee had a log.
    pub exists: bool,
    /// When its visibility last changed.
    pub changed_at: Option<Seq>,
}

/// Snapshot of a committee's folded runtime seat policy override and initial binder.
#[derive(Debug, Clone)]
pub(crate) struct SeatPolicySnapshot {
    pub override_policy: Option<CommitteeSeatPolicy>,
    pub updated_by: Option<Name>,
    pub seq: Option<Seq>,
    pub initial_binder: Option<Name>,
}

/// How the writer's refusal of a stale proposal write starts: the HTTP
/// API answers it 409.
pub(crate) const PROPOSAL_CONFLICT: &str = "proposal conflict: ";
/// The same for a child's office that may not park a thread on a person now,
/// or has nothing to take back.
pub(crate) const ESCALATION_CONFLICT: &str = "escalation conflict: ";
pub(crate) const APPEND_CONFLICT: &str = "event id already used for a different operation";

/// Hash the request as well as the resolved seat. Options that affect
/// admission or alias cleanup belong in the receipt, never in the log.
pub(crate) fn seat_command(
    committee: &CommitteeId,
    change: &CommitteeSeatChange,
    request: &SetCommitteeSeat,
) -> NewEvent {
    change
        .event(committee.clone(), request.id.clone())
        .with_meta("seat_request", serde_json::json!(request))
}

/// What a person reads when an appointment was made without that check.
fn unverified_note(basis: Option<&crate::AppointmentBasis>, locale: Locale) -> &'static str {
    match basis {
        Some(crate::AppointmentBasis::Speaker {
            unverified: true, ..
        }) => locale.pick(
            "当时没有做真人验证。",
            " It was not verified that a person was present.",
        ),
        _ => "",
    }
}

pub(crate) struct HandoffState {
    pub accepted: Option<chrono::DateTime<chrono::Utc>>,
    pub lapsed: Option<crate::HandoffLapse>,
}

pub(crate) type HandoffTargets = Vec<(CommitteeId, Vec<EventId>)>;
type ListReply<T> = RpcReplyPort<Result<(Vec<HandoffListed>, T), LogError>>;

/// One request in a listing. `settled`: when it was accepted or, if it ended
/// for good, when it first did.
pub(crate) struct HandoffListed {
    pub root: Seq,
    pub id: EventId,
    pub from: SenatorName,
    pub title: String,
    pub handoff: crate::Handoff,
    pub chair: SenatorName,
    pub state: HandoffState,
    pub settled: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone)]
pub(crate) struct Appoint {
    /// The event's own id, so a retry finds what the first call wrote.
    pub id: EventId,
    pub expected: Option<crate::ChairState>,
    pub unverified: bool,
}

#[derive(Clone)]
pub(crate) enum SecretaryChange {
    Appoint {
        id: EventId,
        /// The appointment it found in office and confirms. Once that has
        /// ended, there is nothing to write.
        confirms: Option<EventId>,
        secretary: SenatorName,
        by: SenatorName,
        unverified: bool,
    },
    End {
        secretary: SenatorName,
        by: SenatorName,
        unverified: bool,
    },
}

pub(crate) enum CommitteeMsg {
    /// Check a bearer before handling a queued mutation. The original RPC
    /// ports have different reply types, some without an error variant.
    Guarded(
        Arc<crate::engine::auth::Proof>,
        tokio::sync::oneshot::Sender<&'static str>,
        Box<Self>,
    ),
    Append(
        Box<NewEvent>,
        Option<(
            Seq,
            chrono::DateTime<chrono::Utc>,
            crate::engine::hub::DecisionGuard,
        )>,
        Option<Arc<crate::engine::auth::Proof>>,
        Option<Arc<crate::engine::hub::AppendReceipt>>,
        RpcReplyPort<Result<Appended, LogError>>,
    ),
    SetChair {
        senator: SenatorName,
        by: Address,
        /// Appoint it with authority to assign work, not just name it.
        appoint: Option<Appoint>,
        locale: Locale,
        reply: RpcReplyPort<Result<Seq, LogError>>,
    },
    /// Record that a secretary the Speaker chose covers this committee, or no
    /// longer does. Nothing is written when the log already says so.
    SetSecretary {
        change: SecretaryChange,
        locale: Locale,
        reply: RpcReplyPort<Result<(), LogError>>,
    },
    /// The chair accepts the request handed to it at `root`.
    AcceptHandoff {
        root: Seq,
        chair: SenatorName,
        reply: RpcReplyPort<Result<Appended, LogError>>,
    },
    /// Where a request handed to a chair here stands. `None`: not one.
    ReadHandoff {
        root: Seq,
        reply: RpcReplyPort<Result<Option<HandoffState>, LogError>>,
    },
    /// The requests handed to chairs here that wait or were settled after
    /// `since`, and per committee this one sent to, the copies it has not seen
    /// arrive.
    ListHandoffs {
        since: chrono::DateTime<chrono::Utc>,
        reply: ListReply<HandoffTargets>,
    },
    /// The same for what `source` sent here, and which of `copies` arrived.
    HandoffsFrom {
        source: CommitteeId,
        since: chrono::DateTime<chrono::Utc>,
        copies: Vec<EventId>,
        reply: ListReply<Vec<EventId>>,
    },
    /// The sending side of these copies, each with whether it arrived.
    SentHandoffs {
        copies: Vec<(EventId, bool)>,
        reply: RpcReplyPort<std::collections::BTreeMap<EventId, crate::engine::handoffs::Sent>>,
    },
    /// Register a live stream for `agent`. Replies with the proxy that owns it
    /// once every later commit is guaranteed to reach `sender`.
    Attach {
        agent: SenatorName,
        conn: ConnId,
        sender: mpsc::Sender<Arc<Event>>,
        reply: RpcReplyPort<Result<ActorRef<ProxyMsg>, HubError>>,
    },
    /// Register a live stream with no agent behind it: nothing in presence
    /// follows from it. Replies once every later commit reaches `sender`.
    Watch {
        conn: ConnId,
        person: Option<Name>,
        sender: mpsc::Sender<Arc<Event>>,
        reply: RpcReplyPort<()>,
    },
    /// `agent` took a seat on this committee (first contact: a stream, a
    /// heartbeat or a cursor; a write as the agent is its own seat). Replies
    /// once the seat is in the log, when it needed to be.
    Contact(SenatorName, RpcReplyPort<()>),
    /// Re-evaluate every lease, and write what an earlier failure left owed.
    PresenceTick,
    /// Record activity and re-evaluate the lease in seat-change order.
    Heartbeat(Heartbeat, RpcReplyPort<Result<bool, LogError>>),
    /// The seq of the current explicit unseat, if any.
    IsUnseated(SenatorName, RpcReplyPort<Option<Seq>>),
    RetiredSeats(RpcReplyPort<Vec<(SenatorName, Seq)>>),
    /// The forwarded questions here, and the relays that arrived.
    Relays(RpcReplyPort<crate::engine::hub::relay::Relays>),
    /// Whether the committee is archived: the seq it was archived at.
    IsArchived(RpcReplyPort<Option<Seq>>),
    /// The people changed: write which delegations that ended. [`Seats::owed`]
    /// has what they changed to, since they may have changed back by now.
    RecheckOwners(RpcReplyPort<Result<(), LogError>>),
    #[cfg(feature = "host")]
    /// Read behind any pending append, even if its RPC caller was cancelled.
    ReadEffect(Seq, RpcReplyPort<Result<Option<Event>, LogError>>),
    Delegation(
        Seq,
        Name,
        RpcReplyPort<Result<Option<crate::DelegationPermit>, LogError>>,
    ),
    /// Archive or unarchive the committee (the Speaker in person, checked
    /// by the caller). Refused while an agent is connected to it or its
    /// lease holds.
    SetArchive {
        change: CommitteeArchive,
        id: EventId,
        locale: Locale,
        reply: RpcReplyPort<Result<CommitteeArchiveInfo, LogError>>,
    },
    /// Who may read the committee, and whether it is archived.
    Listing(RpcReplyPort<Listing>),
    /// Change visibility (public vs private, owner, members); evicts
    /// unauthorized streams before writing the event. Refused when the
    /// committee is no longer as `seen`. Without it nothing is changed: the
    /// caller only confirms that the committee is public.
    SetVisibility {
        change: CommitteeVisibility,
        seen: Option<VisibilitySeen>,
        id: EventId,
        locale: Locale,
        reply: RpcReplyPort<Result<CommitteeVisibilityInfo, LogError>>,
    },
    /// Current runtime seat-policy override folded from the log, plus the first
    /// human binder (fallback committee owner when no explicit owners are set).
    SeatPolicy(RpcReplyPort<SeatPolicySnapshot>),
    /// Set or clear (`policy: None`) the committee's runtime seat-policy override.
    SetSeatPolicy {
        change: CommitteeSeatPolicyChange,
        id: EventId,
        locale: Locale,
        reply: RpcReplyPort<Result<SeatPolicySnapshot, LogError>>,
    },
    /// The committee's external bot seats, folded from its log.
    ExternalBotSeats(RpcReplyPort<ExternalBotSeatFold>),
    /// Register or unseat an external bot seat (authorization, alias and
    /// quota checked by the caller); the generation is set here.
    SetExternalBotSeat {
        change: ExternalBotSeatChange,
        id: EventId,
        locale: Locale,
        reply: RpcReplyPort<Result<ExternalBotSeatInfo, LogError>>,
    },
    SetSeat {
        change: CommitteeSeatChange,
        request: SetCommitteeSeat,
        locale: Locale,
        reply: RpcReplyPort<Result<(CommitteeSeatInfo, bool), LogError>>,
    },
    /// Each agent's presence, lag measured against the head.
    Presence(RpcReplyPort<(Seq, Vec<AgentPresence>)>),
    /// The Speaker picked up for an away agent.
    TakeOver {
        agent: SenatorName,
        reply: RpcReplyPort<Result<Option<Event>, String>>,
    },
    /// A person, through the Speaker, hands `agent`'s work to `new_owner`
    /// (or back to the agent itself).
    Reassign {
        agent: SenatorName,
        new_owner: SenatorName,
        by: Name,
        reply: RpcReplyPort<Result<Option<Event>, String>>,
    },
}

impl CommitteeMsg {
    pub(crate) fn guard(self, denied: tokio::sync::oneshot::Sender<&'static str>) -> Self {
        match self {
            // Append checks closer to storage, after proposal validation.
            Self::Append(..)
            | Self::PresenceTick
            | Self::IsUnseated(..)
            | Self::RetiredSeats(_)
            | Self::IsArchived(_)
            | Self::Relays(_)
            | Self::Listing(_)
            | Self::SeatPolicy(_)
            | Self::ExternalBotSeats(_)
            | Self::Presence(_) => self,
            #[cfg(feature = "host")]
            Self::ReadEffect(..) => self,
            _ => match crate::engine::auth::Proof::current() {
                Some(proof) => Self::Guarded(proof, denied, Box::new(self)),
                None => self,
            },
        }
    }
}

pub(crate) struct CommitteeArgs {
    pub(in crate::engine) maintenance: Arc<crate::engine::maintenance::Maintenance>,
    pub committee: CommitteeId,
    pub store: Arc<dyn LogStore>,
    pub events: broadcast::Sender<Event>,
    pub presence: Arc<Presence>,
    pub leases: LeaseTiming,
    /// The Senate's seats: agents found in the log at start are seated again.
    pub seats: Arc<Seats>,
}

pub(crate) struct CommitteeState {
    args: CommitteeArgs,
    /// The last event taken in. Everything before it has been, too.
    fanned: Seq,
    /// The log may hold events after `fanned`. Nothing is answered until they
    /// are taken in.
    behind: bool,
    proxies: HashMap<SenatorName, ActorRef<ProxyMsg>>,
    /// Streams of people who are only reading (carrying who opened each).
    watchers: Vec<(ConnId, Option<Name>, mpsc::Sender<Arc<Event>>)>,
    leases: Leases,
    /// What the log says about seats, chair, delegations and policy.
    views: CommitteeViews,
    /// Restored from durable heartbeats and explicit seats, independent of leases.
    joined: BTreeSet<SenatorName>,
    ticker: Option<JoinHandle<()>>,
    /// Whether the log already shows an agent's seat (a `presence`, or an
    /// event written as an agent). The first agent's seat makes it the
    /// chair, so it is written once, for the first agent only.
    seat_logged: bool,
}

pub(crate) struct CommitteeActor;

/// The mandate under which the server delivers `event` from another
/// committee. The sender's own copy names it too, and authorizes nothing.
fn delivered_under(event: &NewEvent) -> Option<&serde_json::Value> {
    (event.meta.get(crate::meta::JOINT)).filter(|_| event.from == Address::Speaker)
}

// The policy fixes a route, never a durable entitlement to a former chair.
// Check the final envelope, including any recipient resolution by the hub.
fn service_route_current(
    roster: &crate::Roster,
    visibility: &VisibilityFold,
    current_chair: Option<&SenatorName>,
    service: &Name,
    target: &SenatorName,
    event: &NewEvent,
    execution_expiry: Option<chrono::DateTime<chrono::Utc>>,
) -> bool {
    // An execution claim is an audit note, never a second delivery to the chair.
    let addressed = match execution_expiry {
        Some(deadline) => {
            let marker = match (
                event.meta.get("service_task"),
                event.meta.get("service_run"),
            ) {
                (Some(task), None) | (None, Some(task)) => task,
                _ => return false,
            };
            crate::storage::now() < deadline
                && roster.owner_of(target) == Some(service)
                && event.kind == Kind::Note
                && event.to.is_empty()
                && marker.get("chair").and_then(serde_json::Value::as_str) == Some(target.as_str())
        }
        None => {
            event.kind == Kind::Request
                && matches!(event.to.as_slice(), [Address::Senator(to)] if to == target)
        }
    };
    addressed
        && current_chair == Some(target)
        && event.from == Address::senior(service)
        && event.thread.is_none()
        && !crate::access::authority::is_stamped(&event.meta)
        && event
            .meta
            .get(crate::meta::ACTED_BY)
            .and_then(serde_json::Value::as_str)
            == Some(service.as_str())
        && roster.speaker().is_some_and(|speaker| {
            speaker.id.senate().is_none()
                && speaker.id.name().name() == service
                && roster.kind_of(speaker.id.name()) == crate::SenatorKind::Service
        })
        && visibility.allows_person(service)
        && roster.kind_of(target) == crate::SenatorKind::Agent
        && roster
            .owner_of(target)
            .is_some_and(|owner| visibility.allows_person(owner))
}

// A bound task is an unaddressed audit root. Even a valid handle to a
// normal request cannot upgrade that request to host-executable work.
// No reply is currently execution-neutral: stop on any later intervention.
fn open_task<'a>(
    history: &'a [Event],
    task: &TaskRef,
    action: &NewEvent,
) -> Option<&'a serde_json::Value> {
    let [root] = history else { return None };
    let spec = root.meta.get("service_task")?;
    (root.seq == task.root
        && root.id == task.id
        && root.committee == task.committee
        && root.kind == Kind::Note
        && root.thread.is_none()
        && root.to.is_empty()
        && root.on_behalf_of.is_none()
        && root.source.is_none()
        && root.mirror.is_none()
        && root.from == action.from
        && root.meta.get(crate::meta::ACTED_BY) == action.meta.get(crate::meta::ACTED_BY)
        && root.meta.len() == 2)
        .then_some(spec)
}

fn task_open_for_claim(history: &[Event], task: &TaskRef, claim: &NewEvent) -> bool {
    let Some(run) = claim.meta.get("service_run") else {
        return false;
    };
    let Some(spec) = open_task(history, task, claim) else {
        return false;
    };
    spec.get("policy")
        .is_some_and(|v| Some(v) == run.get("policy"))
        && spec.get("slot").is_some_and(|v| Some(v) == run.get("slot"))
        && spec
            .get("chair")
            .is_some_and(|v| Some(v) == run.get("chair"))
        && spec.get("delegation") == run.get("delegation")
        && run.get("task") == Some(&serde_json::json!(task))
}

// Both child creation and execution spend authority from the same parent.
// The parent's own task cannot itself be a delegated child.
fn parent_open(
    history: &[Event],
    link: &DelegationLink,
    action: &NewEvent,
    child: &serde_json::Value,
) -> bool {
    let Some(parent) = open_task(history, &link.parent, action) else {
        return false;
    };
    let (Some(parent_slot), Some(child_slot)) = (parent["slot"].as_u64(), child["slot"].as_u64())
    else {
        return false;
    };
    parent_slot != child_slot
        && parent.get("delegation").is_none()
        && parent
            .get("policy")
            .is_some_and(|id| child.get("policy") == Some(id))
        && parent.get("chair").and_then(serde_json::Value::as_str) == Some(link.chair.as_str())
        && child.get("chair") == parent.get("chair")
        && child.get("delegation") == Some(&serde_json::json!(link))
}

impl CommitteeState {
    async fn check_service_task(
        &self,
        binding: &AppendReceipt,
        claim: &NewEvent,
    ) -> Result<(), LogError> {
        let lapsed = || LogError::Invalid(crate::engine::auth::GRANT_LAPSED.into());
        let refused = |why: &str| self.service_refused(binding, why);
        // All changes to this committee, including revocations, serialize here.
        let store = &self.args.store;
        let room = &self.args.committee;
        if let Some(w) = &binding.window {
            let used = store.registry(&w.prefix()).await?;
            if !w.permits_history(&used) {
                return Err(refused("a later window of its policy was already used"));
            }
        }
        if let Some(id) = &binding.revocation
            && store.get_by_id(room, id).await?.is_some()
        {
            return Err(refused("its policy was revoked"));
        }
        let marker = claim
            .meta
            .get("service_run")
            .or_else(|| claim.meta.get("service_task"));
        if let Some(link) = &binding.delegation {
            let marker = marker.ok_or_else(lapsed)?;
            if binding.revocation.is_none()
                || binding.service_expiry.is_none()
                || &link.parent.committee != room
                || link.parent.epoch != store.epoch().await?
            {
                return Err(lapsed());
            }
            let history = store.thread(room, link.parent.root).await?;
            if !parent_open(&history, link, claim, marker) {
                return Err(if history.len() > 1 {
                    refused("somebody wrote in the parent task's thread")
                } else {
                    lapsed()
                });
            }
        } else if marker.is_some_and(|m| m.get("delegation").is_some()) {
            return Err(lapsed());
        }
        let Some(task) = &binding.service_task else {
            if claim
                .meta
                .get("service_run")
                .and_then(|v| v.get("task"))
                .is_some()
            {
                return Err(lapsed());
            }
            return Ok(());
        };
        if binding.service_expiry.is_none()
            || task.committee != self.args.committee
            || task.epoch != self.args.store.epoch().await?
        {
            return Err(lapsed());
        }
        let history = self
            .args
            .store
            .thread(&self.args.committee, task.root)
            .await?;
        if task_open_for_claim(&history, task, claim) {
            Ok(())
        } else if history.len() > 1 {
            Err(refused("somebody wrote in the task's thread"))
        } else {
            Err(lapsed())
        }
    }

    /// Refuse a service's work and say why. A service that may no longer read
    /// this committee learns nothing about it.
    fn service_refused(&self, binding: &AppendReceipt, why: &str) -> LogError {
        let reads = binding
            .service_dispatch
            .as_ref()
            .is_some_and(|(service, _)| self.views.visibility.allows_person(service));
        LogError::Invalid(if reads {
            format!("{}{why}", crate::engine::auth::SERVICE_REFUSED)
        } else {
            crate::engine::auth::GRANT_LAPSED.into()
        })
    }

    /// What the last check of a service's work found missing. This only words
    /// a refusal that was already decided.
    fn service_missing(&self, binding: &AppendReceipt) -> LogError {
        let Some((_, chair)) = &binding.service_dispatch else {
            return LogError::Invalid(crate::engine::auth::GRANT_LAPSED.into());
        };
        let room = &self.args.committee;
        let absent = |agent: &SenatorName| {
            !self.joined.contains(agent) || self.views.seats.is_unseated(agent)
        };
        let worker = binding.delegation.as_ref().map(|link| &link.worker);
        let now = crate::storage::now();
        let why = if binding.service_expiry.is_some_and(|end| end <= now)
            || binding.window.as_ref().is_some_and(|w| !w.contains(now))
        {
            "it is outside the time of its policy".into()
        } else if self.views.chair.chair().map(|(sitting, _)| sitting) != Some(chair) {
            format!("{} does not chair {room}", Address::senator(chair))
        } else if absent(chair) {
            format!("{} has not joined {room}", Address::senator(chair))
        } else if let Some(worker) = worker.filter(|worker| absent(worker)) {
            format!("{} has not joined {room}", Address::senator(worker))
        } else {
            "its policy no longer fits the people of this Senate".into()
        };
        self.service_refused(binding, &why)
    }

    /// Serialized with revocations and seat changes. Read the durable
    /// thread even on duplicate admission and after a lost append reply.
    async fn current_personal(
        &self,
        mandate: &crate::engine::delegation::Mandate<'_>,
    ) -> Result<bool, LogError> {
        let Some((actor, id, slot)) = mandate.personal() else {
            return Ok(true);
        };
        let Some((g, tenure)) = personal::load(self.args.store.as_ref(), &id).await? else {
            return Ok(false);
        };
        if let Some(tenure) = &tenure
            && !self.in_tenure(tenure, &self.args.store.epoch().await?)
        {
            return Ok(false);
        }
        Ok(g.principal == mandate.owner
            && g.committee == self.args.committee
            && g.secretary == actor
            && g.chair == *mandate.chair
            && slot < g.max_requests
            && mandate.root.id == personal::root_id(&id, slot)
            && mandate.budget.limit <= g.max_children
            && mandate.budget.expires_at <= g.expires_at
            && !self.views.seats.is_unseated(&actor)
            && !self.views.seats.is_unseated(&g.chair))
    }

    /// Whether the Chair appointed at `tenure` has chaired without a break
    /// since. Only an explicit appointment qualifies: every later change to
    /// it is a chair or seat event this writer commits itself, so the live
    /// fold and a replay agree. A fallback Chair also depends on the roster.
    /// `epoch` is the log's identity, which is fixed for its life.
    fn in_tenure(&self, tenure: &personal::Tenure, epoch: &str) -> bool {
        self.views
            .chair
            .chair()
            .is_some_and(|(_, source)| source == crate::ChairSource::Set)
            && self.views.chair.since() <= tenure.head
            && tenure.epoch == epoch
    }

    /// Stamp a chair's assignment with the appointment it is made under. A
    /// request that does not qualify is left as it is, to be judged like any
    /// other.
    async fn stamp_assignment(&self, event: &mut NewEvent) -> Result<(), LogError> {
        use crate::engine::authority::{assigns, plain_request};
        let expected = event.meta.get(crate::meta::EXPECTED_APPOINTMENT).cloned();
        if expected.is_none() && !self.may_be_assignment(event) {
            return Ok(());
        }
        let view = &self.views.chair;
        let lapsed = || {
            LogError::Invalid(
                "the appointment this work was prepared under does not cover it now".into(),
            )
        };
        let Some((chair, worker)) = plain_request(event) else {
            return expected.map_or(Ok(()), |_| Err(lapsed()));
        };
        let store = self.args.store.as_ref();
        let stamp = if !self.args.seats.appointed_authority()
            || !self.accepts_work(worker)
            || personal::privileged(store, worker).await?
        {
            None
        } else {
            let roster = self.args.seats.snapshot();
            assigns(view, &roster, chair, worker)
                .filter(|_| self.owner_admitted(&roster, chair))
                .map(|appointment| crate::ExecutionAuthPayload {
                    authorized_by: appointment.by.name().clone(),
                    note: None,
                    target_event_id: None,
                    mode: crate::ExecutionAuthMode::Appointed {
                        chair: appointment.chair.clone(),
                        appointment: appointment.id.clone(),
                    },
                })
        };
        if let Some(expected) = expected {
            let named = stamp.as_ref().and_then(|stamp| match &stamp.mode {
                crate::ExecutionAuthMode::Appointed { appointment, .. } => {
                    Some(serde_json::json!(appointment))
                }
                _ => None,
            });
            if named != Some(expected) {
                return Err(lapsed());
            }
        }
        if let Some(stamp) = stamp {
            event
                .meta
                .insert(crate::meta::EXECUTION_AUTH.into(), stamp.value());
        }
        Ok(())
    }

    /// Whether [`Self::stamp_assignment`] would look further than this event.
    fn may_be_assignment(&self, event: &NewEvent) -> bool {
        crate::engine::authority::plain_request(event).is_some_and(|(chair, _)| {
            let terms = self.views.chair.appointments();
            terms.iter().any(|a| &a.chair == chair)
        })
    }

    /// Whether `worker` holds a seat here and the committee takes work.
    fn accepts_work(&self, worker: &SenatorName) -> bool {
        self.joined.contains(worker)
            && !self.views.seats.is_unseated(worker)
            && self.views.archive.archived().is_none()
    }

    fn owner_admitted(&self, roster: &crate::Roster, senator: &SenatorName) -> bool {
        roster
            .owner_of(senator)
            .is_some_and(|owner| self.views.visibility.allows_person(owner))
    }

    /// Whether the thread was archived, refused or taken over after `seq`.
    async fn closed_after(&self, root: Seq, seq: Seq) -> Result<bool, LogError> {
        let thread = self.args.store.thread(&self.args.committee, root).await?;
        Ok(thread
            .iter()
            .any(|later| later.seq > seq && crate::engine::handoffs::closes(later)))
    }

    /// Whether `event` may carry a [`crate::Handoff`]: the server's copy of a
    /// request between committees, or a secretary's own to somebody here.
    fn may_be_handoff(&self, event: &NewEvent) -> bool {
        if event.meta.contains_key(crate::meta::HANDOFF) {
            return true;
        }
        if event.kind != Kind::Request || event.thread.is_some() {
            return false;
        }
        event.meta.contains_key(crate::meta::CHAIR_DISCUSSION)
            || crate::engine::authority::plain_request(event).is_some_and(|(from, _)| {
                let terms = self.views.chair.secretaries().appointments();
                terms.iter().any(|a| &a.secretary == from)
            })
    }

    /// Why `held` cannot be received or accepted now or, once accepted, worked
    /// on. What it was sent under counts until then, and the chair's own term
    /// throughout.
    async fn handoff_lapse(
        &self,
        held: &crate::engine::handoffs::Held,
    ) -> Result<Option<crate::HandoffLapse>, LogError> {
        use crate::HandoffLapse as Lapse;
        let roster = self.args.seats.snapshot();
        let view = &self.views.chair;
        let handoff = &held.handoff;
        if !self.args.seats.appointed_authority() {
            return Ok(Some(Lapse::SwitchedOff));
        }
        if self.views.archive.archived().is_some() {
            return Ok(Some(Lapse::Archived));
        }
        if view.appointment().is_none_or(|a| a.id != handoff.term) {
            return Ok(Some(Lapse::ChairReplaced));
        }
        if !crate::engine::authority::receives(view, &roster, &held.from, &held.chair)
            || !self.accepts_work(&held.chair)
            || !self.owner_admitted(&roster, &held.chair)
        {
            return Ok(Some(Lapse::Ineligible));
        }
        if held.accepted.is_some() {
            return Ok(None);
        }
        let source = held.source();
        if source.is_some() && self.views.visibility.is_private() {
            return Ok(Some(Lapse::Private));
        }
        Ok(match &handoff.basis {
            crate::HandoffBasis::Secretary {
                secretary,
                appointment,
                ..
            } => (!self.secretary_holds(&roster, secretary, appointment))
                .then_some(Lapse::SecretaryRemoved),
            crate::HandoffBasis::Joint { name } => {
                let covers = match source {
                    Some(from) => {
                        self.mandate(name, from, &self.args.committee, &Kind::Request)
                            .await?
                    }
                    None => None,
                };
                covers.is_none().then_some(Lapse::JointEnded)
            }
        })
    }

    fn secretary_holds(
        &self,
        roster: &crate::Roster,
        secretary: &SenatorName,
        appointment: &EventId,
    ) -> bool {
        let held = self.views.chair.secretaries().current(secretary);
        held.is_some_and(|a| &a.id == appointment) && self.owner_admitted(roster, secretary)
    }

    /// The standing mandate `name`, if it covers this kind between the two
    /// committees now. Its end is stored under `personal_gate`, which the
    /// caller holds. A name is never used again.
    async fn mandate(
        &self,
        name: &CommitteeId,
        from: &CommitteeId,
        to: &CommitteeId,
        kind: &Kind,
    ) -> Result<Option<crate::joint::JointCommittee>, LogError> {
        Ok(
            crate::engine::registry::joint(self.args.store.as_ref(), name)
                .await?
                .filter(|joint| joint.covers(from, to, kind, chrono::Utc::now())),
        )
    }

    /// What the server delivers here under a standing mandate is stored only
    /// while that mandate covers it, and a request only while appointed
    /// authority is off. The caller holds `personal_gate`.
    async fn check_mandate(&self, event: &NewEvent) -> Result<(), LogError> {
        let Some(mandate) = delivered_under(event) else {
            return Ok(());
        };
        let origin = crate::Origin::of_new(event);
        if let Some(name) = mandate.as_str().and_then(|name| name.parse().ok())
            && let Some(from) = origin.as_ref().and_then(|o| o.locator.committee())
            && !(event.kind == Kind::Request && self.args.seats.appointed_authority())
            && self
                .mandate(&name, from, &event.committee, &event.kind)
                .await?
                .is_some()
        {
            return Ok(());
        }
        Err(LogError::Invalid(format!(
            "the joint mandate {mandate} no longer covers this message"
        )))
    }

    /// Whether `from` may send a request marked `handoff` to `target`.
    async fn may_hand_over(
        &self,
        handoff: &crate::Handoff,
        from: &SenatorName,
        target: &CommitteeId,
    ) -> Result<bool, LogError> {
        if !self.args.seats.appointed_authority()
            || self.views.archive.archived().is_some()
            || self.views.visibility.is_private()
        {
            return Ok(false);
        }
        let view = &self.views.chair;
        Ok(match &handoff.basis {
            crate::HandoffBasis::Secretary {
                secretary,
                sending: Some(sending),
                ..
            } => {
                self.secretary_holds(&self.args.seats.snapshot(), secretary, sending)
                    && (from == secretary || view.appointment().is_some_and(|a| &a.chair == from))
            }
            crate::HandoffBasis::Joint { name } => self
                .mandate(name, &self.args.committee, target, &Kind::Request)
                .await?
                .is_some_and(|joint| {
                    view.chair().is_some_and(|(chair, _)| chair == from)
                        || joint.mandate.participants == crate::joint::JointParticipants::AllMembers
                            && self.accepts_work(from)
                }),
            crate::HandoffBasis::Secretary { sending: None, .. } => false,
        })
    }

    /// Mark a request a chair may accept, or check the mark of one between
    /// committees. A secretary's request that does not qualify is left as it is, to be
    /// judged like any other; one between committees is refused.
    async fn stamp_handoff(&self, event: &mut NewEvent) -> Result<(), LogError> {
        use crate::engine::authority::plain_request;
        use crate::engine::handoffs::Held;
        if !self.may_be_handoff(event) {
            return Ok(());
        }
        let refused = |why: &str| Err(LogError::Invalid(why.into()));
        let marker = event.meta.get(crate::meta::CHAIR_DISCUSSION);
        if let Some(handoff) = crate::Handoff::of_new(event)
            && let Some(marker) = marker
        {
            let behalf = event.on_behalf_of.as_ref().and_then(Address::as_senator);
            return match (&event.from, event.to.as_slice(), behalf) {
                (Address::Senator(from), [], None) if handoff.source.is_none() => {
                    let pinned = marker
                        .as_str()
                        .and_then(|m| m.parse::<crate::Locator>().ok());
                    match pinned.as_ref().and_then(crate::Locator::committee) {
                        Some(target) if self.may_hand_over(&handoff, from, target).await? => Ok(()),
                        _ => refused("this seat may not put a request to that committee's chair"),
                    }
                }
                (Address::Committee, [Address::Senator(chair)], Some(from))
                    if handoff.source.is_some() =>
                {
                    let (from, chair) = (from.clone(), chair.clone());
                    let held = Held::new(handoff, from, chair, &event.id, &event.body);
                    match self.handoff_lapse(&held).await? {
                        Some(why) => refused(&format!("this request was not delivered: {why}")),
                        None => Ok(()),
                    }
                }
                _ => refused("a request between committees is put to one appointed chair"),
            };
        }
        let Some((from, chair)) = plain_request(event) else {
            return refused("a request between committees is put to one appointed chair");
        };
        let view = &self.views.chair;
        let (Some(secretary), Some(term)) = (view.secretaries().current(from), view.appointment())
        else {
            return Ok(());
        };
        let basis = crate::HandoffBasis::Secretary {
            secretary: from.clone(),
            appointment: secretary.id.clone(),
            sending: None,
        };
        let handoff = crate::Handoff::new(basis, term.id.clone());
        let (from, chair) = (from.clone(), chair.clone());
        let held = Held::new(handoff, from, chair, &event.id, &event.body);
        if self.handoff_lapse(&held).await?.is_none() {
            let mark = held.handoff.value();
            event.meta.insert(crate::meta::HANDOFF.into(), mark);
        }
        Ok(())
    }

    /// Where the request stands: when it was accepted, and why it
    /// cannot go on, if it cannot.
    async fn handoff_state(
        &self,
        held: &crate::engine::handoffs::Held,
    ) -> Result<HandoffState, LogError> {
        let lapsed = match self.handoff_lapse(held).await? {
            None if held.closed => Some(crate::HandoffLapse::Closed),
            lapsed => lapsed,
        };
        Ok(HandoffState {
            accepted: held.accepted.map(|(_, at)| at),
            lapsed,
        })
    }

    async fn read_handoff(&self, root: Seq) -> Result<Option<HandoffState>, LogError> {
        let _gate = self.args.seats.personal_gate.read().await;
        match self.views.handoffs.get(root) {
            Some(held) => self.handoff_state(held).await.map(Some),
            None => Ok(None),
        }
    }

    /// The requests handed to this committee, or only those `from` one other,
    /// that wait, that may wait again, or that were settled after `since`.
    async fn list_handoffs(
        &mut self,
        from: Option<CommitteeId>,
        since: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<HandoffListed>, LogError> {
        let gate = self.args.seats.personal_gate.clone();
        let _gate = gate.read().await;
        let current = |state: &Self| -> Vec<Seq> {
            let all = state.views.handoffs.current(since);
            all.filter(|(_, held)| from.is_none() || held.source() == from.as_ref())
                .map(|(root, _)| root)
                .collect()
        };
        // A mandate's end is not in this log.
        let mut mandates = std::collections::BTreeMap::<CommitteeId, Vec<Seq>>::new();
        for root in current(self) {
            if let Some(held) = self.views.handoffs.get(root)
                && held.accepted.is_none()
                && let crate::HandoffBasis::Joint { name } = &held.handoff.basis
            {
                mandates.entry(name.clone()).or_default().push(root);
            }
        }
        for (name, roots) in mandates {
            let joint = crate::engine::registry::joint(self.args.store.as_ref(), &name).await?;
            if let Some(at) = joint.and_then(|joint| joint.ended(chrono::Utc::now())) {
                for root in roots {
                    self.views.handoffs.end(root, at);
                }
            }
        }
        let mut listed = Vec::new();
        for root in current(self) {
            let Some(held) = self.views.handoffs.get(root) else {
                continue;
            };
            let state = self.handoff_state(held).await?;
            let settled = match (held.settled(), state.lapsed) {
                (None, Some(crate::HandoffLapse::Archived)) => self.archived_at().await?,
                (settled, _) => settled,
            };
            if settled.is_some_and(|at| at <= since) {
                continue;
            }
            listed.push(HandoffListed {
                root,
                id: held.id.clone(),
                from: held.from.clone(),
                title: held.title.clone(),
                handoff: held.handoff.clone(),
                chair: held.chair.clone(),
                state,
                settled,
            });
        }
        Ok(listed)
    }

    async fn archived_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, LogError> {
        let Some(seq) = self.views.archive.archived() else {
            return Ok(None);
        };
        let event = self.args.store.get(&self.args.committee, seq).await?;
        Ok(event.map(|event| event.ts))
    }

    /// The chair takes on a request handed to it. Decided here, in order with
    /// the end of either appointment or of the mandate: what was not accepted
    /// by then lapses, and what was is the chair's own work.
    async fn accept_handoff(
        &mut self,
        root: Seq,
        chair: SenatorName,
    ) -> Result<Appended, LogError> {
        let gate = self.args.seats.personal_gate.clone();
        let _gate = gate.read().await;
        let refused = |why: &str| Err(LogError::Invalid(format!("request #{root}: {why}")));
        let Some(held) = self.views.handoffs.get(root).filter(|h| h.chair == chair) else {
            return refused("it was not handed to this chair");
        };
        if let Some(why) = self.handoff_state(held).await?.lapsed {
            return refused(&why.to_string());
        }
        if let Some((seq, _)) = held.accepted
            && let Some(event) = self.args.store.get(&self.args.committee, seq).await?
        {
            return Ok(Appended {
                event,
                duplicate: true,
            });
        }
        let status = crate::StatusPayload::new(crate::StatusState::Processing);
        let event = NewEvent::new(
            self.args.committee.clone(),
            Kind::Status,
            Address::senator(&chair),
            "",
        )
        .in_thread(root)
        .with_meta(crate::meta::STATUS, serde_json::json!(status))
        .with_meta(
            crate::meta::HANDOFF_ACCEPTED,
            serde_json::json!(held.handoff.term),
        );
        self.commit(event).await
    }

    /// Whether the chair may start on a request it accepted. Its own term is
    /// what counts from then on.
    async fn handoff_permit(
        &self,
        event: &Event,
        owner: &Name,
    ) -> Result<Option<crate::DelegationPermit>, LogError> {
        let Some(held) = self.views.handoffs.get(event.seq) else {
            return Ok(None);
        };
        if held.accepted.is_none()
            || self.args.seats.snapshot().owner_of(&held.chair) != Some(owner)
            || self.handoff_state(held).await?.lapsed.is_some()
        {
            return Ok(None);
        }
        Ok(Some(crate::DelegationPermit {
            event_id: event.id.clone(),
            grant_id: held.handoff.term.clone(),
            owner: owner.clone(),
            seat: held.chair.clone(),
            expires_at: None,
        }))
    }

    /// Record a secretary's appointment or its end. The Speaker confirmed the
    /// change once for every committee it names; what it says about this one
    /// is settled when this returns `Ok`, whether or not it wrote anything.
    async fn set_secretary(
        &mut self,
        change: SecretaryChange,
        locale: Locale,
    ) -> Result<(), LogError> {
        let gate = self.args.seats.personal_gate.clone();
        let _gate = gate.read().await;
        let committee = self.args.committee.clone();
        let refused = |why: String| Err(LogError::Invalid(why));
        let held = self.views.chair.secretaries();
        let (secretary, payload, body) = match change {
            // Ending one is always possible: it only takes authority away.
            SecretaryChange::End {
                secretary,
                by,
                unverified,
            } => {
                let Some(now) = held.current(&secretary) else {
                    return Ok(());
                };
                let payload = crate::SecretaryPayload {
                    id: now.id.clone(),
                    secretary: secretary.clone(),
                    action: crate::SecretaryAction::End,
                    // Also by one who is Speaker no longer: it was decided then.
                    basis: Some(crate::AppointmentBasis::Speaker {
                        session: self.args.seats.snapshot().is_agent(&by),
                        speaker: by,
                        unverified,
                    }),
                };
                let who = Address::senator(&secretary).in_text();
                let body = locale.pick(
                    format!("{who} 不再是委员会 `{committee}` 的秘书。"),
                    format!("{who} is no longer secretary of the committee `{committee}`."),
                );
                (secretary, payload, body)
            }
            SecretaryChange::Appoint {
                id,
                confirms,
                secretary,
                by,
                unverified,
            } => {
                if !self.args.seats.appointed_authority() {
                    return refused("appointed authority is switched off in this Senate".into());
                }
                let roster = self.args.seats.snapshot();
                let by = Address::senator(&by);
                let Some(basis) = crate::engine::authority::speaker_basis(&roster, &by, unverified)
                else {
                    return refused("only the Speaker appoints a secretary".into());
                };
                if let Some(known) = held.appointments().iter().find(|a| a.id == id) {
                    if known.secretary != secretary {
                        return refused(format!("{id} already names another appointment"));
                    }
                    if known.ended.is_some() {
                        return Ok(());
                    }
                }
                // One already in office keeps its appointment, so what rests on
                // it stands. Another Speaker confirming it is worth recording.
                let id = match held.current(&secretary) {
                    Some(now) if Some(&now.by) == by.as_senator() => return Ok(()),
                    Some(now) => now.id.clone(),
                    None if confirms.is_some() => return Ok(()),
                    None => id,
                };
                if roster.kind_of(&secretary) != crate::SenatorKind::Agent
                    || !self.owner_admitted(&roster, &secretary)
                {
                    return refused(format!(
                        "{secretary} is no agent of a person who may read {committee}"
                    ));
                }
                if self.views.seats.is_unseated(&secretary) {
                    return refused(format!(
                        "{secretary} was removed from {committee} and must join it again first"
                    ));
                }
                if self.views.archive.archived().is_some() {
                    return refused(self.archived_refusal());
                }
                let who = Address::senator(&secretary).in_text();
                let by = by.in_text();
                let body = locale.pick(
                    format!("{by} 任命 {who} 为委员会 `{committee}` 的秘书，可任命主席并交办工作。"),
                    format!("{by} appointed {who} secretary of the committee `{committee}`. It may appoint the chair and hand it work."),
                );
                let payload = crate::SecretaryPayload {
                    id,
                    secretary: secretary.clone(),
                    action: crate::SecretaryAction::Appoint,
                    basis: Some(basis),
                };
                (secretary, payload, body)
            }
        };
        let body = body + unverified_note(payload.basis.as_ref(), locale);
        let event = NewEvent::new(committee, Kind::Note, Address::Committee, body)
            .to(Address::senator(&secretary))
            .with_meta(crate::SecretaryPayload::META_KEY, payload.value());
        self.commit(event).await.map(|_| ())
    }

    /// Whether work assigned under an appointment may still start. The same
    /// rule as when it was stamped, and the same appointment.
    async fn assignment_permit(
        &self,
        event: &Event,
        chair: &SenatorName,
        appointment: &EventId,
        owner: &Name,
    ) -> Result<Option<crate::DelegationPermit>, LogError> {
        let [crate::Address::Senator(worker)] = event.to.as_slice() else {
            return Ok(None);
        };
        let store = self.args.store.as_ref();
        if self
            .closed_after(event.thread.unwrap_or(event.seq), event.seq)
            .await?
            || event.from != Address::senator(chair)
            || !self.args.seats.appointed_authority()
            || !self.accepts_work(worker)
            || personal::privileged(store, worker).await?
        {
            return Ok(None);
        }
        let roster = self.args.seats.snapshot();
        Ok(
            crate::engine::authority::assigns(&self.views.chair, &roster, chair, worker)
                .filter(|now| {
                    &now.id == appointment
                        && roster.owner_of(worker) == Some(owner)
                        && self.owner_admitted(&roster, chair)
                })
                .map(|now| crate::DelegationPermit {
                    event_id: event.id.clone(),
                    grant_id: now.id.clone(),
                    owner: owner.clone(),
                    seat: worker.clone(),
                    expires_at: None,
                }),
        )
    }

    async fn delegation_permit(
        &self,
        event: &Event,
        parent: Seq,
    ) -> Result<Option<crate::DelegationPermit>, LogError> {
        let history = self.args.store.thread(&self.args.committee, parent).await?;
        let Some(mandate) = crate::engine::delegation::Mandate::read(&history) else {
            return Ok(None);
        };
        if event.id != mandate.grant.id
            && let Some(worker) = event.to.first().and_then(Address::as_senator)
            && personal::privileged(self.args.store.as_ref(), worker).await?
        {
            return Ok(None);
        }
        if self.assignments(&mandate.grant.id).is_none()
            || !self.current_personal(&mandate).await?
            || self.views.chair.since() > mandate.grant.seq
            || self.views.archive.archived().is_some()
            || !self.views.visibility.allows_person(&mandate.owner)
        {
            return Ok(None);
        }
        Ok(mandate.permit(
            event,
            &history,
            &self.args.seats.snapshot(),
            self.views.chair.chair().map(|(seat, _)| seat),
            |seat| self.joined.contains(seat),
        ))
    }

    async fn delegation(
        &self,
        seq: Seq,
        owner: &Name,
    ) -> Result<Option<crate::DelegationPermit>, LogError> {
        let Some(event) = self.args.store.get(&self.args.committee, seq).await? else {
            return Ok(None);
        };
        if event.meta.contains_key(crate::meta::HANDOFF) {
            let _gate = self.args.seats.personal_gate.read().await;
            return self.handoff_permit(&event, owner).await;
        }
        let Some(auth) = crate::ExecutionAuthPayload::of(&event) else {
            return Ok(None);
        };
        if let crate::ExecutionAuthMode::Appointed { chair, appointment } = &auth.mode {
            let _gate = self.args.seats.personal_gate.read().await;
            return self
                .assignment_permit(&event, chair, appointment, owner)
                .await;
        }
        let Some(parent) = crate::engine::delegation::parent(
            &auth,
            event.thread,
            event.meta.contains_key(crate::meta::DELEGATION_BUDGET),
            seq,
        ) else {
            return Ok(None);
        };
        if &auth.authorized_by != owner {
            return Ok(None);
        }
        let _gate = self.args.seats.personal_gate.read().await;
        self.delegation_permit(&event, parent).await
    }

    async fn allocate_delegation(
        &self,
        event: &mut NewEvent,
    ) -> Result<Option<(Seq, crate::DelegationUsage)>, LogError> {
        let Some(parent) = event.meta.get(crate::meta::DELEGATION_PENDING) else {
            return Ok(None);
        };
        let lapsed = || LogError::Invalid(crate::engine::delegation::LAPSED.into());
        let parent: Seq = serde_json::from_value(parent.clone()).map_err(|_| lapsed())?;
        let history = self.args.store.thread(&self.args.committee, parent).await?;
        let mandate = crate::engine::delegation::Mandate::read(&history).ok_or_else(lapsed)?;
        let assignments = self.assignments(&mandate.grant.id).ok_or_else(lapsed)?;
        let worker = event
            .to
            .first()
            .and_then(Address::as_senator)
            .ok_or_else(lapsed)?;
        let joined = self.joined.contains(worker);
        if self.views.seats.is_unseated(worker) {
            return Err(lapsed());
        }
        let held = self
            .args
            .store
            .get_by_id(&event.committee, &event.id)
            .await?
            .is_some_and(|prior| prior.meta.contains_key(crate::meta::DELEGATION_PENDING));
        if worker == mandate.chair
            || self.views.chair.since() > mandate.grant.seq
            || self.views.archive.archived().is_some()
            || !self.views.visibility.allows_person(&mandate.owner)
            || !self.current_personal(&mandate).await?
        {
            return Err(lapsed());
        }
        // The writer owns this history and holds personal_gate through commit.
        // Snapshot the roster after the last registry read and validate the
        // exact envelope synchronously, including on retries of allocated slots.
        let personal_worker = personal::privileged(self.args.store.as_ref(), worker).await?;
        let roster = self.args.seats.snapshot();
        if roster.owner_of(worker) != Some(&mandate.owner) {
            return Err(lapsed());
        }
        let held = held
            || personal_worker
            || crate::engine::authority::privileged(&roster, &mandate.owner, worker);
        let usage = mandate.allocate(assignments, joined, held, event)?;
        let candidate;
        let check = if usage.slot.is_some() {
            if personal_worker {
                return Err(lapsed());
            }
            candidate = event
                .clone()
                .into_event(self.fanned.next(), crate::storage::now());
            &candidate
        } else {
            // A child awaiting separate approval still needs a live parent.
            mandate.grant
        };
        mandate
            .permit(
                check,
                &history,
                &roster,
                self.views.chair.chair().map(|(seat, _)| seat),
                |seat| self.joined.contains(seat),
            )
            .ok_or_else(lapsed)?;
        Ok(Some((parent, usage)))
    }

    async fn record_usage(
        &mut self,
        parent: Seq,
        mut usage: crate::DelegationUsage,
        appended: &Appended,
    ) -> Result<(), LogError> {
        let child = &appended.event;
        usage.child = child.seq;
        // Only a retry can already have a usage note for this child.
        if appended.duplicate {
            let history = self.args.store.thread(&child.committee, parent).await?;
            if history.iter().any(|e| {
                e.meta
                    .get(crate::meta::DELEGATION_USAGE)
                    .is_some_and(|u| u.get("child") == Some(&serde_json::json!(child.seq)))
            }) {
                return Ok(());
            }
        }
        let disposition = if usage.slot.is_some() {
            "delegated"
        } else {
            "awaiting approval"
        };
        let body = format!(
            "Child #{} for {} ({disposition}). Delegation budget at submission: {} used, {} remaining.",
            child.seq, usage.worker, usage.used, usage.remaining
        );
        let note = NewEvent::new(
            child.committee.clone(),
            Kind::Note,
            Address::Committee,
            body,
        )
        .in_thread(parent)
        .with_meta(crate::meta::DELEGATION_USAGE, serde_json::json!(usage));
        self.commit(note).await.map(|_| ())
    }

    /// What was assigned under a grant that no log entry and no change of the
    /// people ended.
    fn assignments(&self, grant: &EventId) -> Option<&crate::engine::delegation::Assignments> {
        self.views
            .delegations
            .get(grant)
            .filter(|_| !self.owed(|owed| owed.ended.contains_key(grant)))
    }

    fn owed<T>(&self, look: impl FnOnce(&mut OwedEnds) -> T) -> T {
        self.args.seats.owed(&self.args.committee, look)
    }

    /// A change of roster is outside the committee log. Find what it ended,
    /// so re-adding the person cannot revive their old assignments. The views
    /// must hold the whole log, and nothing may be granted before.
    fn check_owners(&self) {
        self.owed(|owed| {
            for people in std::mem::take(&mut owed.unchecked) {
                let changes = self.views.delegations.changed_owners(&people);
                let changes = changes.into_iter().map(|(parent, id)| (id, parent));
                owed.ended.extend(changes);
            }
        });
    }

    /// Write the ends the log does not have. What fails stays owed, and the
    /// next tick tries it again.
    async fn record_ended(&mut self) -> Result<(), LogError> {
        let mut result = Ok(());
        for (id, parent) in self.owed(|owed| owed.ended.clone()) {
            if self.views.delegations.get(&id).is_some() {
                let note = NewEvent::new(
                    self.args.committee.clone(),
                    Kind::Note,
                    Address::Committee,
                    "Delegation ended after an ownership change.",
                )
                .in_thread(parent)
                .with_meta(crate::meta::DELEGATION_REVOKED, serde_json::json!(id));
                // The log may have it although the append failed.
                if let Err(error) = self.commit(note).await
                    && self.views.delegations.get(&id).is_some()
                {
                    tracing::warn!(
                        committee = %self.args.committee,
                        %error,
                        "the end of a delegation was not recorded (tried again next tick)"
                    );
                    result = Err(error);
                    continue;
                }
            }
            self.owed(|owed| owed.ended.remove(&id));
        }
        result
    }

    /// What is stored under the ID of `event` answers a repeat and refuses
    /// anything else. `None` for a new event.
    async fn answer_repeat(
        &mut self,
        event: &mut NewEvent,
        proof: Option<&crate::engine::auth::Proof>,
        receipt: Option<&AppendReceipt>,
    ) -> Result<Option<Appended>, LogError> {
        let store = self.args.store.clone();
        let stored = match self.recorded_decision(event).await? {
            Some(decision) => Some(decision),
            None => store.get_by_id(&event.committee, &event.id).await?,
        };
        // The store itself answers a repeat of what it binds in one write.
        let Some(stored) = stored.filter(|_| receipt.is_none_or(|r| !r.is_atomic())) else {
            return Ok(None);
        };
        if let Some(proof) = proof {
            let checked = proof.check(|| self.args.seats.snapshot()).await;
            checked.map_err(|reason| LogError::Invalid(reason.into()))?;
        }
        let answer = match receipt {
            Some(receipt) => receipt.answer(store.as_ref(), event, stored).await,
            None => Ok(Appended {
                event: stored,
                duplicate: true,
            }),
        };
        self.settle(answer).await.map(Some)
    }

    /// Select a single decision inside the writer. Fresh events have
    /// random IDs. Retries adopt the stored ID and immutable stamp only
    /// after matching the full effect, including the issuer.
    async fn recorded_decision(&self, event: &mut NewEvent) -> Result<Option<Event>, LogError> {
        use crate::{ExecutionAuthPayload, meta};
        let Some(parent) = event.thread else {
            return Ok(None);
        };
        let revoking = event.meta.contains_key(meta::DELEGATION_REVOKED);
        if !revoking
            && !event.meta.contains_key(meta::EXECUTION_REFUSED)
            && !crate::access::authority::is_stamped(&event.meta)
        {
            return Ok(None);
        }
        let history = self.args.store.thread(&event.committee, parent).await?;
        let prior = history.into_iter().find(|e| {
            if revoking {
                e.meta.get(meta::DELEGATION_REVOKED) == event.meta.get(meta::DELEGATION_REVOKED)
            } else {
                e.meta.contains_key(meta::EXECUTION_REFUSED)
                    || ExecutionAuthPayload::grant_of(e).is_some()
            }
        });
        if let Some(stored) = &prior {
            event.id = stored.id.clone();
            if revoking {
                // The grantor can repeat a revocation already recorded by
                // the committee on an ownership change. Keep its provenance.
                event.from.clone_from(&stored.from);
                event.body.clone_from(&stored.body);
            } else if let Some(stamp) = stored.meta.get(meta::DELEGATION_BUDGET) {
                event
                    .meta
                    .insert(meta::DELEGATION_BUDGET.into(), stamp.clone());
            }
            if !AppendReceipt::matches(event.clone(), stored) {
                return Err(LogError::Invalid(APPEND_CONFLICT.into()));
            }
        }
        Ok(prior)
    }

    async fn check_delegation(&self, event: &NewEvent) -> Result<(), LogError> {
        let Some(parent) =
            crate::ExecutionAuthPayload::of_new(event).and_then(|auth| match auth.mode {
                crate::ExecutionAuthMode::Delegated { parent, .. } => Some(parent),
                _ => None,
            })
        else {
            return Ok(());
        };
        let candidate = event
            .clone()
            .into_event(self.fanned.next(), crate::storage::now());
        self.delegation_permit(&candidate, parent)
            .await?
            .ok_or_else(|| LogError::Invalid(crate::engine::delegation::LAPSED.into()))?;
        Ok(())
    }

    async fn proxy(
        &mut self,
        myself: &ActorRef<CommitteeMsg>,
        agent: &SenatorName,
    ) -> Result<ActorRef<ProxyMsg>, ActorProcessingErr> {
        if let Some(proxy) = self.proxies.get(agent) {
            return Ok(proxy.clone());
        }
        let (proxy, _) = Actor::spawn_linked(
            None,
            AgentProxy,
            ProxyArgs {
                committee: self.args.committee.clone(),
                agent: agent.clone(),
                presence: self.args.presence.clone(),
            },
            myself.get_cell(),
        )
        .await?;
        self.proxies.insert(agent.clone(), proxy.clone());
        Ok(proxy)
    }

    async fn attach(
        &mut self,
        myself: &ActorRef<CommitteeMsg>,
        agent: SenatorName,
        conn: ConnId,
        sender: mpsc::Sender<Arc<Event>>,
    ) -> Result<ActorRef<ProxyMsg>, ActorProcessingErr> {
        let proxy = self.proxy(myself, &agent).await?;
        match proxy.cast(ProxyMsg::Attach { conn, sender }) {
            Ok(()) => Ok(proxy),
            // The proxy stopped and its exit notice is still queued behind
            // this message: replace it now.
            Err(MessagingErr::SendErr(message)) => {
                self.proxies.remove(&agent);
                let proxy = self.proxy(myself, &agent).await?;
                proxy
                    .cast(message)
                    .map_err(|_| "a freshly spawned agent proxy refused its first attach")?;
                Ok(proxy)
            }
            Err(_) => Err("agent proxy mailbox is closed".into()),
        }
    }

    fn fan_out(&mut self, event: &Event) {
        let shared = Arc::new(event.clone());
        self.proxies
            .retain(|_, proxy| proxy.cast(ProxyMsg::Deliver(shared.clone())).is_ok());
        // A watcher that is full or gone is dropped; a full one replays from
        // its `Last-Event-ID` like a slow agent stream.
        self.watchers
            .retain(|(_, _, sender)| sender.try_send(shared.clone()).is_ok());
        // `send` only fails when nobody subscribed, which is not an error.
        if self.args.events.send(event.clone()).is_err() {
            tracing::trace!(committee = %self.args.committee, "no hub subscribers");
        }
    }

    /// Commit one event and fan it out (see the module docs on `fanned`).
    async fn commit(&mut self, event: NewEvent) -> Result<Appended, LogError> {
        self.commit_scoped(event, None).await
    }

    async fn commit_scoped(
        &mut self,
        event: NewEvent,
        receipt: Option<&AppendReceipt>,
    ) -> Result<Appended, LogError> {
        if event.committee != self.args.committee {
            return Err(LogError::Invalid(format!(
                "event for {} sent to the writer of {}",
                event.committee, self.args.committee
            )));
        }
        // Only reserve after the writer's checks.
        let result = match receipt {
            Some(receipt) => receipt.append(self.args.store.as_ref(), event).await,
            None => self.args.store.append(event).await,
        };
        self.settle(result).await
    }

    /// Take in what the store answered.
    async fn settle(&mut self, result: Result<Appended, LogError>) -> Result<Appended, LogError> {
        match &result {
            Ok(appended) if appended.event.seq <= self.fanned => {}
            Ok(Appended { event, .. }) => {
                if event.seq == self.fanned.next() {
                    self.args.maintenance.committed(event);
                } else {
                    tracing::warn!(
                        committee = %self.args.committee,
                        fanned = %self.fanned,
                        seq = %event.seq,
                        "events were stored that this writer has not seen \
                         (their result was lost, or another server writes this log)"
                    );
                    self.catch_up(Some(event.seq)).await?;
                }
                self.take_in(event);
            }
            Err(error) => {
                self.args.maintenance.reconcile(&self.args.committee);
                if !matches!(error, LogError::Invalid(_))
                    && let Err(error) = self.catch_up(None).await
                {
                    tracing::warn!(
                        committee = %self.args.committee,
                        %error,
                        "the log could not be read after a failed append; the next request tries again"
                    );
                }
            }
        }
        result
    }

    /// The next event of the log: the views fold it and every stream gets it.
    fn take_in(&mut self, event: &Event) {
        if let Some(change) = self.views.observe(event) {
            self.seat_changed(event, &change);
        }
        let first = self.fanned == Seq::ZERO;
        self.fanned = event.seq;
        if first
            || event.meta.contains_key(crate::meta::COMMITTEE_VISIBILITY)
            || event.meta.contains_key(crate::meta::COMMITTEE_ARCHIVE)
        {
            self.publish_listing();
        }
        self.fan_out(event);
    }

    /// See [`Presence::set_listing`].
    fn publish_listing(&self) {
        if self.fanned > Seq::ZERO {
            let listing = self.views.listing(&self.args.committee);
            self.args.presence.set_listing(listing);
        }
    }

    /// Take in what the log holds after `fanned`, up to `end` if given. Nobody
    /// acts on the results of these events, so what a presence or an agent's
    /// first event leaves behind is recorded here.
    ///
    /// If the log cannot be read, one of these events may have made the
    /// committee private. So who may read it is unknown until this succeeds.
    async fn catch_up(&mut self, end: Option<Seq>) -> Result<(), LogError> {
        let done = self.read_missed(end).await;
        match done {
            Ok(()) => self.publish_listing(),
            Err(_) => self.args.presence.forget_listing(&self.args.committee),
        }
        done
    }

    async fn read_missed(&mut self, end: Option<Seq>) -> Result<(), LogError> {
        self.behind = true;
        self.args.maintenance.reconcile(&self.args.committee);
        loop {
            let (store, committee) = (&self.args.store, &self.args.committee);
            let mut page = store.read(committee, self.fanned, SCAN_PAGE).await?;
            let last = page.len() < SCAN_PAGE;
            page.retain(|event| end.is_none_or(|end| event.seq < end));
            if page.is_empty() {
                break;
            }
            let people = self.args.seats.snapshot().people();
            for event in &page {
                tracing::info!(committee = %event.committee, seq = %event.seq, "taking in a stored event whose result was lost");
                self.take_in(event);
                if let Some(presence) = PresencePayload::of(event) {
                    self.leases.apply(&presence, event.seq);
                    self.seat_logged = true;
                }
                self.seat_logged |= people.as_agent(&event.from).is_some();
            }
            if last {
                break;
            }
        }
        self.behind = false;
        Ok(())
    }

    /// A v1 proposal's revision, or a vote on it, is refused unless the
    /// proposal is still open; a vote also unless it names the current
    /// revision. Refusals start with [`PROPOSAL_CONFLICT`].
    async fn check_proposal_thread(&self, event: &NewEvent) -> Result<(), LogError> {
        let Some(root) = event.thread else {
            return Ok(());
        };
        let revises = event.kind == Kind::Note
            && matches!(crate::ProposalPayload::of_new(event), Some(Ok(_)));
        let vote = crate::ProposalVote::of_new(event);
        if !revises && vote.is_none() {
            return Ok(());
        }
        let thread = self.args.store.thread(&self.args.committee, root).await?;
        let mut fold = crate::ProposalFold::new();
        for e in &thread {
            fold.observe(e);
        }
        let Some(proposal) = fold.get(root).filter(|p| !p.legacy) else {
            return Err(LogError::Invalid(format!(
                "seq {root} is not a v1 proposal"
            )));
        };
        if proposal.state.is_terminal() {
            return Err(LogError::Invalid(format!(
                "{PROPOSAL_CONFLICT}proposal #{root} is already {:?}; it takes no more revisions or votes",
                proposal.state
            )));
        }
        match vote {
            Some(Err(error)) => Err(LogError::Invalid(format!(
                "meta.{} is not a proposal vote: {error}",
                crate::meta::PROPOSAL_VOTE
            ))),
            Some(Ok(vote)) if vote.revision() != &proposal.revision => {
                Err(LogError::Invalid(format!(
                    "{PROPOSAL_CONFLICT}proposal #{root} is at revision {}, not {}",
                    proposal.revision,
                    vote.revision()
                )))
            }
            _ => Ok(()),
        }
    }

    /// A child Senate's office that was asked later in a thread hands it to a
    /// person only while nobody else holds it, and takes back only what it
    /// handed on. A thread has one escalation: another one would replace it,
    /// and its end would leave the state that the office names. So a thread
    /// that is closed, or parked without an escalation, is not free either,
    /// and on a private committee none is.
    /// Refusals start with [`ESCALATION_CONFLICT`].
    async fn check_late_child(&self, event: &NewEvent) -> Result<(), LogError> {
        let (Some(_), Some(root), Kind::Status) =
            (event.from.as_child(), event.thread, &event.kind)
        else {
            return Ok(());
        };
        let (store, committee) = (&self.args.store, &self.args.committee);
        let asked = store.get(committee, root).await?;
        if asked.is_some_and(|asked| asked.to.contains(&event.from)) {
            return Ok(());
        }
        let thread = store.thread(committee, root).await?;
        let mut board = crate::TaskBoard::new(self.args.seats.snapshot().people());
        for e in &thread {
            board.observe(e);
        }
        let refused = |why: String| {
            let why = format!("{ESCALATION_CONFLICT}thread #{root} {why}");
            Err(LogError::Invalid(why))
        };
        let Some(task) = board.get(root) else {
            return refused("is not a task".into());
        };
        let withdraws = event
            .meta
            .get(crate::meta::STATUS)
            .is_some_and(|status| status["withdraw"] == true);
        if !withdraws && self.views.visibility.is_private() {
            return refused("is on a private committee".into());
        }
        match &task.escalation {
            Some(held) if held.by == event.from => Ok(()),
            _ if withdraws => refused(format!("waits on nobody for {}", event.from)),
            Some(held) => refused(format!("already waits on {} for {}", held.to, held.by)),
            None if matches!(task.state, StatusState::Suspended | StatusState::Archived) => {
                refused(format!("is {}", task.state))
            }
            None => Ok(()),
        }
    }

    /// What an archived committee says to what it refuses.
    fn archived_refusal(&self) -> String {
        let c = &self.args.committee;
        format!("committee {c} is archived; its Speaker can unarchive it")
    }

    /// Compare the canonical command before no-op shortcuts or side effects.
    /// The registry also catches IDs whose effect has a different, derived
    /// ID. Older logs only have the typed change in the event itself.
    async fn command_receipt(
        &self,
        by: &Name,
        command: NewEvent,
    ) -> Result<(AppendReceipt, Option<Event>), LogError> {
        let store = self.args.store.as_ref();
        let receipt = AppendReceipt::new(by, &command)
            .map_err(|error| LogError::Invalid(error.to_string()))?;
        receipt.check_binding(store, &command.committee).await?;
        let prior = store.get_by_id(&command.committee, &command.id).await?;
        Ok((receipt, prior))
    }

    /// Archive or unarchive: one event from the server, unless the
    /// committee already is so. Archiving is refused while any agent is
    /// connected to it (a stream or a heartbeat within its lease), naming them.
    async fn set_archive(
        &mut self,
        change: CommitteeArchive,
        id: EventId,
        locale: Locale,
    ) -> Result<CommitteeArchiveInfo, LogError> {
        let committee = self.args.committee.clone();
        let (receipt, prior) = self
            .command_receipt(
                &change.by,
                change.event(committee.clone(), id.clone(), String::new()),
            )
            .await?;
        if let Some(event) = &prior
            && (event.kind != Kind::Note || CommitteeArchive::of(event).as_ref() != Some(&change))
        {
            return Err(LogError::Invalid(APPEND_CONFLICT.into()));
        }
        // Replaying an old transition must not roll the fold back.
        let archived = self.views.archive.archived().is_some();
        if prior.is_some() || archived == change.archived {
            return Ok(CommitteeArchiveInfo {
                committee,
                archived,
                seq: None,
            });
        }
        if change.archived {
            let lease = self.leases.timing().lease;
            let connected = self.args.presence.active_on(&committee, lease);
            if !connected.is_empty() {
                let list = connected
                    .iter()
                    .map(|a| Address::senator(a).in_text())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(LogError::Invalid(format!(
                    "committee {committee} still has agents connected ({list}); stop their sessions first. \
                     One that was killed counts until {} s after its last heartbeat",
                    lease.as_secs()
                )));
            }
        }
        let by = &change.by;
        let body = match (change.archived, locale) {
            (true, Locale::Zh) => format!("{by} 归档了委员会 `{committee}`。"),
            (true, Locale::En) => format!("{by} archived the committee `{committee}`."),
            (false, Locale::Zh) => format!("{by} 取消了委员会 `{committee}` 的归档。"),
            (false, Locale::En) => format!("{by} unarchived the committee `{committee}`."),
        };
        let archived = change.archived;
        receipt
            .reserve(self.args.store.as_ref(), &committee)
            .await?;
        let appended = self
            .commit(change.event(committee.clone(), id, body))
            .await?;
        Ok(CommitteeArchiveInfo {
            committee,
            archived,
            seq: Some(appended.event.seq),
        })
    }

    async fn set_visibility(
        &mut self,
        mut change: CommitteeVisibility,
        seen: Option<VisibilitySeen>,
        id: EventId,
        locale: Locale,
    ) -> Result<CommitteeVisibilityInfo, LogError> {
        let committee = self.args.committee.clone();
        let stale = || {
            Err(LogError::Invalid(format!(
                "the visibility of {committee} {}",
                crate::engine::authority::STALE
            )))
        };
        if seen.is_none() {
            if self.views.visibility.is_private() {
                return stale();
            }
            change.owner = self.views.visibility.owner().cloned();
        }
        let mut normalized: BTreeSet<Name> = change.members.iter().cloned().collect();
        if change.private {
            if let Some(owner) = &change.owner {
                normalized.insert(owner.clone());
            }
        } else {
            normalized.clear();
        }
        change.members = normalized.iter().cloned().collect();

        let (receipt, prior) = self
            .command_receipt(
                &change.by,
                change.event(committee.clone(), id.clone(), String::new()),
            )
            .await?;
        if let Some(event) = &prior
            && (event.kind != Kind::Note
                || CommitteeVisibility::of(event).as_ref() != Some(&change))
        {
            return Err(LogError::Invalid(APPEND_CONFLICT.into()));
        }
        let current = self.views.visibility.info(committee.clone());
        if seen.is_none()
            || prior.is_some()
            || (current.private == change.private
                && current.owner == change.owner
                && current.members == change.members
                && self.views.visibility.changed_at().is_some())
        {
            return Ok(CommitteeVisibilityInfo {
                seq: None,
                ..current
            });
        }
        // Who may change it, and whom it would leave out, was decided on that.
        let now = VisibilitySeen {
            exists: self.fanned > Seq::ZERO,
            changed_at: self.views.visibility.changed_at(),
        };
        if seen != Some(now) {
            return stale();
        }

        receipt
            .reserve(self.args.store.as_ref(), &committee)
            .await?;
        // Before committing the visibility event, sever any live watcher or
        // agent stream that is no longer authorized so evicted clients do not
        // receive the visibility event or anything that follows.
        if change.private {
            let allowed = |person: &Name| {
                normalized.contains(person) || change.owner.as_ref() == Some(person)
            };
            self.watchers
                .retain(|(_, person, _)| person.as_ref().is_some_and(allowed));
            let roster = self.args.seats.snapshot();
            let evicted: Vec<SenatorName> = self
                .proxies
                .keys()
                .filter(|agent| !roster.owner_of(agent).is_some_and(allowed))
                .cloned()
                .collect();
            for agent in evicted {
                if let Some(proxy) = self.proxies.remove(&agent) {
                    let _ = proxy.cast(ProxyMsg::Disconnect);
                }
            }
        }

        let by = &change.by;
        let body = match (change.private, locale) {
            (true, Locale::Zh) => format!("{by} 将委员会 `{committee}` 设为私密。"),
            (true, Locale::En) => format!("{by} made committee `{committee}` private."),
            (false, Locale::Zh) => format!("{by} 将委员会 `{committee}` 恢复为公开。"),
            (false, Locale::En) => format!("{by} made committee `{committee}` public."),
        };
        let appended = self
            .commit(change.event(committee.clone(), id, body))
            .await?;
        let mut info = self.views.visibility.info(committee);
        info.seq = Some(appended.event.seq);
        Ok(info)
    }

    async fn set_chair(
        &mut self,
        senator: SenatorName,
        by: Address,
        appoint: Option<Appoint>,
        locale: Locale,
    ) -> Result<Seq, LogError> {
        // An appointment relies on the switch. Naming a chair must not wait
        // for a personal grant that is being issued.
        let gate = self.args.seats.personal_gate.clone();
        let _gate = if appoint.is_some() {
            Some(gate.read().await)
        } else {
            None
        };
        let committee = &self.args.committee;
        if let Some(Appoint { id, expected, .. }) = &appoint {
            if let Some(stored) = self.args.store.get_by_id(committee, id).await? {
                let same = ChairPayload::of(&stored).is_some_and(|chair| {
                    chair.senator == senator
                        && chair.basis.is_some()
                        && chair.by.as_ref() == by.as_senator()
                });
                return if same {
                    Ok(stored.seq)
                } else {
                    Err(LogError::Invalid(format!(
                        "{id} was used for something else"
                    )))
                };
            }
            if expected
                .as_ref()
                .is_some_and(|expected| expected != &self.views.chair.state())
            {
                return Err(LogError::Invalid(format!(
                    "the chair of {committee} {}",
                    crate::engine::authority::STALE
                )));
            }
        }
        if self.views.seats.is_unseated(&senator) {
            return Err(LogError::Invalid(format!(
                "{senator} must explicitly join {committee} before chairing"
            )));
        }
        let roster = self.args.seats.snapshot();
        let basis = if let Some(Appoint { unverified, .. }) = appoint {
            if !self.args.seats.appointed_authority() {
                return Err(LogError::Invalid(
                    "appointed authority is switched off in this Senate".into(),
                ));
            }
            let view = &self.views.chair;
            let basis = crate::engine::authority::appoints(view, &roster, &by, unverified, &senator)
                .filter(|basis| match basis {
                    crate::AppointmentBasis::Secretary { secretary, .. } => {
                        self.owner_admitted(&roster, secretary)
                    }
                    _ => true,
                })
                .ok_or_else(|| {
                    LogError::Invalid(format!(
                        "only the Speaker or a secretary of {committee} appoints its chair with authority, and a secretary not itself"
                    ))
                })?;
            Some(basis)
        } else {
            None
        };
        self.check_successor(&senator, basis.is_some())?;
        // A service names its chair at every start. Only the first time is news.
        if basis.is_none()
            && let Some((chair, crate::ChairSource::Set)) = self.views.chair.chair()
            && *chair == senator
        {
            return Ok(self.fanned);
        }
        // The sitting chair gains authority: say so, though nobody moves.
        let confirmed = basis.is_some() && self.views.chair.appointment().is_none();
        let incoming = Address::senator(&senator);
        let mut payload = ChairPayload::new(senator);
        payload.by = by.as_senator().cloned();
        let note = unverified_note(basis.as_ref(), locale);
        payload.basis = basis;
        let mut event = NewEvent::new(committee.clone(), Kind::Note, Address::Committee, "")
            .with_meta(ChairPayload::META_KEY, payload.value());
        if let Some(appoint) = appoint {
            event.id = appoint.id;
        }
        let current = self
            .views
            .chair
            .chair()
            .map(|(chair, _)| Address::senator(chair));
        let by = by.in_text();
        // Both chairs receive the same log event that changes the role.
        match current {
            Some(outgoing) if outgoing != incoming => {
                let new = incoming.in_text();
                let old = outgoing.in_text();
                event.body = match locale {
                    Locale::Zh => format!(
                        "{new} 现任委员会 `{committee}` 的主席（chair）。{by} 免去了 {old} 的主席职务，{old} 仍是委员会成员。"
                    ),
                    Locale::En => format!(
                        "{new} now chairs the committee `{committee}`. {old} has been replaced as chair by {by} and remains a committee member."
                    ),
                };
                event.to = vec![incoming, outgoing];
            }
            None => {
                let new = incoming.in_text();
                event.body = match locale {
                    Locale::Zh => {
                        format!("{by} 任命 {new} 为委员会 `{committee}` 的主席（chair）。")
                    }
                    Locale::En => {
                        format!("{by} appointed {new} to chair the committee `{committee}`.")
                    }
                };
                event.to = vec![incoming];
            }
            Some(_) if confirmed => {
                let chair = incoming.in_text();
                event.body = match locale {
                    Locale::Zh => format!(
                        "{by} 确认 {chair} 为委员会 `{committee}` 的主席（chair），可在本委员会内自行派工。"
                    ),
                    Locale::En => format!(
                        "{by} confirmed {chair} as chair of the committee `{committee}`, with authority to assign its work."
                    ),
                };
                event.to = vec![incoming];
            }
            Some(_) => {}
        }
        if !event.body.is_empty() {
            event.body.push_str(note);
        }
        self.commit(event).await.map(|done| done.event.seq)
    }

    /// Only an appointment replaces a chair that may authorize work. Anyone else
    /// could otherwise end its term, and with it the work not yet started.
    fn check_successor(&self, next: &SenatorName, appointed: bool) -> Result<(), LogError> {
        match self.views.chair.appointment() {
            Some(now)
                if self.args.seats.appointed_authority() && !appointed && &now.chair != next =>
            {
                Err(LogError::Invalid(format!(
                    "{} chairs {} by appointment: only the Speaker or its secretary replaces it",
                    now.chair, self.args.committee
                )))
            }
            _ => Ok(()),
        }
    }

    /// Bring presence, leases and proxies in line with a seat change the
    /// views have just taken in.
    fn seat_changed(&mut self, event: &Event, change: &CommitteeSeatChange) {
        let unseated = change.action == CommitteeSeatAction::Unseat;
        self.args
            .presence
            .set_unseated(&self.args.committee, &change.senator, unseated);
        if unseated {
            self.joined.remove(&change.senator);
            if let Some(proxy) = self.proxies.remove(&change.senator)
                && proxy
                    .cast(ProxyMsg::Retire(Arc::new(event.clone())))
                    .is_err()
            {
                proxy.stop(None);
            }
            self.leases.unseat(&change.senator);
            self.seat_logged = self.leases.agents().next().is_some();
        } else {
            self.joined.insert(change.senator.clone());
            self.leases.join(&change.joined_presence(event), event.seq);
            self.seat_logged = true;
        }
    }

    async fn heartbeat(&mut self, heartbeat: Heartbeat) -> Result<bool, LogError> {
        let agent = &heartbeat.agent;
        if self.views.seats.is_unseated(agent) {
            return Ok(false);
        }
        if self.views.archive.archived().is_some() && !heartbeat.left {
            return Err(LogError::Invalid(self.archived_refusal()));
        }
        if heartbeat.left {
            // Its bridge says no session of it is bound here any more (its
            // last session ended, `senate session stop` say): away now, not once
            // the threshold passes.
            self.args.presence.leave(&self.args.committee, agent);
            self.leases.leave(agent, Instant::now(), heartbeat.paused);
            self.check_lease(agent).await;
            return Ok(false);
        }
        self.args
            .presence
            .heartbeat(&self.args.committee, agent, heartbeat.cursor);
        self.leases.report_session(
            agent,
            heartbeat.hosted,
            heartbeat.dir.clone(),
            heartbeat.branch.clone(),
            chrono::Utc::now(),
        );
        self.contact(agent).await;
        self.check_lease(agent).await;
        let agent = agent.clone();
        self.args
            .store
            .record_heartbeat(&self.args.committee, heartbeat, crate::storage::now())
            .await?;
        Ok(self.joined.insert(agent))
    }

    fn seat_policy_snapshot(&self) -> SeatPolicySnapshot {
        SeatPolicySnapshot {
            override_policy: self.views.seat_policy.override_policy().cloned(),
            updated_by: self.views.seat_policy.updated_by().cloned(),
            seq: self.views.seat_policy.changed_at(),
            initial_binder: self.views.seat_policy.initial_binder().cloned(),
        }
    }

    async fn set_seat_policy(
        &mut self,
        mut change: CommitteeSeatPolicyChange,
        id: EventId,
        locale: Locale,
    ) -> Result<SeatPolicySnapshot, LogError> {
        let committee = self.args.committee.clone();
        change.policy = change.policy.map(|p| p.normalized());
        let (receipt, prior) = self
            .command_receipt(
                &change.by,
                change.event(committee.clone(), id.clone(), String::new()),
            )
            .await?;
        if let Some(event) = prior {
            if event.kind != Kind::Presence
                || CommitteeSeatPolicyChange::of(&event).as_ref() != Some(&change)
            {
                return Err(LogError::Invalid(APPEND_CONFLICT.into()));
            }
            return Ok(self.seat_policy_snapshot());
        }
        let by = &change.by;
        let body = match (&change.policy, locale) {
            (Some(_), Locale::Zh) => {
                format!("{by} 更新了委员会 `{committee}` 的席位准入与重复职责策略。")
            }
            (Some(_), Locale::En) => format!(
                "{by} updated the seat admission and duplicate-duty policy of `{committee}`."
            ),
            (None, Locale::Zh) => {
                format!("{by} 重置了委员会 `{committee}` 的席位策略覆盖（恢复服务端默认）。")
            }
            (None, Locale::En) => format!(
                "{by} reset the runtime seat policy override of `{committee}` to server defaults."
            ),
        };
        receipt
            .reserve(self.args.store.as_ref(), &committee)
            .await?;
        self.commit(change.event(committee, id, body)).await?;
        Ok(self.seat_policy_snapshot())
    }

    /// Whether a bot-sourced `answer` replies to a call the Speaker made:
    /// its thread's root is the Speaker's `question` to this very bot, and
    /// the root (or a Speaker dispatch in that thread to the bot) carries
    /// the same [`crate::meta::BOT_CALL_ID`].
    async fn is_solicited_bot_answer(&self, event: &NewEvent) -> Result<bool, LogError> {
        let (Some(root_seq), Some(bot), Some(call)) = (
            event.thread,
            event
                .on_behalf_of
                .as_ref()
                .filter(|a| a.as_guest().is_some()),
            event
                .meta
                .get(crate::meta::BOT_CALL_ID)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        ) else {
            return Ok(false);
        };
        let committee = &self.args.committee;
        let Some(root) = self.args.store.get(committee, root_seq).await? else {
            return Ok(false);
        };
        let targets = |e: &Event| {
            e.to.contains(bot)
                || e.meta
                    .get(crate::meta::INTENDED)
                    .and_then(|v| v.as_str())
                    .is_some_and(|intended| intended == bot.to_string())
        };
        if root.from != Address::Speaker || !matches!(root.kind, Kind::Question) || !targets(&root)
        {
            return Ok(false);
        }
        if crate::bot_call_id_of(&root) == Some(call) {
            return Ok(true);
        }
        Ok(self
            .args
            .store
            .thread(committee, root_seq)
            .await?
            .iter()
            .any(|e| {
                e.thread == Some(root_seq)
                    && e.from == Address::Speaker
                    && targets(e)
                    && crate::bot_call_id_of(e) == Some(call)
            }))
    }

    /// Register or unseat an external bot seat. A registration gets the
    /// next generation of its `(platform, bot_id)`; a retry (same `id`)
    /// answers with what was recorded.
    async fn set_external_bot_seat(
        &mut self,
        change: ExternalBotSeatChange,
        id: EventId,
        locale: Locale,
    ) -> Result<ExternalBotSeatInfo, LogError> {
        let committee = self.args.committee.clone();
        let mut change = match change {
            ExternalBotSeatChange::Register(seat) => {
                let mut seat = seat
                    .normalized()
                    .map_err(|e| LogError::Invalid(e.to_string()))?;
                // The writer allocates this field only for a new registration.
                seat.generation = 0;
                ExternalBotSeatChange::Register(seat)
            }
            ExternalBotSeatChange::Unseat {
                platform,
                bot_id,
                by,
            } => ExternalBotSeatChange::Unseat {
                platform: platform.trim().to_ascii_lowercase(),
                bot_id: bot_id.trim().to_owned(),
                by,
            },
        };
        let (receipt, prior) = self
            .command_receipt(
                change.by(),
                change.event(committee.clone(), id.clone(), String::new()),
            )
            .await?;
        if let Some(event) = prior {
            let recorded = ExternalBotSeatChange::of(&event)
                .ok_or_else(|| LogError::Invalid(APPEND_CONFLICT.into()))?;
            if let (
                ExternalBotSeatChange::Register(request),
                ExternalBotSeatChange::Register(original),
            ) = (&mut change, &recorded)
            {
                request.generation = original.generation;
            }
            if change != recorded {
                return Err(LogError::Invalid(APPEND_CONFLICT.into()));
            }
            return Ok(ExternalBotSeatInfo {
                committee,
                change: recorded,
                seq: event.seq,
                duplicate: true,
            });
        }
        match &mut change {
            ExternalBotSeatChange::Register(seat) => {
                seat.generation = self
                    .views
                    .bot_seats
                    .next_generation(&seat.platform, &seat.bot_id);
            }
            ExternalBotSeatChange::Unseat {
                platform, bot_id, ..
            } => {
                if self.views.bot_seats.get(platform, bot_id).is_none() {
                    return Err(LogError::Invalid(format!(
                        "no external bot seat guest::{platform}/{bot_id} on {committee}"
                    )));
                }
            }
        }
        let by = change.by().clone();
        let body = match (&change, locale) {
            (ExternalBotSeatChange::Register(seat), Locale::Zh) => format!(
                "{by} 为外部机器人 guest::{}/{} 登记了委员会 `{committee}` 的只读席位 `{}`（职责：{}）。",
                seat.platform, seat.bot_id, seat.alias, seat.duty
            ),
            (ExternalBotSeatChange::Register(seat), Locale::En) => format!(
                "{by} registered external bot guest::{}/{} on `{committee}` as `{}` (duty: {}).",
                seat.platform, seat.bot_id, seat.alias, seat.duty
            ),
            (
                ExternalBotSeatChange::Unseat {
                    platform, bot_id, ..
                },
                Locale::Zh,
            ) => {
                format!(
                    "{by} 移除了外部机器人 guest::{platform}/{bot_id} 在委员会 `{committee}` 的席位。"
                )
            }
            (
                ExternalBotSeatChange::Unseat {
                    platform, bot_id, ..
                },
                Locale::En,
            ) => {
                format!("{by} removed external bot guest::{platform}/{bot_id} from `{committee}`.")
            }
        };
        receipt
            .reserve(self.args.store.as_ref(), &committee)
            .await?;
        let appended = self
            .commit(change.event(committee.clone(), id, body))
            .await?;
        Ok(ExternalBotSeatInfo {
            committee,
            change,
            seq: appended.event.seq,
            duplicate: appended.duplicate,
        })
    }

    async fn set_seat(
        &mut self,
        change: CommitteeSeatChange,
        request: SetCommitteeSeat,
        locale: Locale,
    ) -> Result<(CommitteeSeatInfo, bool), LogError> {
        let committee = self.args.committee.clone();
        let (receipt, prior) = self
            .command_receipt(&change.by, seat_command(&committee, &change, &request))
            .await?;
        let join = change.action == CommitteeSeatAction::Join;
        let fresh = join && !self.joined.contains(&change.senator);
        let duplicate = if let Some(event) = prior {
            if CommitteeSeatChange::of(&event).as_ref() != Some(&change) {
                return Err(LogError::Invalid(APPEND_CONFLICT.into()));
            }
            true
        } else {
            if join && self.views.archive.archived().is_some() {
                return Err(LogError::Invalid(self.archived_refusal()));
            }
            let event = self.seat_event(&change, request.id, locale);
            receipt
                .reserve(self.args.store.as_ref(), &committee)
                .await?;
            self.commit(event).await?.duplicate
        };
        let Some((seq, action)) = self.views.seats.status(&change.senator) else {
            return Err(LogError::Invalid("missing committee seat state".into()));
        };
        Ok((
            CommitteeSeatInfo {
                committee,
                senator: change.senator,
                action,
                seq,
                duplicate,
                removed_aliases: Vec::new(),
            },
            fresh,
        ))
    }

    fn seat_event(&self, change: &CommitteeSeatChange, id: EventId, locale: Locale) -> NewEvent {
        let committee = &self.args.committee;
        let mut event = change.event(committee.clone(), id);
        if change.action == CommitteeSeatAction::Unseat
            && self
                .views
                .chair
                .chair()
                .is_some_and(|(chair, _)| chair == &change.senator)
        {
            // Use the same fold as commit. Keep the notice with the seat
            // change so it also survives retries and writer restarts.
            let mut next = self.views.chair.clone();
            next.observe(
                &event
                    .clone()
                    .into_event(next.head().next(), chrono::Utc::now()),
            );
            if let Some((successor, _)) = next.chair() {
                let address = Address::senator(successor);
                let new = address.in_text();
                let old = Address::senator(&change.senator).in_text();
                event.body = match locale {
                    Locale::Zh => {
                        format!("{old} 被除席后，{new} 接任委员会 `{committee}` 的主席（chair）。")
                    }
                    Locale::En => format!(
                        "{new} now chairs the committee `{committee}` after {old} was unseated."
                    ),
                };
                event.to.push(address);
            }
        }
        event
    }

    /// Commit a presence transition and record it in the leases.
    async fn commit_presence(&mut self, payload: PresencePayload) -> Result<Event, String> {
        let event = presence_event(self.args.committee.clone(), &payload);
        self.commit_presence_event(payload, event).await
    }

    async fn commit_presence_event(
        &mut self,
        payload: PresencePayload,
        event: NewEvent,
    ) -> Result<Event, String> {
        match self.commit(event).await {
            Ok(appended) => {
                tracing::info!(
                    committee = %self.args.committee,
                    agent = %payload.agent,
                    state = %payload.state,
                    seq = %appended.event.seq,
                    "presence"
                );
                self.leases.apply(&payload, appended.event.seq);
                // Any presence in the log shows an agent's seat.
                self.seat_logged = true;
                Ok(appended.event)
            }
            Err(e) => {
                tracing::warn!(
                    committee = %self.args.committee,
                    agent = %payload.agent,
                    state = %payload.state,
                    "recording a presence transition failed (retried next tick): {e}"
                );
                Err(e.to_string())
            }
        }
    }

    /// `agent` took a seat: when the log shows none yet, record this one
    /// (an `online` presence), which is the first agent's claim to the
    /// chair (see `crate::chair`). A failed write is tried again by
    /// the agent's next contact.
    async fn contact(&mut self, agent: &SenatorName) {
        if self.seat_logged || self.views.seats.is_unseated(agent) {
            return;
        }
        let payload =
            self.leases
                .first_seat(agent, Instant::now(), chrono::Utc::now(), self.fanned);
        // Logged inside; `commit_presence` marks the seat as logged.
        let _ = self.commit_presence(payload).await;
    }

    /// Commit whatever transition of `agent`'s lease is due.
    async fn check_lease(&mut self, agent: &SenatorName) {
        if self.views.seats.is_unseated(agent) {
            return;
        }
        let (activity, cursor) = self
            .args
            .presence
            .last_activity(&self.args.committee, agent);
        let due = self.leases.decide(
            agent,
            activity,
            cursor,
            Instant::now(),
            chrono::Utc::now(),
            self.fanned,
        );
        if let Some(payload) = due {
            // Logged inside; the next tick retries a failure.
            let _ = self.commit_presence(payload).await;
        }
    }

    fn sync_ticker(&mut self, myself: &ActorRef<CommitteeMsg>) {
        if self.leases.needs_tick(!self.proxies.is_empty()) || !self.owed(|owed| owed.is_empty()) {
            self.ticker.get_or_insert_with(|| {
                myself.send_interval(self.leases.timing().tick(), || CommitteeMsg::PresenceTick)
            });
        } else if let Some(ticker) = self.ticker.take() {
            ticker.abort();
        }
    }

    async fn check_leases(&mut self) {
        let mut agents: Vec<SenatorName> = self.leases.agents().cloned().collect();
        agents.extend(self.args.presence.agents_on(&self.args.committee));
        agents.sort();
        agents.dedup();
        for agent in agents {
            self.check_lease(&agent).await;
        }
    }
}

/// The presence, agent authors and views recorded in the committee's log.
async fn restore_views(
    store: &dyn LogStore,
    committee: &CommitteeId,
    seats: &Seats,
) -> Result<(PresenceBoard, BTreeSet<SenatorName>, CommitteeViews), LogError> {
    let mut board = PresenceBoard::new();
    let mut authors = BTreeSet::new();
    let mut desk_actors = BTreeSet::new();
    let people = seats.snapshot().people();
    let mut views = CommitteeViews::new(people.clone());
    let mut after = Seq::ZERO;
    loop {
        let page = store.read(committee, after, SCAN_PAGE).await?;
        let Some(last) = page.last() else { break };
        after = last.seq;
        for event in &page {
            if event.kind == Kind::Presence {
                board.observe(event);
            }
            if let Some(agent) = people.as_agent(&event.from) {
                authors.insert(agent.clone());
            } else if event.from == Address::Speaker
                && let Some(actor) = event
                    .meta
                    .get(crate::meta::ACTED_BY)
                    .and_then(|value| value.as_str())
                    .and_then(|name| name.parse::<SenatorName>().ok())
                && !people.is_person(&actor)
            {
                desk_actors.insert(actor);
            }
            views.observe(event);
        }
    }
    // An old office action may be the only evidence of the actor's name.
    // It establishes neither ownership nor a committee seat for chair selection.
    for actor in desk_actors {
        if let Err(e) = seats.seat_again(actor) {
            tracing::debug!("desk actor not seated again: {e}");
        }
    }
    Ok((board, authors, views))
}

impl Actor for CommitteeActor {
    type Msg = CommitteeMsg;
    type State = CommitteeState;
    type Arguments = CommitteeArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: CommitteeArgs,
    ) -> Result<CommitteeState, ActorProcessingErr> {
        let mut leases = Leases::new(args.leases);
        let (board, authors, views) =
            restore_views(args.store.as_ref(), &args.committee, &args.seats).await?;
        let head = views.chair.head();
        let seats = views.seats.clone();
        if head > Seq::ZERO {
            args.presence.set_listing(views.listing(&args.committee));
        }
        let active = board.agents();
        for agent in seats.unseated() {
            args.presence.set_unseated(&args.committee, agent, true);
        }
        for agent in &active {
            if seats.status(&agent.agent).is_some() {
                args.presence
                    .set_unseated(&args.committee, &agent.agent, false);
            }
        }
        let seat_logged =
            !active.is_empty() || authors.iter().any(|agent| !seats.is_unseated(agent));
        let (now, wall) = (Instant::now(), chrono::Utc::now());
        let stored = args.store.heartbeats(&args.committee).await?;
        let beats: BTreeMap<SenatorName, chrono::DateTime<chrono::Utc>> =
            stored.iter().map(|b| (b.agent.clone(), b.at)).collect();
        leases.restore(&board, &beats, now, wall);
        // An agent online but never written is restored from its last stored
        // heartbeat, and is as quiet as the clock says.
        for beat in &stored {
            if board.get(&beat.agent).is_none() && !seats.is_unseated(&beat.agent) {
                leases.restore_unlogged(&beat.agent, beat.heartbeat.cursor, beat.at, now, wall);
            }
        }
        // An expired lease or an unseat ends committee activity. The
        // Senate-wide name is still taken, even if its owner was lost.
        let seen = active
            .iter()
            .map(|p| p.agent.clone())
            .chain(seats.unseated().cloned())
            .chain(beats.keys().cloned())
            .chain(authors);
        for agent in seen {
            if let Err(e) = args.seats.seat_again(agent.clone()) {
                tracing::debug!(%agent, "not seated again: {e}");
            }
        }
        tracing::debug!(committee = %args.committee, %head, "committee writer started");
        if head != Seq::ZERO {
            args.maintenance.reconcile(&args.committee);
        }
        Ok(CommitteeState {
            joined: beats
                .into_keys()
                .chain(active.into_iter().map(|p| p.agent))
                .filter(|a| !seats.is_unseated(a))
                .collect(),
            args,
            fanned: head,
            behind: false,
            proxies: HashMap::new(),
            watchers: Vec::new(),
            leases,
            views,
            ticker: None,
            seat_logged,
        })
    }

    async fn post_start(
        &self,
        myself: ActorRef<Self::Msg>,
        state: &mut CommitteeState,
    ) -> Result<(), ActorProcessingErr> {
        // What the downtime made due is written now, not a tick later. A log
        // that takes no writes is no reason to stop: it can still be read, and
        // the next writer would find the same.
        let people = state.args.seats.snapshot();
        state.owed(|owed| owed.check(people));
        state.check_owners();
        let _ = state.record_ended().await;
        state.check_leases().await;
        state.sync_ticker(&myself);
        Ok(())
    }

    async fn post_stop(
        &self,
        _myself: ActorRef<Self::Msg>,
        state: &mut CommitteeState,
    ) -> Result<(), ActorProcessingErr> {
        if let Some(ticker) = state.ticker.take() {
            ticker.abort();
        }
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        message: CommitteeMsg,
        state: &mut CommitteeState,
    ) -> Result<(), ActorProcessingErr> {
        if state.behind
            && let Err(error) = state.catch_up(None).await
        {
            // Dropping the message tells its caller that nothing is known.
            // Answering would rest on views that miss an event.
            tracing::warn!(committee = %state.args.committee, %error, "the log cannot be read; a request is dropped");
            state.sync_ticker(&myself);
            return Ok(());
        }
        state.check_owners();
        let message = if let CommitteeMsg::Guarded(proof, denied, inner) = message {
            if let Err(reason) = proof.check(|| state.args.seats.snapshot()).await {
                // Signal before dropping the inner reply port.
                let _ = denied.send(reason);
                return Ok(());
            }
            *inner
        } else {
            message
        };
        match message {
            CommitteeMsg::Guarded(..) => unreachable!("only ask_writer wraps a command"),
            CommitteeMsg::Append(mut event, expected, proof, receipt, reply) => {
                // Serialized with all committee appends. A lost store reply can
                // leave the fan-out watermark behind the durable head.
                if let Some((expected, lease_until, _)) = &expected {
                    let check = match state.args.store.head(&state.args.committee).await {
                        Ok(_) if crate::storage::now() >= *lease_until => Err(LogError::Invalid(
                            "task lease expired while waiting for the writer".into(),
                        )),
                        Ok(head) if head != *expected => Err(LogError::Invalid(
                            "committee changed during decision validation".into(),
                        )),
                        Ok(_) if state.views.archive.archived().is_some() => {
                            Err(LogError::Invalid(state.archived_refusal()))
                        }
                        Ok(_) => Ok(()),
                        Err(error) => Err(error),
                    };
                    if let Err(error) = check {
                        reply_or_log(reply, Err(error));
                        return Ok(());
                    }
                }
                // The checks below are for new events: what has changed since
                // the first write of this one does not matter. Boxed: every
                // message would carry its size otherwise.
                let repeat = state.answer_repeat(&mut event, proof.as_deref(), receipt.as_deref());
                if let Some(answer) = Box::pin(repeat).await.transpose() {
                    reply_or_log(reply, answer);
                    return Ok(());
                }
                if let Some(senator) = event.from.as_senator()
                    && state.views.seats.is_unseated(senator)
                {
                    reply_or_log(
                        reply,
                        Err(LogError::Invalid(format!(
                            "{senator} must explicitly join {} before writing",
                            state.args.committee
                        ))),
                    );
                    return Ok(());
                }
                // An archived committee takes no new threads; its open ones
                // may still be answered and closed. The server's own events
                // (presence, the unarchive) pass.
                if state.views.archive.archived().is_some()
                    && event.thread.is_none()
                    && (event.from != crate::Address::Committee
                        // Relayed in from another Senate: not the server's own.
                        || event.meta.contains_key(crate::meta::ORIGIN))
                    && event.kind != Kind::Presence
                {
                    reply_or_log(reply, Err(LogError::Invalid(state.archived_refusal())));
                    return Ok(());
                }
                if event.from == crate::Address::Committee
                    && let Some(chair) = event.meta.get(crate::meta::CHAIR).and_then(|value| {
                        serde_json::from_value::<ChairPayload>(value.clone()).ok()
                    })
                {
                    let refused = if state.views.seats.is_unseated(&chair.senator) {
                        Err(LogError::Invalid(format!(
                            "{} must explicitly join {} before chairing",
                            chair.senator, state.args.committee
                        )))
                    } else if chair.basis.is_some() {
                        Err(LogError::Invalid(
                            "an appointment is recorded only when the chair is set".into(),
                        ))
                    } else {
                        state.check_successor(&chair.senator, false)
                    };
                    if let Err(error) = refused {
                        reply_or_log(reply, Err(error));
                        return Ok(());
                    }
                }
                if event.meta.contains_key(crate::meta::SECRETARY_APPOINTMENT)
                    || event.meta.contains_key(crate::meta::HANDOFF_ACCEPTED)
                {
                    let why = "the server records this only when it checks the appointment";
                    reply_or_log(reply, Err(LogError::Invalid(why.into())));
                    return Ok(());
                }
                // A bot-sourced answer is only ever the Speaker's record of
                // a reply to a call it made to that bot.
                if event.kind == Kind::Answer
                    && event.source.as_ref().is_some_and(|s| s.sender_is_bot)
                {
                    match state.is_solicited_bot_answer(&event).await {
                        Ok(true) => {}
                        Ok(false) => {
                            reply_or_log(
                                reply,
                                Err(LogError::Invalid(
                                    "unsolicited external bot answers are refused".into(),
                                )),
                            );
                            return Ok(());
                        }
                        Err(error) => {
                            reply_or_log(reply, Err(error));
                            return Ok(());
                        }
                    }
                }
                // A proposal's revision or vote is checked against the
                // thread as stored, here where no other write can come
                // between the check and the commit.
                if let Err(error) = state.check_proposal_thread(&event).await {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                // The host's own writes carry no receipt and are its own to judge.
                if receipt.is_some()
                    && let Err(error) = state.check_late_child(&event).await
                {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                // Check the durable task under this writer's serialization,
                // before the final asynchronous credential check. Never ask
                // our own mailbox for the thread.
                if let Some(binding) = &receipt
                    && let Err(error) = state.check_service_task(binding, &event).await
                {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                if let Some(proof) = &proof
                    && let Err(reason) = proof.check(|| state.args.seats.snapshot()).await
                {
                    reply_or_log(reply, Err(LogError::Invalid(reason.into())));
                    return Ok(());
                }
                // Never wait on a host verifier while holding the personal grant lock.
                // Serialize dismissal and revocation through durable admission.
                let _personal = if event.meta.contains_key(crate::meta::DELEGATION_PENDING)
                    || crate::engine::authority::issues_retired(&event)
                    || event.meta.contains_key(crate::meta::EXPECTED_APPOINTMENT)
                    || state.may_be_assignment(&event)
                    || state.may_be_handoff(&event)
                    || delivered_under(&event).is_some()
                {
                    Some(state.args.seats.personal_gate.clone().read_owned().await)
                } else {
                    None
                };
                if crate::engine::authority::issues_retired(&event) {
                    let retired = crate::engine::authority::RETIRED;
                    reply_or_log(reply, Err(LogError::Invalid(retired.into())));
                    return Ok(());
                }
                let usage = match state.allocate_delegation(&mut event).await {
                    Ok(usage) => usage,
                    Err(error) => {
                        reply_or_log(reply, Err(error));
                        return Ok(());
                    }
                };
                // A delegated envelope must originate in this writer's
                // allocation, never a copied or directly submitted root.
                if usage.is_none()
                    && matches!(
                        crate::ExecutionAuthPayload::of_new(&event).map(|a| a.mode),
                        Some(
                            crate::ExecutionAuthMode::Delegated { .. }
                                | crate::ExecutionAuthMode::Appointed { .. }
                        )
                    )
                {
                    reply_or_log(
                        reply,
                        Err(LogError::Invalid(crate::engine::delegation::LAPSED.into())),
                    );
                    return Ok(());
                }
                // Already stored direct decisions remain valid independently
                // of their lapsed budget. No duplicate issues a new grant.
                let budget = event.meta.contains_key(crate::meta::DELEGATION_BUDGET);
                if usage.is_none()
                    && (budget || crate::access::authority::is_stamped(&event.meta))
                    && let Err(error) = state.check_delegation(&event).await
                {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                // After every check of what the caller supplied: only this
                // writer stamps an assignment.
                if let Err(error) = state.stamp_assignment(&mut event).await {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                if let Err(error) = state.check_mandate(&event).await {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                if let Err(error) = state.stamp_handoff(&mut event).await {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                if proof
                    .as_ref()
                    .is_some_and(|p| !p.grants_current(&state.args.seats.snapshot(), &event))
                {
                    reply_or_log(
                        reply,
                        Err(LogError::Invalid(crate::engine::auth::GRANT_LAPSED.into())),
                    );
                    return Ok(());
                }
                // The writer owns chair, visibility and seat transitions. Check after
                // the last verifier await, before even reserving the receipt ID.
                if let Some(binding) = &receipt
                    && (binding.service_dispatch.is_some()
                        || binding.service_expiry.is_some()
                        || binding.service_task.is_some()
                        || binding.delegation.is_some()
                        || binding.revocation.is_some())
                    && !binding
                        .service_dispatch
                        .as_ref()
                        .is_some_and(|(service, target)| {
                            let roster = state.args.seats.snapshot();
                            binding.matches_event(&event)
                                && binding
                                    .window
                                    .as_ref()
                                    .is_none_or(|w| w.contains(chrono::Utc::now()))
                                && binding.delegation.as_ref().is_none_or(|link| {
                                    &link.chair == target
                                        && &link.worker != target
                                        && state.joined.contains(&link.worker)
                                        && !state.views.seats.is_unseated(&link.worker)
                                        && roster.kind_of(&link.worker) == crate::SenatorKind::Agent
                                        && roster.owner_of(&link.worker) == Some(service)
                                        && !crate::engine::authority::privileged(
                                            &roster,
                                            service,
                                            &link.worker,
                                        )
                                })
                                && state.joined.contains(target)
                                && !state.views.seats.is_unseated(target)
                                && service_route_current(
                                    &roster,
                                    &state.views.visibility,
                                    state.views.chair.chair().map(|(chair, _)| chair),
                                    service,
                                    target,
                                    &event,
                                    binding.service_expiry,
                                )
                        })
                {
                    reply_or_log(reply, Err(state.service_missing(binding)));
                    return Ok(());
                }
                // An asynchronous verifier can consume the remainder of a lease.
                if let Some((_, lease_until, _)) = &expected
                    && crate::storage::now() >= *lease_until
                {
                    reply_or_log(
                        reply,
                        Err(LogError::Invalid(
                            "task lease expired while waiting for the writer".into(),
                        )),
                    );
                    return Ok(());
                }
                // An event written as an agent is its seat too: the first
                // one needs no `presence` beside it.
                let by_agent = !state.seat_logged
                    && state
                        .args
                        .seats
                        .snapshot()
                        .people()
                        .as_agent(&event.from)
                        .is_some();
                let result = state.commit_scoped(*event, receipt.as_deref()).await;
                if let (Some((parent, usage)), Ok(child)) = (usage, &result)
                    && let Err(error) = state.record_usage(parent, usage, child).await
                {
                    reply_or_log(reply, Err(error));
                    return Ok(());
                }
                if by_agent && result.is_ok() {
                    state.seat_logged = true;
                }
                reply_or_log(reply, result);
            }
            CommitteeMsg::SetChair {
                senator,
                by,
                appoint,
                locale,
                reply,
            } => {
                let result = state.set_chair(senator, by, appoint, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::SetSecretary {
                change,
                locale,
                reply,
            } => {
                let result = state.set_secretary(change, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::ReadHandoff { root, reply } => {
                let _ = reply.send(state.read_handoff(root).await);
            }
            CommitteeMsg::ListHandoffs { since, reply } => {
                let listed = state.list_handoffs(None, since).await;
                let _ = reply.send(listed.map(|l| (l, state.views.handoffs.targets())));
            }
            CommitteeMsg::HandoffsFrom {
                source,
                since,
                mut copies,
                reply,
            } => {
                copies.retain(|id| state.views.handoffs.arrived(id));
                let listed = state.list_handoffs(Some(source), since).await;
                let _ = reply.send(listed.map(|l| (l, copies)));
            }
            CommitteeMsg::SentHandoffs { copies, reply } => {
                let handoffs = &mut state.views.handoffs;
                let sent = copies
                    .into_iter()
                    .filter_map(|(id, arrived)| handoffs.sent(&id, arrived).map(|s| (id, s)));
                let _ = reply.send(sent.collect());
            }
            CommitteeMsg::AcceptHandoff { root, chair, reply } => {
                let result = state.accept_handoff(root, chair).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::Attach {
                agent,
                conn,
                sender,
                reply,
            } => {
                if state.views.seats.is_unseated(&agent) {
                    reply_or_log(
                        reply,
                        Err(HubError::Rejected(format!(
                            "{agent} must explicitly join {} before connecting",
                            state.args.committee
                        ))),
                    );
                    return Ok(());
                }
                if state.views.archive.archived().is_some() {
                    reply_or_log(reply, Err(HubError::Rejected(state.archived_refusal())));
                    return Ok(());
                }
                let result = state
                    .attach(&myself, agent.clone(), conn, sender)
                    .await
                    .map_err(|e| HubError::Unavailable(e.to_string()));
                let attached = result.is_ok();
                reply_or_log(reply, result);
                if attached {
                    state.contact(&agent).await;
                    state.check_lease(&agent).await;
                }
            }
            CommitteeMsg::Watch {
                conn,
                person,
                sender,
                reply,
            } => {
                // On a quiet committee no event finds out which are closed.
                state.watchers.retain(|(_, _, open)| !open.is_closed());
                state.watchers.push((conn, person, sender));
                reply_or_log(reply, ());
            }
            CommitteeMsg::PresenceTick => {
                let _ = state.record_ended().await;
                state.check_leases().await;
            }
            CommitteeMsg::Heartbeat(heartbeat, reply) => {
                reply_or_log(reply, state.heartbeat(heartbeat).await);
            }
            CommitteeMsg::IsUnseated(senator, reply) => {
                let unseated_at = match state.views.seats.status(&senator) {
                    Some((seq, CommitteeSeatAction::Unseat)) => Some(seq),
                    _ => None,
                };
                reply_or_log(reply, unseated_at);
            }
            CommitteeMsg::RetiredSeats(reply) => {
                let mut seats: Vec<_> = state
                    .views
                    .seats
                    .unseated()
                    .filter_map(|senator| {
                        state
                            .views
                            .seats
                            .status(senator)
                            .map(|(seq, _)| (senator.clone(), seq))
                    })
                    .collect();
                seats.sort_by_key(|(_, seq)| std::cmp::Reverse(*seq));
                seats.truncate(12);
                reply_or_log(reply, seats);
            }
            CommitteeMsg::RecheckOwners(reply) => {
                reply_or_log(reply, state.record_ended().await);
            }
            CommitteeMsg::Delegation(seq, owner, reply) => {
                reply_or_log(reply, state.delegation(seq, &owner).await);
            }
            #[cfg(feature = "host")]
            CommitteeMsg::ReadEffect(seq, reply) => {
                reply_or_log(
                    reply,
                    state.args.store.get(&state.args.committee, seq).await,
                );
            }
            CommitteeMsg::Relays(reply) => reply_or_log(reply, state.views.relays.clone()),
            CommitteeMsg::IsArchived(reply) => {
                reply_or_log(reply, state.views.archive.archived());
            }
            CommitteeMsg::SetArchive {
                change,
                id,
                locale,
                reply,
            } => {
                let result = state.set_archive(change, id, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::Listing(reply) => {
                reply_or_log(reply, state.views.listing(&state.args.committee));
            }
            CommitteeMsg::SetVisibility {
                change,
                seen,
                id,
                locale,
                reply,
            } => {
                let result = state.set_visibility(change, seen, id, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::SeatPolicy(reply) => {
                reply_or_log(reply, state.seat_policy_snapshot());
            }
            CommitteeMsg::SetSeatPolicy {
                change,
                id,
                locale,
                reply,
            } => {
                let result = state.set_seat_policy(change, id, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::ExternalBotSeats(reply) => {
                reply_or_log(reply, state.views.bot_seats.clone());
            }
            CommitteeMsg::SetExternalBotSeat {
                change,
                id,
                locale,
                reply,
            } => {
                let result = state.set_external_bot_seat(change, id, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::SetSeat {
                change,
                request,
                locale,
                reply,
            } => {
                let result = state.set_seat(change, request, locale).await;
                reply_or_log(reply, result);
            }
            CommitteeMsg::Contact(agent, reply) => {
                // An archived committee seats nobody.
                if state.views.archive.archived().is_none() {
                    state.contact(&agent).await;
                }
                reply_or_log(reply, ());
            }
            CommitteeMsg::Presence(reply) => {
                reply_or_log(reply, (state.fanned, state.leases.view(state.fanned)));
            }
            CommitteeMsg::TakeOver { agent, reply } => {
                let result = match state
                    .leases
                    .take_over(&agent, chrono::Utc::now(), state.fanned)
                {
                    Ok(Some(payload)) => state.commit_presence(payload).await.map(Some),
                    Ok(None) => Ok(None),
                    Err(e) => Err(e),
                };
                reply_or_log(reply, result);
            }
            CommitteeMsg::Reassign {
                agent,
                new_owner,
                by,
                reply,
            } => {
                if state.views.seats.is_unseated(&agent)
                    || state.views.seats.is_unseated(&new_owner)
                {
                    reply_or_log(reply, Err("reassignment needs two seated agents".into()));
                    return Ok(());
                }
                let people = state.args.seats.snapshot().people();
                let result = match state.leases.reassign(
                    &people,
                    &agent,
                    &new_owner,
                    chrono::Utc::now(),
                    state.fanned,
                ) {
                    Ok(Some(payload)) => {
                        let event = reassign_event(state.args.committee.clone(), &payload, &by);
                        state.commit_presence_event(payload, event).await.map(Some)
                    }
                    Ok(None) => Ok(None),
                    Err(e) => Err(e),
                };
                reply_or_log(reply, result);
            }
        }
        state.sync_ticker(&myself);
        Ok(())
    }

    async fn handle_supervisor_evt(
        &self,
        _myself: ActorRef<Self::Msg>,
        event: SupervisionEvent,
        state: &mut CommitteeState,
    ) -> Result<(), ActorProcessingErr> {
        // A proxy that stops takes its connections with it; its clients
        // reconnect and a fresh proxy is spawned on their next attach. The
        // writer itself carries on.
        match event {
            SupervisionEvent::ActorFailed(cell, error) => {
                tracing::error!(committee = %state.args.committee, %error, "agent proxy failed");
                let id = cell.get_id();
                state.proxies.retain(|_, p| p.get_id() != id);
            }
            SupervisionEvent::ActorTerminated(cell, _, _) => {
                let id = cell.get_id();
                state.proxies.retain(|_, p| p.get_id() != id);
            }
            _ => {}
        }
        Ok(())
    }
}

fn reply_or_log<T: Send + 'static>(reply: RpcReplyPort<T>, value: T) {
    if reply.send(value).is_err() {
        tracing::debug!("caller went away before the reply");
    }
}

#[cfg(test)]
mod service_tests {
    use super::*;
    use crate::{Principal, PrincipalKind, Roster, SeatedAgent, SpeakerName};

    #[test]
    fn a_queued_service_request_is_bound_to_the_current_chair_and_local_office()
    -> Result<(), Box<dyn std::error::Error>> {
        let service = Name::new("ci")?;
        let chair: SenatorName = "lead".parse()?;
        let other: SenatorName = "other".parse()?;
        let mut roster = Roster::new(
            vec![Principal::of_kind(service.clone(), PrincipalKind::Service)],
            vec![SeatedAgent::new(chair.clone(), service.clone())],
        )?
        .with_speaker("senator::ci".parse::<SpeakerName>()?)?;
        let target = Address::senator(&chair);
        let mut request = NewEvent::new(
            "ios".parse()?,
            Kind::Request,
            Address::senior(&service),
            "review",
        )
        .to(target)
        .with_meta(crate::meta::ACTED_BY, serde_json::json!("ci"));
        let allowed = |roster: &Roster, current: &SenatorName, event: &NewEvent| {
            service_route_current(
                roster,
                &VisibilityFold::default(),
                Some(current),
                &service,
                &chair,
                event,
                None,
            )
        };
        assert!(allowed(&roster, &chair, &request));
        assert!(!allowed(&roster, &other, &request));
        request.to.push(Address::senator(&other));
        assert!(!allowed(&roster, &chair, &request));
        request.to.pop();
        let mut claim = request
            .clone()
            .with_meta("service_run", serde_json::json!({"chair":"lead"}));
        claim.kind = Kind::Note;
        let can_execute = |event: &NewEvent, expiry| {
            service_route_current(
                &roster,
                &VisibilityFold::default(),
                Some(&chair),
                &service,
                &chair,
                event,
                Some(expiry),
            )
        };
        let now = crate::storage::now();
        let later = now + chrono::Duration::hours(1);
        assert!(!can_execute(&claim, later));
        claim.to.clear();
        assert!(can_execute(&claim, later));
        assert!(!can_execute(&claim, now));
        assert!(!allowed(&roster, &chair, &claim));
        claim.meta.remove("service_run");
        assert!(!can_execute(&claim, later));
        roster.name_speaker(None)?;
        assert!(!allowed(&roster, &chair, &request));
        Ok(())
    }

    #[test]
    fn only_the_original_uncontested_service_task_can_be_claimed()
    -> Result<(), Box<dyn std::error::Error>> {
        let committee: CommitteeId = "ios".parse()?;
        let task = TaskRef {
            epoch: "fixture".into(),
            committee: committee.clone(),
            root: Seq(1),
            id: EventId::new(),
        };
        let policy = EventId::new();
        let note = NewEvent::new(
            committee,
            Kind::Note,
            Address::senior(&Name::new("ci")?),
            "review",
        )
        .with_meta(crate::meta::ACTED_BY, serde_json::json!("ci"));
        let root = note
            .clone()
            .with_id(task.id.clone())
            .with_meta(
                "service_task",
                serde_json::json!({"policy":policy,"slot":0,"chair":"lead"}),
            )
            .into_event(task.root, crate::storage::now());
        let mut claim = note.with_meta(
            "service_run",
            serde_json::json!({"policy":policy,"slot":0,"chair":"lead","task":task}),
        );
        let one = std::slice::from_ref(&root);
        assert!(task_open_for_claim(one, &task, &claim));
        let link = DelegationLink {
            parent: task.clone(),
            chair: "lead".parse()?,
            worker: "worker".parse()?,
        };
        let mut child =
            serde_json::json!({"policy":policy,"slot":1,"chair":"lead","delegation":link});
        assert!(parent_open(one, &link, &claim, &child));
        child["slot"] = serde_json::json!(0);
        assert!(!parent_open(one, &link, &claim, &child));
        child["slot"] = serde_json::json!(1);
        let mut nested = root.clone();
        nested.meta["service_task"]["delegation"] = serde_json::json!(link);
        assert!(!parent_open(
            std::slice::from_ref(&nested),
            &link,
            &claim,
            &child
        ));
        assert!(!task_open_for_claim(
            std::slice::from_ref(&nested),
            &task,
            &claim
        ));
        assert!(!parent_open(
            &[root.clone(), root.clone()],
            &link,
            &claim,
            &child
        ));
        child["policy"] = serde_json::json!(EventId::new());
        assert!(!parent_open(one, &link, &claim, &child));
        let mut changed = root.clone();
        changed.kind = Kind::Request;
        assert!(!task_open_for_claim(
            std::slice::from_ref(&changed),
            &task,
            &claim
        ));
        changed.thread = Some(task.root);
        changed.kind = Kind::Status;
        assert!(!task_open_for_claim(
            &[root.clone(), changed],
            &task,
            &claim
        ));
        claim.meta["service_run"]["slot"] = serde_json::json!(1);
        assert!(!task_open_for_claim(one, &task, &claim));
        Ok(())
    }
}
