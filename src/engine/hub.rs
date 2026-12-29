//! [`ServerHub`]: the server's `Admin`, over the actor tree and the store.
//!
//! Appends go to the committee's single writer; reads, queries, cursors and
//! mirrors go straight to the store, which needs no serialization for them
//! (and answers `Admin::thread`, `Admin::bindings` and `Admin::search` from
//! its indexes instead of the trait's scanning defaults). The HTTP layer uses
//! the same hub, plus the few agent-scoped operations below that are not on
//! the in-process `Admin` trait.
//!
//! `Admin::brief` keeps one [`BriefBuilder`] per committee and folds only the
//! events committed since its last call, so a brief costs a read of what is
//! new rather than a scan of the log. `Admin::tasks` and `Admin::latest_checkpoint`
//! are cached the same way.
//!
//! Presence (`Admin::presence`, `Admin::mark_taken_over`, `Admin::reassign`) is answered by the
//! committee's writer, which owns the leases; the brief's presence section is
//! replaced by that live view, so its `lag` is measured now.
//!
//! The epoch is read from the store once, at start: a log is not reset under
//! a running server, and every response can then carry it without a store
//! round trip.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use crate::DelegationPresence;
use crate::alias::{AliasMatch, AliasName, CommitteeAliases, QualifiedAlias};
#[cfg(feature = "host")]
use crate::api::ChildSeat;
use crate::api::{
    ChairInfo, ChildSenate, CommitteeSeatInfo, HandoffDirection, HandoffEntry, HandoffInfo,
    Heartbeat, PresencePage, Resolved, Secretaries,
};
use crate::hub::SCAN_PAGE;
use crate::storage::{CursorOwner, LogError, LogStore};
use crate::{
    Address, AgentPresence, Appended, Awaiting, Brief, BriefBuilder, CheckpointFacts,
    CheckpointRecord, Checkpoints, CommitteeId, CommitteeSeatChange, DocketItem, DocketPage,
    DutyFold, Event, EventId, HubError, Kind, Locale, Locator, MemoryHit, MirrorRef, Name,
    NewEvent, Office, Origin, PresenceState, Principal, Roster, RosterError, SeatFacts, SenatePath,
    SenatorName, Seq, SpeakerDocket, SpeakerSeat, StatusState, TaskBoard, TriagePayload,
    TriageVerdict, meta,
};
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use ractor::rpc::CallResult;
use ractor::{ActorRef, MessagingErr};
use tokio::sync::{broadcast, mpsc};

use crate::engine::actors::committee::{
    Appoint, CommitteeMsg, HandoffState, Stored, VisibilitySeen,
};
use crate::engine::actors::presence::{ConnId, Listing, Presence};
use crate::engine::actors::proxy::ProxyMsg;
use crate::engine::actors::supervisor::{Registry, SupervisorMsg};
use crate::engine::chairs::{ChairDocket, ChairView};
use crate::engine::registry;
use crate::engine::rules::check_may_change_state;
use crate::engine::seats::Seats;

mod actions;
#[cfg(feature = "host")]
mod closings;
mod conference;
mod follow_ups;
mod governance;
#[cfg(feature = "host")]
pub mod intelligent_work;
mod joint;
mod naming;
pub mod orders;
#[cfg(feature = "host")]
pub(crate) mod personal_api;
pub(crate) mod relay;
pub(crate) mod secretary;
mod secretary_scope;
#[cfg(feature = "host")]
mod secretary_work;
pub(super) mod server;

#[cfg(feature = "fixture")]
pub use actions::ActionSweep;
#[cfg(feature = "host")]
pub use conference::ConferenceError;
pub(super) use governance::GovernanceError;
#[cfg(feature = "host")]
pub use intelligent_work::NewIntelligentTask;
#[cfg(feature = "host")]
pub use secretary_work::SecretaryWorkError;

/// Capacity of the process-wide broadcast behind `Admin::subscribe`. A
/// receiver that falls further behind gets `Lagged` and recovers with
/// `Admin::read`.
pub const BROADCAST_CAPACITY: usize = 4096;

/// Events buffered per SSE connection before the connection is dropped (and
/// the client replays from its `Last-Event-ID`).
pub const STREAM_BUFFER: usize = 1024;

pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How many writers one listing asks at the same time.
const ASKED_AT_ONCE: usize = 256;

/// What the SQLite store says once it is closed, or its Senate gave it up. Its
/// errors carry only a text.
const STORE_STOPPED: [&str; 2] = ["SQLite engine stopped", "SQLite store closed"];

fn log_error(error: LogError) -> HubError {
    match error {
        LogError::Invalid(message) if STORE_STOPPED.contains(&message.as_str()) => {
            HubError::Unavailable(crate::engine::ops::STOPPED.into())
        }
        LogError::Invalid(message) => HubError::Rejected(message),
        other => HubError::Other(Box::new(other)),
    }
}

/// Finish a change of the registry, and of what is kept of it in memory, also
/// when its caller goes away. `change` owns the lock that orders such changes.
/// SQLite finishes a write it began, so without this an abandoned change could
/// be stored after a later one that was confirmed, and undo it.
///
/// A new task has none of the caller's task-locals: check its bearer before.
async fn finish<T: Send + 'static>(
    change: impl Future<Output = Result<T, LogError>> + Send + 'static,
) -> Result<T, HubError> {
    tokio::spawn(change)
        .await
        .map_err(|e| HubError::Other(Box::new(e)))?
        .map_err(log_error)
}

// A queued decision must keep child presence and secretary authority stable
// even if the requesting future times out or is cancelled before commit.
pub(crate) type DecisionGuard = Arc<tokio::sync::OwnedMutexGuard<()>>;
/// See [`ServerHub::seat_lock`].
pub(crate) type SeatGuard = tokio::sync::OwnedMutexGuard<()>;

type AliasGuard = tokio::sync::OwnedRwLockWriteGuard<CommitteeAliases>;

pub struct ServerHub {
    #[cfg(feature = "federation")]
    pub(crate) federation: crate::federation::Gate,
    pub(super) senate_id: crate::SenateId,
    store: Arc<dyn LogStore>,
    epoch: String,
    supervisor: ActorRef<SupervisorMsg>,
    registry: Arc<Registry>,
    events: broadcast::Sender<Event>,
    joins: broadcast::Sender<(CommitteeId, SenatorName)>,
    presence: Arc<Presence>,
    seats: Arc<Seats>,
    locale: Locale,
    seat_duty_policy: crate::SeatDutyPolicy,
    seat_policy: crate::engine::config::SeatPolicyConfig,
    owners: Vec<Name>,
    /// Who worked the desk first when the server started (the older
    /// single seat; [`ServerHub::office`] is the live view).
    speaker: Option<SpeakerSeat>,
    built_in: Option<SenatorName>,
    built_in_triages: AtomicBool,
    built_in_committee_triage: RwLock<HashMap<CommitteeId, bool>>,
    external_triagers: RwLock<BTreeSet<SenatorName>>,
    #[cfg(feature = "fixture")]
    notes: Vec<String>,
    children: RwLock<BTreeMap<Name, ChildSenate>>,
    aliases: Arc<tokio::sync::RwLock<CommitteeAliases>>,
    /// Orders changes of a mandate. A save keeps it until it is stored.
    pub(crate) joint_gate: Arc<tokio::sync::Mutex<()>>,
    open_joints: joint::JointCache,
    /// Serializes changes of which committees a secretary covers, and holds
    /// what their writers have not answered.
    scope_gate: Arc<tokio::sync::Mutex<secretary_scope::Unanswered>>,
    /// Orders changes of a room. A save keeps it until it is stored.
    #[cfg(feature = "host")]
    conference_gate: Arc<tokio::sync::Mutex<()>>,
    /// What stored ends still owe to committee logs.
    #[cfg(feature = "host")]
    closings: closings::Closings,
    follow_ups: follow_ups::FollowUps,
    conference_changes: tokio::sync::watch::Sender<()>,
    secretary_updates: Arc<tokio::sync::Mutex<()>>,
    secretary_gate: Arc<tokio::sync::Mutex<()>>,
    senate: Name,
    parent: RwLock<Option<SenatePath>>,
    next_conn: AtomicU64,
    briefs: Caches<BriefBuilder>,
    tasks: Caches<TaskBoard>,
    discussions: Caches<DiscussionBoard>,
    checkpoints: Caches<Checkpoints>,
    dockets: Caches<SpeakerDocket>,
    chairs: Caches<ChairView>,
    chair_dockets: Caches<ChairDocket>,
    duties: Caches<DutyFold>,
    governance: Caches<crate::GovernanceFold>,
    /// Serializes the governance endpoints (resolutions, agendas, order
    /// state changes), so a standing order's next revision is computed and
    /// written with nothing in between.
    pub(crate) governance_gate: Arc<tokio::sync::Mutex<()>>,
    /// See [`ServerHub::seat_lock`].
    seat_gates: Mutex<HashMap<CommitteeId, Arc<tokio::sync::Mutex<()>>>>,
    /// The standing-order engine, once it runs (`orders::OrderEngine::start`).
    order_engine: std::sync::Mutex<std::sync::Weak<orders::OrderEngine>>,
}

/// Something folded from a committee's log, in seq order, that ignores what it
/// already saw.
trait Fold: Send + 'static {
    fn fresh(committee: &CommitteeId, roster: &Roster) -> Self;
    fn head(&self) -> Seq;
    fn observe(&mut self, event: &Event);
    /// Whether what was folded still holds with the roster as it is now. A
    /// fold for which it does not is made again from the log.
    fn holds(&self, _: &Seats) -> bool {
        true
    }
}

impl Fold for BriefBuilder {
    fn fresh(committee: &CommitteeId, _: &Roster) -> Self {
        BriefBuilder::new(committee.clone())
    }
    fn head(&self) -> Seq {
        BriefBuilder::head(self)
    }
    fn observe(&mut self, event: &Event) {
        BriefBuilder::observe(self, event);
    }
}

impl Fold for TaskBoard {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        TaskBoard::new(roster.people())
    }
    fn head(&self) -> Seq {
        TaskBoard::head(self)
    }
    fn observe(&mut self, event: &Event) {
        TaskBoard::observe(self, event);
    }
}

struct DiscussionBoard(TaskBoard);

impl Fold for DiscussionBoard {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        Self(TaskBoard::with_discussions(roster.people()))
    }
    fn head(&self) -> Seq {
        self.0.head()
    }
    fn observe(&mut self, event: &Event) {
        self.0.observe(event);
    }
}

impl Fold for SpeakerDocket {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        SpeakerDocket::with_people(roster.people())
    }
    fn head(&self) -> Seq {
        SpeakerDocket::head(self)
    }
    fn observe(&mut self, event: &Event) {
        SpeakerDocket::observe(self, event);
    }
}

impl Fold for ChairView {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        ChairView::new(roster.people())
    }
    fn head(&self) -> Seq {
        ChairView::head(self)
    }
    fn observe(&mut self, event: &Event) {
        ChairView::observe(self, event);
    }
}

impl Fold for ChairDocket {
    fn fresh(_: &CommitteeId, roster: &Roster) -> Self {
        ChairDocket::new(roster.people())
    }
    fn head(&self) -> Seq {
        ChairDocket::head(self)
    }
    fn observe(&mut self, event: &Event) {
        ChairDocket::observe(self, event);
    }
}

impl Fold for DutyFold {
    fn fresh(_: &CommitteeId, _: &Roster) -> Self {
        DutyFold::new()
    }
    fn head(&self) -> Seq {
        DutyFold::head(self)
    }
    fn observe(&mut self, event: &Event) {
        DutyFold::observe(self, event);
    }
}

impl Fold for Checkpoints {
    fn fresh(_: &CommitteeId, _: &Roster) -> Self {
        Checkpoints::new()
    }
    fn head(&self) -> Seq {
        Checkpoints::head(self)
    }
    fn observe(&mut self, event: &Event) {
        Checkpoints::observe(self, event);
    }
}

impl Fold for crate::GovernanceFold {
    fn fresh(_: &CommitteeId, _: &Roster) -> Self {
        crate::GovernanceFold::new()
    }
    fn head(&self) -> Seq {
        crate::GovernanceFold::head(self)
    }
    fn observe(&mut self, event: &Event) {
        crate::GovernanceFold::observe(self, event);
    }
}

/// Each committee's fold. The async mutex around it is held while new events
/// are read and folded, so two concurrent readers of one committee fold each
/// event once.
type Caches<T> = Mutex<HashMap<CommitteeId, Arc<tokio::sync::Mutex<T>>>>;

/// Who reads, and from which committee when it is an agent's session.
#[derive(Clone, Copy)]
pub(crate) struct Viewer<'a> {
    pub person: &'a Name,
    pub caller: Option<&'a CommitteeId>,
}

/// Whose view of the Senate a name is read with. A private committee outside
/// it is as one that does not exist: it is neither found nor suggested, and
/// neither are its aliases and the agents seated only there.
#[derive(Clone, Copy)]
pub(crate) enum Sight<'a> {
    /// What this person may access.
    Of(Viewer<'a>),
    /// What a message on this committee may name: a private committee deals
    /// with no other one. A person who writes it themselves still sees the
    /// ones they may access, and is told that it cannot go there.
    On(&'a CommitteeId, Option<Viewer<'a>>),
}

/// Threads copied from a board, and which of them were delivered to which
/// thread of another committee, by their place in the page.
struct LinkedPage {
    page: crate::api::ThreadsPage,
    targets: BTreeMap<CommitteeId, Vec<(usize, Seq)>>,
}

impl LinkedPage {
    fn of(board: &TaskBoard, threads: Vec<&crate::ThreadSummary>) -> Self {
        let mut targets = BTreeMap::<_, Vec<_>>::new();
        for (i, thread) in threads.iter().enumerate() {
            if let Some((committee, root)) = board.delivered_target(thread.root) {
                targets
                    .entry(committee.clone())
                    .or_default()
                    .push((i, *root));
            }
        }
        Self {
            page: crate::api::ThreadsPage {
                threads: threads.into_iter().cloned().collect(),
                head: board.head(),
            },
            targets,
        }
    }
}

/// Whether a committee of this visibility lets `person` read it, from the
/// committee their session sits on.
fn admits(
    vis: &crate::api::CommitteeVisibilityInfo,
    person: &Name,
    caller: Option<&CommitteeId>,
) -> bool {
    !vis.private
        || (vis.members.contains(person) || vis.owner.as_ref() == Some(person))
            && caller.is_none_or(|caller| *caller == vis.committee)
}

/// A registered live stream: every event the committee commits after
/// registration arrives on `events`, in commit order. The channel closes when
/// the server drops the connection (slow client, writer restart, shutdown).
/// Dropping the stream detaches it.
pub struct LiveStream {
    pub events: mpsc::Receiver<Arc<Event>>,
    /// Absent for a stream that is only reading.
    _detach: Option<Detach>,
}

struct Detach {
    proxy: ActorRef<ProxyMsg>,
    conn: ConnId,
}

impl Drop for Detach {
    fn drop(&mut self) {
        if self.proxy.cast(ProxyMsg::Detach(self.conn)).is_err() {
            // The proxy already stopped, and its senders went with it.
            tracing::trace!(conn = self.conn, "stream detached after its proxy stopped");
        }
    }
}

impl ServerHub {
    /// Who worked the Speaker's desk first when the server started, as the
    /// older single seat (see [`Roster::speaker_seat`]); `None`: nobody
    /// did. [`ServerHub::office`] and [`ServerHub::desk_seat`] are live.
    pub fn speaker_seat(&self) -> Option<&SpeakerSeat> {
        self.speaker.as_ref()
    }

    /// Who works the Speaker's desk first now, as the older single seat.
    pub fn desk_seat(&self) -> Option<SpeakerSeat> {
        self.seats
            .snapshot()
            .speaker_seat(self.built_in.is_some())
            .ok()
            .flatten()
    }

    /// The Speaker's office now: who the Speaker is and who works its desk.
    pub fn office(&self) -> Option<Office> {
        self.seats.snapshot().office()
    }

    /// The Speaker's office, and every later change of it (the secretaries
    /// set, a Speaker seated): what every stream tells its client.
    pub fn office_changes(&self) -> tokio::sync::watch::Receiver<Option<Office>> {
        self.seats.office_changes()
    }

    /// The built-in session's name, when the daemon runs it.
    pub fn built_in(&self) -> Option<&SenatorName> {
        self.built_in.as_ref()
    }

    /// Record whether the built-in session currently has semantic triage
    /// enabled (`Duty::Triage`). Emits an office notification when changed.
    pub fn set_built_in_triage(&self, enabled: bool) {
        let prev = self.built_in_triages.swap(enabled, Ordering::AcqRel);
        if prev != enabled {
            self.seats.notify_office();
        }
    }

    /// Record a per-committee `<committee>.secretary.toml` `Duty::Triage`
    /// override for the built-in session. Emits an office notification when changed.
    pub fn set_built_in_committee_triage(&self, committee: &CommitteeId, enabled: bool) {
        let changed = {
            let mut map = self
                .built_in_committee_triage
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            map.insert(committee.clone(), enabled) != Some(enabled)
        };
        if changed {
            self.seats.notify_office();
        }
    }

    /// Declare or clear active semantic triage capability for an external
    /// desk secretary. Emits an office notification when changed.
    #[cfg(feature = "fixture")]
    pub fn set_external_triager(&self, senator: SenatorName, enabled: bool) {
        let changed = {
            let mut triagers = self
                .external_triagers
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if enabled {
                triagers.insert(senator)
            } else {
                triagers.remove(&senator)
            }
        };
        if changed {
            self.seats.notify_office();
        }
    }

    /// Whether semantic question triage is currently active on the Speaker's
    /// desk (for `committee` when named, else anywhere in the Senate), taking
    /// desk priority order, connection presence, and `Duty::Triage` into account.
    pub fn is_triaged(&self, committee: Option<&CommitteeId>) -> bool {
        let Some(office) = self.office() else {
            return false;
        };
        let external = self
            .external_triagers
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let connected = |worker: &SenatorName| match committee {
            Some(c) => self.presence.is_connected(c, worker),
            None => self.presence.any_connected(worker),
        };
        for worker in &office.desk {
            if Some(worker) == office.built_in.as_ref() {
                if let Some(c) = committee
                    && let Some(&override_val) = self
                        .built_in_committee_triage
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(c)
                {
                    return override_val;
                }
                return self.built_in_triages.load(Ordering::Acquire);
            }
            if external.contains(worker) {
                if connected(worker) {
                    return true;
                }
                continue;
            }
            if connected(worker) {
                return false;
            }
        }
        false
    }

    /// What this start assumed reading an older configuration, in the
    /// server's language: for whoever shows the Senate's status.
    #[cfg(feature = "fixture")]
    pub fn notes(&self) -> &[String] {
        &self.notes
    }

    /// The child Senates registered with this one.
    pub fn children(&self) -> Vec<ChildSenate> {
        self.children
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    /// One registered child Senate.
    pub fn child(&self, name: &Name) -> Option<ChildSenate> {
        self.children
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    /// Register (or register again) a child Senate, kept in the store.
    /// The caller has checked who may.
    #[cfg(feature = "host")]
    pub async fn register_child(&self, child: ChildSenate) -> Result<ChildSenate, HubError> {
        let _guard = self.secretary_gate.lock().await;
        registry::put_child(self.store.as_ref(), &child)
            .await
            .map_err(log_error)?;
        let mut children = self
            .children
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        // Registering again (a reconnect) keeps what it last declared.
        let child = match children.get(&child.name) {
            Some(known) if known.speaker == child.speaker => ChildSenate {
                seats: known.seats.clone(),
                last_seen: known.last_seen,
                ..child
            },
            _ => child,
        };
        children.insert(child.name.clone(), child.clone());
        tracing::info!(child = %child.name, speaker = %child.speaker, "child Senate registered");
        Ok(child)
    }

    /// The seats a registered child declares, replacing the last ones; the
    /// child is seen now. Kept in memory only: after a restart nothing is
    /// known of a child (it is neither online nor known to be offline,
    /// [`ChildSenate::is_offline`]) until it declares them again, on its
    /// next poll. `None`: no such child.
    #[cfg(feature = "host")]
    pub async fn set_child_seats(
        &self,
        name: &Name,
        mut seats: Vec<ChildSeat>,
    ) -> Option<ChildSenate> {
        let policies = self.child_policies(&seats).await;
        // Child presence isn't a log event. Order its publication with
        // Secretary validation and append, always before taking aliases.
        let guard = self.secretary_gate.lock().await;
        let aliases = self.aliases.read().await;
        let updated = {
            let mut children = self
                .children
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if !policies.is_empty() {
                naming::name_child_seats(
                    name,
                    &mut seats,
                    &children,
                    &policies,
                    &aliases,
                    &self.seats.snapshot(),
                );
            }
            let child = children.get_mut(name)?;
            child.seats = seats;
            child.last_seen = Some(chrono::Utc::now());
            child.clone()
        };
        drop(aliases);
        drop(guard);
        if let Ok(open) = self.committees().await {
            for committee in open {
                if let Err(error) = self.close_gone_seat_questions(&committee).await {
                    tracing::warn!(%committee, %error, "closing gone child-seat questions failed");
                }
            }
        }
        Some(updated)
    }

    /// Every secretary relation of this Senate.
    pub fn secretaries(&self) -> Secretaries {
        self.seats.snapshot().secretaries().clone()
    }

    /// Register `principal`'s secretaries (empty: none), kept in the
    /// store. The roster's rules apply ([`Roster::set_secretaries`]), and a
    /// secretary is an agent seated here or the built-in session. The
    /// caller has checked who may.
    pub async fn set_secretaries(
        &self,
        principal: SenatorName,
        secretaries: Vec<SenatorName>,
    ) -> Result<Secretaries, HubError> {
        let guard = self.secretary_updates.clone().lock_owned().await;
        self.write_secretaries(guard, principal, secretaries).await
    }

    pub(crate) async fn add_secretaries(
        &self,
        principal: SenatorName,
        additions: Vec<SenatorName>,
    ) -> Result<Secretaries, HubError> {
        let guard = self.secretary_updates.clone().lock_owned().await;
        let mut secretaries = self.seats.snapshot().secretaries_of(&principal).to_vec();
        for secretary in additions {
            if !secretaries.contains(&secretary) {
                secretaries.push(secretary);
            }
        }
        self.write_secretaries(guard, principal, secretaries).await
    }

    async fn write_secretaries(
        &self,
        guard: tokio::sync::OwnedMutexGuard<()>,
        principal: SenatorName,
        secretaries: Vec<SenatorName>,
    ) -> Result<Secretaries, HubError> {
        // Keep principal refresh from changing the principal or an agent
        // between validation, persistence and publication.
        let principals = self.aliases.clone().read_owned().await;
        let mut check = Roster::clone(&self.seats.snapshot());
        for secretary in &secretaries {
            if check.owner_of(secretary).is_none() && check.built_in() != Some(secretary) {
                return Err(HubError::Rejected(format!(
                    "{} is no agent seated in this Senate: a secretary is an agent of the Senate or the built-in session",
                    Address::senator(secretary)
                )));
            }
        }
        check
            .set_secretaries(principal.clone(), secretaries.clone())
            .map_err(|e| HubError::Rejected(e.to_string()))?;
        let (store, seats) = (self.store.clone(), self.seats.clone());
        finish(async move {
            let _guards = (guard, principals);
            registry::put_secretaries(store.as_ref(), &principal, &secretaries).await?;
            seats
                .update(|roster| roster.set_secretaries(principal, secretaries))
                .map_err(|e| LogError::Invalid(e.to_string()))
        })
        .await?;
        Ok(self.secretaries())
    }

    /// Replace the alias table. Returns the lock, still held.
    async fn put_aliases(
        &self,
        mut aliases: AliasGuard,
        next: CommitteeAliases,
    ) -> Result<AliasGuard, HubError> {
        let store = self.store.clone();
        finish(async move {
            registry::put_aliases(store.as_ref(), &next).await?;
            *aliases = next;
            Ok(aliases)
        })
        .await
    }

    pub(crate) async fn aliases(&self) -> CommitteeAliases {
        self.aliases.read().await.clone()
    }

    /// The agent `name` stands for, written on `committee`: the rule for
    /// callers that cannot ask a person ([`AliasMatch::non_interactive`]). A
    /// name that is no alias stands for itself; an alias several agents have,
    /// none of them on `committee`, is refused with the qualified candidates.
    pub(crate) async fn primary_name(
        &self,
        name: &SenatorName,
        committee: &CommitteeId,
    ) -> Result<SenatorName, HubError> {
        let written = AliasName::bare(name.clone());
        self.alias_match(&written, Some(committee), Sight::On(committee, None))
            .await?
            .non_interactive(name)
            .map_err(|e| HubError::Rejected(e.to_string()))
    }

    /// The same for a name `person` gives outside any committee.
    pub(crate) async fn primary_name_for(
        &self,
        name: &SenatorName,
        person: &Name,
    ) -> Result<SenatorName, HubError> {
        let viewer = Viewer {
            person,
            caller: None,
        };
        self.alias_match(&AliasName::bare(name.clone()), None, Sight::Of(viewer))
            .await?
            .non_interactive(name)
            .map_err(|e| HubError::Rejected(e.to_string()))
    }

    async fn sees(&self, sight: Sight<'_>, committee: &CommitteeId) -> Result<bool, HubError> {
        match sight {
            Sight::Of(Viewer { person, caller }) => self.may_see(person, committee, caller).await,
            Sight::On(here, writer) => {
                if here == committee || !self.known_listing(committee).await?.visibility.private {
                    return Ok(true);
                }
                let Some(Viewer { person, caller }) = writer else {
                    return Ok(false);
                };
                self.may_see(person, committee, caller).await
            }
        }
    }

    /// [`CommitteeAliases::resolve`] among the aliases in `sight`. One the
    /// writer's own committee has is that one, whoever has it elsewhere.
    async fn alias_match(
        &self,
        name: &AliasName,
        writer: Option<&CommitteeId>,
        sight: Sight<'_>,
    ) -> Result<AliasMatch, HubError> {
        let mut found = self.aliases.read().await.matches(&name.alias);
        if let Some(decides) = name.committee.as_ref().or(writer)
            && let Some(at) = found.iter().position(|q| q.committee == *decides)
        {
            let own = found.swap_remove(at);
            if self.sees(sight, decides).await? {
                return Ok(AliasMatch::One(own.primary));
            }
        }
        if name.committee.is_some() {
            return Ok(AliasMatch::NotAlias);
        }
        let mut seen = CommitteeAliases::new();
        for q in found {
            if self.sees(sight, &q.committee).await? {
                seen.set(&q.committee, q.alias, q.primary)
                    .map_err(|e| HubError::Rejected(e.to_string()))?;
            }
        }
        Ok(seen.resolve(name, writer))
    }

    /// The committees `agent` sits in (`Admin::committee_agents`: seen
    /// there and not unseated).
    pub(crate) async fn committees_of(
        &self,
        agent: &SenatorName,
    ) -> Result<Vec<CommitteeId>, HubError> {
        let mut sits = Vec::new();
        for committee in self.committees().await? {
            if self.committee_agents(&committee).await?.contains(agent) {
                sits.push(committee);
            }
        }
        Ok(sits)
    }

    /// The committee an older bridge, which names none, sets an alias of
    /// `primary` on: the only one it sits in that `person` may access. An
    /// agent that sits in several (or none) is told to upgrade.
    pub(crate) async fn only_committee_of(
        &self,
        primary: &SenatorName,
        person: &Name,
    ) -> Result<CommitteeId, HubError> {
        let mut sits = Vec::new();
        for committee in self.committees_of(primary).await? {
            if self.can_access_committee(person, &committee, None).await? {
                sits.push(committee);
            }
        }
        match sits.as_slice() {
            [only] => Ok(only.clone()),
            _ => Err(HubError::Rejected(format!(
                "aliases are now per committee and {primary} does not sit in exactly \
                 one; upgrade this bridge so it names the committee"
            ))),
        }
    }

    /// Give `primary` the alias `request.alias` on `committee`, which
    /// `person` must be able to access. `runs_it`:
    /// `person` may act as `primary`, and is recorded as its owner; without
    /// it the caller acts for the Speaker's office (checked by the caller),
    /// and the agent keeps its owner.
    pub(crate) async fn set_alias(
        &self,
        person: &Name,
        primary: &SenatorName,
        committee: CommitteeId,
        request: crate::api::SetAlias,
        runs_it: bool,
    ) -> Result<QualifiedAlias, HubError> {
        let _seats = self.seat_lock(&committee).await;
        let aliases = self.aliases.clone().write_owned().await;
        let roster = self.seats.snapshot();
        if (runs_it && roster.may_act_as(person, primary).is_err())
            || (!runs_it && !roster.is_agent(primary))
            || roster.built_in() == Some(primary)
            || roster.is_person(primary)
            || !primary.is_session_name()
        {
            return Err(HubError::Rejected(format!(
                "{person} cannot set an alias for {primary}"
            )));
        }
        // The caller asked before the two locks. That can be long ago.
        if !self.can_access_committee(person, &committee, None).await? {
            return Err(HubError::NotFound(format!("unknown committee {committee}")));
        }
        // Serialize this fence check with cleanup of an unacknowledged unseat.
        if self.is_explicitly_unseated(&committee, primary).await? {
            return Err(HubError::Rejected(format!(
                "{primary} must explicitly join {committee} before taking an alias"
            )));
        }
        let alias = request.alias;
        let qualified = |alias: &SenatorName| QualifiedAlias {
            committee: committee.clone(),
            alias: alias.clone(),
            primary: primary.clone(),
        };
        if let Some(current) = aliases.alias_of(&committee, primary)
            && (request.initial || current == &alias)
        {
            return Ok(qualified(current));
        }
        if roster.knows(&alias) || alias.is_session_name() {
            return Err(HubError::Rejected(format!(
                "senator name {alias} is already in use or reserved"
            )));
        }
        // An agent shown as `魏德宏` would pass for the person: no alias is
        // any principal's handle or any name people call them, ignoring
        // case and surrounding space.
        if roster.resolve(alias.as_str()).is_some() {
            return Err(HubError::Rejected(format!(
                "{alias} is what a person in this Senate is called; choose another alias"
            )));
        }
        let bots = self.external_bot_seats(&committee).await?;
        if bots.by_alias(alias.as_str(), chrono::Utc::now()).is_some() {
            return Err(HubError::Rejected(format!(
                "alias `{alias}` already names an external bot on `{committee}`"
            )));
        }
        let mut next = aliases.clone();
        next.set(&committee, alias.clone(), primary.clone())
            .map_err(|e| HubError::Rejected(e.to_string()))?;
        // The server must keep the owner before publishing a durable alias.
        if runs_it {
            registry::put_seat(self.store.as_ref(), primary, person)
                .await
                .map_err(log_error)?;
            self.seats
                .act_as(person, primary)
                .map_err(|error| HubError::Rejected(error.to_string()))?;
        }
        self.put_aliases(aliases, next).await?;
        Ok(qualified(&alias))
    }

    /// Remove `alias` while it stands for `primary`: on `committee`, or on
    /// every committee when none is named (an older bridge rolling back a
    /// failed launch). Conditional: a newer alias, or one now standing for
    /// another agent, is left alone, so a retry cannot remove it. Allowed
    /// to the principal that runs the agent and to the Speaker's office
    /// (`acted_by` naming who in it acts; a person in it may name itself).
    pub(crate) async fn remove_alias(
        &self,
        person: &Name,
        primary: &SenatorName,
        alias: &SenatorName,
        committee: Option<&CommitteeId>,
        acted_by: Option<&SenatorName>,
    ) -> Result<(), HubError> {
        let aliases = self.aliases.clone().write_owned().await;
        let found: Vec<QualifiedAlias> = aliases
            .matches(alias)
            .into_iter()
            .filter(|q| &q.primary == primary && committee.is_none_or(|c| *c == q.committee))
            .collect();
        if found.is_empty() {
            return Ok(());
        }
        if !self.may_remove_alias(person, primary, acted_by) {
            return Err(HubError::Rejected(format!(
                "{person} cannot remove an alias for {primary}"
            )));
        }
        let mut next = aliases.clone();
        for q in &found {
            next.remove(&q.committee, &q.alias);
        }
        self.put_aliases(aliases, next).await?;
        Ok(())
    }

    /// Release aliases only while this exact unseat is still current.
    async fn remove_all_aliases_on_committee(
        &self,
        committee: &CommitteeId,
        primary: &SenatorName,
        unseat_id: &EventId,
    ) -> Result<Vec<SenatorName>, HubError> {
        let aliases = self.aliases.clone().write_owned().await;
        let to_remove: Vec<SenatorName> = aliases
            .iter()
            .filter(|q| &q.committee == committee && &q.primary == primary)
            .map(|q| q.alias)
            .collect();
        if to_remove.is_empty() {
            return Ok(Vec::new());
        }
        // A join and a later unseat with keep_alias can leave the seat
        // retired again. Check the current event under the alias write lock
        // so a binding from the next join cannot slip in before removal.
        let Some(seq) = self.unseated_at(committee, primary).await? else {
            return Ok(Vec::new());
        };
        if self
            .get(committee, seq)
            .await?
            .is_none_or(|event| event.id != *unseat_id)
        {
            return Ok(Vec::new());
        }
        let mut next = aliases.clone();
        for alias in &to_remove {
            next.remove(committee, alias);
        }
        self.put_aliases(aliases, next).await?;
        Ok(to_remove)
    }

    /// Look up one event in `committee`'s log by its client operation `id`.
    pub(crate) async fn get_by_id(
        &self,
        committee: &CommitteeId,
        id: &EventId,
    ) -> Result<Option<Event>, HubError> {
        self.store.get_by_id(committee, id).await.map_err(log_error)
    }

    /// Whether `person` may remove `primary`'s aliases: it runs the agent,
    /// or acts for the Speaker's office (`acted_by`, or itself).
    pub(crate) fn may_remove_alias(
        &self,
        person: &Name,
        primary: &SenatorName,
        acted_by: Option<&SenatorName>,
    ) -> bool {
        let roster = self.seats.snapshot();
        let office = |by: &SenatorName| crate::engine::authority::office(&roster, person, by);
        roster.may_act_as(person, primary).is_ok()
            || acted_by.is_some_and(office)
            || SenatorName::try_from(person.clone()).is_ok_and(|me| office(&me))
    }

    /// Carry the Senate-wide aliases of before over to the committees each
    /// agent sits in, once the writers have seated the agents their logs
    /// have seen. The per-committee table is written before the old map is
    /// dropped, so an interrupted migration runs again at the next start.
    /// An alias whose agent sits nowhere, is no agent of this Senate any
    /// more, or would take a name already used on a committee, is dropped
    /// and named in the log.
    pub(crate) async fn migrate_global_aliases(&self) -> Result<(), HubError> {
        let Some(global) = registry::global_aliases(self.store.as_ref())
            .await
            .map_err(log_error)?
        else {
            return Ok(());
        };
        let roster = self.seats.snapshot();
        let mut sits = BTreeMap::new();
        for primary in global.values() {
            let committees = if roster.is_agent(primary) {
                self.committees_of(primary).await?
            } else {
                Vec::new()
            };
            sits.insert(primary.clone(), committees);
        }
        let (moved, mut dropped) = CommitteeAliases::from_global(&global, |primary| {
            sits.get(primary).cloned().unwrap_or_default()
        });
        let mut aliases = self.aliases.write().await;
        let mut next = aliases.clone();
        for q in moved.iter() {
            if roster.knows(&q.alias)
                || next
                    .set(&q.committee, q.alias.clone(), q.primary.clone())
                    .is_err()
            {
                dropped.push((q.alias, q.primary));
            }
        }
        registry::put_aliases(self.store.as_ref(), &next)
            .await
            .map_err(log_error)?;
        registry::drop_global_aliases(self.store.as_ref())
            .await
            .map_err(log_error)?;
        let kept: Vec<String> = next
            .iter()
            .map(|q| format!("{q} -> {}", q.primary))
            .collect();
        let dropped: Vec<String> = dropped
            .iter()
            .map(|(alias, primary)| format!("{alias} -> {primary}"))
            .collect();
        if dropped.is_empty() {
            tracing::info!(?kept, "senator aliases moved to their committees");
        } else {
            tracing::warn!(
                ?kept,
                ?dropped,
                "senator aliases moved to their committees; some dropped"
            );
        }
        *aliases = next;
        Ok(())
    }

    /// Each seat's duty on `committee` now, from its log
    /// ([`crate::duty`]): the latest one set per senator.
    pub async fn duties(
        &self,
        committee: &CommitteeId,
    ) -> Result<BTreeMap<SenatorName, String>, HubError> {
        Ok(self.folded(&self.duties, committee).await?.duties())
    }

    /// The committee's chair, and how it was found ([`crate::chair`];
    /// an agent's first event of its own counts as its seat, see
    /// `ChairView`).
    pub async fn chair(&self, committee: &CommitteeId) -> Result<ChairInfo, HubError> {
        let cached = self.folded(&self.chairs, committee).await?;
        let found = cached.chair();
        Ok(ChairInfo {
            committee: committee.clone(),
            chair: found.map(|(s, _)| s.clone()),
            source: found.map(|(_, how)| how),
            appointments: cached.appointments().to_vec(),
            secretaries: cached.secretaries().appointments().to_vec(),
        })
    }

    /// Who chaired `committee` when.
    pub(crate) async fn chairs(
        &self,
        committee: &CommitteeId,
    ) -> Result<crate::ChairFold, HubError> {
        Ok(self.folded(&self.chairs, committee).await?.fold().clone())
    }

    pub fn appointed_authority(&self) -> bool {
        self.seats.appointed_authority()
    }

    /// Switch appointed authority on or off for the whole Senate. Off takes
    /// effect before it is stored and on only after, so a failure either way
    /// leaves it off in this process. The command chain rests on it: it ends
    /// with it, and does not come back by itself.
    pub async fn set_appointed_authority(&self, on: bool) -> Result<(), HubError> {
        let gate = self.seats.authority_gate.clone().write_owned().await;
        let (store, seats) = (self.store.clone(), self.seats.clone());
        let chain = on && seats.command_chain();
        finish(async move {
            let _gate = gate;
            seats.set_appointed_authority(false);
            if !chain {
                seats.set_command_chain(false);
                registry::put_command_chain(store.as_ref(), false).await?;
            }
            registry::put_appointed_authority(store.as_ref(), on).await?;
            seats.set_appointed_authority(on);
            Ok(())
        })
        .await
    }

    pub fn command_chain(&self) -> bool {
        self.seats.command_chain()
    }

    /// Whether an agent may write to whoever chairs `committee` only by way of
    /// the Speaker: the command chain is on, and that is a person.
    pub(crate) async fn is_chaired_from_above(
        &self,
        committee: &CommitteeId,
    ) -> Result<bool, HubError> {
        if !self.command_chain() {
            return Ok(false);
        }
        let (chair, roster) = (self.chair(committee).await?.chair, self.roster_now());
        Ok(chair.is_some_and(|chair| roster.kind_of(&chair).is_human_person()))
    }

    /// Switch the command chain on or off, in the same order.
    pub async fn set_command_chain(&self, on: bool) -> Result<(), HubError> {
        let gate = self.seats.authority_gate.clone().write_owned().await;
        if on && !self.seats.appointed_authority() {
            return Err(HubError::Rejected(
                "the command chain rests on appointed chairs: switch appointed authority on first"
                    .into(),
            ));
        }
        let (store, seats) = (self.store.clone(), self.seats.clone());
        finish(async move {
            let _gate = gate;
            seats.set_command_chain(false);
            registry::put_command_chain(store.as_ref(), on).await?;
            seats.set_command_chain(on);
            Ok(())
        })
        .await
    }

    pub(crate) fn in_person_actions(&self) -> BTreeSet<Name> {
        self.seats.in_person_actions().clone()
    }

    /// Whether a person approves `action` in person only.
    pub(crate) fn needs_in_person(&self, action: &Name) -> bool {
        self.seats.in_person_actions().contains(action)
    }

    /// Replace the list of actions that a person approves in person only. No
    /// vote that was let through by the former list is written after this.
    pub(crate) async fn set_in_person_actions(
        &self,
        actions: BTreeSet<Name>,
    ) -> Result<(), HubError> {
        if let Some(action) = actions.iter().find(|action| !action.is_slug()) {
            return Err(HubError::Rejected(format!(
                "action {:?} must be a slug: [a-z0-9-]+",
                action.as_str()
            )));
        }
        let gate = self.governance_gate.clone().lock_owned().await;
        let (store, seats) = (self.store.clone(), self.seats.clone());
        finish(async move {
            let _gate = gate;
            registry::put_in_person_actions(store.as_ref(), &actions).await?;
            seats.set_in_person_actions(actions);
            Ok(())
        })
        .await
    }

    pub(crate) async fn handoff_state(
        &self,
        committee: &CommitteeId,
        root: Seq,
    ) -> Result<Option<HandoffState>, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::ReadHandoff { root, reply })
            .await?
            .map_err(log_error)
    }

    /// The requests handed to and from `committee` that wait or were settled
    /// after `since`. What became of one it sent is in the receiving log.
    pub(crate) async fn handoffs(
        &self,
        committee: &CommitteeId,
        since: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<HandoffEntry>, HubError> {
        let (received, targets) = self
            .ask_writer(committee, |reply| CommitteeMsg::ListHandoffs {
                since,
                reply,
            })
            .await?
            .map_err(log_error)?;
        let info = |handoff, chair: SenatorName, state: Option<HandoffState>| HandoffInfo {
            handoff,
            chair,
            delivered: state.is_some(),
            accepted: state.as_ref().and_then(|s| s.accepted),
            lapsed: state.and_then(|s| s.lapsed),
        };
        let mut entries: Vec<_> = received
            .into_iter()
            .map(|r| HandoffEntry {
                root: r.root,
                direction: HandoffDirection::Received,
                peer: r.handoff.source.as_ref().map(|s| s.committee.clone()),
                from: r.from,
                title: r.title,
                info: info(r.handoff, r.state.chair.clone(), Some(r.state)),
                settled: r.settled,
            })
            .collect();
        // Every copy to look up, whether it arrived, and how it stands.
        let mut copies = Vec::new();
        let mut states = BTreeMap::new();
        for (target, missing) in targets {
            let (listed, arrived) = self
                .ask_writer(&target, |reply| CommitteeMsg::HandoffsFrom {
                    source: committee.clone(),
                    since,
                    copies: missing.clone(),
                    reply,
                })
                .await?
                .map_err(log_error)?;
            copies.extend(missing.into_iter().map(|id| {
                let arrived = arrived.contains(&id);
                (id, arrived)
            }));
            for one in listed {
                copies.push((one.id.clone(), true));
                states.insert(one.id, (one.state, one.settled));
            }
        }
        let sent: BTreeMap<_, _> = self
            .ask_writer(committee, |reply| CommitteeMsg::SentHandoffs {
                copies: copies.clone(),
                reply,
            })
            .await?;
        let arrived: BTreeSet<_> = copies
            .into_iter()
            .filter(|(_, a)| *a)
            .map(|(id, _)| id)
            .collect();
        for (id, sent) in sent {
            let state = states.remove(&id);
            // It arrived, and was settled before `since`.
            if state.is_none() && arrived.contains(&id) {
                continue;
            }
            let (state, settled) = state.map_or((None, None), |(s, at)| (Some(s), at));
            entries.push(HandoffEntry {
                root: sent.root,
                direction: HandoffDirection::Sent,
                peer: Some(sent.to),
                from: sent.from,
                title: sent.title,
                info: info(sent.handoff, sent.chair, state),
                settled,
            });
        }
        entries.sort_by_key(|entry| entry.root);
        Ok(entries)
    }

    /// The committee's chair accepts a request handed to it.
    pub(crate) async fn accept_handoff(
        &self,
        committee: &CommitteeId,
        root: Seq,
        chair: SenatorName,
    ) -> Result<Appended, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::AcceptHandoff {
            root,
            chair: chair.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// Make `senator` the committee's chair. The writer records and addresses
    /// the handover in one note carrying [`meta::CHAIR`]. The caller has
    /// checked who may set the chair.
    pub async fn set_chair(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
    ) -> Result<ChairInfo, HubError> {
        self.set_chair_as(committee, senator, Address::Committee)
            .await
    }

    pub(crate) async fn set_chair_as(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
        by: Address,
    ) -> Result<ChairInfo, HubError> {
        self.write_chair(committee, senator, by, None).await?;
        self.chair(committee).await
    }

    /// Appoint `senator` as the host of a Speaker that is a service.
    pub(crate) async fn appoint_chair_for_service(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
    ) -> Result<crate::api::AppointedChair, HubError> {
        let roster = self.roster_now();
        let service = roster.named_speaker().filter(|speaker| {
            let kind = roster.kind_of(speaker);
            kind.is_principal() && !kind.is_human_person()
        });
        let Some(service) = service else {
            return Err(HubError::Rejected(
                "the host appoints a chair only for a Speaker that is a service".into(),
            ));
        };
        let senator = self.primary_name(&senator, committee).await?;
        let chair = self.chair(committee).await?;
        if let Some(appointment) = chair.appointment().filter(|a| a.chair == senator) {
            return Ok(crate::api::AppointedChair {
                appointment: appointment.clone(),
                chair,
            });
        }
        let appoint = Appoint {
            id: EventId::new(),
            expected: Some(chair.state()),
            unverified: false,
        };
        self.appoint_chair(committee, senator, Address::senator(service), appoint)
            .await
    }

    pub(crate) async fn appoint_chair(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
        by: Address,
        appoint: Appoint,
    ) -> Result<crate::api::AppointedChair, HubError> {
        let seq = self
            .write_chair(committee, senator, by, Some(appoint))
            .await?;
        let chair = self.chair(committee).await?;
        // The one in force right after that event, made by it or kept.
        let appointment = chair
            .appointments
            .iter()
            .find(|a| a.since <= seq && a.ended.is_none_or(|end| end > seq))
            .cloned()
            .ok_or_else(|| HubError::Unavailable("the appointment is not readable yet".into()))?;
        Ok(crate::api::AppointedChair { appointment, chair })
    }

    async fn write_chair(
        &self,
        committee: &CommitteeId,
        senator: SenatorName,
        by: Address,
        appoint: Option<Appoint>,
    ) -> Result<Seq, HubError> {
        let senator = self.primary_name(&senator, committee).await?;
        if !self.seats.snapshot().knows(&senator) {
            return Err(HubError::Rejected(format!(
                "{} is not a senator of this Senate",
                Address::senator(&senator)
            )));
        }
        self.ask_writer(committee, |reply| CommitteeMsg::SetChair {
            senator: senator.clone(),
            by: by.clone(),
            appoint: appoint.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// This Senate's name.
    pub fn senate_name(&self) -> &Name {
        &self.senate
    }

    /// The path of the Senate above, when known: configured, or learned
    /// since ([`ServerHub::set_parent`]).
    pub fn parent(&self) -> Option<SenatePath> {
        self.parent
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Learn the path of the Senate above, for a Senate that started with
    /// no parent because the one above did not answer then. Ignored when
    /// one is known already (a parent is changed by configuration and a
    /// restart, not by what answers). Returns whether it was learned now.
    pub fn set_parent(&self, parent: SenatePath) -> bool {
        let mut known = self.parent.write().unwrap_or_else(PoisonError::into_inner);
        if known.is_some() {
            return false;
        }
        *known = Some(parent);
        true
    }

    /// This Senate's path from the root: the parent's, then its own name.
    /// A Senate configured with no parent is a root.
    pub fn senate_path(&self) -> SenatePath {
        match self.parent() {
            Some(parent) => parent
                .clone()
                .absolute()
                .child(self.senate.clone())
                .unwrap_or_else(|_| parent.clone().absolute()),
            None => SenatePath::top(self.senate.clone())
                .unwrap_or_else(|_| unreachable!("a configured Senate name is checked")),
        }
    }

    /// Whether the qualified name `name` is in this Senate, written from
    /// `committee` (the writer's own, which a name without one is on).
    /// This Senate answers for itself alone; [`Resolved::Elsewhere`] tells
    /// the caller to ask the Senate above.
    ///
    /// - A Senate path names this Senate when it is this Senate's path or
    ///   ends with it (`north-desk` names `acme/north-desk`); any other is
    ///   elsewhere.
    /// - With no Senate path, a committee that is not here is elsewhere
    ///   (nearest first: the writer's Senate, then the one above). With a
    ///   Senate path naming this one, it must be here.
    /// - A senator named on a committee here must be a person of this
    ///   Senate or an agent seated in it.
    /// - A default-secretary address resolved from a committee keeps that
    ///   committee as its origin.
    /// - What is out of `sight` is answered as if it did not exist.
    pub(crate) async fn resolve(
        &self,
        name: &Locator,
        committee: Option<&CommitteeId>,
        sight: Sight<'_>,
    ) -> Result<Resolved, HubError> {
        let path = self.senate_path();
        let named_here = match name.senate() {
            None => false,
            Some(senate) if path.ends_with(senate) => true,
            Some(_) => return Ok(Resolved::Elsewhere),
        };
        let Some(target) = name.committee().or(committee).cloned() else {
            return Ok(Resolved::Unknown {
                reason: format!("{name} names no committee, and none is where it is written"),
            });
        };
        if let Some(origin) = committee
            && let Some(address) = self.resolve_secretary_summon(name, origin, sight).await?
        {
            return Ok(Resolved::Here {
                locator: Locator::at(path, origin.clone(), address.clone()),
                committee: origin.clone(),
                address,
            });
        }
        // A committee exists here once it has an event, or a seat: an agent
        // connected to it before anything was said.
        let seen = self.sees(sight, &target).await?;
        let logged =
            seen && !crate::is_conference_stream(&target) && self.committee_exists(&target).await?;
        if logged && self.is_archived(&target).await? {
            return Ok(Resolved::Unknown {
                reason: format!(
                    "the committee {target} in {path} is archived and takes no new threads \
                     (its Speaker can unarchive it)"
                ),
            });
        }
        let exists = Some(&target) == committee
            || logged
            || (seen && !self.presence.agents_on(&target).is_empty());
        if !exists {
            return Ok(if named_here {
                // Only this answer names other committees.
                let mut open = Vec::new();
                for known in self.committees_by_archive().await?.0 {
                    if self.sees(sight, &known).await? {
                        open.push(known);
                    }
                }
                Resolved::Unknown {
                    reason: crate::ids::no_committee(&path, &target, &open),
                }
            } else {
                Resolved::Elsewhere
            });
        }
        // A committee written in the name is where its alias is; without
        // one, the alias resolves from the writer's committee.
        let mut address = name.address().clone();
        if let Address::Senator(senator) = &mut address {
            let written = AliasName {
                committee: name.committee().cloned(),
                alias: senator.clone(),
            };
            *senator = self
                .alias_match(&written, committee, sight)
                .await?
                .non_interactive(senator)
                .map_err(|e| HubError::Rejected(e.to_string()))?;
        }
        if let Some(senator) = address.as_senator() {
            let roster = self.seats.snapshot();
            if !roster.knows(senator) {
                // The committee's aliases first: what a person types.
                let here: Vec<SenatorName> = self
                    .aliases
                    .read()
                    .await
                    .iter()
                    .filter(|q| seen && q.committee == target)
                    .map(|q| q.alias)
                    .collect();
                let written = senator.as_str().to_lowercase();
                let mut like: Vec<SenatorName> = here
                    .iter()
                    .filter(|a| a.as_str().to_lowercase().starts_with(&written))
                    .chain(here.iter().filter(|a| {
                        let a = a.as_str().to_lowercase();
                        !a.starts_with(&written) && a.contains(&written)
                    }))
                    .cloned()
                    .collect();
                // Another agent's name would tell that it sits elsewhere.
                let seated = if logged {
                    self.committee_agents(&target).await?
                } else if seen {
                    self.presence.agents_on(&target)
                } else {
                    Vec::new()
                };
                for name in roster.named_like(senator.as_str(), usize::MAX) {
                    if like.len() >= 5 {
                        break;
                    }
                    if !like.contains(&name) && (!roster.is_agent(&name) || seated.contains(&name))
                    {
                        like.push(name);
                    }
                }
                like.truncate(5);
                let reason = if like.is_empty() && here.is_empty() {
                    format!("{path}::{target} has no senator {senator}")
                } else if like.is_empty() {
                    let mut listed = here
                        .iter()
                        .take(8)
                        .map(|s| format!("[senator::{s}]"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    if here.len() > 8 {
                        listed.push_str(", …");
                    }
                    format!("{path}::{target} has no senator {senator}; on {target}: {listed}")
                } else {
                    let like = like
                        .iter()
                        .map(|s| format!("[senator::{s}]"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{path}::{target} has no senator {senator}; did you mean {like}?")
                };
                return Ok(Resolved::Unknown { reason });
            }
        }
        Ok(Resolved::Here {
            locator: Locator::at(path, target.clone(), address.clone()),
            committee: target,
            address,
        })
    }

    /// The roster as it is now, without the async `Admin::roster`.
    pub fn roster_now(&self) -> Arc<Roster> {
        self.seats.snapshot()
    }

    /// What awaits the Speaker's desk on `committee`
    /// ([`crate::docket`]): the messages addressed to `speaker` that
    /// the desk has not dealt with, then every root question to an agent of
    /// this Senate that is not connected and has no answer, with the facts
    /// about every seated agent (connected, presence, latest checkpoint,
    /// open threads).
    pub async fn docket(&self, committee: &CommitteeId) -> Result<DocketPage, HubError> {
        let mut items = self.folded(&self.dockets, committee).await?.items();
        let chair = self.chair(committee).await?.chair;
        if chair
            .as_ref()
            .is_none_or(|chair| !self.presence.is_connected(committee, chair))
        {
            // Carry the same open approval to the desk if its chair goes
            // away between the original notice and the viewer's input.
            let people = self.seats.snapshot().people();
            let office = self.office();
            items.extend(
                self.folded(&self.chair_dockets, committee)
                    .await?
                    .items()
                    .into_iter()
                    .filter(|item| {
                        item.event.is_hosted_approval(&people)
                            && !item.event.from.as_senator().is_some_and(|agent| {
                                office.as_ref().is_some_and(|o| o.works_desk(agent))
                            })
                    }),
            );
        }
        // A question put to a child Senate that is offline, with nothing
        // said of it yet, is the office's: answered for the child, or said
        // held. Whoever works the desk sees it, the person presiding too.
        let now = chrono::Utc::now();
        let children = self.children();
        items.extend(
            self.folded(&self.dockets, committee)
                .await?
                .of_children()
                .filter(|(_, child)| {
                    children
                        .iter()
                        .any(|c| c.name == **child && c.is_offline(now))
                })
                .map(|(event, child)| DocketItem {
                    awaiting: Awaiting::ChildOffline {
                        child: child.clone(),
                    },
                    intended: crate::locator::intended(event),
                    event: event.clone(),
                    waiting: None,
                }),
        );
        for root in self.without_chair(committee).await? {
            if let Some(event) = self.get(committee, root).await? {
                items.push(DocketItem {
                    intended: crate::locator::intended(&event),
                    event,
                    awaiting: Awaiting::Addressed,
                    waiting: None,
                });
            }
        }
        // Covering for an absent agent is the desk's duty toward other
        // agents: what is addressed to the seat's holder is that agent's
        // own question, delivered when its session opens.
        let holder = self.desk_seat().and_then(|seat| seat.senator().cloned());
        self.docket_page(committee, items, &Address::Speaker, holder)
            .await
    }

    /// The requests the command chain put to the chair that no chair can take
    /// now: they are for whoever is above it.
    async fn without_chair(&self, committee: &CommitteeId) -> Result<Vec<Seq>, HubError> {
        if !self.seats.command_chain() {
            return Ok(Vec::new());
        }
        let (held, _) = self
            .ask_writer(committee, |reply| CommitteeMsg::ListHandoffs {
                since: chrono::Utc::now(),
                reply,
            })
            .await?
            .map_err(log_error)?;
        let stuck: Vec<_> = held
            .into_iter()
            .filter(|held| {
                use crate::HandoffLapse::{Ineligible, NoChair};
                held.handoff.basis == crate::HandoffBasis::Chain
                    && held.state.accepted.is_none()
                    && matches!(held.state.lapsed, Some(NoChair | Ineligible))
            })
            .map(|held| held.root)
            .collect();
        // One that was answered waits for nobody.
        self.with_tasks(committee, |board| {
            let open = |root: &Seq| board.get(*root).is_none_or(|t| t.waits().is_some());
            stuck.into_iter().filter(open).collect()
        })
        .await
    }

    /// What awaits the committee's chair: the roots addressed to `chair`
    /// (picks the server put to it among them) that the chair has not
    /// dealt with, then the unanswered questions to away members, as for
    /// the desk ([`ServerHub::docket`]).
    pub async fn chair_docket(&self, committee: &CommitteeId) -> Result<DocketPage, HubError> {
        let items = self.folded(&self.chair_dockets, committee).await?.items();
        let chair = self.chair(committee).await?.chair;
        self.docket_page(committee, items, &Address::Chair, chair)
            .await
    }

    async fn docket_page(
        &self,
        committee: &CommitteeId,
        mut items: Vec<DocketItem>,
        office: &Address,
        holder: Option<SenatorName>,
    ) -> Result<DocketPage, HubError> {
        let head = self.head(committee).await?;
        // What an agent asked of a chair that is gone comes to the desk.
        let for_no_chair = *office == Address::Speaker
            && self.seats.command_chain()
            && (self.folded(&self.chairs, committee).await?.appointment())
                .is_none_or(|term| !self.seats.snapshot().is_agent(&term.chair));
        let (open_threads, unanswered, undecided) = self
            .with_tasks(committee, |board| {
                let mut open = HashMap::<SenatorName, usize>::new();
                for thread in board.threads_where(|t| t.waits().is_some()) {
                    // An agent named twice still has the thread once.
                    for agent in thread.agents().collect::<BTreeSet<_>>() {
                        *open.entry(agent.clone()).or_default() += 1;
                    }
                }
                let unanswered: Vec<(Seq, Vec<SenatorName>)> = board
                    .threads_where(|t| {
                        t.state == StatusState::Processing
                            && t.kind == Kind::Question
                            && !t.answered
                            && t.waiting.is_none()
                    })
                    .into_iter()
                    .map(|t| (t.root, t.agents.clone()))
                    .collect();
                let is_ours = |on: &Address| on == office || for_no_chair && *on == Address::Chair;
                let undecided: Vec<(Seq, crate::Waiting)> = board
                    .threads_where(|t| t.waiting.as_ref().is_some_and(|w| is_ours(&w.on)))
                    .into_iter()
                    .filter_map(|t| Some((t.root, t.waiting.clone()?)))
                    .collect();
                (open, unanswered, undecided)
            })
            .await?;
        let roster = self.seats.snapshot();
        let latest: HashMap<SenatorName, CheckpointFacts> = {
            let cached = self.folded(&self.checkpoints, committee).await?;
            roster
                .agents()
                .iter()
                .filter_map(|agent| {
                    let c = cached.latest(agent)?;
                    Some((
                        agent.clone(),
                        CheckpointFacts {
                            seq: c.seq,
                            ts: c.ts,
                            summary: c.body.clone(),
                            branch: c.checkpoint.branch.clone(),
                        },
                    ))
                })
                .collect()
        };
        let presence = match self.presence(committee).await {
            Ok(page) => page.agents,
            Err(e) => {
                tracing::debug!(%committee, "docket without presence: {e}");
                Vec::new()
            }
        };
        let duties = self.duties(committee).await?;
        let mut seats = Vec::new();
        for agent in &roster.agents() {
            if self.presence.is_unseated(committee, agent) {
                continue;
            }
            seats.push(SeatFacts {
                hosted: presence
                    .iter()
                    .find(|p| &p.agent == agent)
                    .and_then(|p| p.hosted),
                agent: agent.clone(),
                connected: self.presence.is_connected(committee, agent),
                presence: presence.iter().find(|p| &p.agent == agent).map(|p| p.state),
                last_seen: presence
                    .iter()
                    .find(|p| &p.agent == agent)
                    .and_then(|p| p.last_seen),
                checkpoint: latest.get(agent).cloned(),
                open_threads: open_threads.get(agent).copied().unwrap_or_default(),
                duty: duties.get(agent).cloned(),
                paused: presence
                    .iter()
                    .find(|p| &p.agent == agent)
                    .is_some_and(|p| p.paused),
            });
        }
        let mut covered = BTreeMap::new();
        for (root, mut agents) in unanswered {
            agents
                .retain(|a| Some(a) != holder.as_ref() && !self.presence.is_unseated(committee, a));
            let away = !agents.is_empty()
                && agents
                    .iter()
                    .all(|a| roster.knows(a) && !self.presence.is_connected(committee, a));
            if !away {
                continue;
            }
            let Some(event) = self.get(committee, root).await? else {
                continue;
            };
            if event.is_chair_discussion() {
                continue;
            }
            // An agent secretary of the away agent with a live session
            // covers it first: the chain reaches the chair and the desk
            // only when none is present.
            if let [only] = agents.as_slice()
                && let Some(secretary) = self.present_secretary(&roster, committee, only)
            {
                covered.insert(root, secretary);
                continue;
            }
            items.push(DocketItem {
                event,
                awaiting: Awaiting::Away { agents },
                intended: None,
                waiting: None,
            });
        }
        for (root, waiting) in undecided {
            if let Some(item) = items.iter_mut().find(|item| item.event.seq == root) {
                item.waiting = Some(waiting);
            } else if let Some(event) = self.get(committee, root).await? {
                items.push(DocketItem {
                    intended: crate::locator::intended(&event),
                    event,
                    awaiting: Awaiting::Addressed,
                    waiting: Some(waiting),
                });
            }
        }
        items.sort_by_key(|item| item.event.seq);
        Ok(DocketPage {
            committee: committee.clone(),
            speaker: roster.speaker_seat(self.built_in.is_some()).ok().flatten(),
            office: roster.office(),
            items,
            covered,
            seats,
            head,
        })
    }

    /// The agent secretary that covers for `agent` now: the first of its
    /// secretaries, in order, that is an agent of this Senate with a live
    /// connection on `committee`. The built-in session ends the search
    /// (it covers by its own timers, after any agent listed before it has
    /// had its turn), as does anyone who is no agent.
    fn present_secretary(
        &self,
        roster: &Roster,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Option<SenatorName> {
        crate::select_away_cover_secretary(
            roster.secretaries_of(agent),
            self.built_in.as_ref(),
            |secretary| roster.is_agent(secretary),
            |secretary| {
                if self.presence.is_connected(committee, secretary) {
                    crate::SecretaryAvailability::Online
                } else {
                    crate::SecretaryAvailability::Offline
                }
            },
        )
    }

    /// The committee's fold in `caches`, brought up to the log's head. A failed
    /// read leaves it at the last page it folded, which is still a correct
    /// prefix.
    async fn folded<T: Fold>(
        &self,
        caches: &Caches<T>,
        committee: &CommitteeId,
    ) -> Result<tokio::sync::OwnedMutexGuard<T>, HubError> {
        let cache = {
            let mut caches = caches.lock().unwrap_or_else(PoisonError::into_inner);
            caches
                .entry(committee.clone())
                .or_insert_with(|| {
                    let fold = T::fresh(committee, &self.seats.snapshot());
                    Arc::new(tokio::sync::Mutex::new(fold))
                })
                .clone()
        };
        let mut fold = cache.lock_owned().await;
        if !fold.holds(&self.seats) {
            *fold = T::fresh(committee, &self.seats.snapshot());
        }
        loop {
            let after = fold.head();
            let page = self.read(committee, after, SCAN_PAGE).await?;
            for event in &page {
                fold.observe(event);
            }
            if page.len() < SCAN_PAGE {
                break;
            }
        }
        Ok(fold)
    }

    /// Start the writer of every committee in the log (see [`Server::start`]).
    ///
    /// [`Server::start`]: crate::engine::Server::start
    pub(crate) async fn start_writers(self: Arc<Self>) -> Result<(), HubError> {
        // An incomplete replay could leave an established name available.
        for committee in self.committees().await? {
            self.writer(&committee).await?;
        }
        Ok(())
    }

    /// The committee's live writer, from the registry or the supervisor.
    async fn writer(&self, committee: &CommitteeId) -> Result<ActorRef<CommitteeMsg>, HubError> {
        if let Some(writer) = self.registry.get(committee) {
            return Ok(writer);
        }
        let committee = committee.clone();
        match self
            .supervisor
            .call(
                |reply| SupervisorMsg::Writer(committee, reply),
                Some(CALL_TIMEOUT),
            )
            .await
        {
            Ok(CallResult::Success(result)) => result.map_err(HubError::Unavailable),
            Ok(CallResult::Timeout) => Err(HubError::Unavailable("supervisor timed out".into())),
            Ok(CallResult::SenderError) | Err(_) => {
                Err(HubError::Unavailable(crate::engine::ops::STOPPED.into()))
            }
        }
    }

    /// Send a request to the committee's writer. A writer that died before
    /// receiving the message is replaced once and the message resent (it was
    /// never processed); a writer that died while handling it is reported as
    /// unavailable, since the request may or may not have committed.
    async fn ask_writer<T, F>(&self, committee: &CommitteeId, build: F) -> Result<T, HubError>
    where
        T: Send + 'static,
        F: Fn(ractor::RpcReplyPort<T>) -> CommitteeMsg,
    {
        for _ in 0..2 {
            let writer = self.writer(committee).await?;
            let (denied, mut refusal) = tokio::sync::oneshot::channel();
            match writer
                .call(|reply| build(reply).guard(denied), Some(CALL_TIMEOUT))
                .await
            {
                Ok(CallResult::SenderError) if let Ok(reason) = refusal.try_recv() => {
                    return Err(HubError::Rejected(reason.into()));
                }
                Ok(CallResult::Success(value)) => return Ok(value),
                Ok(CallResult::Timeout) => {
                    return Err(HubError::Unavailable(format!(
                        "the writer for {committee} timed out"
                    )));
                }
                Ok(CallResult::SenderError) => {
                    return Err(HubError::Unavailable(format!(
                        "the writer for {committee} could not finish the request"
                    )));
                }
                Err(MessagingErr::SendErr(_) | MessagingErr::ChannelClosed) => continue,
                Err(MessagingErr::InvalidActorType) => {
                    return Err(HubError::Unavailable("writer has the wrong type".into()));
                }
            }
        }
        Err(HubError::Unavailable(format!(
            "the writer for {committee} keeps stopping"
        )))
    }

    /// The committee's highest committed seq; [`Seq::ZERO`] when it has none.
    pub async fn head(&self, committee: &CommitteeId) -> Result<Seq, HubError> {
        self.store.head(committee).await.map_err(log_error)
    }

    /// The language the server renders text for people in, from its
    /// configuration. It renders little itself (errors for bridges are
    /// English, for whoever debugs the client); components that do render,
    /// the Speaker and gateways, take their locale from here.
    pub fn locale(&self) -> Locale {
        self.locale
    }

    /// Whether this Senate asks its agents' seats to declare a duty, from
    /// its configuration ([`crate::SeatDutyPolicy`]). The server
    /// enforces `require` on its API; the Speaker routes by it; `/v1/me`
    /// tells every client.
    pub fn seat_duty_policy(&self) -> crate::SeatDutyPolicy {
        self.seat_duty_policy
    }

    /// May `person`, authenticated, act as `senator` in this Senate? If it is
    /// an agent that is not yet seated, it is seated now: this is the first
    /// contact. `Ok(true)` when this call seated it. See
    /// [`Roster::may_act_as`] and [`Roster::seat`]. Nobody acts as the
    /// built-in session.
    ///
    /// Who runs the agent is kept in the store's registry, so a restarted
    /// server seats it again under the same principal.
    pub async fn act_as(&self, person: &Name, senator: &SenatorName) -> Result<bool, RosterError> {
        Ok(self
            .act_as_until(person, senator, None)
            .await?
            .unwrap_or(false))
    }

    /// [`ServerHub::act_as`], unless `stopped` is set by the time a first
    /// contact would register its owner: then `Ok(None)`, and nothing is
    /// written. Checked after the last wait of admission, just before the
    /// registry write.
    pub(crate) async fn act_as_until(
        &self,
        person: &Name,
        senator: &SenatorName,
        stopped: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<Option<bool>, RosterError> {
        let aliases = self.aliases.read().await;
        if aliases.is_alias(senator) {
            return Err(RosterError::NameTaken {
                name: senator.name().clone(),
                taken: "an alias",
            });
        }
        if !self.seats.needs_registration(person, senator)? {
            return Ok(Some(false));
        }
        // First contact claims an owner before any committee writer runs.
        crate::engine::auth::admit(self)
            .await
            .map_err(|_| RosterError::NotYours {
                person: person.clone(),
                senator: senator.clone(),
                reason: crate::engine::auth::REVOKED,
            })?;
        // The bearer check awaited its verifier: the server may have
        // stopped meanwhile.
        if stopped.is_some_and(|stopped| *stopped.borrow()) {
            return Ok(None);
        }
        registry::put_seat(self.store.as_ref(), senator, person)
            .await
            .map_err(|e| {
                tracing::warn!(%person, agent = %senator, "seat registration failed: {e}");
                RosterError::NotYours {
                    person: person.clone(),
                    senator: senator.clone(),
                    reason: "seat ownership could not be established",
                }
            })?;
        let new = self.seats.act_as(person, senator)?;
        if new {
            tracing::info!(%person, agent = %senator, "agent seated on first contact");
        }
        Ok(Some(new))
    }

    /// An agent took a seat on `committee` (first contact there: a cursor;
    /// a stream and a heartbeat do it themselves, and a write is its own seat).
    /// The first agent's seat is written to the log, which makes it the
    /// chair. A person has no seat to take. A seat that cannot be recorded
    /// now is not the caller's failure: the agent's next contact records it.
    pub async fn take_seat(&self, committee: &CommitteeId, senator: &SenatorName) {
        if self.seats.snapshot().is_person(senator) {
            return;
        }
        if let Err(e) = self
            .ask_writer(committee, |reply| {
                CommitteeMsg::Contact(senator.clone(), reply)
            })
            .await
        {
            tracing::warn!(%committee, agent = %senator, "a seat was not recorded: {e}");
        } else {
            self.name_session(committee, senator, None).await;
        }
    }

    /// Replace the people this Senate knows, for a layer whose people come
    /// from somewhere other than configuration. Seated agents whose person
    /// is still listed stay seated; the named Speaker is kept. Refused,
    /// changing nothing, when the new people break the roster's rules.
    ///
    /// This finishes although its caller goes away.
    pub async fn set_principals(
        self: &Arc<Self>,
        principals: Vec<Principal>,
    ) -> Result<(), HubError> {
        let guard = self.secretary_gate.clone().lock_owned().await;
        let aliases = self.aliases.clone().write_owned().await;
        if let Some(p) = principals.iter().find(|p| aliases.is_alias(&p.path())) {
            return Err(HubError::Rejected(format!(
                "{} is already a senator alias",
                p.handle
            )));
        }
        let preview = Seats::new(Roster::clone(&self.seats.snapshot()));
        preview
            .replace_principals(principals.clone())
            .map_err(|e| HubError::Rejected(e.to_string()))?;
        let next_roster = preview.snapshot();
        let mut next = aliases.clone();
        next.retain(|primary| next_roster.owner_of(primary).is_some());
        let hub = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            let _aliases = if next == *aliases {
                aliases
            } else {
                hub.put_aliases(aliases, next).await?
            };
            hub.seats
                .replace_principals(principals)
                .map_err(|e| HubError::Rejected(e.to_string()))
        })
        .await
        .map_err(|e| HubError::Other(Box::new(e)))?
    }

    /// Register a live stream of the committee's commits. With an `agent`,
    /// the stream is that agent's connection and counts toward its presence
    /// while it is open; with none, a person is only reading and no
    /// presence follows.
    pub async fn open_stream(
        &self,
        committee: &CommitteeId,
        agent: Option<&SenatorName>,
        person: Option<&Name>,
    ) -> Result<LiveStream, HubError> {
        let (sender, events) = mpsc::channel(STREAM_BUFFER);
        let conn = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let Some(agent) = agent else {
            self.ask_writer(committee, |reply| CommitteeMsg::Watch {
                conn,
                person: person.cloned(),
                sender: sender.clone(),
                reply,
            })
            .await?;
            // Only the writer may hold a strong sender, or the stream never
            // closes.
            drop(sender);
            return Ok(LiveStream {
                events,
                _detach: None,
            });
        };
        let proxy = self
            .ask_writer(committee, |reply| CommitteeMsg::Attach {
                agent: agent.clone(),
                conn,
                sender: sender.clone(),
                reply,
            })
            .await??;
        self.name_session(committee, agent, None).await;
        // Only the proxy may hold a strong sender, or the stream never closes.
        drop(sender);
        Ok(LiveStream {
            events,
            _detach: Some(Detach { proxy, conn }),
        })
    }

    /// One senator's named cursor. A senator is a path: two agents of one
    /// person have two cursors, and the person has a third.
    pub async fn owned_cursor(
        &self,
        committee: &CommitteeId,
        owner: &SenatorName,
        name: &str,
    ) -> Result<Seq, HubError> {
        Ok(self
            .store
            .cursor(committee, &CursorOwner::from(owner), name)
            .await
            .map_err(log_error)?
            .unwrap_or(Seq::ZERO))
    }

    pub async fn set_owned_cursor(
        &self,
        committee: &CommitteeId,
        owner: &SenatorName,
        name: &str,
        seq: Seq,
    ) -> Result<(), HubError> {
        // Contact is best effort and a person's cursor skips it entirely.
        crate::engine::auth::admit(self).await?;
        self.store
            .set_cursor(committee, &CursorOwner::from(owner), name, seq)
            .await
            .map_err(log_error)
    }

    pub(crate) fn agents_with_presence(
        &self,
        committee: &CommitteeId,
        page: &PresencePage,
        roster: &Roster,
    ) -> Vec<SenatorName> {
        let mut on: BTreeSet<_> = self.presence.agents_on(committee).into_iter().collect();
        on.extend(page.agents.iter().map(|p| p.agent.clone()));
        roster
            .agents()
            .into_iter()
            .filter(|a| on.contains(a) && !self.presence.is_unseated(committee, a))
            .collect()
    }

    pub(crate) async fn ranked_memory(
        &self,
        committee: &CommitteeId,
        terms: &BTreeSet<String>,
        limit: usize,
        all: bool,
    ) -> Result<Vec<(usize, MemoryHit)>, HubError> {
        Ok(self
            .folded(&self.briefs, committee)
            .await?
            .memory()
            .ranked(terms, limit, all, |p| p.ts))
    }

    /// Record activity in the committee writer's seat-change order.
    pub async fn record_heartbeat(
        &self,
        committee: &CommitteeId,
        heartbeat: Heartbeat,
    ) -> Result<(), HubError> {
        let fresh = self
            .ask_writer(committee, |reply| {
                CommitteeMsg::Heartbeat(heartbeat.clone(), reply)
            })
            .await?
            .map_err(log_error)?;
        if !heartbeat.left {
            self.name_session(committee, &heartbeat.agent, Some(&heartbeat))
                .await;
            if fresh {
                let _ = self.joins.send((committee.clone(), heartbeat.agent));
            }
        }
        Ok(())
    }

    /// Read the seat fence in the same order as explicit changes.
    pub(crate) async fn is_explicitly_unseated(
        &self,
        committee: &CommitteeId,
        senator: &SenatorName,
    ) -> Result<bool, HubError> {
        Ok(self.unseated_at(committee, senator).await?.is_some())
    }

    async fn unseated_at(
        &self,
        committee: &CommitteeId,
        senator: &SenatorName,
    ) -> Result<Option<Seq>, HubError> {
        self.ask_writer(committee, |reply| {
            CommitteeMsg::IsUnseated(senator.clone(), reply)
        })
        .await
    }

    pub async fn retired_seats(
        &self,
        committee: &CommitteeId,
    ) -> Result<Vec<(SenatorName, Seq)>, HubError> {
        self.ask_writer(committee, CommitteeMsg::RetiredSeats).await
    }

    pub(super) fn order_work(&self) -> &super::maintenance::WorkSet {
        &self.registry.maintenance.orders
    }
    pub(super) fn watchdog_work(&self) -> &super::maintenance::WorkSet {
        &self.registry.maintenance.watchdog
    }
    pub(super) async fn is_archived(&self, committee: &CommitteeId) -> Result<bool, HubError> {
        Ok(self
            .ask_writer(committee, CommitteeMsg::IsArchived)
            .await?
            .is_some())
    }
    /// The committees with a log, split into the open ones and the
    /// archived ones ([`crate::CommitteeArchive`]), each in log order.
    pub async fn committees_by_archive(
        &self,
    ) -> Result<(Vec<CommitteeId>, Vec<CommitteeId>), HubError> {
        let mut open = Vec::new();
        let mut archived = Vec::new();
        for committee in self.committees().await? {
            if self.is_archived(&committee).await? {
                archived.push(committee);
            } else {
                open.push(committee);
            }
        }
        Ok((open, archived))
    }

    /// Archive or unarchive `committee` (the caller checked it is the
    /// Speaker in person).
    pub(crate) async fn set_committee_archive(
        &self,
        committee: &CommitteeId,
        change: crate::CommitteeArchive,
        id: EventId,
    ) -> Result<crate::api::CommitteeArchiveInfo, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::SetArchive {
            change: change.clone(),
            id: id.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// Whether `committee` has at least one stored event in the log.
    pub async fn committee_exists(&self, committee: &CommitteeId) -> Result<bool, HubError> {
        Ok(self.store.head(committee).await.map_err(log_error)? > Seq::ZERO)
    }

    /// Current visibility of `committee`. Returns default public without
    /// spawning an actor if the committee has no log yet. A live writer knows
    /// that by itself, so the store is not read for every frame of a stream.
    pub async fn committee_visibility(
        &self,
        committee: &CommitteeId,
    ) -> Result<crate::api::CommitteeVisibilityInfo, HubError> {
        if self.registry.get(committee).is_none() && !self.committee_exists(committee).await? {
            return Ok(Listing::without_events(committee).visibility);
        }
        let listing = self.ask_writer(committee, CommitteeMsg::Listing).await?;
        Ok(listing.visibility)
    }

    pub async fn is_committee_private(&self, committee: &CommitteeId) -> Result<bool, HubError> {
        Ok(self.committee_visibility(committee).await?.private)
    }

    /// Update visibility for `committee` (creating the committee's first event
    /// atomically when making a brand-new committee private). Refused when the
    /// committee is no longer as the caller has `seen` it.
    pub(crate) async fn set_committee_visibility(
        &self,
        committee: &CommitteeId,
        change: crate::CommitteeVisibility,
        seen: VisibilitySeen,
        id: EventId,
    ) -> Result<crate::api::CommitteeVisibilityInfo, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::SetVisibility {
            change: change.clone(),
            seen: Some(seen),
            id: id.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// A reader may confirm an already public state, never make a
    /// committee public if it became private while the request waited.
    pub(crate) async fn check_public_visibility(
        &self,
        committee: &CommitteeId,
        by: Name,
        id: EventId,
    ) -> Result<crate::api::CommitteeVisibilityInfo, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::SetVisibility {
            change: crate::CommitteeVisibility {
                private: false,
                members: Vec::new(),
                owner: None,
                by: by.clone(),
            },
            seen: None,
            id: id.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// Check whether `person` (optionally acting from an agent session seated
    /// on `caller_committee`) may discover and read `committee`.
    pub async fn can_access_committee(
        &self,
        person: &Name,
        committee: &CommitteeId,
        caller_committee: Option<&CommitteeId>,
    ) -> Result<bool, HubError> {
        if !self.roster_now().can_read_committee(person, committee) {
            return Ok(false);
        }
        let vis = self.committee_visibility(committee).await?;
        Ok(admits(&vis, person, caller_committee))
    }

    /// Who may read `committee`, and whether it is archived, as its writer said
    /// last. Not for a decision that must see a change still on its way: this
    /// does not wait for the writer, so one slow committee holds up no other.
    /// Without a record the log is looked at first: one without events has
    /// nothing to say, and its writer may be busy with the first.
    pub(crate) async fn known_listing(
        &self,
        committee: &CommitteeId,
    ) -> Result<Arc<Listing>, HubError> {
        if let Some(known) = self.presence.listing(committee) {
            return Ok(known);
        }
        let listing = if self.committee_exists(committee).await? {
            self.ask_writer(committee, CommitteeMsg::Listing).await?
        } else {
            Listing::without_events(committee)
        };
        Ok(Arc::new(listing))
    }

    /// Those of `committees` that `viewer` may see, by [`Self::known_listing`].
    /// The writers that have to be asked are asked at the same time. If one does
    /// not answer this fails: it is not known whether to leave its committee out.
    pub(crate) async fn listed_for(
        &self,
        viewer: Viewer<'_>,
        committees: impl IntoIterator<Item = &CommitteeId>,
    ) -> Result<HashMap<CommitteeId, Arc<Listing>>, HubError> {
        let roster = self.roster_now();
        let mut listed = HashMap::new();
        let mut unknown = BTreeSet::new();
        for committee in committees {
            if !roster.can_read_committee(viewer.person, committee) {
                continue;
            }
            match self.presence.listing(committee) {
                Some(known) => drop(listed.insert(committee.clone(), known)),
                None => drop(unknown.insert(committee.clone())),
            }
        }
        if !unknown.is_empty() {
            let asked: Vec<_> = stream::iter(unknown)
                .map(|c| async move { self.known_listing(&c).await.map(|known| (c, known)) })
                .buffer_unordered(ASKED_AT_ONCE)
                .try_collect()
                .await?;
            listed.extend(asked);
            // That can take a while. What changed meanwhile counts.
            let roster = self.roster_now();
            listed.retain(|committee, _| roster.can_read_committee(viewer.person, committee));
            for (committee, known) in &mut listed {
                if let Some(now) = self.presence.listing(committee) {
                    *known = now;
                }
            }
        }
        listed.retain(|_, known| admits(&known.visibility, viewer.person, viewer.caller));
        Ok(listed)
    }

    /// [`Self::can_access_committee`] by [`Self::known_listing`].
    async fn may_see(
        &self,
        person: &Name,
        committee: &CommitteeId,
        caller_committee: Option<&CommitteeId>,
    ) -> Result<bool, HubError> {
        let known = self.known_listing(committee).await?;
        Ok(self.roster_now().can_read_committee(person, committee)
            && admits(&known.visibility, person, caller_committee))
    }

    /// Current seat admission & duplicate-duty policy for `committee`, combining
    /// server config defaults, per-committee static config, and any runtime log override.
    pub async fn committee_seat_policy(
        &self,
        committee: &CommitteeId,
    ) -> Result<crate::api::CommitteeSeatPolicyInfo, HubError> {
        let snap = if self.committee_exists(committee).await? {
            self.ask_writer(committee, CommitteeMsg::SeatPolicy).await?
        } else {
            crate::engine::actors::committee::SeatPolicySnapshot {
                override_policy: None,
                updated_by: None,
                seq: None,
                initial_binder: None,
            }
        };
        Ok(self.policy_info(committee, snap))
    }

    fn policy_info(
        &self,
        committee: &CommitteeId,
        snap: crate::engine::actors::committee::SeatPolicySnapshot,
    ) -> crate::api::CommitteeSeatPolicyInfo {
        let default_policy = self.seat_policy.for_committee(committee);
        let mut global_default = self.seat_policy.default.normalized();
        // Admission overrides replace the static committee rules. An omitted
        // naming template still inherits the committee's configured default.
        global_default
            .default_alias_template
            .clone_from(&default_policy.default_alias_template);
        let mut effective = match &snap.override_policy {
            Some(over) => over.merge_over(&global_default),
            None => default_policy.clone(),
        };
        if effective.owners.is_none()
            && let Some(binder) = snap.initial_binder
            && self
                .seats
                .snapshot()
                .principal(&binder)
                .is_some_and(|p| p.kind.is_person())
        {
            effective.owners = Some(vec![binder]);
        }
        crate::api::CommitteeSeatPolicyInfo {
            workspace_identity: None,
            workspace_display_template: self.seat_policy.workspace_display_template.clone(),
            committee: committee.clone(),
            effective,
            override_policy: snap.override_policy,
            default_policy,
            updated_by: snap.updated_by,
            seq: snap.seq,
        }
    }

    /// Set or clear (`change.policy = None`) a committee's runtime seat policy override.
    pub(crate) async fn set_committee_seat_policy(
        &self,
        committee: &CommitteeId,
        change: crate::CommitteeSeatPolicyChange,
        id: EventId,
    ) -> Result<crate::api::CommitteeSeatPolicyInfo, HubError> {
        let snap = self
            .ask_writer(committee, |reply| CommitteeMsg::SetSeatPolicy {
                change: change.clone(),
                id: id.clone(),
                reply,
            })
            .await?
            .map_err(log_error)?;
        Ok(self.policy_info(committee, snap))
    }

    /// Whether `person` is a Senate owner (configured in `owners` or holding
    /// the Speaker's seat in person) or a committee owner of `committee` (from
    /// `CommitteeSeatPolicy::owners` or private `CommitteeVisibility::owner`).
    pub async fn may_govern_committee(
        &self,
        person: &Name,
        committee: &CommitteeId,
    ) -> Result<bool, HubError> {
        let roster = self.seats.snapshot();
        if !roster.principal(person).is_some_and(|p| p.kind.is_person()) {
            return Ok(false);
        }
        if self.owners.contains(person) {
            return Ok(true);
        }
        let speaker_in_person = roster.office().is_some_and(|office| {
            office.kind == crate::SenatorKind::Person && office.speaker.name().name() == person
        });
        if speaker_in_person {
            return Ok(true);
        }
        if self.committee_visibility(committee).await?.owner.as_ref() == Some(person) {
            return Ok(true);
        }
        Ok(self
            .committee_seat_policy(committee)
            .await?
            .effective
            .is_owner(person))
    }

    /// A committee's external bot seats, folded by its writer.
    pub async fn external_bot_seats(
        &self,
        committee: &CommitteeId,
    ) -> Result<crate::ExternalBotSeatFold, HubError> {
        if !self.committee_exists(committee).await? {
            return Ok(crate::ExternalBotSeatFold::default());
        }
        self.ask_writer(committee, CommitteeMsg::ExternalBotSeats)
            .await
    }

    /// Register or unseat an external bot seat as the person the change
    /// names. Only a person who may govern the committee; a registration's
    /// alias must name nobody else here (no senator, no alias, no other
    /// bot seat), and its person stays within the committee's
    /// `max_seats_per_owner` of active bot seats.
    pub async fn set_external_bot_seat(
        &self,
        committee: &CommitteeId,
        change: crate::ExternalBotSeatChange,
        id: EventId,
    ) -> Result<crate::api::ExternalBotSeatInfo, HubError> {
        let by = change.by().clone();
        // Who may do it is asked after the wait: an owner can be removed
        // meanwhile.
        let _seats = self.seat_lock(committee).await;
        if !self.may_govern_committee(&by, committee).await? {
            return Err(HubError::Rejected(format!(
                "only a Senate owner (or Speaker in person) or a committee owner may change the external bot seats of `{committee}`; {by} is not"
            )));
        }
        // The writer verifies existing IDs against the original operation.
        // Alias availability and quota apply only to a new registration.
        if let crate::ExternalBotSeatChange::Register(seat) = &change
            && self.get_by_id(committee, &id).await?.is_none()
        {
            let seat = seat
                .clone()
                .normalized()
                .map_err(|e| HubError::Rejected(e.to_string()))?;
            let fold = self.external_bot_seats(committee).await?;
            let now = chrono::Utc::now();
            let alias = SenatorName::new(seat.alias.clone()).ok();
            let roster = self.seats.snapshot();
            let senator_named = alias.as_ref().is_some_and(|alias| roster.knows(alias));
            let alias_taken = match &alias {
                Some(alias) => {
                    let written = AliasName::bare(alias.clone());
                    self.alias_match(&written, Some(committee), Sight::On(committee, None))
                        .await?
                        != AliasMatch::NotAlias
                }
                None => false,
            };
            let other_bot = fold.active(now).any(|other| {
                (other.platform != seat.platform || other.bot_id != seat.bot_id)
                    && (other.alias == seat.alias || other.bot_id == seat.alias.as_str())
            });
            if senator_named || alias_taken || other_bot {
                return Err(HubError::Rejected(format!(
                    "alias `{}` already names someone on `{committee}`",
                    seat.alias
                )));
            }
            let policy = self.committee_seat_policy(committee).await?.effective;
            if let Some(limit) = policy.max_seats_per_owner {
                let held = fold
                    .active(now)
                    .filter(|other| {
                        other.registered_by == seat.registered_by
                            && (other.platform != seat.platform || other.bot_id != seat.bot_id)
                    })
                    .count();
                if held >= limit as usize {
                    return Err(HubError::Rejected(format!(
                        "{} already answers for {held} external bot seat(s) on `{committee}` (max_seats_per_owner = {limit})",
                        seat.registered_by
                    )));
                }
            }
        }
        self.ask_writer(committee, |reply| CommitteeMsg::SetExternalBotSeat {
            change: change.clone(),
            id: id.clone(),
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// Whoever gives out a seat, a duty or a name on `committee` holds this
    /// from the check until the writer answers, so that two calls at once do
    /// not both find it free. Ask the writer after taking it: a write whose
    /// caller left is in the log once the writer answers. Take it before
    /// [`Self::aliases`].
    pub(crate) async fn seat_lock(&self, committee: &CommitteeId) -> SeatGuard {
        let gate = {
            let mut gates = self
                .seat_gates
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            gates.entry(committee.clone()).or_default().clone()
        };
        gate.lock_owned().await
    }

    pub(crate) async fn set_committee_seat(
        &self,
        committee: &CommitteeId,
        change: CommitteeSeatChange,
        id: EventId,
        keep_alias: bool,
    ) -> Result<CommitteeSeatInfo, HubError> {
        let request = crate::api::SetCommitteeSeat {
            senator: change.senator.clone(),
            action: change.action,
            id,
            acted_by: None,
            duty: None,
            keep_alias,
        };
        self.set_seat_request(committee, change, request).await
    }

    /// Admission can write a duty or retire another seat. Skip it for a
    /// replay and reject IDs bound to a different (possibly derived) effect.
    pub(crate) async fn new_seat_request(
        &self,
        committee: &CommitteeId,
        change: &CommitteeSeatChange,
        request: &crate::api::SetCommitteeSeat,
    ) -> Result<bool, HubError> {
        let command = crate::engine::actors::committee::seat_command(committee, change, request);
        AppendReceipt::new(&change.by, &command)?
            .check_binding(self.store.as_ref(), committee)
            .await
            .map_err(log_error)?;
        Ok(self.get_by_id(committee, &request.id).await?.is_none())
    }

    pub(crate) async fn set_seat_request(
        &self,
        committee: &CommitteeId,
        change: CommitteeSeatChange,
        request: crate::api::SetCommitteeSeat,
    ) -> Result<CommitteeSeatInfo, HubError> {
        let unseat = request.action == crate::CommitteeSeatAction::Unseat;
        let release = unseat && !request.keep_alias;
        let owed = unseat.then(|| self.owed(committee, &request.id));
        if release && self.new_seat_request(committee, &change, &request).await? {
            registry::put_alias_release(self.store.as_ref(), committee, &request.id, true)
                .await
                .map_err(log_error)?;
        }
        let (mut info, fresh) = self
            .ask_writer(committee, |reply| CommitteeMsg::SetSeat {
                change: change.clone(),
                request: request.clone(),
                reply,
            })
            .await?
            .map_err(log_error)?;
        if !info.duplicate && !unseat {
            self.name_session(committee, &info.senator, None).await;
            if fresh {
                let _ = self.joins.send((committee.clone(), info.senator.clone()));
            }
        }
        // Also for a repeat: the first call may have stopped here.
        if let Some(owed) = owed {
            let closed = self.close_gone_seat_questions(committee).await;
            if release {
                info.removed_aliases = self
                    .release_aliases(committee, &info.senator, &request.id)
                    .await?;
            }
            match closed {
                Ok(_) => owed.settled(),
                Err(error) => {
                    tracing::warn!(%committee, %error, "closing gone seat questions on unseat failed");
                }
            }
        }
        Ok(info)
    }

    pub(crate) async fn delegation(
        &self,
        committee: &CommitteeId,
        seq: Seq,
        owner: &Name,
    ) -> Result<Option<crate::DelegationPermit>, HubError> {
        self.ask_writer(committee, |reply| {
            CommitteeMsg::Delegation(seq, owner.clone(), reply)
        })
        .await?
        .map_err(log_error)
    }

    /// Internal producers deliberately deduplicate by event ID alone.
    async fn commit(&self, event: NewEvent) -> Result<Appended, HubError> {
        Ok(self.commit_scoped(event, None).await?.appended)
    }

    #[cfg(feature = "federation")]
    pub(crate) fn federation_store(&self) -> &dyn LogStore {
        self.store.as_ref()
    }

    #[cfg(feature = "rpc")]
    pub(crate) fn receipt_support(&self) -> crate::storage::ReceiptSupport {
        self.store.receipt_support()
    }

    #[cfg(feature = "rpc")]
    pub(super) async fn exchange_binding(
        &self,
        key: &str,
    ) -> Result<Option<serde_json::Value>, HubError> {
        self.store.registry_value(key).await.map_err(log_error)
    }

    pub(super) async fn reserved_slots(
        &self,
        prefix: &str,
        limit: u8,
    ) -> Result<Vec<u8>, HubError> {
        self.store
            .registry_slots(prefix, limit)
            .await
            .map_err(log_error)
    }

    // The legacy slot entry includes the request digest and destination,
    // but not the caller's event id. Require both records to agree.
    pub(super) async fn inspect_reservation(
        &self,
        committee: &CommitteeId,
        id: &EventId,
        slot: &str,
    ) -> Result<bool, HubError> {
        let key = format!("append-receipt:{committee}:{id}");
        let mut left = self.store.registry_value(&key).await.map_err(log_error)?;
        let right = self.store.registry_value(slot).await.map_err(log_error)?;
        // The two immutable keys may commit together between our reads.
        // Once a slot is observed, read a missing receipt at that revision
        // or later. A genuinely partial or conflicting pair still fails.
        if left.is_none() && right.is_some() {
            left = self.store.registry_value(&key).await.map_err(log_error)?;
        }
        match (left, right) {
            (None, None) => Ok(false),
            (Some(a), Some(b))
                if a == b
                    && a["target"] == serde_json::json!(committee)
                    && a["v1"].as_str().is_some_and(|v| {
                        v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit())
                    }) =>
            {
                Ok(true)
            }
            _ => Err(log_error(AppendReceipt::conflict())),
        }
    }

    // The service procedure writes inert audit notes through the same
    // serialized writer. No routing, agent delivery or secretary followups.
    pub(super) async fn service_note(
        &self,
        event: NewEvent,
        mut receipt: AppendReceipt,
    ) -> Result<Appended, HubError> {
        receipt.atomic = true;
        let receipt = Some(Arc::new(receipt));
        Ok(self.commit_scoped(event, receipt).await?.appended)
    }

    async fn commit_scoped(
        &self,
        event: NewEvent,
        receipt: Option<Arc<AppendReceipt>>,
    ) -> Result<Stored, HubError> {
        let committee = event.committee.clone();
        self.ask_writer(&committee, |reply| {
            CommitteeMsg::Append(
                Box::new(event.clone()),
                None,
                crate::engine::auth::Proof::current(),
                receipt.clone(),
                reply,
            )
        })
        .await?
        .map_err(log_error)
    }

    /// Apply a decision only against the snapshot validated by its caller.
    #[cfg(feature = "host")]
    async fn commit_if_head(
        &self,
        event: NewEvent,
        head: Seq,
        lease_until: chrono::DateTime<chrono::Utc>,
        guard: &DecisionGuard,
    ) -> Result<Appended, HubError> {
        let committee = event.committee.clone();
        self.ask_writer(&committee, |reply| {
            CommitteeMsg::Append(
                Box::new(event.clone()),
                Some((head, lease_until, guard.clone())),
                crate::engine::auth::Proof::current(),
                None,
                reply,
            )
        })
        .await?
        .map(|stored| stored.appended)
        .map_err(log_error)
    }

    /// Write what is missing of the triage of a stored root, by the rules
    /// alone (`RULE_OWN_AGENT`, `RULE_REQUEST`): no model and no built-in
    /// session is asked. A root is triaged in the turn that stores it, so this
    /// is for one where that failed. With `untouched`, only while nobody else
    /// has written in its thread. `Ok(None)`: that is not so, `root` is no
    /// candidate, or it is a question to somebody else's agent, which no rule
    /// decides.
    pub(super) async fn triage_root(
        &self,
        root: &Event,
        untouched: bool,
    ) -> Result<Option<TriagePayload>, HubError> {
        if !crate::is_triage_candidate(root, &self.roster_now()) {
            return Ok(None);
        }
        self.ask_writer(&root.committee, |reply| CommitteeMsg::Triage {
            root: root.seq,
            untouched,
            reply,
        })
        .await?
        .map_err(log_error)
    }

    /// Recover interrupted deterministic writes before serving requests.
    /// A crash can leave just the root or a NeedsHuman verdict without its
    /// owner park. Only the current office and roster may complete them.
    pub async fn catch_up_deterministic_triage(&self) {
        if self.office().is_none() {
            return;
        }
        let (open, _) = match self.committees_by_archive().await {
            Ok(split) => split,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "listing open committees for deterministic triage catch-up"
                );
                return;
            }
        };
        for committee in open {
            let roots = self.with_tasks(&committee, |board| {
                board
                    .threads(Some(StatusState::Processing))
                    .into_iter()
                    .filter(|thread| {
                        !thread.answered
                            && !thread.is_authorized()
                            && thread.escalation.is_none()
                            && thread.waiting.is_none()
                            && thread.takeover.is_none()
                            && match (&thread.kind, thread.triage) {
                                (Kind::Request | Kind::Question, None) => {
                                    thread.updated == thread.root
                                }
                                (Kind::Request, Some(TriageVerdict::NeedsHuman)) => true,
                                _ => false,
                            }
                    })
                    .map(|thread| thread.root)
                    .collect::<Vec<Seq>>()
            });
            let roots = match roots.await {
                Ok(roots) => roots,
                Err(error) => {
                    tracing::warn!(
                        %committee,
                        %error,
                        "reading task board for deterministic triage catch-up"
                    );
                    continue;
                }
            };
            for root in roots {
                let event = match self.get(&committee, root).await {
                    Ok(Some(event)) => event,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(
                            %committee,
                            %root,
                            %error,
                            "reading root event for deterministic triage catch-up"
                        );
                        continue;
                    }
                };
                if let Err(error) = self.triage_root(&event, false).await {
                    tracing::warn!(
                        %committee,
                        %root,
                        %error,
                        "deterministic triage catch-up failed"
                    );
                }
            }
            if let Err(error) = self.close_gone_seat_questions(&committee).await {
                tracing::warn!(
                    %committee,
                    %error,
                    "gone-seat question maintenance catch-up failed"
                );
            }
        }
    }

    /// Deterministically close open questions on `committee` whose every
    /// recipient seat is unseated here or omitted from a child Senate that has
    /// reported since startup ([`crate::gone_seat_for_recipients`]).
    ///
    /// Runs without any LLM or built-in session; uses the shared
    /// `"seat-removed"` derived event ID so concurrent or subsequent speaker
    /// passes are no-ops.
    pub async fn close_gone_seat_questions(
        &self,
        committee: &CommitteeId,
    ) -> Result<usize, HubError> {
        if self.office().is_none() {
            return Ok(0);
        }
        let roster = self.roster_now();
        let children = self.children();
        let gone: Vec<(Seq, Address, String)> = {
            let guard = self.folded(&self.briefs, committee).await?;
            guard
                .open_questions()
                .filter_map(|q| {
                    crate::gone_seat_for_recipients(
                        &q.to,
                        q.intended.as_ref(),
                        |agent| roster.is_person(agent),
                        |agent| guard.is_unseated(agent),
                        &children,
                    )
                    .map(|seat| (q.seq, q.from.clone(), seat))
                })
                .collect()
        };
        if gone.is_empty() {
            return Ok(0);
        }
        let aliases = self.aliases.read().await.clone();
        let mut closed = 0;
        for (seq, from, seat) in gone {
            let shown = crate::format_gone_seat_shown(committee, &seat, &aliases, &roster);
            let note = crate::seat_removed_note_event(
                committee,
                seq,
                &from,
                &seat,
                &shown,
                self.locale,
                None,
            );
            if !self.commit(note).await?.duplicate {
                closed += 1;
            }
        }
        Ok(closed)
    }

    /// Deterministically emit an idempotent [`meta::CHILD_OFFLINE`] hold notice
    /// when a non-question root (`Kind::Request` or `Kind::Note`) targets a
    /// child Senate known to be offline.
    ///
    /// `Kind::Question` roots are left for the Speaker's docket so a human
    /// Speaker, external desk secretary, or built-in cover worker may answer
    /// on the child's behalf or explicitly hold it.
    pub async fn note_offline_child_hold(&self, event: &Event) -> Result<bool, HubError> {
        if self.office().is_none() || !matches!(event.kind, Kind::Request | Kind::Note) {
            return Ok(false);
        }
        let now = chrono::Utc::now();
        let children = self.children();
        let Some((child, desk)) = crate::offline_child_target(event, &children, now) else {
            return Ok(false);
        };
        let dealt = self
            .thread(&event.committee, event.seq)
            .await?
            .iter()
            .filter(|e| e.thread == Some(event.seq))
            .any(|e| e.meta.contains_key(meta::CHILD_OFFLINE) || e.from == desk);
        if dealt {
            return Ok(false);
        }
        let note = crate::child_offline_hold_note_event(event, &child, now, self.locale, None);
        Ok(!self.commit(note).await?.duplicate)
    }

    /// The agent's latest heartbeat for the committee.
    #[cfg(feature = "fixture")]
    pub async fn last_heartbeat(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<crate::storage::HeartbeatRecord>, HubError> {
        self.store
            .last_heartbeat(committee, agent)
            .await
            .map_err(log_error)
    }
    pub async fn committee_threads(
        &self,
        committee: &CommitteeId,
        query: &crate::api::ThreadsQuery,
        viewer: Option<Viewer<'_>>,
    ) -> Result<crate::api::ThreadsPage, HubError> {
        let page = {
            let cached = self.folded(&self.discussions, committee).await?;
            let board = &cached.0;
            LinkedPage::of(
                board,
                board.committee_threads(
                    query.state,
                    query.include_archived,
                    query.before,
                    query.limit.unwrap_or(41).clamp(1, 101),
                ),
            )
        };
        self.link_downstream(page, viewer).await
    }

    /// `committee`'s task threads in `state`, of one agent when named.
    pub(crate) async fn task_threads(
        &self,
        committee: &CommitteeId,
        agent: Option<&SenatorName>,
        state: Option<StatusState>,
        viewer: Viewer<'_>,
    ) -> Result<crate::api::ThreadsPage, HubError> {
        let page = self
            .with_tasks(committee, |board| {
                let threads = match agent {
                    Some(agent) => board.threads_for(agent, state),
                    None => board.threads(state),
                };
                LinkedPage::of(board, threads)
            })
            .await?;
        self.link_downstream(page, Some(viewer)).await
    }

    /// Adds the state of work delivered to other committees that `viewer`
    /// may read. Without a viewer no thread shows its link. No fold is held
    /// while access is checked, and one at a time after that.
    async fn link_downstream(
        &self,
        LinkedPage { mut page, targets }: LinkedPage,
        viewer: Option<Viewer<'_>>,
    ) -> Result<crate::api::ThreadsPage, HubError> {
        let Some(viewer) = viewer else {
            return Ok(page);
        };
        for (dst, roots) in targets {
            if crate::is_conference_stream(&dst)
                || !self
                    .can_access_committee(viewer.person, &dst, viewer.caller)
                    .await?
            {
                continue;
            }
            let linked = self.with_tasks(&dst, |board| {
                for (i, root) in roots {
                    page.threads[i].linked_downstream = board
                        .get(root)
                        .map(|thread| crate::LinkedTaskSummary::from_thread(dst.clone(), thread));
                }
            });
            if let Err(error) = linked.await {
                tracing::debug!(committee = %dst, %error, "threads without their links");
            }
        }
        Ok(page)
    }

    #[cfg(feature = "host")]
    pub(crate) async fn count_unanswered_questions(
        &self,
        committee: &CommitteeId,
        author: &Address,
        is_final_sender: impl Fn(&Address) -> bool,
    ) -> Result<usize, HubError> {
        let cached = self.folded(&self.discussions, committee).await?;
        Ok(cached
            .0
            .open_questions_by(author)
            .filter(|question| !question.answered_by.as_ref().is_some_and(&is_final_sender))
            .count())
    }
}

// Routing may rewrite the committee, sender, recipients or even the entire
// event. Carry the authenticated input to the writer without putting the
// credential, command or fingerprint on the public log.
tokio::task_local! {
    static APPEND_RECEIPT: Arc<AppendReceipt>;
}

pub(crate) struct AppendReceipt {
    #[cfg(feature = "federation")]
    pub(super) treaty: Option<std::sync::Arc<crate::federation::Permit>>,
    atomic: bool,
    #[cfg(feature = "rpc")]
    exchange: Option<(String, serde_json::Value)>,
    pub(crate) window: Option<Arc<super::BudgetWindow>>,
    pub(crate) delegation: Option<crate::procedure::DelegationLink>,
    pub(crate) revocation: Option<EventId>,
    pub(crate) service_task: Option<crate::procedure::TaskRef>,
    pub(crate) slot_key: Option<String>,
    pub(crate) service_expiry: Option<chrono::DateTime<chrono::Utc>>,
    // In-flight admission only. Never serialized or restored from a receipt.
    pub(crate) service_dispatch: Option<(Name, crate::SenatorName)>,
    /// A request that a service sends itself or as an agent it runs.
    pub(crate) service_request: bool,
    committee: CommitteeId,
    id: EventId,
    digest: String,
    command: bool,
}

impl AppendReceipt {
    #[cfg(feature = "rpc")]
    pub(super) fn bind_exchange(&mut self, key: String, value: serde_json::Value) {
        self.atomic = true;
        self.exchange = Some((key, value));
    }

    pub(crate) fn matches_event(&self, event: &NewEvent) -> bool {
        self.id == event.id && self.committee == event.committee
    }

    pub(crate) fn new(principal: &Name, request: &NewEvent) -> Result<Self, HubError> {
        use sha2::{Digest, Sha256};
        let mut input =
            serde_json::to_value((principal, request)).map_err(|e| HubError::Other(Box::new(e)))?;
        // One digest for both forms of an origin: a retry can come after an upgrade.
        if let Some(older) = Origin::of_new(request).and_then(|o| o.older_value()) {
            input[1]["meta"][meta::ORIGIN] = older;
        }
        // Also stable if a downstream consumer enables serde_json/preserve_order.
        input.sort_all_objects();
        let bytes = serde_json::to_vec(&input).map_err(|e| HubError::Other(Box::new(e)))?;
        Ok(Self {
            #[cfg(feature = "federation")]
            treaty: None,
            atomic: false,
            #[cfg(feature = "rpc")]
            exchange: None,
            window: None,
            service_dispatch: None,
            service_request: false,
            delegation: None,
            revocation: None,
            service_task: None,
            slot_key: None,
            service_expiry: None,
            committee: request.committee.clone(),
            id: request.id.clone(),
            digest: hex::encode(Sha256::digest(bytes)),
            command: request
                .meta
                .contains_key(crate::api::ThreadOperation::META_KEY),
        })
    }

    pub(crate) async fn scope<F: Future>(self, future: F) -> F::Output {
        APPEND_RECEIPT.scope(Arc::new(self), future).await
    }

    fn conflict() -> LogError {
        LogError::Invalid(crate::engine::actors::committee::APPEND_CONFLICT.into())
    }

    fn key(&self, committee: &CommitteeId) -> String {
        format!("append-receipt:{committee}:{}", self.id)
    }

    fn value(&self, target: &CommitteeId) -> serde_json::Value {
        serde_json::json!({"v1": self.digest, "target": target})
    }

    // Pre-S4 logs could contain arbitrary user metadata. Only the
    // dedicated slot reservation proves the kernel accepted a bound root.
    pub(super) async fn slot_reserved(&self, hub: &ServerHub) -> Result<bool, HubError> {
        let Some(key) = &self.slot_key else {
            return Ok(false);
        };
        Ok(hub.store.registry_value(key).await.map_err(log_error)?
            == Some(self.value(&self.committee)))
    }

    pub(crate) async fn check_binding(
        &self,
        store: &dyn LogStore,
        target: &CommitteeId,
    ) -> Result<(), LogError> {
        let expected = self.value(target);
        for key in self.keys(target) {
            if let Some(binding) = store.registry_value(&key).await?
                && binding != expected
            {
                return Err(Self::conflict());
            }
        }
        Ok(())
    }

    /// Whether this very command is the one that took the ID. Unlike
    /// [`Self::check_binding`], an ID without a binding is not.
    async fn is_bound(&self, store: &dyn LogStore, target: &CommitteeId) -> Result<bool, LogError> {
        let expected = self.value(target);
        for key in self.keys(target) {
            if store.registry_value(&key).await?.as_ref() != Some(&expected) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // A direct send consumes the ID at both ends. Its resolved destination
    // event must not double as the receipt of a local command there.
    fn keys(&self, target: &CommitteeId) -> impl Iterator<Item = String> {
        std::iter::once(self.key(&self.committee))
            .chain((target != &self.committee).then(|| self.key(target)))
            .chain(self.slot_key.clone())
    }

    pub(crate) async fn reserve(
        &self,
        store: &dyn LogStore,
        target: &CommitteeId,
    ) -> Result<(), LogError> {
        let value = self.value(target);
        let mut claimed = None;
        for key in self.keys(target) {
            if store.insert_registry(&key, value.clone()).await? {
                claimed = Some(key);
            } else if store.registry_value(&key).await?.as_ref() != Some(&value) {
                // Another route won the destination key. Undo only our
                // fresh source reservation. A matching request can run only
                // on this same destination writer, behind us in its mailbox.
                if let Some(source) = claimed {
                    store.put_registry(&source, None).await?;
                }
                return Err(Self::conflict());
            }
        }
        Ok(())
    }

    /// A fully delivered joint can replay directly without calling append.
    pub(crate) async fn check_replay(hub: &ServerHub, prior: &Event) -> Result<(), HubError> {
        if let Ok(receipt) = APPEND_RECEIPT.try_with(Arc::clone) {
            receipt
                .check_binding(hub.store.as_ref(), &prior.committee)
                .await
                .map_err(log_error)?;
        }
        Ok(())
    }

    /// Whether this very command took its ID before.
    pub(crate) async fn was_judged(&self, hub: &ServerHub) -> Result<bool, HubError> {
        let bound = self.is_bound(hub.store.as_ref(), &self.committee).await;
        bound.map_err(log_error)
    }

    /// What this very command stored, if it did. A command is judged once:
    /// whom its names stand for now, who holds an office and what became of
    /// its thread do not matter. The caller has checked who sends it.
    pub(crate) async fn first(&self, hub: &ServerHub) -> Result<Option<Event>, HubError> {
        let key = self.key(&self.committee);
        let bound = hub.store.registry_value(&key).await.map_err(log_error)?;
        let target = bound
            .as_ref()
            .and_then(|bound| CommitteeId::new(bound["target"].as_str()?).ok());
        match target {
            Some(target) if bound == Some(self.value(&target)) => {
                hub.get_by_id(&target, &self.id).await
            }
            // Nobody, or another command, took the ID. The writer decides.
            _ => Ok(None),
        }
    }

    // Older logs have only the resolved event. Compare every field other
    // than the store's stamp. A discussion keeps the originally pinned chair
    // when the same intended chair is resolved again after a succession.
    pub(crate) fn matches(mut expected: NewEvent, stored: &Event) -> bool {
        if expected.thread.is_none()
            && super::ops::chair_discussion::is_filed(stored)
            && let Some(marker) = expected.meta.get_mut(meta::CHAIR_DISCUSSION)
            && marker.is_string()
            && let Some(pin) = stored.meta.get(meta::CHAIR_DISCUSSION)
        {
            *marker = pin.clone();
        }
        // An origin with a child's office has two forms.
        if let Some(origin) = Origin::of_new(&expected)
            && origin.older_value().is_some()
            && Origin::of(stored).as_ref() == Some(&origin)
            && let Some(form) = stored.meta.get(meta::ORIGIN)
        {
            expected.meta.insert(meta::ORIGIN.into(), form.clone());
        }
        expected.into_event(stored.seq, stored.ts) == *stored
    }

    /// [`Self::matches`], but for what the server added to `stored` and would
    /// add differently, or not at all, today.
    fn repeats(&self, mut event: NewEvent, stored: &Event) -> bool {
        secretary::keep_signature(&mut event, stored);
        // The receipt of a forward goes to the author of the thread, who can
        // have become the secretary, or no longer be it.
        if self.command && event.meta.contains_key(meta::FORWARDED_TO) {
            secretary::keep_recipients(&mut event, stored);
        }
        event.keep(stored, &[meta::HANDOFF, meta::IN_PERSON]);
        let given = crate::ExecutionAuthPayload::of(stored).filter(|auth| {
            use crate::ExecutionAuthMode::{Appointed, Speaker};
            matches!(auth.mode, Appointed { .. } | Speaker { .. })
        });
        if let Some(stamp) = given {
            event
                .meta
                .insert(meta::EXECUTION_AUTH.into(), stamp.value());
        }
        event.meta.remove(meta::REDIRECTED);
        let named = crate::Redirected::named_by(&event);
        if let Some(was) = crate::Redirected::of(stored).filter(|was| *was == named) {
            let status = crate::StatusPayload::of(stored);
            crate::Redirected::named(&stored.to, status.as_ref()).put_in(&mut event);
            event
                .meta
                .insert(crate::Redirected::META_KEY.into(), was.value());
            // The desk is told whom it was meant for.
            if let Some(meant) = stored.meta.get(meta::INTENDED) {
                let named = event.meta.entry(meta::INTENDED);
                named.or_insert_with(|| meant.clone());
            }
        }
        Self::matches(event, stored)
    }

    /// Whether the event and its bindings are one write, which the store
    /// itself answers when it is repeated.
    pub(crate) fn is_atomic(&self) -> bool {
        self.atomic || self.slot_key.is_some()
    }

    /// Answer a repeat of `event` from what the log holds under its ID.
    pub(crate) async fn answer(
        &self,
        store: &dyn LogStore,
        event: &NewEvent,
        stored: Event,
    ) -> Result<Appended, LogError> {
        // This very command may have stored it: whatever its names stand for
        // now, it is the same one. Otherwise the content decides.
        let own = event.id == self.id && self.is_bound(store, &event.committee).await?;
        if !own {
            if !self.repeats(event.clone(), &stored) {
                return Err(Self::conflict());
            }
            let (closes, grants) = (self.closes(event), self.grants(event));
            if event.id == self.id || closes || grants {
                if !closes && self.is_taken(store, event).await? {
                    return Err(Self::conflict());
                }
                // An event without a binding predates scoped receipts. A bad
                // retry must not claim its key.
                if grants {
                    self.reserve(store, &event.committee).await?;
                } else {
                    self.check_binding(store, &event.committee).await?;
                }
            }
        }
        Ok(Appended {
            event: stored,
            duplicate: true,
        })
    }

    /// A close writes its optional decision first.
    fn closes(&self, event: &NewEvent) -> bool {
        self.command && event.kind == Kind::Decision
    }

    /// Authorization uses a single stored decision across issuers.
    fn grants(&self, event: &NewEvent) -> bool {
        self.command
            && event.thread.is_some()
            && (event.meta.contains_key(meta::EXECUTION_REFUSED)
                || crate::access::authority::is_stamped(&event.meta))
    }

    /// Whether another command has stored an event under the ID of this one,
    /// which stores `event` elsewhere or under another ID.
    async fn is_taken(&self, store: &dyn LogStore, event: &NewEvent) -> Result<bool, LogError> {
        let redirected = event.committee != self.committee || event.id != self.id;
        Ok(redirected && store.get_by_id(&self.committee, &self.id).await?.is_some())
    }

    /// Store a new event.
    pub(crate) async fn append(
        &self,
        store: &dyn LogStore,
        event: NewEvent,
    ) -> Result<Appended, LogError> {
        // Refuse unrepresentable SQL thread numbers before reserving an ID.
        if let Some(seq) = event.thread
            && i64::try_from(seq.0).is_err()
        {
            return Err(LogError::Invalid(format!("seq {seq} exceeds i64::MAX")));
        }
        // Service roots, worker slots, claims, outcomes and revocations
        // have a single, unmodified destination. Commit the event and every
        // binding as one operation, including on cancellation or a lost reply.
        if self.is_atomic() {
            if !self.matches_event(&event) {
                return Err(Self::conflict());
            }
            let value = self.value(&event.committee);
            let mut bindings: Vec<_> = self
                .keys(&event.committee)
                .map(|k| (k, value.clone()))
                .collect();
            #[cfg(feature = "rpc")]
            bindings.extend(self.exchange.clone());
            if let Some(w) = &self.window {
                bindings.push((w.marker(), serde_json::Value::Bool(true)));
            }
            #[cfg(feature = "federation")]
            if self.treaty.as_ref().is_some_and(|t| !t.live()) {
                return Err(LogError::Invalid(crate::engine::auth::GRANT_LAPSED.into()));
            }
            return store
                .append_bound(event, &bindings)
                .await?
                .ok_or_else(Self::conflict);
        }
        // Other derived deliveries are checked against their own stored
        // event, never bound as new inputs.
        if event.id == self.id || self.closes(&event) || self.grants(&event) {
            if self.is_taken(store, &event).await? {
                return Err(Self::conflict());
            }
            // Reserve a new command before the first effect, even if the
            // client drops its reply channel.
            self.reserve(store, &event.committee).await?;
        }
        let result = store.append(event.clone()).await?;
        if result.duplicate && !self.repeats(event, &result.event) {
            return Err(Self::conflict());
        }
        Ok(result)
    }
}

impl ServerHub {
    pub(super) async fn resolve_and_append(
        &self,
        mut event: NewEvent,
    ) -> Result<Appended, HubError> {
        self.resolve_wildcards(&mut event).await?;
        self.append(event).await
    }

    /// The recipients [`Self::resolve_and_append`] would store `event` with.
    pub(super) async fn stored_recipients(
        &self,
        mut event: NewEvent,
    ) -> Result<Vec<Address>, HubError> {
        self.resolve_wildcards(&mut event).await?;
        self.settle_recipients(&mut event).await?;
        Ok(event.to)
    }

    async fn resolve_wildcards(&self, event: &mut NewEvent) -> Result<(), HubError> {
        if event.to.iter().any(Address::is_wildcard) {
            let candidates = self.committee_agents(&event.committee).await?;
            event.to = self
                .roster()
                .await?
                .resolve_recipients_among(&event.to, &candidates)?;
        }
        Ok(())
    }

    /// Whether `owner` can be reached through an agent on the committee: a
    /// delegation is present while any one of its agents is connected.
    pub(super) async fn delegation_presence(
        &self,
        committee: &CommitteeId,
        owner: &Name,
    ) -> Result<DelegationPresence, HubError> {
        let roster = self.roster().await?;
        let agents = roster.agents_of(owner);
        if agents.is_empty() {
            return Ok(DelegationPresence::NoAgents);
        }
        for agent in agents {
            if self.is_agent_connected(committee, agent).await {
                return Ok(DelegationPresence::Present);
            }
        }
        Ok(DelegationPresence::Absent)
    }

    /// Add a secretary the text calls, and put each agent in place of its
    /// alias, once.
    async fn settle_recipients(&self, event: &mut NewEvent) -> Result<(), HubError> {
        self.add_secretary_summon(event).await?;
        {
            // An alias stands for its agent, resolved from the committee the
            // event is written on; one several agents have, none of them
            // here, is refused with its candidates.
            let mut changed = false;
            for recipient in &mut event.to {
                if let Address::Senator(name) = recipient {
                    let primary = self.primary_name(name, &event.committee).await?;
                    changed |= primary != *name;
                    *name = primary;
                }
            }
            if changed || event.meta.contains_key(meta::SECRETARY_SUMMON) {
                let mut seen = std::collections::BTreeSet::new();
                event.to.retain(|address| seen.insert(address.clone()));
            }
        }
        Ok(())
    }

    /// A stored event names concrete senators, so one still holding
    /// `senator::*` is rejected (use `Admin::resolve_and_append`),
    /// and a sender that may not change state (a guest) cannot write a kind
    /// or a meta key that does.
    pub(super) async fn append(&self, mut event: NewEvent) -> Result<Appended, HubError> {
        event.meta.remove(meta::SECRETARY_SUMMON);
        event.meta.remove(meta::SECRETARY_DELIVERY);
        self.sign_secretary_reply(&mut event).await?;
        self.settle_recipients(&mut event).await?;
        if !event.is_resolved() {
            return Err(HubError::Rejected(
                "an address is still senator::*; resolve it before appending".into(),
            ));
        }
        check_may_change_state(&event).map_err(HubError::Rejected)?;
        // An approval names one seat, but the text may call the secretary too.
        // Nothing changes the recipients after this.
        if event.meta.contains_key(meta::THREAD_FORWARD)
            && event.meta.contains_key(meta::EXECUTION_AUTH)
            && event.to.len() != 1
        {
            return Err(HubError::Rejected(
                "the forward calls the secretary, but execution is authorized for one named senator: this call stored nothing; send a new request instead".into(),
            ));
        }
        let receipt = APPEND_RECEIPT.try_with(Arc::clone).ok();
        let owed = (event.thread.is_none()).then(|| self.owed(&event.committee, &event.id));
        let Stored {
            appended,
            untriaged,
        } = match self.commit_scoped(event, receipt).await {
            Ok(stored) => stored,
            Err(error) => {
                if let (HubError::Rejected(_), Some(owed)) = (&error, owed) {
                    owed.settled();
                }
                return Err(error);
            }
        };
        // Dropped here, it is left to the task.
        let owed = owed.filter(|_| !untriaged);
        self.follow(&appended, owed).await?;
        Ok(appended)
    }

    /// Answer a repeat of the command that stored `event`. It does what the
    /// first call could not.
    pub(super) async fn follow_again(&self, event: Event) -> Result<Appended, HubError> {
        let owed = (event.thread.is_none()).then(|| self.owed(&event.committee, &event.id));
        let repeat = Appended {
            event,
            duplicate: true,
        };
        self.follow(&repeat, owed).await?;
        Ok(repeat)
    }

    /// The server's own follow-up to a durable, admitted event. It runs
    /// without the caller's bearer: revoking it now must not strand them.
    async fn follow(
        &self,
        appended: &Appended,
        owed: Option<follow_ups::Owed<'_>>,
    ) -> Result<(), HubError> {
        crate::engine::auth::consequence(async {
            if !appended.duplicate
                && let Some(agent) = appended.event.from.as_senator()
            {
                self.name_session(&appended.event.committee, agent, None)
                    .await;
            }
            if let Some(owed) = owed {
                let root = &appended.event;
                let followed = if appended.duplicate {
                    // A repeat does what the first call could not. It writes
                    // no note about the child Senate: the root may have
                    // reached it long ago.
                    self.triage_root(root, true).await.map(drop)
                } else {
                    self.note_offline_child_hold(root).await.map(drop)
                };
                match followed {
                    Ok(()) => owed.settled(),
                    Err(e) => tracing::warn!(
                        committee = %appended.event.committee,
                        seq = %appended.event.seq,
                        "following up on a root failed: {e}"
                    ),
                }
            }
            self.deliver_secretary_summon(&appended.event).await?;
            if let Err(e) = self.relay_answer(&appended.event).await {
                tracing::warn!(
                    committee = %appended.event.committee,
                    seq = %appended.event.seq,
                    "relaying the answer back to where it was asked: {e}"
                );
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn read(
        &self,
        committee: &CommitteeId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Event>, HubError> {
        self.store
            .read(committee, after, limit)
            .await
            .map_err(log_error)
    }

    pub(super) async fn get(
        &self,
        committee: &CommitteeId,
        seq: Seq,
    ) -> Result<Option<Event>, HubError> {
        self.store.get(committee, seq).await.map_err(log_error)
    }

    pub(super) fn subscribe_joins(
        &self,
    ) -> Option<broadcast::Receiver<(CommitteeId, SenatorName)>> {
        Some(self.joins.subscribe())
    }

    pub(super) fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    pub(super) async fn committees(&self) -> Result<Vec<CommitteeId>, HubError> {
        let mut committees = self.store.committees().await.map_err(log_error)?;
        committees.retain(|committee| !crate::is_conference_stream(committee));
        Ok(committees)
    }

    pub(super) async fn roster(&self) -> Result<Arc<Roster>, HubError> {
        Ok(self.seats.snapshot())
    }

    /// The agents with a seat on the committee: seated in this Senate, and
    /// with a presence there (in any state) or a stream or heartbeat on it
    /// now. `senator::*` reaches one of them.
    pub(super) async fn committee_agents(
        &self,
        committee: &CommitteeId,
    ) -> Result<Vec<SenatorName>, HubError> {
        let page = self.presence(committee).await?;
        Ok(self.agents_with_presence(committee, &page, &self.roster_now()))
    }

    /// An open stream, and either a heartbeat or the stream's opening within
    /// `presence_grace_secs` (so a sleeping laptop's half-open stream stops
    /// counting once its heartbeats stop).
    pub(super) async fn is_agent_connected(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> bool {
        self.presence.is_connected(committee, agent)
    }

    pub(super) async fn cursor(
        &self,
        committee: &CommitteeId,
        name: &str,
    ) -> Result<Seq, HubError> {
        Ok(self
            .store
            .cursor(committee, &CursorOwner::Hub, name)
            .await
            .map_err(log_error)?
            .unwrap_or(Seq::ZERO))
    }

    pub(super) async fn set_cursor(
        &self,
        committee: &CommitteeId,
        name: &str,
        seq: Seq,
    ) -> Result<(), HubError> {
        self.store
            .set_cursor(committee, &CursorOwner::Hub, name, seq)
            .await
            .map_err(log_error)
    }

    pub(super) async fn epoch(&self) -> Result<String, HubError> {
        Ok(self.epoch.clone())
    }

    pub(super) async fn put_mirror(&self, mirror: MirrorRef) -> Result<(), HubError> {
        self.store.put_mirror(mirror).await.map_err(log_error)
    }

    pub(super) async fn registry(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, serde_json::Value)>, HubError> {
        let mut entries = self.store.registry(prefix).await.map_err(log_error)?;
        // A broad query (including an empty prefix) must not reveal
        // private command fingerprints.
        entries.retain(|(key, _)| !key.starts_with(registry::APPEND_RECEIPT));
        Ok(entries)
    }

    /// The value under exactly `key`. The caller has checked the key.
    pub(super) async fn registry_value(
        &self,
        key: &str,
    ) -> Result<Option<serde_json::Value>, HubError> {
        self.store.registry_value(key).await.map_err(log_error)
    }

    pub(super) async fn put_registry(
        &self,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Result<(), HubError> {
        if registry::is_privileged(key) {
            return Err(HubError::Rejected(
                "use the authorized registration operation for this key".into(),
            ));
        }
        if joint::is_joint(key) {
            let (store, key) = (self.store.clone(), key.to_owned());
            return self
                .change_joints(async move { store.put_registry(&key, value).await })
                .await;
        }
        self.store.put_registry(key, value).await.map_err(log_error)
    }

    pub(super) async fn mirrors_of_seq(
        &self,
        committee: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Result<Vec<MirrorRef>, HubError> {
        self.store
            .mirrors_of_seq(committee, seq, platform)
            .await
            .map_err(log_error)
    }

    pub(super) async fn mirror_of_message(
        &self,
        platform: &str,
        message_ref: &str,
    ) -> Result<Option<MirrorRef>, HubError> {
        self.store
            .mirror_of_message(platform, message_ref)
            .await
            .map_err(log_error)
    }

    pub(super) async fn thread(
        &self,
        committee: &CommitteeId,
        root: Seq,
    ) -> Result<Vec<Event>, HubError> {
        self.store.thread(committee, root).await.map_err(log_error)
    }

    pub(super) async fn bindings(&self) -> Result<Vec<Event>, HubError> {
        self.store.bindings().await.map_err(log_error)
    }

    pub(super) async fn search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
    ) -> Result<Vec<Event>, HubError> {
        self.store
            .search(committee, query, limit)
            .await
            .map_err(log_error)
    }

    /// Searches the memory folded with the cached brief, after folding what
    /// is new: one fold, rebuilt from the log on start.
    pub(super) async fn memory_search(
        &self,
        committee: &CommitteeId,
        query: &str,
        limit: usize,
        all: bool,
    ) -> Result<Vec<MemoryHit>, HubError> {
        Ok(self
            .folded(&self.briefs, committee)
            .await?
            .memory()
            .search(query, limit, all))
    }

    /// Folds what the committee committed since the cached builder's head;
    /// the presence section is the writer's live view.
    pub(super) async fn brief(&self, committee: &CommitteeId) -> Result<Brief, HubError> {
        let mut brief = self.folded(&self.briefs, committee).await?.brief();
        match self.presence(committee).await {
            Ok(page) => brief.presence = page.agents,
            Err(e) => tracing::debug!(%committee, "brief with the logged presence: {e}"),
        }
        Ok(brief)
    }

    /// Reads the committee's task board where it is, brought up to the log's
    /// head. `read` cannot wait, so the board is never held across a call.
    pub(super) async fn with_tasks<R>(
        &self,
        committee: &CommitteeId,
        read: impl FnOnce(&TaskBoard) -> R,
    ) -> Result<R, HubError> {
        let tasks = self.folded(&self.tasks, committee).await?;
        Ok(read(&tasks))
    }

    /// A copy of the whole board, finished threads included, for
    /// `Admin::tasks`. The server itself uses [`ServerHub::with_tasks`].
    pub(super) async fn tasks(&self, committee: &CommitteeId) -> Result<TaskBoard, HubError> {
        self.with_tasks(committee, TaskBoard::clone).await
    }

    pub(super) async fn latest_checkpoint(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<CheckpointRecord>, HubError> {
        let cached = self.folded(&self.checkpoints, committee).await?;
        Ok(cached.latest(agent).cloned())
    }

    pub(super) fn workspace_display_template(
        &self,
    ) -> Option<&crate::committee_seat::WorkspaceDisplayTemplate> {
        self.seat_policy.workspace_display_template.as_ref()
    }

    pub(super) async fn committee_chair(
        &self,
        committee: &CommitteeId,
    ) -> Result<Option<SenatorName>, HubError> {
        Ok(self.chair(committee).await?.chair)
    }

    pub(super) async fn presence(&self, committee: &CommitteeId) -> Result<PresencePage, HubError> {
        let answer = self.ask_writer(committee, CommitteeMsg::Presence).await?;
        self.presence_page(committee, answer).await
    }

    /// Who is where on each of `committees`, for [`Self::presence_page`]. The
    /// writers are asked at the same time. One that does not answer is not in
    /// the map, and all of those cost one timeout together.
    pub(crate) async fn presences(
        &self,
        committees: &[CommitteeId],
    ) -> Result<HashMap<CommitteeId, (Seq, Vec<AgentPresence>)>, HubError> {
        let deadline = tokio::time::Instant::now() + CALL_TIMEOUT;
        let asked = stream::iter(committees.to_vec()).map(|committee| async move {
            let answer = self.ask_writer(&committee, CommitteeMsg::Presence);
            match tokio::time::timeout_at(deadline, answer).await {
                Ok(Ok(answer)) => Ok(Some((committee, answer))),
                Ok(Err(HubError::Unavailable(why))) if why != crate::engine::ops::STOPPED => {
                    tracing::debug!(%committee, "listed without its writer: {why}");
                    Ok(None)
                }
                Ok(Err(error)) => Err(error),
                Err(_) => Ok(None),
            }
        });
        let answers = asked.buffer_unordered(ASKED_AT_ONCE);
        answers.try_filter_map(async |a| Ok(a)).try_collect().await
    }

    /// Where `agent` is as far as its streams and heartbeats tell, for a
    /// committee whose writer does not answer. That it paused, or that its
    /// work was given to another, only the writer knows.
    pub(crate) fn last_presence(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> PresenceState {
        if self.presence.is_connected(committee, agent) {
            PresenceState::Online
        } else if self.presence.last_activity(committee, agent).0.is_some() {
            PresenceState::Disconnected
        } else {
            PresenceState::Absent
        }
    }

    pub(crate) async fn presence_page(
        &self,
        committee: &CommitteeId,
        (head, mut agents): (Seq, Vec<AgentPresence>),
    ) -> Result<PresencePage, HubError> {
        let duties = self.duties(committee).await?;
        for p in &mut agents {
            p.duty = duties.get(&p.agent).cloned();
        }
        Ok(PresencePage {
            agents,
            head,
            duties,
        })
    }

    pub(super) async fn mark_taken_over(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
    ) -> Result<Option<Event>, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::TakeOver {
            agent: agent.clone(),
            reply,
        })
        .await?
        .map_err(HubError::Rejected)
    }

    pub(super) async fn reassign(
        &self,
        committee: &CommitteeId,
        agent: &SenatorName,
        new_owner: &SenatorName,
        by: &Name,
    ) -> Result<Option<Event>, HubError> {
        self.ask_writer(committee, |reply| CommitteeMsg::Reassign {
            agent: agent.clone(),
            new_owner: new_owner.clone(),
            by: by.clone(),
            reply,
        })
        .await?
        .map_err(HubError::Rejected)
    }
}

// These start the engine to reach its hub.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Server, ServerConfig};
    use crate::storage::MemoryStore;
    use crate::{Principal, RosterConfig, roster::SeatedAgent};

    #[tokio::test]
    async fn a_committee_with_only_a_connected_agent_is_here()
    -> Result<(), Box<dyn std::error::Error>> {
        let person = Name::new("alice")?;
        let agent: SenatorName = "worker".parse()?;
        let roster = RosterConfig {
            principals: vec![Principal::new(person.clone())],
            agents: vec![SeatedAgent::new(agent.clone(), person)],
            ..Default::default()
        };
        let config = ServerConfig::new(roster, Vec::new());
        let running = Server::builder(config, Arc::new(MemoryStore::new()))
            .start_embedded()
            .await?;
        let hub = running.test_hub();
        let (from, quiet) = (CommitteeId::new("ios")?, CommitteeId::new("quiet")?);
        let name: Locator = "quiet::senator::worker".parse()?;
        let sight = Sight::On(&from, None);
        assert_eq!(
            hub.resolve(&name, Some(&from), sight).await?,
            Resolved::Elsewhere
        );
        let (sender, _stream) = mpsc::channel(1);
        hub.presence.add(&quiet, &agent, 1, sender.downgrade());
        let found = hub.resolve(&name, Some(&from), sight).await?;
        assert!(matches!(found, Resolved::Here { committee, .. } if committee == quiet));
        assert!(!hub.committee_exists(&quiet).await?);
        running.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_private_committee_without_a_writer_is_still_private()
    -> Result<(), Box<dyn std::error::Error>> {
        let person = Name::new("alice")?;
        let store = Arc::new(MemoryStore::new());
        let config = ServerConfig::new(RosterConfig::default(), Vec::new());
        let running = Server::builder(config, store).start_embedded().await?;
        let hub = running.test_hub();
        let (room, absent) = (CommitteeId::new("room")?, CommitteeId::new("absent")?);
        let change = crate::CommitteeVisibility {
            private: true,
            members: Vec::new(),
            owner: Some(person.clone()),
            by: person,
        };
        let seen = VisibilitySeen {
            exists: false,
            changed_at: None,
        };
        hub.set_committee_visibility(&room, change, seen, EventId::new())
            .await?;
        let writer = hub.registry.get(&room).unwrap();
        writer.stop_and_wait(None, None).await?;
        assert!(hub.registry.get(&room).is_none());
        assert!(hub.is_committee_private(&room).await?);
        assert!(hub.registry.get(&room).is_some());
        // A committee without a log is public, and gets no writer.
        assert!(!hub.is_committee_private(&absent).await?);
        assert!(hub.registry.get(&absent).is_none());
        running.shutdown().await?;
        Ok(())
    }

    /// A writer that is gone with its Senate is not one that does not answer.
    #[tokio::test]
    async fn a_stopped_senate_is_not_listed_without_its_writers()
    -> Result<(), Box<dyn std::error::Error>> {
        let config = ServerConfig::new(RosterConfig::default(), Vec::new());
        let running = Server::builder(config, Arc::new(MemoryStore::new()))
            .start_embedded()
            .await?;
        let hub = running.test_hub();
        let room = [CommitteeId::new("room")?];
        assert!(hub.presences(&room).await?.contains_key(&room[0]));
        running.shutdown().await?;
        let error = hub.presences(&room).await.unwrap_err();
        assert!(matches!(error, HubError::Unavailable(why) if why == crate::engine::ops::STOPPED));
        Ok(())
    }

    /// A call that is under way at a stop finds the store gone.
    #[cfg(feature = "log")]
    #[tokio::test]
    async fn a_store_that_its_senate_gave_up_is_called_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("log.db").display());
        let store = crate::storage::connect(&url).await.unwrap();
        let read = async |store: &dyn LogStore| {
            let error = log_error(store.epoch().await.unwrap_err());
            matches!(error, HubError::Unavailable(told) if told == crate::engine::ops::STOPPED)
        };
        let lease = store.acquire_engine().await.unwrap().unwrap();
        let engine = lease.store();
        lease.release().await;
        assert!(read(engine.as_ref()).await);
        store.close().await.unwrap();
        assert!(read(store.as_ref()).await);
    }
}
