//! Start, supervise and shut down a local engine.

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

#[cfg(feature = "log")]
use crate::storage::EngineLease;
use crate::storage::LogStore;
use crate::{Roster, SenatorName};
use ractor::{Actor, ActorCell};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::engine::actors::presence::Presence;
use crate::engine::actors::supervisor::{Registry, SenateSupervisor, SupervisorArgs};
use crate::engine::auth::{Authenticate, StaticTokens};
use crate::engine::config::{ConfigError, ServerConfig};
use crate::engine::hub::{BROADCAST_CAPACITY, ServerHub};
use crate::engine::office::{self, default_built_in_name};
use crate::engine::registry;
use crate::engine::seats::Seats;
use crate::engine::service::{
    DelegatedWork, ServiceExecutionPolicy, ServiceExecutor, ServiceWork, TaskWork,
};

/// How long a shutdown waits for each stage.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("claiming the log for this server: {0}")]
    Ownership(#[source] crate::storage::LogError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[cfg(feature = "host")]
    #[error("binding {addr}: {source}")]
    Bind {
        addr: String,
        source: std::io::Error,
    },
    #[cfg(feature = "host")]
    #[error("serving transport: {0}")]
    Serve(std::io::Error),
    #[error("starting the supervision tree: {0}")]
    Spawn(String),
    #[error("loading senator aliases: {0}")]
    Aliases(String),
    #[error("loading roster registry: {0}")]
    Registry(#[from] crate::storage::LogError),
    #[error("reading the log's epoch: {0}")]
    Epoch(String),
    #[error("engine task: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("shutdown timed out waiting for {0}")]
    ShutdownTimeout(&'static str),
}

pub struct Server;

// Also stop the tree if the caller cancels startup at an await point.
struct Starting(Option<ActorCell>);

impl Drop for Starting {
    fn drop(&mut self) {
        if let Some(supervisor) = self.0.take() {
            supervisor.stop(None);
        }
    }
}

impl Server {
    /// A server over `store`, with the two seams a private layer may replace:
    /// [`ServerBuilder::auth`] and [`ServerBuilder::roster`].
    pub fn builder(config: ServerConfig, store: Arc<dyn LogStore>) -> ServerBuilder {
        ServerBuilder {
            config,
            store,
            auth: None,
            roster: None,
            service_speaker: None,
            mandates: Ok(Default::default()),
            triaged: false,
            built_in: None,
            identity: None,
            product_version: env!("CARGO_PKG_VERSION"),
        }
    }
}

/// Assembles a [`Server`].
///
/// - **Authentication** ([`Authenticate`]): bearer token to person. Default:
///   [`StaticTokens`] from `config.tokens`.
/// - **Roster**: the people, and the agents seated from the start. Default:
///   `config.roster`. A layer whose people live elsewhere builds the
///   [`Roster`] itself. Agents are seated when they connect.
pub struct ServerBuilder {
    config: ServerConfig,
    store: Arc<dyn LogStore>,
    auth: Option<Arc<dyn Authenticate>>,
    roster: Option<Roster>,
    service_speaker: Option<crate::engine::ServiceSpeakerPolicy>,
    pub(in crate::engine) mandates: Result<crate::engine::MandateRegistry, ConfigError>,
    triaged: bool,
    built_in: Option<SenatorName>,
    identity: Option<crate::SenateId>,
    product_version: &'static str,
}

impl ServerBuilder {
    /// Pin a trusted host-supplied organization ID. Cannot replace the
    /// binding of an existing store or recover any grants.
    pub fn identity(mut self, id: crate::SenateId) -> Self {
        self.identity = Some(id);
        self
    }

    /// Only the owner constructing this runtime can ask for an Admin.
    pub async fn start_administered(
        self,
        grant: crate::engine::Administration,
    ) -> Result<(crate::engine::Kernel, crate::engine::Admin), ServerError> {
        let kernel = self.start_embedded().await?;
        let admin = kernel.admin_handle(grant);
        Ok((kernel, admin))
    }
    /// The embedding application's release, reported by Me. Independent of wire compatibility.
    pub fn product_version(mut self, version: &'static str) -> Self {
        self.product_version = version;
        self
    }

    /// Authenticate with `auth` instead of the configured tokens. With this
    /// set, `config.tokens` is not read.
    pub fn auth(mut self, auth: Arc<dyn Authenticate>) -> Self {
        self.auth = Some(auth);
        self
    }

    /// Start from `roster` instead of the configured one. With this set,
    /// `config.roster` is not read.
    pub fn roster(mut self, roster: Roster) -> Self {
        self.roster = Some(roster);
        self
    }

    /// Explicitly allow a local Service Speaker to request work on named
    /// routes. Omit this setting to keep service requests disabled. Startup
    /// validates the policy against the resolved roster before serving calls.
    pub fn service_speaker(mut self, policy: crate::engine::ServiceSpeakerPolicy) -> Self {
        self.service_speaker = Some(policy);
        self
    }

    /// Register a fixed callback. All registrations require distinct
    /// policy IDs, including across fixed and task-bound modes.
    pub fn service_executor<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(ServiceWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(Ok(ServiceExecutor::new(policy, callback)))
    }

    /// Authorize a task-bound callback. Register one per policy, reusing
    /// the same scope for multiple operations when appropriate.
    pub fn mandate<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(TaskWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(Ok(ServiceExecutor::bound(policy, callback)))
    }

    /// Allow this chair to delegate one level to the specified workers.
    /// Parent and children spend separate slots from the same run budget.
    /// The worker set is part of the immutable policy fingerprint.
    pub fn delegable_mandate<F, Fut>(
        self,
        policy: ServiceExecutionPolicy,
        workers: impl IntoIterator<Item = SenatorName>,
        callback: F,
    ) -> Self
    where
        F: Fn(DelegatedWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.install_executor(ServiceExecutor::delegable(policy, workers, callback))
    }

    /// Compatibility spelling for [Self::mandate].
    pub fn task_executor<F, Fut>(self, policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(TaskWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.mandate(policy, callback)
    }

    fn install_executor(mut self, executor: Result<ServiceExecutor, ConfigError>) -> Self {
        self.mandates = self.mandates.and_then(|mut registry| {
            registry.register(executor?)?;
            Ok(registry)
        });
        self
    }

    /// Say that a Speaker attached to this server's hub judges task roots
    /// (`/v1/me`'s [`triaged`](crate::api::Me::triaged)). Off by
    /// default: the server alone judges nothing, and a bridge that waited
    /// for a verdict would hold every question for nothing. Whoever attaches
    /// the built-in Speaker turns it on.
    pub fn triaged(mut self, triaged: bool) -> Self {
        self.triaged = triaged;
        self
    }

    /// Say that the daemon runs the built-in session beside this server's
    /// hub, under the flat name `name` (`None`: it does not run). It is a
    /// senator of the roster ([`Roster::with_built_in`]), run by the
    /// Speaker's principal; it is the Speaker when the configuration names
    /// it, or names no Speaker at all (an unattended root, as a Senate
    /// configured before Speakers were named had it); else it works the
    /// desk of whoever lists it as a secretary.
    pub fn built_in_session(mut self, name: Option<SenatorName>) -> Self {
        self.built_in = name;
        self
    }

    /// The older form of [`ServerBuilder::built_in_session`]: the built-in
    /// session runs under its default name, `secretary`.
    pub fn built_in_speaker(self, built_in: bool) -> Self {
        self.built_in_session(built_in.then(default_built_in_name))
    }

    /// Claim the log, recover the roster and writers, then start the schedules.
    /// Call [`crate::engine::Embedded::client`] to access authenticated operations.
    pub async fn start_embedded(self) -> Result<crate::engine::Embedded, ServerError> {
        let Launched {
            core,
            ops,
            epoch: (),
            bound: (),
            ..
        } = self.launch(false, |_| Ok(()), async { Ok(()) }).await?;
        Ok(crate::engine::Embedded::new(core, ops))
    }

    /// The one startup path, whatever serves the result. `check_epoch` checks the
    /// log's epoch before anything starts (the HTTP layer stamps it on every
    /// response); `bind` binds the listener, if any, once the writers run
    /// and before the schedules start. A failure at either stops what had
    /// started.
    pub(in crate::engine) async fn launch<E, T>(
        self,
        machine: bool,
        check_epoch: impl FnOnce(&str) -> Result<E, ServerError>,
        bind: impl Future<Output = Result<T, ServerError>>,
    ) -> Result<Launched<E, T>, ServerError> {
        let Self {
            config,
            store,
            auth,
            roster,
            service_speaker,
            mandates,
            triaged,
            built_in,
            product_version,
            identity,
        } = self;
        let mut mandates = mandates?;
        config.validate_intervals()?;
        // Claim the actual store (which may differ from config.database_url)
        // before any registry reads, migrations or writer recovery.
        #[cfg(feature = "log")]
        let lease = store
            .acquire_engine()
            .await
            .map_err(ServerError::Ownership)?;
        #[cfg(feature = "log")]
        let store = lease.as_ref().map_or(store, EngineLease::store);
        let auth: Arc<dyn Authenticate> = match auth {
            Some(auth) => auth,
            // Only what is not replaced is read from, and so checked in,
            // the configuration.
            None => Arc::new(StaticTokens::new(&config.tokens)?),
        };
        let roster = match roster {
            Some(roster) => roster.to_config(),
            None => config.roster.clone(),
        };
        let (mut roster, notes) = office::settle(
            roster,
            config.parent.as_ref(),
            built_in.clone(),
            config.locale,
        )?;
        let inferred_speaker = roster.defer_inferred_speaker();
        // What was registered at runtime, over the configuration's: who
        // runs each agent, the secretaries, the child Senates.
        let loaded = load_registry(store.as_ref(), &mut roster).await?;
        if let Some(policy) = &service_speaker {
            policy.validate(&roster)?;
        }
        if config.has_former_delegation() {
            tracing::warn!(
                "[delegation] no longer issues budgets; its max_children only caps service runs. Set service_run_limit instead"
            );
        }
        mandates.check(
            &roster,
            service_speaker.as_ref(),
            config.effective_service_run_limit(),
        )?;
        let speaker = roster
            .speaker_seat(built_in.is_some())
            .map_err(|e| ConfigError::Invalid(format!("the Speaker: {e}")))?;
        if let Some(office) = roster.office() {
            tracing::info!(speaker = %office.speaker, kind = ?office.kind, desk = ?office.desk, "the Speaker's office");
        }
        #[cfg(feature = "fixture")]
        let mut said = Vec::with_capacity(notes.len());
        for note in notes {
            if registry::first_time(store.as_ref(), &note.key).await {
                match note.level {
                    office::Level::Info => tracing::info!("{}", note.text),
                    office::Level::Warn => tracing::warn!("{}", note.text),
                }
            } else {
                tracing::debug!("{}", note.text);
            }
            #[cfg(feature = "fixture")]
            said.push(note.text);
        }
        let aliases = registry::aliases(store.as_ref())
            .await
            .map_err(|e| ServerError::Aliases(e.to_string()))?;
        for q in aliases.iter() {
            // An alias can predate the agent's first committee event.
            reserve_name(&mut roster, &q.primary);
        }
        for q in aliases.iter() {
            if roster.knows(&q.alias) || !roster.is_agent(&q.primary) {
                return Err(ServerError::Aliases(format!(
                    "invalid stored alias {q} for {}",
                    q.primary
                )));
            }
        }
        let seats = Arc::new(Seats::new(roster));
        seats.set_appointed_authority(registry::appointed_authority(store.as_ref()).await?);
        let epoch = store
            .epoch()
            .await
            .map_err(|e| ServerError::Epoch(e.to_string()))?;
        let checked_epoch = check_epoch(&epoch)?;
        let senate_id = registry::organization_id(store.as_ref(), identity).await?;
        if let Some(speaker) = &service_speaker {
            mandates
                .bind(store.as_ref(), speaker, crate::storage::now())
                .await?;
        }

        let (events, _) = broadcast::channel(BROADCAST_CAPACITY);
        let presence = Arc::new(Presence::new(config.presence_grace()));
        let registry = Arc::new(Registry::new(config.watchdog.enabled));
        let (supervisor, supervisor_task) = Actor::spawn(
            None,
            SenateSupervisor,
            SupervisorArgs {
                store: store.clone(),
                events: events.clone(),
                presence: presence.clone(),
                registry: registry.clone(),
                leases: config.lease_timing(),
                seats: seats.clone(),
            },
        )
        .await
        .map_err(|e| ServerError::Spawn(e.to_string()))?;
        let mut starting = Starting(Some(supervisor.get_cell()));
        tracing::info!(%epoch, "log epoch");
        let hub = Arc::new(ServerHub {
            #[cfg(feature = "federation")]
            federation: Default::default(),
            senate_id,
            store: store.clone(),
            epoch,
            supervisor: supervisor.clone(),
            registry,
            events,
            joins: broadcast::channel(1024).0,
            presence,
            seats,
            locale: config.locale,
            seat_duty_policy: config.seat_duty_policy,
            seat_policy: config.seat_policy.clone(),
            owners: config.owners.clone(),
            speaker,
            built_in_triages: AtomicBool::new(built_in.is_some()),
            built_in,
            built_in_committee_triage: RwLock::default(),
            external_triagers: RwLock::default(),
            #[cfg(feature = "fixture")]
            notes: said,
            children: RwLock::new(loaded),
            aliases: Arc::new(tokio::sync::RwLock::new(aliases)),
            joint_gate: Arc::default(),
            open_joints: Default::default(),
            scope_gate: Arc::default(),
            #[cfg(feature = "host")]
            conference_gate: Arc::default(),
            #[cfg(feature = "host")]
            closings: Default::default(),
            follow_ups: Default::default(),
            conference_changes: tokio::sync::watch::channel(()).0,
            secretary_updates: Arc::default(),
            secretary_gate: Arc::default(),
            senate: config.senate_name(),
            parent: RwLock::new(config.parent.clone()),
            next_conn: AtomicU64::new(1),
            briefs: Mutex::default(),
            tasks: Mutex::default(),
            discussions: Mutex::default(),
            checkpoints: Mutex::default(),
            dockets: Mutex::default(),
            chairs: Mutex::default(),
            chair_dockets: Mutex::default(),
            duties: Mutex::default(),
            seat_grants: Mutex::default(),
            governance: Mutex::default(),
            governance_gate: tokio::sync::Mutex::new(()),
            seat_gates: Default::default(),
            order_engine: std::sync::Mutex::new(std::sync::Weak::new()),
        });

        let ready = async {
            // Every committee's writer runs its presence leases, so start them all
            // now: after a restart an agent that never comes back must still go
            // `disconnected` and `absent`. Starting one also seats again the
            // agents its log has seen, so this finishes before anything is
            // served: the roster the hub hands the Speaker, and the agents
            // `/v1/me` lists, are complete from the first request.
            hub.clone()
                .start_writers()
                .await
                .map_err(|error| ServerError::Spawn(error.to_string()))?;
            // Both the registry and every committee's replay now reserve
            // historical names. Only a new name can take the default owner.
            if let Some((agent, owner)) = inferred_speaker {
                hub.act_as(&owner, &agent).await.map_err(|error| {
                    ConfigError::Invalid(format!(
                        "cannot infer the owner of Speaker {agent}: {error}. List the agent with its owner"
                    ))
                })?;
            }
            // Seats are known once the writers run: only now can the
            // Senate-wide aliases of before move to their agents' committees.
            hub.migrate_global_aliases()
                .await
                .map_err(|e| ServerError::Aliases(e.to_string()))?;
            hub.resume_secretary_scopes().await;
            hub.catch_up_deterministic_triage().await;
            hub.catch_up_relays().await;
            hub.resume_follow_ups().await?;

            let bound = bind.await?;

            let triggers = Arc::new(crate::engine::hub::triggers::Triggers::new(
                &config.triggers,
                hub.clone(),
            )?);
            Ok((bound, triggers))
        }
        .await;
        let (bound, triggers) = match ready {
            Ok(ready) => ready,
            Err(error) => {
                drop(starting);
                wait_for_supervisor(supervisor_task).await?;
                return Err(error);
            }
        };
        let scheduler = triggers.start().await;
        let orders = Arc::new(crate::engine::hub::orders::OrderEngine::new(hub.clone()));
        let order_scheduler = orders.start();
        #[cfg(feature = "host")]
        let closings = Some(hub.start_closings());
        #[cfg(not(feature = "host"))]
        let closings = None;
        let follow_ups = Some(hub.start_follow_ups());
        let watchdog =
            crate::engine::watchdog::Watchdog::new(hub.clone(), config.watchdog.clone()).start();
        let managed = crate::managed::Health::default();

        starting.0 = None;
        Ok(Launched {
            core: Core {
                #[cfg(feature = "log")]
                lease,
                scheduler,
                order_scheduler: Some(order_scheduler),
                closings,
                follow_ups,
                #[cfg(feature = "host")]
                hub: hub.clone(),
                #[cfg(feature = "host")]
                orders,
                watchdog,
                supervisor: supervisor.get_cell(),
                supervisor_task: Some(supervisor_task),
            },
            ops: crate::engine::ops::Context {
                hub,
                auth,
                managed,
                service_speaker: service_speaker.map(Arc::new),
                mandates: Arc::new(mandates),
                machine,
                ping_every: config.sse_ping_interval(),
                triaged,
                stopped: None,
                #[cfg(feature = "host")]
                services: None,
                product_version,
            },
            #[cfg(feature = "host")]
            store,
            #[cfg(feature = "host")]
            triggers,
            epoch: checked_epoch,
            bound,
        })
    }
}

/// What `ServerBuilder::launch` started, before anything serves it.
pub(in crate::engine) struct Launched<E, T> {
    pub core: Core,
    pub ops: crate::engine::ops::Context,
    /// The store the engine lease names.
    #[cfg(feature = "host")]
    pub store: Arc<dyn LogStore>,
    #[cfg(feature = "host")]
    pub triggers: Arc<crate::engine::hub::triggers::Triggers>,
    /// What the epoch check returned.
    pub epoch: E,
    /// What `bind` returned.
    pub bound: T,
}

/// The supervision tree and the server's own tasks: what every way of
/// running the server stops the same way. Dropping it stops the server
/// without waiting.
pub(in crate::engine) struct Core {
    #[cfg(feature = "log")]
    lease: Option<EngineLease>,
    scheduler: Option<JoinHandle<()>>,
    /// The standing-order engine's scheduler ([`crate::engine::hub::orders`]).
    order_scheduler: Option<JoinHandle<()>>,
    /// The task that writes what stored ends owe
    /// ([`crate::engine::hub::closings`]).
    closings: Option<JoinHandle<()>>,
    /// The task that does what an unfinished call left
    /// ([`crate::engine::hub::follow_ups`]).
    follow_ups: Option<JoinHandle<()>>,
    #[cfg(feature = "host")]
    hub: Arc<ServerHub>,
    /// For the transport's orders intake and its test clock.
    #[cfg(feature = "host")]
    pub orders: Arc<crate::engine::hub::orders::OrderEngine>,
    /// The obligation watchdog ([`crate::engine::watchdog`]), when enabled.
    watchdog: Option<JoinHandle<()>>,
    /// The root of the supervision tree.
    pub supervisor: ActorCell,
    supervisor_task: Option<JoinHandle<()>>,
}

impl Core {
    /// Evaluate every standing order's schedule as of `now`.
    #[cfg(feature = "host")]
    pub async fn tick_standing_orders(&self, now: chrono::DateTime<chrono::Utc>) {
        self.orders.tick(now).await;
    }

    /// Write now what every adjourned room and dissolved mandate still
    /// owes, without waiting for the task's next turn.
    #[cfg(feature = "host")]
    pub async fn settle_closings(&self) {
        self.hub.settle_closings().await;
    }

    /// Stop the trigger, standing-order, closing and watchdog schedules.
    pub async fn stop_schedules(&mut self) {
        for task in [
            self.scheduler.take(),
            self.order_scheduler.take(),
            self.closings.take(),
            self.follow_ups.take(),
            self.watchdog.take(),
        ]
        .into_iter()
        .flatten()
        {
            task.abort();
            let _ = task.await;
        }
    }

    /// Stop the supervision tree, which ends every open stream, and wait for
    /// it.
    pub async fn stop_tree(&mut self) -> Result<(), ServerError> {
        self.supervisor.stop(Some("shutdown".into()));
        if let Some(task) = self.supervisor_task.take() {
            wait_for_supervisor(task).await?;
        }
        Ok(())
    }

    /// Release the engine lease on the log.
    pub async fn release(&mut self) -> Result<(), ServerError> {
        #[cfg(feature = "log")]
        if let Some(lease) = self.lease.take() {
            tokio::time::timeout(SHUTDOWN_GRACE, lease.release())
                .await
                .map_err(|_| ServerError::ShutdownTimeout("the log"))?;
        }
        Ok(())
    }

    /// Stop with nothing in front of the tree: the schedules, then the
    /// tree, then the lease.
    pub(crate) async fn shutdown(mut self) -> Result<(), ServerError> {
        self.stop_schedules().await;
        self.stop_tree().await?;
        self.release().await
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        for task in [
            self.scheduler.take(),
            self.order_scheduler.take(),
            self.closings.take(),
            self.follow_ups.take(),
            self.watchdog.take(),
        ]
        .into_iter()
        .flatten()
        {
            task.abort();
        }
        if self.supervisor_task.is_some() {
            self.supervisor.stop(Some("server handle dropped".into()));
        }
    }
}

fn reserve_name(roster: &mut Roster, agent: &SenatorName) {
    if !roster.knows(agent)
        && let Ok(true) = roster.seat_again(agent.clone())
    {
        tracing::warn!(%agent, "agent reserved until its owner is restored in the roster");
    }
}

/// Recover ownership before delegation. An unreadable registry cannot
/// establish which names are new or which configured grants were revoked.
async fn load_registry(
    store: &dyn LogStore,
    roster: &mut Roster,
) -> Result<
    std::collections::BTreeMap<crate::Name, crate::api::ChildSenate>,
    crate::storage::LogError,
> {
    for (agent, owner) in registry::seats(store).await? {
        if roster.built_in() == Some(&agent) {
            continue;
        }
        if let Some(owner) = owner
            && let Err(e) = roster.seat(agent.clone(), &owner)
        {
            tracing::warn!(%agent, %owner, "a kept seat is not seated again: {e}");
        }
        reserve_name(roster, &agent);
    }
    for (_, members) in registry::secretary_teams(store).await? {
        for member in members {
            reserve_name(roster, &member);
        }
    }
    for worker in registry::granted_workers(store).await? {
        reserve_name(roster, &worker);
    }
    // The checked writer always records the secretary list, even for an
    // older client omitting execution_proxies. Never apply a standalone
    // proxy record to a configured or otherwise unrelated desk.
    let mut grants = registry::execution_proxies(store).await?;
    for (principal, mut secretaries) in registry::secretaries(store).await? {
        reserve_name(roster, &principal);
        for secretary in &secretaries {
            reserve_name(roster, secretary);
        }
        secretaries.retain(|s| roster.owner_of(s).is_some() || roster.built_in() == Some(s));
        roster
            .set_secretaries(principal.clone(), Vec::new())
            .map_err(|e| crate::storage::LogError::Invalid(e.to_string()))?;
        if let Err(e) = roster.set_secretaries(principal.clone(), secretaries) {
            tracing::warn!(%principal, "kept secretaries are not registered again: {e}");
            continue;
        }
        if let Some(proxies) = grants.remove(&principal)
            && roster.is_human_person(&principal)
            && let Err(e) = roster.set_execution_proxies(principal.clone(), proxies)
        {
            tracing::warn!(%principal, "kept execution proxies are not registered again: {e}");
        }
    }
    Ok(match registry::children(store).await {
        Ok(children) => children,
        Err(e) => {
            tracing::warn!("reading the registered child Senates: {e}");
            Default::default()
        }
    })
}

async fn wait_for_supervisor(task: JoinHandle<()>) -> Result<(), ServerError> {
    tokio::time::timeout(SHUTDOWN_GRACE, task)
        .await
        .map_err(|_| ServerError::ShutdownTimeout("the supervision tree"))??;
    Ok(())
}
