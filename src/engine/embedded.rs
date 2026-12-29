//! The server in process, with no listener.
//!
//! [`ServerBuilder::start_embedded`](crate::engine::ServerBuilder::start_embedded)
//! starts the supervision tree, writers and schedules without a listener.
//! A Rust host uses [`EmbeddedClient`] for typed operations and receives
//! [`ApiFailure`] for refusals.
//!
//! Every call names its caller with [`Credentials`]: a bearer token, checked
//! by the server's [`Authenticate`](crate::engine::Authenticate) on that very call,
//! and the committee the caller acts from. The bearer is checked again
//! where the committee's writer admits a write, and before each stream
//! frame is released, exactly as for an HTTP request. The handle offers
//! these operations and nothing else: no hub, no unauthenticated path.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use sins::engine::{Credentials, Server, ServerConfig};
//!
//! # let config = ServerConfig::new(Default::default(), Vec::new());
//! let store = sins::storage::connect(&config.database_url).await?;
//! let senate = Server::builder(config, store).start_embedded().await?;
//! let client = senate.client();
//! let me = client.me(&Credentials::bearer("alice-token")).await?;
//! println!("{} sees {} committees", me.person, me.committees.len());
//! # Ok(())
//! # }
//! ```

use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use crate::api::{
    AppendResponse, EventsPage, EventsQuery, Me, MemoryQuery, MemoryResults,
    ResolveProposalRequest, ResolveProposalResponse, StreamQuery, ThreadsPage, ThreadsQuery,
};
use crate::{CommitteeId, Name, NewEvent, Seq};
use futures::{Stream, StreamExt};
use tokio::sync::watch;

use super::procedure::{
    AppendEvent, Identify, Procedure, ReadEvents, ReadMemory, ReadThreads, ResolveProposal,
    Subscribe, WhoAmI, adapter,
};
use crate::engine::ops::{self, ApiFailure, Context, Frame};
use crate::engine::server::{Core, ServerError};

/// An owning Senate handle. Leaving scope starts shutdown without blocking.
/// Use [Self::adjourn] to wait for background termination and database release.
/// Finish any caller-owned service work before ending the session.
///
/// Either way, every [`EmbeddedClient`] and [`Subscription`] is told first:
/// from then on a call is refused (`503`, code
/// [`stopped`](crate::api::code::STOPPED)) before it checks its bearer, and a
/// subscription ends before its next frame. A call already under way finishes
/// or fails, but starts no further effect: no first-contact registration,
/// append or stream presence. `503` with another code can pass, and a retry on
/// the same handle may succeed.
pub struct Embedded {
    // Dropped first: the clients are told before the server stops.
    stop: Stop,
    core: Core,
    client: EmbeddedClient,
}

/// Tells the clients the server is stopping, at the latest when dropped.
struct Stop(watch::Sender<bool>);

impl Stop {
    fn set(&self) {
        self.0.send_replace(true);
    }
}

impl Drop for Stop {
    fn drop(&mut self) {
        self.set();
    }
}

impl Embedded {
    #[cfg(feature = "federation")]
    pub(crate) fn federation_hub(&self) -> &std::sync::Arc<crate::engine::ServerHub> {
        &self.client.ops.hub
    }

    /// Public organization identity, independent of the display name and epoch.
    pub fn id(&self) -> crate::SenateId {
        self.client.senate_id()
    }

    #[cfg(feature = "log")]
    /// Replay an existing, current SQLite log of the expected identity. Neither
    /// a missing file nor a pending schema upgrade can become a new kernel.
    pub async fn recover(
        config: super::ServerConfig,
        expected_epoch: &str,
        grant: super::Administration,
    ) -> Result<(Self, super::Admin), ServerError> {
        use crate::storage::{LogStore, SQLITE_PREFIX, SqliteStore};
        let path = config
            .database_url
            .strip_prefix(SQLITE_PREFIX)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ServerError::Epoch("recovery requires an existing SQLite log".into()))?;
        let store = SqliteStore::recover(std::path::Path::new(path)).await?;
        if store.epoch().await? != expected_epoch {
            return Err(ServerError::Epoch("unexpected log identity".into()));
        }
        let initialized = Self::builder(config, std::sync::Arc::new(store))
            .launch(
                false,
                |epoch| {
                    if epoch == expected_epoch {
                        Ok(())
                    } else {
                        Err(ServerError::Epoch("unexpected log identity".into()))
                    }
                },
                async { Ok(()) },
            )
            .await?;
        let kernel = Self::new(initialized.core, initialized.ops);
        let admin = kernel.admin_handle(grant);
        Ok((kernel, admin))
    }

    /// A trusted owner can opt in to a scoped read-only view.
    pub fn observer(
        &self,
        allow: Option<std::collections::BTreeSet<CommitteeId>>,
        topology: bool,
    ) -> super::Observer {
        super::Observer::for_owner(&self.client.ops, allow, topology)
    }
    pub fn builder(
        config: super::ServerConfig,
        store: std::sync::Arc<dyn crate::storage::LogStore>,
    ) -> super::ServerBuilder {
        super::Server::builder(config, store)
    }
    pub(super) fn admin_handle(&self, grant: super::Administration) -> super::Admin {
        super::Admin::issue(&self.client.ops, grant)
    }
    #[cfg(test)]
    pub(crate) fn test_hub(&self) -> std::sync::Arc<crate::engine::ServerHub> {
        self.client.ops.hub.clone()
    }
    pub(super) fn new(core: Core, mut ops: Context) -> Self {
        let (stop, stopped) = watch::channel(false);
        ops.stopped = Some(stopped);
        Self {
            stop: Stop(stop),
            core,
            client: EmbeddedClient { ops },
        }
    }

    /// Owner-only, read-only inspection of the configured mandates. The
    /// writer still checks current role, membership and expiry for every run.
    pub fn mandates(&self) -> &super::MandateRegistry {
        &self.client.ops.mandates
    }

    /// A handle for calling the server. Clones share the server, and stop
    /// working when it stops.
    pub fn client(&self) -> EmbeddedClient {
        self.client.clone()
    }

    /// Refuse every client call and end every subscription, then stop the
    /// schedules, the supervision tree and release the log's engine lease:
    /// the HTTP server's shutdown with no listener in front.
    pub async fn adjourn(self) -> Result<(), ServerError> {
        self.stop.set();
        self.core.shutdown().await?;
        tracing::info!("embedded senate server stopped");
        Ok(())
    }

    /// Compatibility spelling for [Self::adjourn].
    pub fn shutdown(self) -> impl Future<Output = Result<(), ServerError>> {
        self.adjourn()
    }
}

/// Who calls: a bearer token naming a principal, and the committee the caller
/// acts from, if any (HTTP's `X-Senate-Caller-Committee`).
#[derive(Clone)]
pub struct Credentials {
    token: String,
    caller: Option<CommitteeId>,
    /// Only through [`Admin::in_person`](super::Admin::in_person).
    in_person: Option<crate::InPerson>,
}

impl Credentials {
    /// Generate an unscoped credential with 256 bits of OS randomness.
    /// Register it with the organization and retain it for client calls.
    /// Generation alone grants no access.
    pub fn generate() -> Result<Self, super::ConfigError> {
        let mut bytes = [0_u8; 32];
        getrandom::fill(&mut bytes).map_err(|_| {
            super::ConfigError::Invalid("could not generate a random credential".into())
        })?;
        Ok(Self::bearer(hex::encode(bytes)))
    }

    /// Registration must never silently drop the caller's committee scope or
    /// store a token that the client's normal trimming would change.
    pub(super) fn registration_token(&self) -> Result<&str, super::ConfigError> {
        if self.caller.is_some() {
            return Err(super::ConfigError::Invalid(
                "register credentials before applying a committee scope".into(),
            ));
        }
        if self.token() != Some(self.token.as_str()) {
            return Err(super::ConfigError::Invalid(
                "registration requires a nonempty token without surrounding whitespace".into(),
            ));
        }
        Ok(&self.token)
    }

    /// The bare token, as an `Authorization: Bearer <token>` header carries
    /// it.
    pub fn bearer(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            caller: None,
            in_person: None,
        }
    }

    pub(super) fn in_person(mut self, how: crate::InPerson) -> Self {
        self.in_person = Some(how);
        self
    }

    /// Call from `committee`, as an agent session acting from it does:
    /// private committees stay isolated from agents outside them.
    pub fn from_committee(mut self, committee: CommitteeId) -> Self {
        self.caller = Some(committee);
        self
    }

    /// The token as HTTP reads it: trimmed, and absent when empty.
    fn token(&self) -> Option<&str> {
        let token = self.token.trim();
        (!token.is_empty()).then_some(token)
    }
}

/// Never prints the token.
impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("token", &"<redacted>")
            .field("caller", &self.caller)
            .finish()
    }
}

/// The typed, authenticated operations of an [`Embedded`] server. Each is
/// the HTTP route of the same name without HTTP.
#[derive(Clone)]
pub struct EmbeddedClient {
    ops: Context,
}

impl EmbeddedClient {
    /// Return the organization this local handle was issued for.
    /// The ID remains readable after shutdown and does not imply liveness.
    pub fn senate_id(&self) -> crate::SenateId {
        self.ops.hub.senate_id
    }

    /// Run `op` for the person `who` names, inside one request
    /// scope, as an HTTP request is: the bearer bound here is the one the
    /// writer and the stream check again.
    ///
    /// The operation is boxed, as the HTTP server boxes each request's
    /// handler: an append's state is tens of kilobytes, which a host's
    /// own future would otherwise carry inline for every call it awaits.
    pub async fn invoke<O: Procedure>(
        &self,
        who: &Credentials,
        op: O,
    ) -> Result<O::Output, ApiFailure> {
        self.ops.running()?;
        Box::pin(crate::engine::auth::request(async move {
            let mut person = ops::identify(&self.ops, who.token()).await?;
            person.4 = who.in_person;
            adapter::invoke(&self.ops, &person, who.caller.as_ref(), op).await
        }))
        .await
    }

    /// The person the bearer names (`401 unauthorized` if none).
    pub async fn identify(&self, who: &Credentials) -> Result<Name, ApiFailure> {
        self.invoke(who, Identify).await
    }

    /// `GET /v1/me`.
    pub async fn me(&self, who: &Credentials) -> Result<Me, ApiFailure> {
        self.invoke(who, WhoAmI).await
    }

    /// `GET /v1/committees/{committee}/events`.
    pub fn events<'a>(
        &'a self,
        who: &'a Credentials,
        committee: &CommitteeId,
        query: EventsQuery,
    ) -> impl Future<Output = Result<EventsPage, ApiFailure>> + Send + 'a {
        self.invoke(who, ReadEvents(committee.clone(), query))
    }

    /// `POST /v1/committees/{event.committee}/events`.
    pub fn append<'a>(
        &'a self,
        who: &'a Credentials,
        event: NewEvent,
    ) -> impl Future<Output = Result<AppendResponse, ApiFailure>> + Send + 'a {
        self.invoke(who, AppendEvent(event))
    }

    /// `GET /v1/committees/{committee}/threads`: the committee's task
    /// threads and their states, as the task board folds them.
    pub async fn threads(
        &self,
        who: &Credentials,
        committee: &CommitteeId,
        query: ThreadsQuery,
    ) -> Result<ThreadsPage, ApiFailure> {
        self.invoke(who, ReadThreads(committee.clone(), query))
            .await
    }

    /// `GET /v1/committees/{committee}/memory`: the committee's memory
    /// points matching `query.q`.
    pub async fn memory(
        &self,
        who: &Credentials,
        committee: &CommitteeId,
        query: MemoryQuery,
    ) -> Result<MemoryResults, ApiFailure> {
        self.invoke(who, ReadMemory(committee.clone(), query)).await
    }

    /// `POST /v1/committees/{committee}/proposals/{root}/resolve`: approve
    /// or reject the proposal at `root`, at `request.expected_revision`, as
    /// the person the bearer names (a person only).
    pub async fn resolve_proposal(
        &self,
        who: &Credentials,
        committee: &CommitteeId,
        root: Seq,
        request: ResolveProposalRequest,
    ) -> Result<ResolveProposalResponse, ApiFailure> {
        self.invoke(who, ResolveProposal(committee.clone(), root, request))
            .await
    }

    /// `GET /v1/committees/{committee}/stream`: the log after
    /// `query.after`, then live. With `query.senator` naming an agent, the
    /// subscription is that agent's connection; `watch_conferences` then
    /// also says the conferences it is seated in. The subscription ends when
    /// its reader is no longer admitted (the bearer revoked, the committee
    /// made private to them, the seat gone) or the server stops; resume
    /// with `after` set to the last [`Frame::Event`]'s seq.
    pub fn subscribe<'a>(
        &'a self,
        who: &'a Credentials,
        committee: &CommitteeId,
        query: StreamQuery,
        watch_conferences: bool,
    ) -> impl Future<Output = Result<Subscription, ApiFailure>> + Send + 'a {
        self.invoke(who, Subscribe(committee.clone(), query, watch_conferences))
    }
}

/// A committee stream's [`Frame`]s, as [`EmbeddedClient::subscribe`] opened
/// it. It ends once the server stops, whatever its feed holds.
pub struct Subscription {
    feed: Pin<Box<dyn Stream<Item = Frame> + Send>>,
    stopped: Option<watch::Receiver<bool>>,
}

impl Subscription {
    pub(super) fn new(
        feed: impl Stream<Item = Frame> + Send + 'static,
        stopped: Option<watch::Receiver<bool>>,
    ) -> Self {
        // Woken by the stop while the feed waits.
        let stop = stopped.clone().map(|mut stopped| async move {
            // Err: the server is gone.
            let _ = stopped.wait_for(|stopped| *stopped).await;
        });
        let feed: Pin<Box<dyn Stream<Item = Frame> + Send>> = match stop {
            Some(stop) => Box::pin(feed.take_until(stop)),
            None => Box::pin(feed),
        };
        Self { feed, stopped }
    }
}

impl Stream for Subscription {
    type Item = Frame;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Frame>> {
        // Before the feed: it may hold a frame ready to release.
        if self
            .stopped
            .as_ref()
            .is_some_and(|stopped| *stopped.borrow())
        {
            return Poll::Ready(None);
        }
        self.feed.as_mut().poll_next(cx)
    }
}
