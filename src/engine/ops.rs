//! The operations the server offers, independent of any transport.
//!
//! Each operation takes the authenticated [`Person`] and typed input, checks
//! authority against the roster and the committee as they are now, and
//! returns a typed result or an [`ApiFailure`]. The HTTP handlers extract,
//! call one of these and serialize; the embedded API
//! ([`crate::engine::embedded`]) calls the very same functions. Neither has a check
//! of its own the other lacks.
//!
//! Every operation runs inside one [`crate::engine::auth::request`] scope, so the
//! bearer a person was identified by ([`identify`]) is checked again where
//! the committee's writer admits the write.

mod append;
pub(crate) mod chair_discussion;
mod error;
pub(crate) mod feed;
mod governance;
pub(crate) mod joint;
mod reads;
mod routing;
pub(crate) mod seat_duty;
mod thread_ops;

use std::sync::Arc;
use std::time::Duration;

use crate::api::{DEFAULT_PAGE, EventsPage, EventsQuery, MAX_PAGE, Me, StreamQuery};
use crate::{Address, CommitteeId, Kind, Name, NewEvent, SenatorName, Seq, meta};
use futures::Stream;

use crate::engine::auth::Authenticate;
use crate::engine::hub::{ServerHub, Viewer};
pub(crate) use append::Sender;
pub use append::append;
#[cfg(feature = "rpc")]
pub(super) use append::append_inner;
pub(crate) use error::STOPPED;
pub use error::{ApiFailure, SeatRemedy};
pub use feed::Frame;
pub(crate) use governance::require_person;
pub use governance::resolve_proposal;
pub use reads::{memory, threads};

/// What every operation needs: the hub, how bearers are checked, and the
/// facts about this server a response reports. No transport type lives
/// here.
#[derive(Clone)]
pub struct Context {
    pub(super) mandates: Arc<super::MandateRegistry>,
    pub(super) service_speaker: Option<Arc<super::ServiceSpeakerPolicy>>,
    pub(crate) product_version: &'static str,
    pub(crate) hub: Arc<ServerHub>,
    pub(crate) auth: Arc<dyn Authenticate>,
    pub(crate) managed: crate::managed::Health,
    /// A machine-owned Senate: a refused bearer is told to use the local
    /// Senate CLI or app.
    pub(crate) machine: bool,
    pub(crate) ping_every: Duration,
    /// Whether a Speaker judges task roots here.
    pub(crate) triaged: bool,
    /// The embedded server's stop, once set: no operation starts another
    /// effect. HTTP stops at its listener instead and leaves it `None`.
    #[cfg(feature = "host")]
    pub(super) services: Option<Arc<super::host::Services>>,
    pub(crate) stopped: Option<tokio::sync::watch::Receiver<bool>>,
}

/// What `make` returns, on the heap: for what a call seldom does. Every call would
/// carry the size of it otherwise, and without optimization so would its stack.
#[inline(never)]
fn boxed<F: Future>(make: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make())
}

/// The authenticated person. A token never names an agent; what the person
/// does as an agent names it in the request.
pub struct Person(
    pub(crate) Name,
    pub(crate) bool,
    std::sync::Weak<ServerHub>,
    Option<std::sync::Weak<crate::engine::auth::Proof>>,
    pub(in crate::engine) Option<crate::InPerson>,
);
impl Person {
    // Owned handler arguments must retain both the issuer and request binding.
    pub(super) fn for_call(&self) -> Self {
        Self(
            self.0.clone(),
            self.1,
            self.2.clone(),
            self.3.clone(),
            self.4,
        )
    }

    #[cfg(feature = "host")]
    pub(super) fn local(name: Name, machine: bool, ctx: &Context) -> Self {
        Self(name, machine, Arc::downgrade(&ctx.hub), None, None)
    }

    /// Say that the person makes this one call themselves and no session of
    /// theirs does. Only the host can know. It says so once it has shown them
    /// what they decide by the call, and never for a call that it passes on for
    /// an agent: every agent of a person holds the same token.
    ///
    /// While the command chain is on, what is decided in a person's name is
    /// refused without this ([`code::IN_PERSON`](crate::api::code::IN_PERSON)).
    /// The log keeps `how` ([`Event::in_person`](crate::Event::in_person)).
    #[cfg(feature = "host")]
    #[must_use]
    pub fn in_person(mut self, how: crate::InPerson) -> Self {
        self.4 = Some(how);
        self
    }
    pub(crate) fn check(&self, ctx: &Context) -> Result<(), ApiFailure> {
        ctx.running()?;
        if !self.2.ptr_eq(&Arc::downgrade(&ctx.hub)) {
            return Err(ApiFailure::unauthorized());
        }
        if let Some(proof) = &self.3
            && !crate::engine::auth::Proof::current()
                .is_some_and(|p| proof.ptr_eq(&Arc::downgrade(&p)))
        {
            return Err(ApiFailure::unauthorized());
        }
        Ok(())
    }

    #[cfg(feature = "host")]
    pub fn into_name(self) -> Name {
        self.0
    }
    pub(crate) fn machine_local(&self) -> bool {
        self.1
    }
}

/// The person `token` (a bare bearer token) names, bound to the current
/// [`crate::engine::auth::request`] scope. An order intake capability is good for
/// its intake alone, never here.
pub async fn identify(ctx: &Context, token: Option<&str>) -> Result<Person, ApiFailure> {
    ctx.running()?;
    let refused = || {
        if ctx.machine {
            ApiFailure::machine_unauthorized()
        } else {
            ApiFailure::unauthorized()
        }
    };
    let token = token
        .filter(|token| !token.starts_with(crate::standing_order::ORDER_TOKEN_PREFIX))
        .ok_or_else(refused)?;
    crate::engine::auth::Proof::identify(&ctx.auth, &ctx.hub, token)
        .await
        .and_then(|name| {
            crate::engine::auth::Proof::current().map(|proof| {
                Person(
                    name,
                    false,
                    Arc::downgrade(&ctx.hub),
                    Some(Arc::downgrade(&proof)),
                    None,
                )
            })
        })
        .ok_or_else(refused)
}

/// A committee an operation names. Conference streams are reached through
/// their own operations only.
pub fn committee_id(raw: &str) -> Result<CommitteeId, ApiFailure> {
    let id = CommitteeId::new(raw).map_err(|e| ApiFailure::bad_request(e.to_string()))?;
    require_committee(&id)?;
    Ok(id)
}

pub(crate) fn require_committee(id: &CommitteeId) -> Result<(), ApiFailure> {
    if crate::is_conference_stream(id) {
        return Err(ApiFailure::forbidden(
            "conference streams must be accessed via /v1/conferences/{id}",
        ));
    }
    Ok(())
}

impl Context {
    /// How the host knows that `person` makes this call themselves. A service or
    /// a team is nobody who could.
    pub(crate) fn in_person(&self, person: &Person) -> Option<crate::InPerson> {
        let roster = self.hub.roster_now();
        let human = roster
            .principal(&person.0)
            .is_some_and(|p| p.kind.is_person());
        person.4.filter(|_| human)
    }

    /// Like [`Context::in_person`], for what is decided in the name of `person`.
    /// The command chain leaves that to them alone, so a token is not enough.
    pub(crate) fn decides(&self, person: &Person) -> Result<Option<crate::InPerson>, ApiFailure> {
        let how = self.in_person(person);
        if how.is_none() && self.hub.command_chain() {
            return Err(ApiFailure::not_in_person());
        }
        Ok(how)
    }

    /// `person` acts as `senator`: themselves, or an agent under their own
    /// name that could sit in this Senate, which is seated if this is its
    /// first contact. Anyone else's, and the built-in session, is 403.
    pub(crate) fn can_read_committee(&self, person: &Person, committee: &CommitteeId) -> bool {
        self.hub
            .roster_now()
            .can_read_committee(&person.0, committee)
    }

    pub(crate) fn require_read_committee(
        &self,
        person: &Person,
        committee: &CommitteeId,
    ) -> Result<(), ApiFailure> {
        if self.can_read_committee(person, committee) {
            return Ok(());
        }
        Err(ApiFailure::forbidden(format!(
            "{} may not read committee {committee}",
            person.0
        )))
    }

    pub(crate) async fn require_committee_access(
        &self,
        person: &Person,
        committee: &CommitteeId,
        caller: Option<&CommitteeId>,
    ) -> Result<(), ApiFailure> {
        if self
            .hub
            .can_access_committee(&person.0, committee, caller)
            .await?
        {
            return Ok(());
        }
        // Anti-enumeration: unauthorized private committees respond 404.
        if self.hub.is_committee_private(committee).await? {
            return Err(ApiFailure::not_found(format!(
                "unknown committee {committee}"
            )));
        }
        Err(ApiFailure::forbidden(format!(
            "{} may not read committee {committee}",
            person.0
        )))
    }

    /// Enforce strict bidirectional cross-committee isolation for private
    /// committees: neither inbound nor outbound cross-committee routing is
    /// allowed when either endpoint is private.
    pub(crate) async fn check_cross_committee_privacy(
        &self,
        source: &CommitteeId,
        dest: &CommitteeId,
    ) -> Result<(), ApiFailure> {
        if source == dest {
            return Ok(());
        }
        if self.hub.is_committee_private(dest).await? {
            return Err(ApiFailure::not_found(format!("unknown committee {dest}")));
        }
        if self.hub.is_committee_private(source).await? {
            return Err(ApiFailure::forbidden(
                "private committees cannot communicate across committees",
            ));
        }
        Ok(())
    }

    /// Refused once the embedded server is stopping: checked before an
    /// operation starts, and again before each effect it would start.
    pub(crate) fn running(&self) -> Result<(), ApiFailure> {
        match &self.stopped {
            Some(stopped) if *stopped.borrow() => Err(ApiFailure::stopped()),
            _ => Ok(()),
        }
    }

    pub(crate) async fn act_as(
        &self,
        person: &Person,
        senator: &SenatorName,
    ) -> Result<(), ApiFailure> {
        // First contact registers the agent's owner: not once stopped,
        // checked here and again after its bearer check.
        self.running()?;
        match self
            .hub
            .act_as_until(&person.0, senator, self.stopped.as_ref())
            .await
        {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(ApiFailure::stopped()),
            Err(e) => Err(ApiFailure::forbidden(e.to_string())),
        }
    }

    /// `person` writes for the Speaker's office (`from: speaker`), naming
    /// who acts in [`meta::ACTED_BY`]: the Speaker itself (a principal
    /// Speaker, or an agent Speaker `person` runs) or one of the Speaker's
    /// secretaries that `person` runs. With no `acted_by` and exactly one
    /// desk worker run by `person`, it is that one, stamped on the event.
    /// The built-in session writes in process; nobody acts as it here.
    pub(crate) fn preside(&self, person: &Person, event: &mut NewEvent) -> Result<(), ApiFailure> {
        let roster = self.hub.roster_now();
        let Some(office) = roster.office() else {
            return Err(ApiFailure::forbidden(
                "this Senate has no Speaker; nobody writes as the Speaker",
            ));
        };
        let speaker = office.speaker.clone();
        let acted_by = match event.meta.get(meta::ACTED_BY) {
            Some(value) => value
                .as_str()
                .and_then(|s| s.parse::<SenatorName>().ok())
                .ok_or_else(|| {
                    ApiFailure::bad_request(format!(
                        "meta.{} names the senator acting for the Speaker's office, as a name",
                        meta::ACTED_BY
                    ))
                })?,
            None => {
                let mine: Vec<&SenatorName> = office
                    .agent_workers()
                    .filter(|w| roster.owner_of(w) == Some(&person.0))
                    .collect();
                match mine.as_slice() {
                    [one] => (*one).clone(),
                    _ => {
                        return Err(ApiFailure::forbidden(format!(
                            "{} writes for the office of the Speaker {speaker} only naming who acts in meta.{}: the Speaker, or one of the Speaker's secretaries {} runs",
                            person.0,
                            meta::ACTED_BY,
                            person.0
                        )));
                    }
                }
            }
        };
        if office.built_in.as_ref() == Some(&acted_by)
            || !crate::engine::authority::office(&roster, &person.0, &acted_by)
        {
            return Err(ApiFailure::forbidden(format!(
                "{} may not act for the office of the Speaker {speaker} as {}: only the Speaker, or a secretary of the Speaker that {} runs",
                person.0,
                Address::senator(&acted_by),
                person.0
            )));
        }
        if let Some(approved_by) = event.meta.get(meta::DESK_PERSON)
            && (!roster
                .principal(&person.0)
                .is_some_and(|principal| principal.kind == crate::roster::PrincipalKind::Person)
                || approved_by.as_str() != Some(person.0.as_str()))
        {
            return Err(ApiFailure::forbidden(
                "desk_person must name the authenticated human principal",
            ));
        }
        if let Some(raw_auth) = event.meta.get(meta::EXECUTION_AUTH) {
            let auth: crate::ExecutionAuthPayload = serde_json::from_value(raw_auth.clone())
                .map_err(|e| {
                    ApiFailure::bad_request(format!(
                        "meta.{} is not an execution auth payload: {e}",
                        meta::EXECUTION_AUTH
                    ))
                })?;
            // On the forwarded root itself, or as a follow-up grant in the
            // thread of a root already forwarded (checked against that root
            // in `check_execution_auth_grant`).
            let on_root = event.kind == Kind::Request
                && event.thread.is_none()
                && crate::Origin::of_new(event).is_some()
                && auth.target_event_id.is_none();
            let grant = event.kind == Kind::Note
                && event.thread.is_some()
                && auth.target_event_id.is_some();
            if !on_root && !grant {
                return Err(ApiFailure::bad_request(format!(
                    "meta.{} is only valid on a cross-committee forwarded request root, or as a grant in its thread naming it",
                    meta::EXECUTION_AUTH
                )));
            }
            match &auth.mode {
                crate::ExecutionAuthMode::PersonalSecretary { .. }
                | crate::ExecutionAuthMode::Delegated { .. }
                | crate::ExecutionAuthMode::SecretaryProxy { .. } => {
                    return Err(ApiFailure::forbidden(crate::engine::authority::RETIRED));
                }
                crate::ExecutionAuthMode::Appointed { .. }
                | crate::ExecutionAuthMode::Speaker { .. }
                | crate::ExecutionAuthMode::Unknown(_) => {
                    return Err(ApiFailure::forbidden(
                        "this kind of execution authorization is issued by the server",
                    ));
                }
                crate::ExecutionAuthMode::Joint { .. } => {
                    return Err(ApiFailure::forbidden(
                        "joint execution authorizations are issued by the server",
                    ));
                }
                crate::ExecutionAuthMode::Direct => {
                    let is_human = roster
                        .principal(&person.0)
                        .is_some_and(|p| p.kind.is_person());
                    let acted_by_allowed = acted_by.name() == &person.0
                        || (office.kind == crate::SenatorKind::Agent
                            && office.speaker_here() == Some(&acted_by)
                            && roster.owner_of(&acted_by) == Some(&person.0));
                    let desk_matches = event.meta.get(meta::DESK_PERSON).and_then(|v| v.as_str())
                        == Some(person.0.as_str());
                    if !is_human
                        || !acted_by_allowed
                        || auth.authorized_by != person.0
                        || !desk_matches
                    {
                        return Err(ApiFailure::forbidden(
                            "direct execution_auth must be issued by the authenticated human principal and match meta.desk_person",
                        ));
                    }
                }
            }
        }
        // Who asked for the person's in-person act: on that act only (its
        // `desk_person` was checked above to be this person).
        if let Some(initiated) = event.meta.get(meta::INITIATED_BY) {
            let in_person = event.meta.contains_key(meta::DESK_PERSON)
                && crate::ExecutionAuthPayload::of_new(event)
                    .is_none_or(|auth| auth.mode == crate::ExecutionAuthMode::Direct);
            let initiated = initiated
                .as_str()
                .and_then(|s| s.parse::<SenatorName>().ok())
                .filter(|secretary| {
                    office.works_desk(secretary)
                        && crate::engine::authority::office(&roster, &person.0, secretary)
                });
            if !in_person || initiated.is_none() {
                return Err(ApiFailure::forbidden(format!(
                    "meta.{} names a desk secretary of the person acting in person (meta.desk_person, direct execution_auth)",
                    meta::INITIATED_BY
                )));
            }
        }
        event.meta.insert(
            meta::ACTED_BY.into(),
            serde_json::Value::String(acted_by.to_string()),
        );
        Ok(())
    }

    /// Like [`Context::act_as`], for a connection rather than a write: a
    /// stream, a cursor, a heartbeat. Besides the senators `person` may act
    /// as, an agent working the Speaker's desk that `person` runs: the
    /// session working the desk follows this Senate's log with its own
    /// cursors and presence. Should the roster refuse it, it is still let
    /// in.
    pub(crate) async fn connect_as(
        &self,
        person: &Person,
        senator: &SenatorName,
    ) -> Result<(), ApiFailure> {
        let roster = self.hub.roster_now();
        let works_desk = roster.office().is_some_and(|office| {
            office.agent_workers().any(|w| w == senator)
                && roster.owner_of(senator) == Some(&person.0)
        });
        match self.act_as(person, senator).await {
            Err(_) if works_desk => Ok(()),
            result => result,
        }
    }

    /// Like [`Context::connect_as`], for a request that may name no
    /// senator: it is then the person's own.
    pub(crate) async fn act_as_or_self(
        &self,
        person: &Person,
        senator: Option<SenatorName>,
    ) -> Result<SenatorName, ApiFailure> {
        let senator = match senator {
            Some(senator) => senator,
            None => SenatorName::new(person.0.clone())
                .map_err(|e| ApiFailure::forbidden(e.to_string()))?,
        };
        self.connect_as(person, &senator).await?;
        Ok(senator)
    }
}

/// `GET /v1/me`: who `person` is here, and the committees, seats and
/// Senates they may see from `caller`.
pub async fn me(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
) -> Result<Me, ApiFailure> {
    person.check(state)?;
    // Every person can join every committee in the log that is not archived
    // and that they have access to.
    let all = state.hub.committees().await?;
    let mut managed_senators = state.managed.snapshot();
    let mut children = state.hub.children();
    let seats = children.iter().flat_map(|child| &child.seats);
    let named = (all.iter())
        .chain(managed_senators.iter().map(|s| &s.committee))
        .chain(seats.map(|seat| &seat.committee));
    let viewer = Viewer {
        person: &person.0,
        caller,
    };
    let listed = state.hub.listed_for(viewer, named).await?;
    let mut committees = Vec::new();
    let mut archived = Vec::new();
    let mut private = Vec::new();
    for (is_archived, visible) in [(false, &mut committees), (true, &mut archived)] {
        for committee in &all {
            let known = listed.get(committee);
            let Some(known) = known.filter(|known| known.archived == is_archived) else {
                continue;
            };
            if known.visibility.private {
                private.push(known.visibility.clone());
            }
            visible.push(committee.clone());
        }
    }
    let roster = state.hub.roster().await?;
    let office = roster.office();
    managed_senators.retain(|s| listed.contains_key(&s.committee));
    for child in &mut children {
        child.seats.retain(|s| listed.contains_key(&s.committee));
    }
    Ok(Me {
        managed_senators,
        agents: roster.agents_of(&person.0).into_iter().cloned().collect(),
        senate: state.hub.senate_name().clone(),
        parent: state.hub.parent(),
        people: roster.people(),
        person_names: roster.person_names(),
        speaker: state.hub.desk_seat(),
        triaged: state.triaged || state.hub.is_triaged(caller),
        office,
        children,
        person_kind: roster
            .principal(&person.0)
            .map_or(crate::PrincipalKind::Person, |p| p.kind),
        person: person.0.clone(),
        committees,
        archived,
        private,
        epoch: state.hub.epoch().await?,
        version: Some(state.product_version.to_owned()),
        seat_duty_policy: state.hub.seat_duty_policy(),
        appointed_authority: state.hub.appointed_authority(),
        command_chain: state.hub.command_chain(),
        in_person_actions: state.hub.in_person_actions(),
    })
}

/// `GET .../events`: a page of `committee`'s log after `params.after`,
/// for a reader with access to it from `caller`. A secretary notice is
/// shown as its reader may read it. `params` is checked only once the
/// committee is known to be readable, as the HTTP route always has.
pub async fn events(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    params: Result<EventsQuery, ApiFailure>,
) -> Result<EventsPage, ApiFailure> {
    person.check(state)?;
    require_committee(&committee)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    let params = params?;
    let limit = params.limit.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let mut events = state.hub.read(&committee, params.after, limit + 1).await?;
    if events.is_empty() {
        // Only an empty page can be a cursor from another epoch.
        reject_cursor_ahead(state, &committee, params.after).await?;
    }
    let has_more = events.len() > limit;
    events.truncate(limit);
    for event in &mut events {
        state.hub.read_secretary_notice(&person.0, event).await?;
    }
    Ok(EventsPage { events, has_more })
}

/// 409 `cursor_ahead` when `after` is beyond the committee's head (a committee
/// with no events has head 0): the client's cursor belongs to another epoch
/// of the log.
pub(crate) async fn reject_cursor_ahead(
    state: &Context,
    committee: &CommitteeId,
    after: Seq,
) -> Result<(), ApiFailure> {
    if after == Seq::ZERO {
        return Ok(());
    }
    let head = state.hub.head(committee).await?;
    if after > head {
        return Err(ApiFailure::cursor_ahead(after, head));
    }
    Ok(())
}

/// How a committee stream is asked for. Each part is checked where the
/// HTTP route has always checked it, so a malformed one is refused only
/// once the reader is known to have access.
pub struct Subscribe {
    pub params: Result<StreamQuery, ApiFailure>,
    /// A reconnecting client's `Last-Event-ID`, over `params.after`.
    pub last_event_id: Result<Option<Seq>, ApiFailure>,
    /// Also say the conferences the stream's agent is seated in.
    pub watch_conferences: bool,
}

/// `GET .../stream`: `committee`'s log after a cursor, then live, as
/// [`Frame`]s. A stream naming an agent is that agent's connection, and
/// its presence follows; one naming a person, or nobody, only reads. Every
/// frame is released only while the bearer, the committee's visibility and
/// the reader's seat still admit it.
pub async fn subscribe(
    state: &Context,
    person: &Person,
    caller: Option<&CommitteeId>,
    committee: CommitteeId,
    request: Subscribe,
) -> Result<impl Stream<Item = Frame> + Send + 'static, ApiFailure> {
    person.check(state)?;
    require_committee(&committee)?;
    state
        .require_committee_access(person, &committee, caller)
        .await?;
    let params = request.params?;
    let agent = match params.senator {
        Some(senator) => {
            state.connect_as(person, &senator).await?;
            let roster = state.hub.roster_now();
            Some(senator).filter(|s| !roster.is_person(s))
        }
        None => None,
    };
    let _seat = match &agent {
        Some(agent) => {
            seat_duty::check_seat(state, person, caller, &committee, agent, None).await?
        }
        None => None,
    };
    let after = request.last_event_id?.unwrap_or(params.after);
    // Before attaching, so a refused stream never counts toward presence.
    reject_cursor_ahead(state, &committee, after).await?;
    let opened = state.hub.head(&committee).await?;
    state.running()?;
    // Live first, so the backlog read cannot miss a commit.
    let live = state
        .hub
        .open_stream(&committee, agent.as_ref(), Some(&person.0))
        .await?;
    Ok(feed::feed(
        state.hub.clone(),
        committee,
        live,
        after,
        state.ping_every,
        feed::Access::Committee {
            person: person.0.clone(),
            senator: agent.clone().filter(|_| request.watch_conferences),
            caller: caller.cloned(),
            agent,
            opened,
        },
    ))
}
// Shared operations. Runtime-owned services stay behind host.
pub mod committee_seat;
pub mod common;
#[cfg(feature = "host")]
pub mod conference;
pub mod decisions;
#[cfg(feature = "host")]
pub mod mandates;
#[cfg(feature = "host")]
pub mod orders;
pub mod roles;
#[cfg(feature = "host")]
pub mod secretary_work;

pub mod discovery;
#[cfg(feature = "host")]
pub mod worker;

#[cfg(feature = "host")]
pub fn authorize_simulation(
    state: &Context,
    person: &Person,
    committee: &CommitteeId,
    request: &crate::chat_sim::SimulateChat,
) -> Result<Name, ApiFailure> {
    person.check(state)?;
    let roster = state.hub.roster_now();
    if let Some(by) = &request.by {
        roster
            .may_act_as(&person.0, by)
            .map_err(|e| ApiFailure::forbidden(e.to_string()))?;
        if !roster.is_person(by) {
            return Err(ApiFailure::forbidden(format!(
                "{} is an agent: only a person, or the Speaker's office, may simulate chat",
                Address::senator(by)
            )));
        }
    }
    let from = request
        .as_person
        .clone()
        .unwrap_or_else(|| person.0.clone());
    if request.office {
        // Checked as a write for the office is.
        let mut probe = NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, "");
        if let Some(acted_by) = &request.acted_by {
            probe = probe.with_meta(meta::ACTED_BY, serde_json::json!(acted_by.to_string()));
        }
        state.preside(person, &mut probe)?;
    }
    if roster.principal(&from).is_none() {
        return Err(ApiFailure::forbidden(format!(
            "{from} is not a person on the roster: only people's messages are simulated, never a guest's or an agent's"
        )));
    }
    Ok(from)
}
