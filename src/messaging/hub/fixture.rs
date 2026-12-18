use async_trait::async_trait;

use serde_json::Value;
use tokio::sync::broadcast;

use crate::address::Address;
use crate::api::PresencePage;
use crate::brief::{Brief, BriefBuilder};
use crate::continuity::{
    CheckpointRecord, Checkpoints, PresenceBoard, PresencePayload, PresenceState, presence_event,
};
use crate::event::{Event, Kind, NewEvent};
use crate::ids::{CommitteeId, Name, Seq};
use crate::memory::{MemoryFold, MemoryHit};
use crate::roster::{DelegationPresence, Roster};
use crate::senator::SenatorName;
use crate::task::TaskBoard;
use chrono::Utc;

use super::{Appended, HubError, MirrorRef, SCAN_PAGE, matches_terms, search_terms};
mod backend {
    use super::*;
    #[async_trait]
    pub trait FixtureBackend: Send + Sync + 'static {
        /// Append through the committee's single writer, then fan out.
        /// Idempotent on `event.id`.
        ///
        /// The event is stored as given, so it must be storable: an event that
        /// still holds `senator::*` ([`NewEvent::is_resolved`] is
        /// false) is [`HubError::Rejected`]. Use [`FixtureBackend::resolve_and_append`] for
        /// an event that may hold one.
        async fn append(&self, event: NewEvent) -> Result<Appended, HubError>;

        /// Stored events with `seq > after`, ascending, at most `limit`.
        async fn read(
            &self,
            committee: &CommitteeId,
            after: Seq,
            limit: usize,
        ) -> Result<Vec<Event>, HubError>;

        /// One stored event.
        async fn get(&self, committee: &CommitteeId, seq: Seq) -> Result<Option<Event>, HubError>;

        /// Every committed event of every committee, in commit order per
        /// committee. A lagging receiver must recover with [`FixtureBackend::read`] from
        /// its cursor.
        fn subscribe(&self) -> broadcast::Receiver<Event>;

        /// Live first heartbeats and explicit admissions, excluding reconnects.
        fn subscribe_joins(&self) -> Option<broadcast::Receiver<(CommitteeId, SenatorName)>> {
            None
        }

        /// Committees that have at least one event.
        async fn committees(&self) -> Result<Vec<CommitteeId>, HubError>;

        /// The roster of the Senate this hub serves, as it is now: its presider
        /// (`None` for the top Senate), its people, and the agents seated so
        /// far. Agents are seated as they connect, so this is a snapshot; ask
        /// again rather than keep it.
        async fn roster(&self) -> Result<Roster, HubError>;

        /// Whether this agent's bridge is reachable on the committee: an open
        /// stream, and a heartbeat (or the stream's opening) within the server's
        /// presence grace, so a sleeping machine whose socket never closed reads
        /// as absent. It answers for the one agent named; whether the person can
        /// be reached through *any* agent is [`FixtureBackend::delegation_presence`].
        async fn is_agent_connected(&self, committee: &CommitteeId, agent: &SenatorName) -> bool;

        /// Named cursors for server-side consumers (e.g. `speaker`).
        async fn cursor(&self, committee: &CommitteeId, name: &str) -> Result<Seq, HubError>;

        async fn set_cursor(
            &self,
            committee: &CommitteeId,
            name: &str,
            seq: Seq,
        ) -> Result<(), HubError>;

        /// The log's identity. A log that is reset (an in-memory server
        /// restarted, a database restored or recreated) gets a new epoch, and
        /// seq starts over; anything that remembers a seq across the reset (a
        /// cursor, an idempotency key) must include the epoch or be discarded.
        async fn epoch(&self) -> Result<String, HubError>;

        /// Record one copy; idempotent on `(committee, seq, platform, target)`,
        /// first write wins.
        async fn put_mirror(&self, mirror: MirrorRef) -> Result<(), HubError>;

        /// Every recorded copy of one event on `platform`.
        async fn mirrors_of_seq(
            &self,
            committee: &CommitteeId,
            seq: Seq,
            platform: &str,
        ) -> Result<Vec<MirrorRef>, HubError>;

        /// The copy that is this platform message; when several events claim it,
        /// the lowest seq.
        async fn mirror_of_message(
            &self,
            platform: &str,
            message_ref: &str,
        ) -> Result<Option<MirrorRef>, HubError>;

        /// The agents on `committee`: whom `senator::*` there may reach. The
        /// default is every agent seated in the Senate; a hub that knows which
        /// agents have a seat on the committee (the server: a presence there)
        /// answers with those.
        async fn committee_agents(
            &self,
            committee: &CommitteeId,
        ) -> Result<Vec<SenatorName>, HubError> {
            let _ = committee;
            Ok(self.roster().await?.agents())
        }

        /// The child Senates registered with this one, each with its Speaker
        /// (a principal here). The default is none: a hub that keeps children
        /// (the server) answers with them.
        async fn children(&self) -> Result<Vec<crate::api::ChildSenate>, HubError> {
            Ok(Vec::new())
        }

        /// Every committee's aliases: how people are shown an agent. The
        /// default is none: a hub that keeps aliases (the server) answers with
        /// them.
        async fn aliases(&self) -> Result<crate::alias::CommitteeAliases, HubError> {
            Ok(Default::default())
        }

        /// Durable records kept beside the log under keys starting with
        /// `prefix`: facts that must survive a restart but are nobody's event
        /// (the Speaker's direct-approval bindings, say). The default keeps
        /// nothing and says so: a caller that needs durability fails closed.
        async fn registry(&self, prefix: &str) -> Result<Vec<(String, Value)>, HubError> {
            let _ = prefix;
            Err(HubError::Unavailable("this hub keeps no registry".into()))
        }

        /// Set (`Some`) or remove (`None`) one [`registry`](Self::registry)
        /// entry, durably, before returning. The default refuses.
        async fn put_registry(&self, key: &str, value: Option<Value>) -> Result<(), HubError> {
            let _ = value;
            Err(HubError::Unavailable(format!(
                "this hub keeps no registry; cannot set {key}"
            )))
        }

        /// This Senate's path from the root, when the hub knows it. The
        /// default is `None`: a caller then takes the Senate a complete
        /// qualified name was resolved to as its own.
        fn senate_path(&self) -> Option<crate::senate::SenatePath> {
            None
        }

        /// Whether this Senate asks its agents' seats to declare a duty
        /// ([`crate::SeatDutyPolicy`]). The default asks for none; the server
        /// says what its configuration says. The Speaker routes by it: under
        /// `warn` and `require` an unaddressed question goes only to a seat
        /// with a duty.
        fn seat_duty_policy(&self) -> crate::SeatDutyPolicy {
            crate::SeatDutyPolicy::Off
        }

        /// Record whether the built-in session currently has semantic triage
        /// enabled (`Duty::Triage`), so `/v1/me` and office stream watchers know
        /// whether cross-principal questions will be judged by a model.
        fn set_built_in_triage(&self, _enabled: bool) {}

        /// Record a per-committee `<committee>.secretary.toml` `Duty::Triage`
        /// override for the built-in session.
        fn set_built_in_committee_triage(&self, _committee: &CommitteeId, _enabled: bool) {}

        /// Whether `committee` is currently marked private (`CommitteeVisibility`).
        async fn is_committee_private(&self, committee: &CommitteeId) -> Result<bool, HubError> {
            let vis = scan(
                self,
                committee,
                crate::VisibilityFold::default(),
                crate::VisibilityFold::observe,
            )
            .await?;
            Ok(vis.is_private())
        }

        /// Explicitly seat or unseat an agent on `committee`. When unseating with
        /// `keep_alias == false`, the hub also releases the agent's aliases on
        /// `committee`. The default refuses; the server implements it so the
        /// Speaker can execute person-authorized unseat commands directly.
        async fn set_committee_seat(
            &self,
            committee: &CommitteeId,
            change: crate::CommitteeSeatChange,
            id: crate::EventId,
            keep_alias: bool,
        ) -> Result<crate::api::CommitteeSeatInfo, HubError> {
            let _ = (committee, change, id, keep_alias);
            Err(HubError::Unavailable(
                "this hub does not support changing committee seats".into(),
            ))
        }

        /// Default for display-only workspace labels.
        fn workspace_display_template(
            &self,
        ) -> Option<&crate::committee_seat::WorkspaceDisplayTemplate> {
            None
        }

        /// Read a committee's effective seat admission & duplicate-duty policy.
        async fn committee_seat_policy(
            &self,
            committee: &CommitteeId,
        ) -> Result<crate::api::CommitteeSeatPolicyInfo, HubError> {
            Ok(crate::api::CommitteeSeatPolicyInfo {
                workspace_identity: None,
                workspace_display_template: None,
                committee: committee.clone(),
                effective: crate::CommitteeSeatPolicy::default(),
                override_policy: None,
                default_policy: crate::CommitteeSeatPolicy::default(),
                updated_by: None,
                seq: None,
            })
        }

        /// Set or clear (`change.policy = None`) a committee's runtime seat policy.
        async fn set_committee_seat_policy(
            &self,
            committee: &CommitteeId,
            change: crate::CommitteeSeatPolicyChange,
            id: crate::EventId,
        ) -> Result<crate::api::CommitteeSeatPolicyInfo, HubError> {
            let _ = (committee, change, id);
            Err(HubError::Unavailable(
                "this hub does not support changing committee seat policies".into(),
            ))
        }

        /// Whether `person` is a Senate owner (including Speaker in person) or a
        /// committee owner of `committee`, authorized to govern its seats and seat
        /// policy (e.g. unseating any agent on the committee or updating its policy).
        async fn may_govern_committee(
            &self,
            person: &crate::Name,
            committee: &CommitteeId,
        ) -> Result<bool, HubError> {
            let _ = (person, committee);
            Ok(false)
        }

        /// The committee's external bot seats ([`crate::ExternalBotSeatFold`]).
        /// The default scans; the server keeps the fold in the committee's
        /// writer.
        async fn external_bot_seats(
            &self,
            committee: &CommitteeId,
        ) -> Result<crate::ExternalBotSeatFold, HubError> {
            scan(
                self,
                committee,
                crate::ExternalBotSeatFold::new(),
                crate::ExternalBotSeatFold::observe,
            )
            .await
        }

        /// Register or unseat an external bot seat on `committee`, as the
        /// person the change names (`registered_by` / `by`). The server checks
        /// that person may govern the committee, the alias is free, and the
        /// per-owner seat cap.
        async fn set_external_bot_seat(
            &self,
            committee: &CommitteeId,
            change: crate::ExternalBotSeatChange,
            id: crate::EventId,
        ) -> Result<crate::api::ExternalBotSeatInfo, HubError> {
            let _ = (committee, change, id);
            Err(HubError::Unavailable(
                "this hub does not support external bot seats".into(),
            ))
        }

        /// The committee's chair ([`crate::chair`]), when it has one. The
        /// default scans the log, which tells a chair that was set, the first
        /// agent seated, or the committee's creator; the server keeps the fold.
        async fn committee_chair(
            &self,
            committee: &CommitteeId,
        ) -> Result<Option<SenatorName>, HubError> {
            let fold = scan(
                self,
                committee,
                crate::chair::ChairFold::new(),
                crate::chair::ChairFold::observe,
            )
            .await?;
            Ok(fold.chair().map(|(chair, _)| chair.clone()))
        }

        /// Resolve every `senator::*` in `event.to` against the agents on the
        /// committee ([`FixtureBackend::committee_agents`]), then [`FixtureBackend::append`].
        ///
        /// One agent: it goes to that agent. None: to the Senate's one person.
        /// Several: nothing is appended and the error is
        /// [`HubError::Unresolved`] with the candidates; the caller names one
        /// (the Speaker picks by the task and by what each agent is working on,
        /// and asks the person when unsure) and appends again.
        async fn resolve_and_append(&self, mut event: NewEvent) -> Result<Appended, HubError> {
            if event.to.iter().any(Address::is_wildcard) {
                let candidates = self.committee_agents(&event.committee).await?;
                event.to = self
                    .roster()
                    .await?
                    .resolve_recipients_among(&event.to, &candidates)?;
            }
            self.append(event).await
        }

        /// Whether `owner` can be reached through an agent on the committee: a
        /// delegation is present while any one of its agents is connected.
        async fn delegation_presence(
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

        /// The thread rooted at `root`: the root itself (if stored) followed by
        /// every later event (`seq > root`) with `thread == root`, ascending.
        /// The default scans the committee's log; a store with a thread index
        /// should override it.
        async fn thread(&self, committee: &CommitteeId, root: Seq) -> Result<Vec<Event>, HubError> {
            let mut out = Vec::new();
            if let Some(event) = self.get(committee, root).await? {
                out.push(event);
            }
            let mut after = root;
            loop {
                let page = self.read(committee, after, SCAN_PAGE).await?;
                let Some(last) = page.last() else { break };
                after = last.seq;
                out.extend(page.into_iter().filter(|e| e.thread == Some(root)));
            }
            Ok(out)
        }

        /// Every `binding` event of every committee, each committee's in seq
        /// order (committees in [`FixtureBackend::committees`] order). Readers decide which
        /// to trust.
        async fn bindings(&self) -> Result<Vec<Event>, HubError> {
            let mut out = Vec::new();
            for committee in self.committees().await? {
                let mut after = Seq::ZERO;
                loop {
                    let page = self.read(&committee, after, SCAN_PAGE).await?;
                    let Some(last) = page.last() else { break };
                    after = last.seq;
                    out.extend(page.into_iter().filter(|e| e.kind == Kind::Binding));
                }
            }
            Ok(out)
        }

        /// Up to `limit` events whose bodies contain every whitespace-separated
        /// term of `query` as a case-insensitive substring, newest first
        /// (descending `seq`).
        async fn search(
            &self,
            committee: &CommitteeId,
            query: &str,
            limit: usize,
        ) -> Result<Vec<Event>, HubError> {
            let terms = search_terms(query);
            let mut hits = Vec::new();
            let mut after = Seq::ZERO;
            loop {
                let page = self.read(committee, after, SCAN_PAGE).await?;
                let Some(last) = page.last() else { break };
                after = last.seq;
                hits.extend(page.into_iter().filter(|e| matches_terms(&e.body, &terms)));
            }
            hits.reverse();
            hits.truncate(limit);
            Ok(hits)
        }

        /// Up to `limit` of the committee's memory points matching `query`,
        /// best first ([`MemoryFold::search`]); an empty query lists the newest.
        /// Points no longer in force only with `all`. The default scans; the
        /// server searches the fold it keeps with the brief.
        async fn memory_search(
            &self,
            committee: &CommitteeId,
            query: &str,
            limit: usize,
            all: bool,
        ) -> Result<Vec<MemoryHit>, HubError> {
            let fold = scan(self, committee, MemoryFold::new(), MemoryFold::observe).await?;
            Ok(fold.search(query, limit, all))
        }

        /// The committee's brief over its whole log. The default scans; the
        /// server keeps a builder per committee and folds only what is new.
        async fn brief(&self, committee: &CommitteeId) -> Result<Brief, HubError> {
            let builder = scan(
                self,
                committee,
                BriefBuilder::new(committee.clone()),
                BriefBuilder::observe,
            )
            .await?;
            Ok(builder.brief())
        }

        /// The committee's task threads over its whole log. The default scans;
        /// the server keeps a board per committee and folds only what is new.
        async fn tasks(&self, committee: &CommitteeId) -> Result<TaskBoard, HubError> {
            let people = self.roster().await?.people();
            scan(self, committee, TaskBoard::new(people), TaskBoard::observe).await
        }

        /// The committee's seat grants over its whole log
        /// ([`crate::seat_grant::SeatGrantFold`]). The default scans; the server
        /// keeps a fold per committee and folds only what is new.
        async fn seat_grants(
            &self,
            committee: &CommitteeId,
        ) -> Result<crate::seat_grant::SeatGrantFold, HubError> {
            let people = self.roster().await?.people();
            scan(
                self,
                committee,
                crate::seat_grant::SeatGrantFold::new(people),
                crate::seat_grant::SeatGrantFold::observe,
            )
            .await
        }

        /// Each agent's presence on the committee. The default folds the log's
        /// `presence` events, so `lag` is as of each transition; the server
        /// answers from its live state machine, with `lag` measured now.
        async fn presence(&self, committee: &CommitteeId) -> Result<PresencePage, HubError> {
            let board = scan(
                self,
                committee,
                PresenceBoard::new(),
                PresenceBoard::observe,
            )
            .await?;
            let duties = scan(
                self,
                committee,
                crate::duty::DutyFold::new(),
                crate::duty::DutyFold::observe,
            )
            .await?
            .duties();
            let agents = board
                .agents()
                .into_iter()
                .map(|mut p| {
                    p.duty = duties.get(&p.agent).cloned();
                    p
                })
                .collect();
            Ok(PresencePage {
                head: board.head(),
                agents,
                duties,
            })
        }

        /// This agent's latest checkpoint on the committee, if any. It is that
        /// agent's alone: another agent of the same person has its own. The
        /// default scans; the server keeps a fold per committee.
        async fn latest_checkpoint(
            &self,
            committee: &CommitteeId,
            agent: &SenatorName,
        ) -> Result<Option<CheckpointRecord>, HubError> {
            let all = scan(self, committee, Checkpoints::new(), Checkpoints::observe).await?;
            Ok(all.latest(agent).cloned())
        }

        /// The Speaker picked up a directed event for `agent` while it was away:
        /// record `taken_over` (presence is the server's, so in-process
        /// components ask for it here rather than append it). Allowed from
        /// `disconnected` and `absent`; `Ok(None)` when it is already
        /// `taken_over`; [`HubError::Rejected`] when the agent is online, or has
        /// no presence. Returns the `presence` event written.
        ///
        /// The default appends the transition itself; the server routes it
        /// through the committee's presence state machine.
        async fn mark_taken_over(
            &self,
            committee: &CommitteeId,
            agent: &SenatorName,
        ) -> Result<Option<Event>, HubError> {
            let board = scan(
                self,
                committee,
                PresenceBoard::new(),
                PresenceBoard::observe,
            )
            .await?;
            let who = Address::senator(agent);
            let Some(current) = board.get(agent) else {
                return Err(HubError::Rejected(format!(
                    "{who} has no presence on {committee}"
                )));
            };
            match current.state {
                PresenceState::TakenOver => return Ok(None),
                PresenceState::Disconnected | PresenceState::Absent => {}
                other => {
                    return Err(HubError::Rejected(format!(
                        "{who} is {other} on {committee}; only an away agent is taken over"
                    )));
                }
            }
            let payload = PresencePayload {
                dir: current.dir.clone(),
                branch: current.branch.clone(),
                hosted: current.hosted,
                paused: false,
                agent: agent.clone(),
                state: PresenceState::TakenOver,
                since: Utc::now(),
                since_seq: board.head(),
                previous: Some(current.state),
                last_seen: current.last_seen,
                cursor: current.cursor,
                lag: current.cursor.map(|c| board.head().0.saturating_sub(c.0)),
                new_owner: None,
            };
            let appended = self
                .append(presence_event(committee.clone(), &payload))
                .await?;
            Ok(Some(appended.event))
        }

        /// A person (through the Speaker, which has restated the request and
        /// had it confirmed) hands `agent`'s work on the committee to
        /// `new_owner`. Presence is the server's, so in-process components ask
        /// for the transition here rather than append it.
        ///
        /// Both are agents, named in full. "Give alice's work to bob" names two
        /// people; which agent of each is meant is settled against the roster
        /// before this is called.
        ///
        /// - `new_owner` another agent: `reassigned` with
        ///   [`new_owner`](PresencePayload::new_owner), from any state. It
        ///   stands until undone; the old owner's heartbeats do not end it.
        /// - `new_owner` = `agent` itself: the undo, `online` (the lease machine
        ///   carries on from there). [`HubError::Rejected`] when the agent is
        ///   not reassigned.
        ///
        /// `Ok(None)` when it already is so. [`HubError::Rejected`] when either
        /// is a person, or `new_owner` is itself reassigned (no chains). The
        /// `presence` event written is `on_behalf_of` `by`, the person who
        /// asked. The default refuses: only the server keeps presence.
        async fn reassign(
            &self,
            committee: &CommitteeId,
            agent: &SenatorName,
            new_owner: &SenatorName,
            by: &Name,
        ) -> Result<Option<Event>, HubError> {
            let _ = (agent, new_owner, by);
            Err(HubError::Rejected(format!(
                "this hub cannot reassign work on {committee}; presence is the server's"
            )))
        }

        // ---- governance: proposals, agendas, standing orders ----
        //
        // The in-process twin of the governance endpoints
        // (`crate::api::governance`), for the Speaker. Reads need no caller: the
        // Speaker already reads the whole log. Everything that changes state
        // names the `actor`, the person on whose word it is done, and the hub
        // checks that person exactly as the endpoint checks its caller: a
        // principal of kind person (never a team, a service, an agent, a guest
        // or a bot), with the same rights, under the same gate. The defaults
        // refuse: only the server keeps governance.

        /// The committee's proposals in `state`, newest first.
        async fn proposals(
            &self,
            committee: &CommitteeId,
            state: crate::api::ProposalStateFilter,
        ) -> Result<crate::api::ProposalsPage, HubError> {
            let _ = (committee, state);
            Err(governance_unsupported())
        }

        /// One proposal as it stands, `None` when there is none at `root_seq`.
        async fn proposal(
            &self,
            committee: &CommitteeId,
            root_seq: Seq,
        ) -> Result<Option<crate::api::ProposalDetail>, HubError> {
            let _ = (committee, root_seq);
            Err(governance_unsupported())
        }

        /// Approve or reject the proposal's revision `req.expected_revision` as
        /// `actor`. Any other current revision is [`HubError::Rejected`]; the
        /// caller reads the proposal again.
        async fn resolve_proposal(
            &self,
            actor: &Name,
            committee: &CommitteeId,
            root_seq: Seq,
            req: crate::api::ResolveProposalRequest,
        ) -> Result<crate::api::ResolveProposalResponse, HubError> {
            let _ = (actor, committee, root_seq, req);
            Err(governance_unsupported())
        }

        /// Every agenda of the committee, most recently set first.
        async fn agendas(
            &self,
            committee: &CommitteeId,
        ) -> Result<crate::api::AgendasPage, HubError> {
            let _ = committee;
            Err(governance_unsupported())
        }

        /// Set (or close) agenda `name` as `actor`, a person who governs the
        /// committee (on `office`, a Senate owner).
        async fn put_agenda(
            &self,
            actor: &Name,
            committee: &CommitteeId,
            name: &Name,
            req: crate::api::PutAgendaRequest,
        ) -> Result<crate::AgendaRecord, HubError> {
            let _ = (actor, committee, name, req);
            Err(governance_unsupported())
        }

        /// Every standing order of the committee with how it runs.
        async fn orders(
            &self,
            committee: &CommitteeId,
        ) -> Result<crate::api::OrdersPage, HubError> {
            let _ = committee;
            Err(governance_unsupported())
        }

        /// Run order `name` now, as `actor`.
        async fn run_order(
            &self,
            actor: &Name,
            committee: &CommitteeId,
            name: &Name,
            req: crate::api::RunOrderRequest,
        ) -> Result<crate::api::RunOrderResponse, HubError> {
            let _ = (actor, committee, name, req);
            Err(governance_unsupported())
        }

        /// Pause, resume or revoke order `name` as `actor`, a person who
        /// governs the committee (on `office`, a Senate owner).
        async fn put_order_state(
            &self,
            actor: &Name,
            committee: &CommitteeId,
            name: &Name,
            change: crate::api::OrderStateChange,
        ) -> Result<crate::StandingOrderRecord, HubError> {
            let _ = (actor, committee, name, change);
            Err(governance_unsupported())
        }

        /// Order `name`'s pending intake matters, oldest first.
        async fn order_matters(
            &self,
            committee: &CommitteeId,
            name: &Name,
        ) -> Result<crate::api::PendingMattersPage, HubError> {
            let _ = (committee, name);
            Err(governance_unsupported())
        }

        /// Dismiss pending `matter` of order `name` as `actor`. `false` when
        /// there was no such matter.
        async fn delete_order_matter(
            &self,
            actor: &Name,
            committee: &CommitteeId,
            name: &Name,
            matter: &str,
        ) -> Result<bool, HubError> {
            let _ = (actor, committee, name, matter);
            Err(governance_unsupported())
        }
    }
}
pub use backend::FixtureBackend;

/// What a hub that keeps no governance answers.
fn governance_unsupported() -> HubError {
    HubError::Unavailable("governance not supported by this hub".into())
}

/// Fold the whole log of `committee` into `acc` (the scanning defaults).
async fn scan<H: FixtureBackend + ?Sized, T: Send>(
    hub: &H,
    committee: &CommitteeId,
    mut acc: T,
    observe: fn(&mut T, &Event),
) -> Result<T, HubError> {
    let mut after = Seq::ZERO;
    loop {
        let page = hub.read(committee, after, SCAN_PAGE).await?;
        let Some(last) = page.last() else { break };
        after = last.seq;
        for event in &page {
            observe(&mut acc, event);
        }
    }
    Ok(acc)
}
