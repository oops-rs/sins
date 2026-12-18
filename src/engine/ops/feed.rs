//! A committee's (or a conference's) stream: replay, then live, with no
//! gap and no duplicate, as typed [`Frame`]s. The HTTP layer renders each
//! frame as one SSE event; the embedded API hands the frames over as they
//! are. Which frames a reader is still allowed is decided here, once, for
//! both.
//!
//! The operation registers the live stream *before* this stream reads the
//! backlog, so every event is either in the backlog read or arrives live (or
//! both). The stream tracks the highest seq it has sent and skips any live
//! event at or below it. Should a live event ever arrive ahead of the next
//! expected seq, the stream goes back to the store for the missing range
//! instead of skipping it.
//!
//! The Speaker's office is no committee's event, so the stream says it
//! beside the log ([`Frame::Office`], SSE `office`): once when it opens, before anything
//! else, and again whenever it changes. A client that was away has the
//! office of now as soon as it is back.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use crate::api::MAX_PAGE;
#[cfg(feature = "host")]
use crate::conference::ConferenceId;
use crate::conference::ConferenceSubscription;
use crate::{CommitteeId, Event, Name, Office, SenatorName, Seq};
use chrono::{DateTime, Utc};
use futures::Stream;
use tokio::sync::watch;
use tokio::time::{Instant, Interval, MissedTickBehavior};

use crate::engine::hub::{LiveStream, ServerHub};

/// One thing a stream says, in order. Over HTTP each is one SSE event of
/// the type `crate::api` names.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Frame {
    /// An event of the log (`event`, its seq as the SSE id).
    Event(Arc<Event>),
    /// The Speaker's office as it is now (`office`). Said first, and again
    /// whenever it changes. It is not of the log, so it carries no id.
    Office(Option<Office>),
    /// The conferences the stream's agent is seated in, when they changed
    /// (`conferences`). No id: the committee cursor is its log's alone.
    Conferences(Vec<ConferenceSubscription>),
    /// A keep-alive (`ping`), said when nothing else was, with its time.
    Ping(DateTime<Utc>),
}

pub enum Access {
    Committee {
        person: Name,
        senator: Option<SenatorName>,
        /// The committee the caller acts from, as admitted at open.
        caller: Option<CommitteeId>,
        /// The agent this stream is the connection of. Its seat bounds
        /// the stream: nothing after its own unseating is released.
        agent: Option<SenatorName>,
        /// The committee's head before the stream attached: an unseating
        /// after it ends this connection.
        opened: Seq,
    },
    // Opened only by the HTTP conference routes.
    #[cfg(feature = "host")]
    Conference {
        person: Name,
        id: ConferenceId,
        senator: Option<SenatorName>,
    },
}

struct Feed {
    hub: Arc<ServerHub>,
    committee: CommitteeId,
    access: Access,
    conferences: Option<watch::Receiver<()>>,
    subscriptions: Option<Vec<ConferenceSubscription>>,
    live: LiveStream,
    /// Highest seq sent, or the client's starting point.
    sent: Seq,
    backlog: VecDeque<Event>,
    /// Still reading stored events before going live.
    replaying: bool,
    ping: Interval,
    /// The Speaker's office; changed when the client has not been told.
    office: watch::Receiver<Option<Office>>,
    /// The bearer this stream was opened with, if any. Response bodies are
    /// polled outside the request scope, so the feed keeps it itself.
    proof: Option<Arc<crate::engine::auth::Proof>>,
    /// The connection's agent was unseated and told so: end next time.
    retired: bool,
}

/// What the feed will say next, chosen before the reader is checked again.
/// Anything that depends on the reader's rights is rendered only after.
enum Pending {
    Ready(Frame),
    Event(Arc<Event>),
    Subscriptions,
}

impl Feed {
    /// Whether the reader may still be told anything. The bearer, the
    /// committee's visibility and the room's seats can all change while a
    /// frame is pending: nothing, the office included, is released once they
    /// no longer admit the reader. The bearer is checked first, since a
    /// verifier may take a while; the rights it does not cover come after.
    async fn admitted(&self) -> bool {
        if let Some(proof) = &self.proof
            && !proof.valid(|| self.hub.roster_now()).await
        {
            return false;
        }
        match &self.access {
            Access::Committee { person, caller, .. } => {
                self.hub
                    .can_access_committee(person, &self.committee, caller.as_ref())
                    .await
                    .unwrap_or(false)
                    // That check read the roster before awaiting the
                    // committee's visibility: read it again for release.
                    && self
                        .hub
                        .roster_now()
                        .can_read_committee(person, &self.committee)
            }
            #[cfg(feature = "host")]
            Access::Conference {
                person,
                id,
                senator,
            } => {
                // An existing connection may outlive its seat.
                self.hub
                    .authorize_conference_stream(person, id, senator.as_ref())
                    .await
                    .is_ok()
            }
        }
    }

    async fn frame(&self, event: Arc<Event>) -> Option<Frame> {
        match &self.access {
            Access::Committee { person, .. } if ServerHub::is_secretary_notice(&event) => {
                let mut event = Event::clone(&event);
                if let Err(error) = self.hub.read_secretary_notice(person, &mut event).await {
                    tracing::warn!(%error, seq = %event.seq, "loading secretary notice; closing stream");
                    return None;
                }
                Some(Frame::Event(Arc::new(event)))
            }
            // `admitted` rechecked the room's seats just before this.
            Access::Committee { .. } => Some(Frame::Event(event)),
            #[cfg(feature = "host")]
            Access::Conference { .. } => Some(Frame::Event(event)),
        }
    }

    /// The next frame, or `None` to end the response (the client reconnects
    /// with `Last-Event-ID`).
    async fn next(&mut self) -> Option<Frame> {
        loop {
            if self.retired {
                return None;
            }
            let pending = self.pick().await?;
            if !self.admitted().await || !self.seated(&pending).await {
                return None;
            }
            match pending {
                Pending::Ready(frame) => return Some(frame),
                Pending::Event(event) => return self.frame(event).await,
                Pending::Subscriptions => {
                    if let Some(frame) = self.subscriptions_frame().await? {
                        return Some(frame);
                    }
                }
            }
        }
    }

    /// Whether a named connection may still be told `pending`. Its agent's
    /// unseating is the last thing it is told: one written after the
    /// connection opened ends it even if the agent was seated again since;
    /// an earlier one is history unless the agent is unseated now.
    async fn seated(&mut self, pending: &Pending) -> bool {
        let Access::Committee {
            agent: Some(agent),
            opened,
            ..
        } = &self.access
        else {
            return true;
        };
        let unseating = match pending {
            Pending::Event(event) => crate::CommitteeSeatChange::of(event)
                .filter(|change| {
                    &change.senator == agent && change.action == crate::CommitteeSeatAction::Unseat
                })
                .map(|_| event.seq),
            _ => None,
        };
        if unseating.is_some_and(|seq| seq > *opened) {
            self.retired = true;
            return true;
        }
        // The writer's fence, ordered with seat changes and rebuilt after an
        // uncertain commit; presence bookkeeping is not.
        match self
            .hub
            .is_explicitly_unseated(&self.committee, agent)
            .await
        {
            Ok(false) => true,
            Ok(true) => {
                self.retired = unseating.is_some();
                self.retired
            }
            Err(_) => false,
        }
    }

    /// The conferences this agent is seated in, if they changed since the
    /// client was told; `Some(None)` when they did not.
    async fn subscriptions_frame(&mut self) -> Option<Option<Frame>> {
        let Access::Committee {
            person,
            senator: Some(senator),
            ..
        } = &self.access
        else {
            return Some(None);
        };
        let subscriptions = self
            .hub
            .conference_subscriptions(person, senator)
            .await
            .ok()?;
        if self.subscriptions.as_ref() == Some(&subscriptions) {
            return Some(None);
        }
        self.subscriptions = Some(subscriptions.clone());
        Some(Some(Frame::Conferences(subscriptions)))
    }

    /// Choose what to say next without rendering anything that depends on
    /// the reader's rights. `None` ends the response.
    async fn pick(&mut self) -> Option<Pending> {
        loop {
            if self.office.has_changed().unwrap_or(false) {
                let office = self.office.borrow_and_update().clone();
                return Some(Pending::Ready(Frame::Office(office)));
            }
            if let Some(changes) = &mut self.conferences
                && changes.has_changed().unwrap_or(false)
            {
                changes.borrow_and_update();
                return Some(Pending::Subscriptions);
            }
            if let Some(event) = self.backlog.pop_front() {
                if event.seq <= self.sent {
                    continue;
                }
                self.sent = event.seq;
                return Some(Pending::Event(Arc::new(event)));
            }
            if self.replaying {
                match self.hub.read(&self.committee, self.sent, MAX_PAGE).await {
                    Ok(page) => {
                        self.replaying = page.len() == MAX_PAGE;
                        self.backlog.extend(page);
                    }
                    Err(error) => {
                        tracing::warn!(committee = %self.committee, %error, "replay failed; closing stream");
                        return None;
                    }
                }
                continue;
            }
            tokio::select! {
                biased;
                received = self.live.events.recv() => {
                    let event = received?;
                    if event.seq <= self.sent {
                        continue;
                    }
                    if event.seq != self.sent.next() {
                        // Missed something: fetch it (and this event) from the store.
                        self.replaying = true;
                        continue;
                    }
                    self.sent = event.seq;
                    return Some(Pending::Event(event));
                }
                // Told at the top of the loop.
                Ok(()) = self.office.changed() => self.office.mark_changed(),
                Some(()) = async {
                    let changes = self.conferences.as_mut()?;
                    changes.changed().await.ok()?;
                    changes.mark_changed();
                    Some(())
                } => {}
                _ = self.ping.tick() => return Some(Pending::Ready(Frame::Ping(Utc::now()))),
            }
        }
    }
}

/// Every stored event with `seq > after`, then live commits, with a ping
/// every `ping_every`.
pub fn feed(
    hub: Arc<ServerHub>,
    committee: CommitteeId,
    live: LiveStream,
    after: Seq,
    ping_every: Duration,
    access: Access,
) -> impl Stream<Item = Frame> + Send + 'static {
    let mut ping = tokio::time::interval_at(Instant::now() + ping_every, ping_every);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The office as it is now is the first thing said.
    let mut office = hub.office_changes();
    office.mark_changed();
    let conferences = matches!(
        access,
        Access::Committee {
            senator: Some(_),
            ..
        }
    )
    .then(|| {
        let mut changes = hub.conference_changes();
        changes.mark_changed();
        changes
    });
    let feed = Feed {
        hub,
        committee,
        access,
        conferences,
        subscriptions: None,
        live,
        sent: after,
        backlog: VecDeque::new(),
        replaying: true,
        ping,
        office,
        // Keep the original identity through backlog, live events and pings.
        proof: crate::engine::auth::Proof::current(),
        retired: false,
    };
    futures::stream::unfold(feed, |mut feed| async move {
        let frame = feed.next().await?;
        Some((frame, feed))
    })
}
