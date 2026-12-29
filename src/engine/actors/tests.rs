//! A committee's writer on its own: what no call from outside can show, or
//! only after waiting for a real lease.

use std::sync::Arc;
use std::time::Duration;

use ractor::{Actor, ActorRef, RpcReplyPort};
use tokio::sync::{broadcast, mpsc};

use super::committee::{CommitteeActor, CommitteeArgs, CommitteeMsg};
use super::lease::LeaseTiming;
use super::presence::Presence;
use crate::api::Heartbeat;
use crate::engine::{auth::GRANT_LAPSED, hub::AppendReceipt, seats::Seats};
use crate::storage::{LogStore, MemoryStore};
use crate::{
    Address, CommitteeArchive, CommitteeId, CommitteeVisibility, Event, EventId, Kind, Locale,
    Name, NewEvent, Principal, Roster, SeatedAgent, SenatorName, Seq,
};

struct Writer {
    actor: ActorRef<CommitteeMsg>,
    presence: Arc<Presence>,
}

fn ios() -> CommitteeId {
    "ios".parse().unwrap()
}

fn seat(name: &str) -> SenatorName {
    name.parse().unwrap()
}

/// Bob runs `lead`.
fn roster() -> Roster {
    let [bob, carol] = ["bob", "carol"].map(|name| Name::new(name).unwrap());
    let lead = SeatedAgent::new(seat("lead"), bob.clone());
    Roster::new([carol, bob].map(Principal::new).into(), vec![lead]).unwrap()
}

impl Writer {
    async fn over(store: Arc<MemoryStore>, lease: Duration) -> Self {
        let presence = Arc::new(Presence::new(Duration::from_millis(1)));
        let args = CommitteeArgs {
            maintenance: Default::default(),
            committee: ios(),
            store,
            events: broadcast::channel(16).0,
            presence: presence.clone(),
            leases: LeaseTiming {
                disconnected: Duration::from_millis(1),
                lease,
            },
            seats: Arc::new(Seats::new(roster())),
        };
        let (actor, _) = Actor::spawn(None, CommitteeActor, args).await.unwrap();
        Self { actor, presence }
    }

    async fn ask<T: Send + 'static>(
        &self,
        message: impl FnOnce(RpcReplyPort<T>) -> CommitteeMsg,
    ) -> T {
        self.actor.call(message, None).await.unwrap().unwrap()
    }

    async fn beat(&self, left: bool) {
        let beat = Heartbeat {
            agent: seat("lead"),
            sessions: 1,
            cursor: Seq::ZERO,
            dir: None,
            branch: None,
            left,
            paused: false,
            hosted: None,
        };
        self.ask(|reply| CommitteeMsg::Heartbeat(beat, reply))
            .await
            .unwrap();
    }

    async fn archive(&self) -> Result<(), String> {
        let change = CommitteeArchive {
            archived: true,
            by: Name::new("carol").unwrap(),
        };
        self.ask(|reply| CommitteeMsg::SetArchive {
            change,
            id: EventId::new(),
            locale: Locale::En,
            reply,
        })
        .await
        .map(drop)
        .map_err(|error| error.to_string())
    }
}

const HOUR: Duration = Duration::from_secs(3600);
const MOMENT: Duration = Duration::from_millis(2);

/// Long enough for [`MOMENT`] to pass and too short for [`HOUR`].
async fn a_while() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn only_a_live_lease_or_stream_keeps_a_committee_from_the_archive() {
    // Killed: it never says that it left, and its lease runs out.
    let crashed = Writer::over(Arc::default(), MOMENT).await;
    crashed.beat(false).await;
    a_while().await;
    crashed.archive().await.unwrap();

    // Quiet for longer than it should be, but its lease holds.
    let slow = Writer::over(Arc::default(), HOUR).await;
    slow.beat(false).await;
    a_while().await;
    let refused = slow.archive().await.unwrap_err();
    assert!(refused.contains("senator::lead"), "{refused}");
    slow.beat(true).await;
    slow.archive().await.unwrap();

    // Without a heartbeat, but on an open stream.
    let listening = Writer::over(Arc::default(), MOMENT).await;
    listening.beat(false).await;
    let (sender, _open) = mpsc::channel(1);
    let weak = sender.downgrade();
    listening.presence.add(&ios(), &seat("lead"), 1, weak);
    a_while().await;
    listening.archive().await.unwrap_err();
}

#[tokio::test]
async fn a_closed_stream_is_forgotten_when_the_next_one_opens() {
    let writer = Writer::over(Arc::default(), HOUR).await;
    let watch = async |conn| {
        let (sender, events) = mpsc::channel::<Arc<Event>>(1);
        let held = sender.downgrade();
        writer
            .ask(|reply| CommitteeMsg::Watch {
                conn,
                person: None,
                sender,
                reply,
            })
            .await;
        (held, events)
    };
    let (closed, events) = watch(1).await;
    let (open, _events) = watch(2).await;
    assert!(closed.upgrade().is_some());
    drop(events);
    let _third = watch(3).await;
    assert!(closed.upgrade().is_none());
    assert!(open.upgrade().is_some());
}

/// It may read the committee when its request is let in and no longer when the
/// writer gets to it.
#[tokio::test]
async fn a_service_that_may_no_longer_read_a_committee_learns_nothing_about_it() {
    let (bob, carol) = (Name::new("bob").unwrap(), Name::new("carol").unwrap());
    for (private, over, expected) in [
        (false, false, "senator::lead does not chair ios"),
        (false, true, "outside the time of its policy"),
        (true, false, GRANT_LAPSED),
        (true, true, GRANT_LAPSED),
    ] {
        let store = Arc::new(MemoryStore::new());
        if private {
            let change = CommitteeVisibility {
                private: true,
                owner: Some(carol.clone()),
                members: vec![carol.clone()],
                by: carol.clone(),
            };
            let change = change.event(ios(), EventId::new(), String::new());
            store.append(change).await.unwrap();
        }
        let writer = Writer::over(store, HOUR).await;
        let work = NewEvent::new(ios(), Kind::Note, Address::senior(&bob), "work");
        let mut receipt = AppendReceipt::new(&bob, &work).unwrap();
        receipt.service_dispatch = Some((bob.clone(), seat("lead")));
        receipt.service_expiry = over.then(crate::storage::now);
        let receipt = Some(Arc::new(receipt));
        let refused = writer
            .ask(|reply| CommitteeMsg::Append(Box::new(work), None, None, receipt, reply))
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains(expected), "{expected}: {refused}");
    }
}
