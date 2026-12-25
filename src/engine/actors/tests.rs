//! A committee's writer on its own: what no call from outside can show, or
//! only after waiting for a real lease.

use std::sync::Arc;
use std::time::Duration;

use ractor::{Actor, ActorRef, RpcReplyPort};
use serde_json::json;
use tokio::sync::broadcast;

use super::committee::{CommitteeActor, CommitteeArgs, CommitteeMsg};
use super::lease::LeaseTiming;
use super::presence::Presence;
use crate::engine::seats::Seats;
use crate::storage::{LogStore, MemoryStore};
use crate::{
    Address, CommitteeId, EventId, Kind, Name, NewEvent, Principal, Roster, SeatedAgent,
    SenatorName, meta,
};

struct Writer {
    actor: ActorRef<CommitteeMsg>,
    store: Arc<MemoryStore>,
}

fn ios() -> CommitteeId {
    "ios".parse().unwrap()
}

fn seat(name: &str) -> SenatorName {
    name.parse().unwrap()
}

/// Bob, if he is here, runs `lead` and `asker`.
fn roster(bob: bool) -> Roster {
    let name = |name| Name::new(name).unwrap();
    let mut people = vec![Principal::new(name("carol"))];
    let mut agents = vec![];
    if bob {
        people.push(Principal::new(name("bob")));
        agents = ["lead", "asker"]
            .map(|agent| SeatedAgent::new(seat(agent), name("bob")))
            .into();
    }
    Roster::new(people, agents).unwrap()
}

impl Writer {
    async fn over(store: Arc<MemoryStore>, lease: Duration) -> Self {
        let args = CommitteeArgs {
            maintenance: Default::default(),
            committee: ios(),
            store: store.clone(),
            events: broadcast::channel(16).0,
            presence: Arc::new(Presence::new(Duration::from_millis(1))),
            leases: LeaseTiming {
                disconnected: Duration::from_millis(1),
                lease,
            },
            seats: Arc::new(Seats::new(roster(true))),
        };
        let (actor, _) = Actor::spawn(None, CommitteeActor, args).await.unwrap();
        Self { actor, store }
    }

    async fn ask<T: Send + 'static>(
        &self,
        message: impl FnOnce(RpcReplyPort<T>) -> CommitteeMsg,
    ) -> T {
        self.actor.call(message, None).await.unwrap().unwrap()
    }
}

const HOUR: Duration = Duration::from_secs(3600);

/// The writer was busy while the people changed and changed back.
#[tokio::test]
async fn a_change_of_the_people_counts_although_it_was_undone_meanwhile() {
    let store = Arc::new(MemoryStore::new());
    let mode = json!({"kind": "personal_secretary", "secretary": "asker",
        "grant_id": EventId::new(), "slot": 0});
    let budget = json!({"expires_at": "2100-01-01T00:00:00Z", "limit": 2});
    let from = Address::senator(&seat("asker"));
    let granted = NewEvent::new(ios(), Kind::Request, from, "review")
        .to(Address::senator(&seat("lead")))
        .with_meta(meta::DELEGATION_BUDGET, budget)
        .with_meta(
            meta::EXECUTION_AUTH,
            json!({"authorized_by": "bob", "mode": mode}),
        );
    let granted = store.append(granted).await.unwrap().event;
    let writer = Writer::over(store, HOUR).await;
    let ends = async || {
        let later = writer.store.read(&ios(), granted.seq, 10).await.unwrap();
        let ends = later
            .iter()
            .filter(|e| e.meta.get(meta::DELEGATION_REVOKED) == Some(&json!(granted.id)));
        ends.count()
    };
    for (bob, expected) in [(true, 0), (false, 1), (false, 1)] {
        let people = Arc::new(roster(bob));
        writer
            .ask(|reply| CommitteeMsg::RecheckOwners(people, reply))
            .await
            .unwrap();
        assert_eq!(ends().await, expected);
    }
}
