#![cfg(feature = "host")]
//! What a conference and a routed message may reach. A private committee takes
//! nothing from outside it, a person limited to some committees reaches no
//! other one, and a post to a room claims no more than an append may.
//!
//! Every case runs on an in-memory store and on a SQLite one.
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, ConferenceCreateKey, ConferenceId, Event, EventId, Kind, Name, NewEvent,
    Principal, RosterConfig, SeatedAgent, Seq,
    api::SetCommitteeVisibility,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, ops::conference, procedure::invoke},
        procedure::{AppendEvent, SetVisibility},
    },
    meta,
    storage::LogStore,
};
use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

struct World {
    host: Option<host::Hosted<(), ()>>,
    log: Arc<dyn LogStore>,
    _dir: tempfile::TempDir,
}

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn note(committee: &str, from: &str, body: &str) -> NewEvent {
    NewEvent::new(
        at(committee),
        Kind::Note,
        Address::senior(&name(from)),
        body,
    )
}

fn body<T: serde::de::DeserializeOwned>(value: Value) -> Reply<T> {
    Ok(serde_json::from_value(value).unwrap())
}

/// Alice is the Speaker. Bob is a person with no office and runs `scout`.
/// Carol may use `open` only and runs `clerk`.
async fn launch(log: Arc<dyn LogStore>) -> Result<host::Hosted<(), ()>> {
    let roster = RosterConfig {
        principals: vec![
            Principal::new(name("alice")),
            Principal::new(name("bob")),
            Principal::new(name("carol")).with_committees([at("open")]),
        ],
        agents: [("scout", "bob"), ("aide", "alice"), ("clerk", "carol")]
            .map(|(agent, owner)| SeatedAgent::new(agent.parse().unwrap(), name(owner)))
            .into(),
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let tokens = vec![TokenConfig::with_token(name("alice"), "test-only")];
    let launched = host::launch(
        Server::builder(ServerConfig::new(roster, tokens), log),
        Some(name("alice")),
        ["bob", "carol"].map(name).into(),
        |_| Ok(()),
        async { Ok(()) },
    );
    Ok(Box::pin(launched).await?)
}

/// `open`, `other` and `third` are public. `payroll` has been private to
/// alice from its first event. `nowhere` does not exist.
impl World {
    async fn new(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let log = sins::storage::connect(&url).await?;
        let w = Self {
            host: Some(launch(log.clone()).await?),
            log,
            _dir: dir,
        };
        for committee in ["open", "other", "third"] {
            w.say("alice", note(committee, "alice", "hello")).await?;
        }
        w.hide("payroll", true).await?;
        w.say("alice", note("payroll", "alice", "salaries")).await?;
        Ok(w)
    }

    fn h(&self) -> &host::Hosted<(), ()> {
        self.host.as_ref().unwrap()
    }

    fn ctx(&self) -> host::ops::Context {
        self.h().requests.clone()
    }

    fn who(&self, person: &str) -> host::ops::Person {
        let id = match person {
            "alice" => self.h().local.as_ref().unwrap(),
            other => &self.h().managed[&name(other)],
        };
        id.identify(&self.h().requests).unwrap()
    }

    async fn say(&self, who: &str, event: NewEvent) -> Reply<Event> {
        let who = self.who(who);
        let done = invoke(&self.h().requests, &who, None, AppendEvent(event));
        Ok(Box::pin(done).await?.event)
    }

    async fn hide(&self, committee: &str, private: bool) -> Reply<()> {
        let change = SetCommitteeVisibility {
            private,
            members: None,
            id: EventId::new(),
        };
        let change = SetVisibility(at(committee), change);
        let who = self.who("alice");
        let done = invoke(&self.h().requests, &who, None, change);
        Box::pin(done).await?;
        Ok(())
    }

    async fn events(&self, committee: &str) -> Vec<Event> {
        self.log.read(&at(committee), Seq::ZERO, 500).await.unwrap()
    }

    /// The events a conference put in the committee's log.
    async fn written_to(&self, committee: &str) -> Vec<Event> {
        let mut events = self.events(committee).await;
        events.retain(|event| event.meta.contains_key(meta::CONFERENCE_ID));
        events
    }

    async fn rooms(&self) -> usize {
        self.log.registry("conference:").await.unwrap().len()
    }

    async fn create(&self, who: &str, seats: &[&str], more: Value) -> Reply<ConferenceId> {
        let made = conference::create(self.ctx(), self.who(who), None, body(ask(seats, more)));
        Ok(Box::pin(made).await?.id)
    }

    async fn keyed(&self, who: &str, seats: &[&str], more: Value) -> Reply<Value> {
        let key = ConferenceCreateKey::new("key").unwrap();
        let ask = body(ask(seats, more))?;
        let made = conference::create_by_key(self.ctx(), self.who(who), None, key, ask);
        Ok(serde_json::to_value(Box::pin(made).await?).unwrap())
    }

    /// A room in session that `who` convened.
    async fn room(&self, who: &str, seats: &[&str], more: Value) -> Reply<ConferenceId> {
        let id = self.create(who, seats, more).await?;
        let start = conference::start(self.ctx(), self.who(who), Ok(id.to_string()));
        Box::pin(start).await?;
        Ok(id)
    }

    async fn rsvp(&self, who: &str, id: &ConferenceId, action: Value) -> Reply<()> {
        let done = conference::rsvp(self.ctx(), self.who(who), Ok(id.to_string()), body(action));
        Box::pin(done).await?;
        Ok(())
    }

    async fn adjourn(&self, who: &str, id: &ConferenceId, more: Value) -> Reply<Value> {
        let mut end = json!({"summary": "PLANTED"});
        end.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        let done = conference::adjourn(self.ctx(), self.who(who), Ok(id.to_string()), body(end));
        Ok(serde_json::to_value(Box::pin(done).await?).unwrap())
    }

    async fn record(&self, id: &ConferenceId) -> Value {
        let key = format!("conference:{id}");
        self.log.registry_value(&key).await.unwrap().unwrap()
    }

    /// Change the stored room, as an earlier version could have left it.
    async fn stored_as(&self, id: &ConferenceId, change: Value) -> Result {
        let mut record = self.record(id).await;
        record
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let key = format!("conference:{id}");
        Ok(self.log.put_registry(&key, Some(record)).await?)
    }

    /// Start a new server on the same log and let it finish every room.
    async fn restart(&mut self) -> Result {
        self.host.take().unwrap().runtime.shutdown().await?;
        self.host = Some(launch(self.log.clone()).await?);
        self.h().runtime.settle_closings().await;
        // The server's own task may have come first and still be at it.
        for _ in 0..1_000 {
            let rooms = self.log.registry("conference:").await?;
            let ended =
                |room: &Value| room["state"] == "adjourned" && room.get("publications").is_none();
            if rooms.iter().all(|(_, room)| ended(room)) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err("the server did not finish the rooms".into())
    }
}

fn ask(seats: &[&str], more: Value) -> Value {
    let seats: Vec<_> = seats.iter().map(|seat| json!({"target": seat})).collect();
    let mut ask = json!({"topic": "Plan", "seats": seats});
    ask.as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    ask
}

fn links(committee: &str) -> Value {
    json!({"linked_threads": [{"committee": committee, "root": 1}]})
}

/// Which committees did not take a record of the room's end, and why.
fn unrecorded(room: &Value) -> Vec<(String, String)> {
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    let listed = room["unrecorded"].as_array().into_iter().flatten();
    listed
        .map(|row| (text(&row["committee"]), text(&row["reason"])))
        .collect()
}

async fn on_both(case: impl AsyncFn(World) -> Result) {
    let mut failed = Vec::new();
    for sqlite in [false, true] {
        let world = World::new(sqlite).await.unwrap();
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(world))).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("sqlite={sqlite}: {error}")),
            Err(_) => failed.push(format!("sqlite={sqlite}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

const SCOUT: &str = "open::senator::scout";

// ---- Convening --------------------------------------------------------------

#[tokio::test]
async fn a_private_committees_thread_is_linked_no_more_than_an_absent_ones() {
    on_both(async |w: World| {
        // Alice is a member of `payroll`. A room still does not reach in.
        for who in ["bob", "alice"] {
            let mut answers = Vec::new();
            for committee in ["payroll", "nowhere"] {
                for keyed in [false, true] {
                    let refused = if keyed {
                        w.keyed(who, &[SCOUT], links(committee)).await.err()
                    } else {
                        w.create(who, &[SCOUT], links(committee)).await.err()
                    };
                    let refused = refused.ok_or("the link was taken")?;
                    let text = refused.to_string().replace(committee, "it");
                    answers.push((refused.status(), text));
                }
            }
            assert_eq!(answers[0].0, 400);
            assert!(answers.iter().all(|a| a == &answers[0]), "{answers:?}");
        }
        assert_eq!(w.rooms().await, 0);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_room_does_not_write_into_another_room_by_a_link() {
    on_both(async |w: World| {
        let id = w.room("alice", &["open::senator::aide"], json!({})).await?;
        let refused = w.create("bob", &[SCOUT], links(id.as_str())).await;
        assert_eq!(refused.unwrap_err().status(), 400);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_private_committee_convenes_nothing_with_or_without_a_key() {
    on_both(async |w: World| {
        let origin = json!({"origin": "payroll"});
        let plain = w.create("bob", &[SCOUT], origin.clone()).await;
        assert_eq!(plain.unwrap_err().status(), 403);
        let keyed = w.keyed("bob", &[SCOUT], origin).await;
        assert_eq!(keyed.unwrap_err().status(), 403);
        assert_eq!(w.rooms().await, 0);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_limited_person_convenes_only_with_their_own_committees() {
    on_both(async |w: World| {
        let seat = ["open::senator::clerk"];
        // The answer says nothing about the committee either.
        for committee in ["other", "payroll", "nowhere"] {
            let chair = format!("{committee}::chair");
            let origin = json!({"origin": committee});
            for refused in [
                w.create("carol", &seat, links(committee)).await,
                w.create("carol", &seat, origin).await,
                w.create("carol", &[seat[0], &chair], json!({})).await,
            ] {
                let refused = refused.unwrap_err();
                assert_eq!(refused.status(), 403, "{committee}");
                let text = refused.to_string().replace(committee, "it");
                assert!(text.ends_with(": carol may not use committee it"), "{text}");
            }
        }
        assert_eq!(w.rooms().await, 0);

        let mut own = links("open");
        own["origin"] = json!("open");
        let id = w.room("carol", &seat, own).await?;
        let end = json!({"record_decision": true});
        let done = w.adjourn("carol", &id, end).await?;
        assert_eq!(unrecorded(&done), []);
        let written = w.written_to("open").await;
        assert!(written.iter().any(|e| e.thread == Some(Seq(1))));
        assert!(written.iter().any(|e| e.kind == Kind::Decision));
        Ok(())
    })
    .await;
}

/// The room exists. Its convener gets it back, and it reaches nobody new.
#[tokio::test]
async fn a_keyed_retry_still_answers_when_a_linked_committee_became_private() {
    on_both(async |w: World| {
        let first = w.keyed("bob", &[SCOUT], links("other")).await?;
        w.hide("other", true).await?;
        let again = w.keyed("bob", &[SCOUT], links("other")).await?;
        assert_eq!(again["outcome"], "replayed");
        assert_eq!(again["summary"]["id"], first["summary"]["id"]);
        Ok(())
    })
    .await;
}
