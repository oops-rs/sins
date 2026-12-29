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
    Principal, PrincipalKind, RosterConfig, SeatedAgent, Seq,
    api::{SetCommitteeArchive, SetCommitteeVisibility},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, ops::conference, procedure::invoke},
        procedure::{AppendEvent, SetArchive, SetVisibility},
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
/// Carol may use `open` only and runs `clerk`. `robot` is a service. `porter`
/// is one that may use `open` only, and runs `runner`.
async fn launch(log: Arc<dyn LogStore>) -> Result<host::Hosted<(), ()>> {
    let roster = RosterConfig {
        principals: vec![
            Principal::new(name("alice")),
            Principal::new(name("bob")),
            Principal::new(name("carol")).with_committees([at("open")]),
            Principal::of_kind(name("robot"), PrincipalKind::Service),
            Principal::of_kind(name("porter"), PrincipalKind::Service)
                .with_committees([at("open")]),
        ],
        agents: [
            ("scout", "bob"),
            ("aide", "alice"),
            ("clerk", "carol"),
            ("runner", "porter"),
        ]
        .map(|(agent, owner)| SeatedAgent::new(agent.parse().unwrap(), name(owner)))
        .into(),
        speaker: Some("senator::alice".parse()?),
        ..Default::default()
    };
    let tokens = vec![TokenConfig::with_token(name("alice"), "test-only")];
    let launched = host::launch(
        Server::builder(ServerConfig::new(roster, tokens), log),
        Some(name("alice")),
        ["bob", "carol", "robot", "porter"].map(name).into(),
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
        self.hide_as("alice", committee, private).await
    }

    async fn hide_as(&self, who: &str, committee: &str, private: bool) -> Reply<()> {
        let change = SetCommitteeVisibility {
            private,
            members: None,
            id: EventId::new(),
        };
        let change = SetVisibility(at(committee), change);
        let who = self.who(who);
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
async fn a_room_does_not_write_into_another_room() {
    on_both(async |w: World| {
        let id = w.room("alice", &["open::senator::aide"], json!({})).await?;
        for reach in [links(id.as_str()), json!({"origin": id})] {
            let refused = w.create("bob", &[SCOUT], reach).await;
            assert_eq!(refused.unwrap_err().status(), 400);
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_private_committee_convenes_nothing_with_or_without_a_key() {
    on_both(async |w: World| {
        // The seat is wrong too: the origin is refused before it.
        for seat in [SCOUT, "open::speaker"] {
            let mut answers = Vec::new();
            for committee in ["payroll", "nowhere"] {
                let origin = json!({"origin": committee});
                for refused in [
                    w.create("bob", &[seat], origin.clone()).await.err(),
                    w.keyed("bob", &[seat], origin.clone()).await.err(),
                ] {
                    let refused = refused.ok_or("the room was made")?;
                    let text = refused.to_string().replace(committee, "it");
                    answers.push((refused.status(), text));
                }
            }
            assert_eq!(answers[0].0, 400);
            assert!(answers.iter().all(|a| a == &answers[0]), "{answers:?}");
        }
        // A member is told why.
        let origin = json!({"origin": "payroll"});
        let plain = w.create("alice", &[SCOUT], origin.clone()).await;
        assert_eq!(plain.unwrap_err().status(), 403);
        let keyed = w.keyed("alice", &[SCOUT], origin).await;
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

#[tokio::test]
async fn a_seat_on_a_private_committee_is_refused_like_one_on_an_absent_one() {
    on_both(async |w: World| {
        let payroll = w.events("payroll").await.len();
        let both = async |who: &str, committee: &str, seat: &str| -> Result<_> {
            let seat = format!("{committee}::{seat}");
            // The other seat is fine.
            let seats = [SCOUT, &seat];
            let mut answers = Vec::new();
            for refused in [
                w.create(who, &seats, json!({})).await.err(),
                w.keyed(who, &seats, json!({})).await.err(),
            ] {
                let refused = refused.ok_or("the room was made")?;
                let text = refused.to_string().replace(committee, "it");
                answers.push((refused.status(), text));
            }
            assert_eq!(answers[0], answers[1], "with and without a key");
            Ok(answers.remove(0))
        };
        // Alone, bob would be invited at once, and the invite would open it.
        for seat in ["chair", "senator::scout", "senator::bob"] {
            let absent = both("bob", "nowhere", seat).await?;
            assert_eq!(absent.0, 400);
            assert!(
                absent.1.ends_with("unknown seat committee it"),
                "{absent:?}"
            );
            assert_eq!(both("bob", "payroll", seat).await?, absent);
            // A member of the private one is told why, and only there.
            assert_eq!(both("alice", "nowhere", seat).await?, absent);
            let private = both("alice", "payroll", seat).await?;
            assert_eq!(private.0, 403);
            assert!(private.1.contains("cannot participate"), "{private:?}");
        }
        assert_eq!(w.rooms().await, 0);
        assert_eq!(w.events("nowhere").await, []);
        assert_eq!(w.events("payroll").await.len(), payroll);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_seat_on_an_archived_committee_or_on_none_is_taken() {
    on_both(async |w: World| {
        let change = SetCommitteeArchive {
            archived: true,
            id: EventId::new(),
        };
        let change = SetArchive(at("third"), change);
        Box::pin(invoke(&w.h().requests, &w.who("alice"), None, change)).await?;
        let seats = ["third::senator::scout", "senator::scout"];
        w.create("bob", &seats, json!({})).await?;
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

// ---- Rooms that already exist -----------------------------------------------

/// A link, an origin and a seat that were fine when the room was convened.
#[tokio::test]
async fn an_adjournment_writes_nothing_to_a_committee_that_became_private() {
    on_both(async |w: World| {
        for committee in ["other", "third"] {
            w.say("alice", note(committee, "alice", "a thread")).await?;
        }
        let seats = [SCOUT, "third::senator::bob"];
        let mut more = links("other");
        more["origin"] = json!("other");
        let id = w.room("bob", &seats, more).await?;
        let before = w.written_to("third").await.len();
        w.hide("other", true).await?;
        w.hide("third", true).await?;

        let end = json!({"record_decision": true});
        let done = w.adjourn("bob", &id, end).await?;
        assert_eq!(done["state"], "adjourned");
        assert_eq!(done["decision_record"], Value::Null);
        let missing = |committee: &str| {
            (
                committee.to_owned(),
                format!("unknown committee {committee}"),
            )
        };
        let mut refused = unrecorded(&done);
        refused.sort();
        let all = [missing("other"), missing("other"), missing("third")];
        assert_eq!(refused, all);
        // The committees that may take the report have it.
        let has_report = |events: Vec<Event>| {
            let mut events = events.into_iter();
            events.any(|e| e.meta.contains_key(meta::CONFERENCE_REPORT))
        };
        assert!(has_report(w.events(id.as_str()).await));
        assert!(has_report(w.written_to("open").await));

        // Asking again changes nothing while they are private.
        w.adjourn("bob", &id, json!({})).await?;
        assert_eq!(w.written_to("other").await.len(), 0);
        assert_eq!(w.written_to("third").await.len(), before);

        // Once they are public it writes each record.
        w.hide("other", false).await?;
        w.hide("third", false).await?;
        let done = w.adjourn("bob", &id, json!({})).await?;
        assert_eq!(unrecorded(&done), []);
        // The decision, its memory point and the report in the thread.
        assert_eq!(w.written_to("other").await.len(), 3);
        assert_eq!(w.written_to("third").await.len(), before + 1);
        Ok(())
    })
    .await;
}

/// Earlier versions took any link and, without a key, any origin.
#[tokio::test]
async fn a_room_from_an_earlier_version_adjourns_without_its_forbidden_records() {
    on_both(async |w: World| {
        let payroll = w.events("payroll").await.len();
        let mut reasons = Vec::new();
        for committee in ["payroll", "nowhere"] {
            let id = w.room("bob", &[SCOUT], json!({})).await?;
            let mut old = links(committee);
            old["origin"] = json!(committee);
            w.stored_as(&id, old).await?;
            let end = json!({"record_decision": true});
            let done = w.adjourn("bob", &id, end).await?;
            assert_eq!(done["state"], "adjourned");
            let refused = unrecorded(&done);
            assert_eq!(refused.len(), 2, "{refused:?}");
            let reason = |(_, why): (String, String)| why.replace(committee, "it");
            reasons.push(refused.into_iter().map(reason).collect::<Vec<_>>());
        }
        assert_eq!(reasons[0], reasons[1]);

        // Another room is not a committee.
        let room = w.room("alice", &["open::senator::aide"], json!({})).await?;
        let before = w.events(room.as_str()).await.len();
        let id = w.room("bob", &[SCOUT], json!({})).await?;
        w.stored_as(&id, links(room.as_str())).await?;
        let done = w.adjourn("bob", &id, json!({})).await?;
        assert_eq!(unrecorded(&done).len(), 1);
        assert_eq!(w.events(room.as_str()).await.len(), before);

        // Carol's room, from before her scope was looked at.
        let seat = "open::senator::clerk";
        let id = w.room("carol", &[seat], json!({})).await?;
        let mut old = links("other");
        old["origin"] = json!("other");
        w.stored_as(&id, old).await?;
        let end = json!({"record_decision": true});
        let done = w.adjourn("carol", &id, end).await?;
        assert_eq!(done["state"], "adjourned");
        assert_eq!(unrecorded(&done).len(), 2);

        assert_eq!(w.events("payroll").await.len(), payroll);
        assert_eq!(w.written_to("other").await.len(), 0);
        assert_eq!(w.events("nowhere").await.len(), 0);
        Ok(())
    })
    .await;
}

/// Earlier versions took a seat on a committee that does not exist. Its room
/// goes on as before: an invite to somebody who is there opens the committee.
#[tokio::test]
async fn a_room_from_an_earlier_version_keeps_its_seat_on_an_absent_committee() {
    on_both(async |w: World| {
        for (who, seat, invite, taken) in [
            ("alice", "chair", "awaiting_presence", 0),
            ("bob", "senator::bob", "written", 1),
        ] {
            let first = w
                .keyed(who, &[SCOUT, &format!("third::{seat}")], json!({}))
                .await?;
            let id: ConferenceId = serde_json::from_value(first["summary"]["id"].clone())?;
            let old = w.record(&id).await.to_string().replace("third", "nowhere");
            let mut old: Value = serde_json::from_str(&old)?;
            old["invited_indices"] = json!([]);
            old["seats"][1]["status"] = json!({"state": "absent"});
            w.stored_as(&id, old).await?;

            let seat = format!("nowhere::{seat}");
            let again = w.keyed(who, &[SCOUT, &seat], json!({})).await?;
            assert_eq!(again["outcome"], "replayed");
            assert_eq!(again["summary"]["id"], json!(id));
            assert_eq!(again["delivery"][1]["invite"], invite);
            assert_eq!(w.events("nowhere").await.len(), taken);

            if taken > 0 {
                let attend = json!({"action": "attend", "target": seat});
                w.rsvp(who, &id, attend).await?;
            }
            let done = w.adjourn(who, &id, json!({})).await?;
            assert_eq!(done["state"], "adjourned");
            assert_eq!(unrecorded(&done), []);
            // The report goes to a committee that exists by now.
            assert_eq!(w.events("nowhere").await.len(), 2 * taken);
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_server_that_finishes_a_closing_writes_nothing_to_a_private_committee() {
    on_both(async |mut w: World| {
        let payroll = w.events("payroll").await.len();

        // Every seat approved, and the room was not adjourned yet.
        let approved = w.room("bob", &[SCOUT], links("open")).await?;
        let attend = json!({"action": "attend", "participant": "senator::scout"});
        w.rsvp("bob", &approved, attend).await?;
        let mut seats = w.record(&approved).await["seats"].clone();
        seats[0]["signoffs"] = json!([{
            "stance": "approve", "by": "senator::scout", "updated_at": chrono::Utc::now()
        }]);
        let old = json!({"origin": "payroll", "seats": seats});
        w.stored_as(&approved, old).await?;

        // Adjourned, with the report for the linked thread still owed.
        let owing = w.room("bob", &[SCOUT], json!({})).await?;
        w.adjourn("bob", &owing, json!({})).await?;
        let report = NewEvent::new(at("payroll"), Kind::Note, Address::Speaker, "PLANTED")
            .in_thread(Seq(1))
            .with_meta(meta::CONFERENCE_ID, json!(owing))
            .with_meta(meta::CONFERENCE_REPORT, json!({}));
        let old = json!({"publications": [report]});
        w.stored_as(&owing, old).await?;

        w.restart().await?;
        for (id, refused) in [(&approved, 1), (&owing, 1)] {
            let record = w.record(id).await;
            assert_eq!(record["state"], "adjourned");
            assert_eq!(record.get("publications"), None, "still owed");
            assert_eq!(record["refused"].as_array().unwrap().len(), refused);
        }
        assert_eq!(w.events("payroll").await.len(), payroll);
        // The approved room's report in the thread it may write to.
        let open = w.written_to("open").await;
        assert!(open.iter().any(|e| e.thread == Some(Seq(1))));
        Ok(())
    })
    .await;
}

/// A record that was written while the committee was public is not reported
/// as missing because its answer was lost.
#[tokio::test]
async fn a_record_written_before_its_committee_became_private_counts_as_written() {
    on_both(async |mut w: World| {
        let id = w.room("bob", &[SCOUT], links("other")).await?;
        w.adjourn("bob", &id, json!({})).await?;
        let stored = w.written_to("other").await.remove(0);
        let mut owed = NewEvent::new(at("other"), Kind::Note, Address::Speaker, &*stored.body)
            .with_id(stored.id.clone())
            .in_thread(Seq(1));
        owed.meta = stored.meta.clone();
        w.stored_as(&id, json!({"publications": [owed]})).await?;
        w.hide("other", true).await?;
        w.restart().await?;
        let record = w.record(&id).await;
        assert_eq!(record.get("publications"), None);
        assert_eq!(record.get("refused"), None);
        assert_eq!(w.written_to("other").await.len(), 1);

        // A decision is written with its memory point. The point was not.
        let id = w.room("bob", &[SCOUT], json!({})).await?;
        w.adjourn("bob", &id, json!({})).await?;
        let mut decision = note("third", "bob", "agreed")
            .with_meta(meta::CONFERENCE_ID, json!(id))
            .with_meta(meta::CONFERENCE_DECISION, json!({}));
        decision.kind = Kind::Decision;
        w.hide("third", true).await?;
        w.log.append(decision.clone()).await?;
        w.stored_as(&id, json!({"publications": [decision]}))
            .await?;
        w.restart().await?;
        let record = w.record(&id).await;
        assert_eq!(record["refused"].as_array().unwrap().len(), 1);
        assert_eq!(w.written_to("third").await.len(), 1, "no memory point");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_open_room_sends_no_reminder_to_a_committee_it_may_not_reach() {
    on_both(async |w: World| {
        let id = w
            .room("bob", &["other::senator::aide"], json!({"sla_secs": 0}))
            .await?;
        let remind = async || {
            let from = body(json!({"from": "senator::bob"}));
            let done = conference::escalate(w.ctx(), w.who("bob"), Ok(id.to_string()), from);
            Box::pin(done).await
        };
        let before = w.written_to("other").await.len();
        w.hide("other", true).await?;
        assert_eq!(remind().await.unwrap_err().status(), 400);
        assert_eq!(w.written_to("other").await.len(), before);
        w.hide("other", false).await?;
        remind().await?;
        assert_eq!(w.written_to("other").await.len(), before + 1);
        Ok(())
    })
    .await;
}

/// Making one committee private does not take the reminders from the others.
#[tokio::test]
async fn a_reminder_that_cannot_be_sent_does_not_hold_up_the_others() {
    on_both(async |w: World| {
        // The seat out of reach comes first, so nothing is sent before it.
        let seats = ["other::senator::aide", "third::senator::aide"];
        let id = w.room("bob", &seats, json!({"sla_secs": 0})).await?;
        let mut sent = Vec::new();
        for committee in ["other", "third"] {
            sent.push(w.written_to(committee).await.len());
        }
        w.hide("other", true).await?;
        // A reminder is stored once, however often it is asked for.
        for _ in 0..2 {
            let from = body(json!({"from": "senator::bob"}));
            let done = conference::escalate(w.ctx(), w.who("bob"), Ok(id.to_string()), from);
            Box::pin(done).await?;
            assert_eq!(w.written_to("other").await.len(), sent[0]);
            assert_eq!(w.written_to("third").await.len(), sent[1] + 1);
        }
        Ok(())
    })
    .await;
}

/// The convener chose the committees and the participants.
#[tokio::test]
async fn the_conveners_committees_and_not_a_participants_bound_the_room() {
    on_both(async |w: World| {
        let seat = "open::senator::clerk";
        let id = w.room("alice", &[seat], links("other")).await?;
        let attend = json!({"action": "attend", "participant": "senator::clerk"});
        w.rsvp("carol", &id, attend).await?;
        let done = w.adjourn("carol", &id, json!({})).await?;
        assert_eq!(unrecorded(&done), []);
        assert_eq!(w.written_to("other").await.len(), 1);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_delegation_tells_the_room_nothing_of_a_private_committee() {
    on_both(async |w: World| {
        let seats = [SCOUT, "other::senator::bob"];
        let id = w.room("bob", &seats, json!({})).await?;
        let delegate = json!({
            "action": "delegate", "target": seats[1], "senator": "senator::scout"
        });
        w.rsvp("bob", &id, delegate.clone()).await?;
        w.hide("other", true).await?;
        w.rsvp("bob", &id, delegate).await?;
        let said = w.events(id.as_str()).await;
        let said = said.iter().filter(|e| e.body.contains("delegated seat"));
        let told: Vec<_> = said.map(|e| e.body.contains("open questions")).collect();
        assert_eq!(told, [true, false]);

        // Nor does it tell carol, who takes a seat for `third`, about it.
        let seats = ["third::senator::carol"];
        let id = w.room("alice", &seats, json!({})).await?;
        let delegate = json!({"action": "delegate", "senator": "senator::clerk"});
        w.rsvp("carol", &id, delegate).await?;
        let said = w.events(id.as_str()).await;
        assert!(said.iter().any(|e| e.body.contains("delegated seat")));
        assert!(!said.iter().any(|e| e.body.contains("open questions")));
        Ok(())
    })
    .await;
}

/// A seat outside the convener's committees, in a room of an earlier version.
#[tokio::test]
async fn an_open_room_invites_nobody_outside_its_conveners_committees() {
    on_both(async |w: World| {
        let id = w
            .create("carol", &["open::senator::clerk"], json!({}))
            .await?;
        let mut seats = w.record(&id).await["seats"].clone();
        let late = json!({"target": "other::senator::bob", "committee": "other",
            "status": {"state": "absent"}});
        seats.as_array_mut().unwrap().push(late);
        w.stored_as(&id, json!({"seats": seats})).await?;
        let sent = conference::settle_invites(w.ctx(), w.who("carol"), id.clone());
        let sent = serde_json::to_value(Box::pin(sent).await?)?;
        assert_eq!(sent[1]["invite"], "not_sent");
        assert_eq!(w.written_to("other").await.len(), 0);
        Ok(())
    })
    .await;
}

// ---- Routed messages --------------------------------------------------------

#[tokio::test]
async fn an_intended_seat_does_not_take_a_person_out_of_their_committees() {
    on_both(async |w: World| {
        let direct = w.say("carol", note("other", "carol", "direct")).await;
        assert_eq!(direct.unwrap_err().status(), 403);
        let routed = |from: &str, to: &str, kind: Kind| {
            let mut event = note("open", from, "ROUTED");
            event.kind = kind;
            event.with_meta(meta::INTENDED, json!(to))
        };
        let before = w.events("other").await.len();
        for kind in [Kind::Note, Kind::Decision] {
            let refused = w.say("carol", routed("carol", "other::chair", kind)).await;
            assert_eq!(refused.unwrap_err().status(), 403);
        }
        assert_eq!(w.events("other").await.len(), before);
        // A private committee is one that does not exist.
        let mut refused = Vec::new();
        for committee in ["payroll", "nowhere"] {
            let hidden = routed("carol", &format!("{committee}::chair"), Kind::Note);
            let hidden = w.say("carol", hidden).await.unwrap_err();
            refused.push((hidden.code(), hidden.to_string().replace(committee, "it")));
        }
        assert_eq!(refused[0], refused[1]);

        let here = routed("carol", "open::chair", Kind::Note);
        assert_eq!(w.say("carol", here).await?.committee, at("open"));
        let there = routed("bob", "other::chair", Kind::Note);
        assert_eq!(w.say("bob", there).await?.committee, at("other"));
        Ok(())
    })
    .await;
}

// ---- New committees ---------------------------------------------------------

#[tokio::test]
async fn a_limited_person_opens_no_committee_outside_their_limit() {
    on_both(async |w: World| {
        let mut refused = Vec::new();
        // One that exists, and one that would begin with this event.
        for committee in ["other", "nowhere"] {
            for from in ["carol", "clerk"] {
                let text = w.say("carol", note(committee, from, "PLANTED")).await;
                let text = text.err().ok_or("the event was taken")?;
                assert_eq!(text.status(), 403);
                refused.push(text.to_string().replace(committee, "it"));
            }
        }
        assert!(
            refused.iter().all(|text| text == &refused[0]),
            "{refused:?}"
        );
        let hidden = w.hide_as("carol", "nowhere", true).await;
        let hidden = hidden.err().ok_or("a private committee was opened")?;
        assert_eq!(hidden.status(), 403);
        assert_eq!(hidden.to_string().replace("nowhere", "it"), refused[0]);
        assert_eq!(w.events("nowhere").await, []);

        // Everybody else still opens one by writing to it.
        for (who, from, committee) in [
            ("bob", "bob", "bobs"),
            ("bob", "scout", "scouts"),
            ("robot", "robot", "robots"),
        ] {
            let opened = w.say(who, note(committee, from, "first")).await?;
            assert_eq!(opened.seq, Seq(1));
        }
        w.hide_as("bob", "hideout", true).await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_limited_service_opens_no_committee_outside_its_limit() {
    on_both(async |w: World| {
        let mut refused = Vec::new();
        // One that exists, and one that would begin with this event.
        for committee in ["other", "nowhere"] {
            for from in ["porter", "runner"] {
                let plain = note(committee, from, "PLANTED");
                let meant = plain.clone().with_meta(
                    meta::INTENDED,
                    json!(format!("{committee}::senator::alice")),
                );
                for event in [plain, meant] {
                    let text = w.say("porter", event.with_id(EventId::new())).await;
                    let text = text.err().ok_or("the event was taken")?;
                    assert_eq!(text.status(), 403);
                    refused.push(text.to_string().replace(committee, "it"));
                }
            }
        }
        // The words a person gets.
        let person = w.say("carol", note("nowhere", "carol", "PLANTED")).await;
        let person = person.err().ok_or("the event was taken")?.to_string();
        refused.push(person.replace("nowhere", "it").replace("carol", "porter"));
        assert!(
            refused.iter().all(|text| text == &refused[0]),
            "{refused:?}"
        );

        // Named from inside its limit, that committee is not begun either.
        let named = note("open", "porter", "PLANTED")
            .with_meta(meta::INTENDED, json!("nowhere::senator::alice"));
        if let Ok(stored) = w.say("porter", named).await {
            assert_eq!(stored.committee, at("open"));
        }
        let hidden = w.hide_as("porter", "nowhere", true).await;
        assert_eq!(hidden.unwrap_err().status(), 403);
        assert_eq!(w.events("nowhere").await, []);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_limited_service_opens_a_committee_within_its_limit() {
    let log = sins::storage::connect("memory:").await.unwrap();
    let w = World {
        host: Some(launch(log.clone()).await.unwrap()),
        log,
        _dir: tempfile::tempdir().unwrap(),
    };
    let first = w.say("porter", note("open", "porter", "first")).await;
    assert_eq!(first.unwrap().seq, Seq(1));
}

#[tokio::test]
async fn a_limited_person_opens_a_committee_within_their_limit() {
    let log = sins::storage::connect("memory:").await.unwrap();
    let w = World {
        host: Some(launch(log.clone()).await.unwrap()),
        log,
        _dir: tempfile::tempdir().unwrap(),
    };
    let first = w.say("carol", note("open", "carol", "first")).await;
    assert_eq!(first.unwrap().seq, Seq(1));
}

// ---- Posts to a room --------------------------------------------------------

#[tokio::test]
async fn a_room_refuses_the_claims_that_an_append_refuses() {
    on_both(async |w: World| {
        let id = w.room("bob", &[SCOUT], json!({})).await?;
        let attend = json!({"action": "attend", "participant": "senator::scout"});
        w.rsvp("bob", &id, attend).await?;
        let post = async |kind: &str, meta: &Value| {
            let post = json!({"from": "senator::scout", "body": "hello", "kind": kind,
                "to": ["senator::aide"], "meta": meta});
            let done =
                conference::post_event(w.ctx(), w.who("bob"), Ok(id.to_string()), body(post));
            Box::pin(done).await
        };
        let before = w.events(id.as_str()).await.len();
        let stamp = json!({"mode": {"kind": "direct"}, "authorized_by": "alice"});
        for (kind, meta) in [
            ("decision", json!({})),
            ("chat", json!({})),
            ("binding", json!({})),
            ("presence", json!({})),
            ("request", json!({"execution_auth": stamp})),
            ("note", json!({"acted_by": "alice"})),
            ("note", json!({"verified_origin": {"kind": "human"}})),
            ("note", json!({"trigger": "payday"})),
            ("note", json!({"action_dispatch": {"v": 1}})),
            ("note", json!({"order_run": {"v": 1}})),
            ("note", json!({"delegation": {}})),
            ("note", json!({"service_result": {}})),
            ("note", json!({"committee_visibility": {}})),
            ("note", json!({"brief_top": ["x"]})),
            ("note", json!({"triage": "fyi"})),
            ("note", json!({"memory": {"op": "point", "refs": [1]}})),
            ("note", json!({"conference_report": {}})),
            (
                "note",
                json!({"conference_push_targets": ["senator::aide"]}),
            ),
            ("note", json!({"companion": true})),
            ("checkpoint", json!({})),
        ] {
            let refused = post(kind, &meta).await;
            let status = refused.err().map(|error| error.status());
            // The ordinary way in answers the same.
            let mut plain = note("open", "scout", "hello");
            plain.kind = serde_json::from_value(json!(kind))?;
            plain.to = vec!["senator::aide".parse()?];
            plain.meta = meta.as_object().unwrap().clone();
            let refused = w.say("bob", plain).await;
            let refused = refused.err().map(|error| error.status());
            assert!(refused.is_some(), "the append was taken: {kind} {meta}");
            assert_eq!(status, refused, "{kind} {meta}");
        }
        assert_eq!(w.events(id.as_str()).await.len(), before);

        // What people and agents say to each other goes in, with their own keys.
        for kind in ["note", "question", "answer", "request"] {
            let posted = post(kind, &json!({"my_key": 1})).await?;
            assert_eq!(posted.event.meta["my_key"], 1);
            assert_eq!(posted.event.meta[meta::CONFERENCE_ID], json!(id));
        }
        // A person decides in a room as on a committee.
        let post = json!({"from": "senator::bob", "body": "agreed", "kind": "decision"});
        let done = conference::post_event(w.ctx(), w.who("bob"), Ok(id.to_string()), body(post));
        Box::pin(done).await?;
        Ok(())
    })
    .await;
}

/// A service writes requests through its Speaker policy only.
#[tokio::test]
async fn a_service_makes_no_request_in_a_room() {
    on_both(async |w: World| {
        let id = w.room("bob", &["open::senator::robot"], json!({})).await?;
        let attend = json!({"action": "attend", "participant": "senator::robot"});
        w.rsvp("robot", &id, attend).await?;
        let post = async |kind: &str| {
            let post = json!({"from": "senator::robot", "body": "run it", "kind": kind,
                "to": ["senator::aide"]});
            let done =
                conference::post_event(w.ctx(), w.who("robot"), Ok(id.to_string()), body(post));
            Box::pin(done).await
        };
        let mut plain = note("open", "robot", "run it").to("senator::aide".parse()?);
        plain.kind = Kind::Request;
        let append = w.say("robot", plain).await.unwrap_err();
        assert_eq!(append.status(), 403);
        let before = w.events(id.as_str()).await.len();
        let refused = post("request").await.err().ok_or("the request was taken")?;
        assert_eq!(refused.to_string(), append.to_string());
        assert_eq!(w.events(id.as_str()).await.len(), before);
        post("note").await?;
        Ok(())
    })
    .await;
}

/// A refused post does not say whether the room exists.
#[tokio::test]
async fn a_refused_claim_says_nothing_about_the_room() {
    on_both(async |w: World| {
        let made = w
            .keyed("alice", &["open::senator::aide"], json!({}))
            .await?;
        let made = made["summary"]["id"].as_str().unwrap().to_owned();
        for meta in [json!({}), json!({"order_run": {"v": 1}})] {
            let mut answers = Vec::new();
            for id in [made.as_str(), "conf-absent"] {
                let post = json!({"from": "senator::bob", "body": "hi", "meta": meta});
                let done = conference::post_event(w.ctx(), w.who("bob"), Ok(id.into()), body(post));
                let refused = Box::pin(done).await.unwrap_err();
                let text = refused.to_string().replace(id, "it");
                answers.push((refused.status(), text));
            }
            assert_eq!(answers[0], answers[1]);
        }
        Ok(())
    })
    .await;
}

/// A seat may not name another room, as a link may not.
#[tokio::test]
async fn a_room_does_not_write_into_another_room_by_a_seat() {
    on_both(async |w: World| {
        let room = w.room("alice", &["open::senator::aide"], json!({})).await?;
        let post = json!({"from": "senator::alice", "body": "why?", "kind": "question"});
        let done =
            conference::post_event(w.ctx(), w.who("alice"), Ok(room.to_string()), body(post));
        Box::pin(done).await?;
        w.adjourn("alice", &room, json!({})).await?;
        let before = w.events(room.as_str()).await.len();
        let made = w
            .create("bob", &[&format!("{room}::senator::alice")], json!({}))
            .await;
        let written = w.events(room.as_str()).await.len() - before;
        assert_eq!((made.err().map(|e| e.status()), written), (Some(400), 0));

        // A room that an earlier version stored.
        let id = w.create("bob", &[SCOUT], json!({})).await?;
        let seats: Vec<_> = ["alice", "bob"]
            .map(|who| {
                json!({"target": format!("{room}::senator::{who}"), "committee": room,
                "status": {"state": "absent"}})
            })
            .into();
        w.stored_as(&id, json!({"seats": seats})).await?;
        let delegate = json!({"action": "delegate", "senator": "senator::scout",
            "target": format!("{room}::senator::bob")});
        w.rsvp("bob", &id, delegate).await?;
        assert_eq!(w.events(room.as_str()).await.len(), before);
        let said = w.events(id.as_str()).await;
        assert!(!said.iter().any(|e| e.body.contains("open questions")));
        Ok(())
    })
    .await;
}

/// Bob may read `other`. Carol, who convened the room, may not.
#[tokio::test]
async fn a_delegation_tells_a_limited_convener_nothing_of_another_committee() {
    on_both(async |w: World| {
        let id = w
            .create("carol", &["open::senator::clerk"], json!({}))
            .await?;
        let seats = json!([{"target": "other::senator::bob", "committee": "other",
            "status": {"state": "pending"}}]);
        w.stored_as(&id, json!({"seats": seats})).await?;
        let delegate = json!({"action": "delegate", "senator": "senator::scout"});
        w.rsvp("bob", &id, delegate).await?;
        let said = w.events(id.as_str()).await;
        assert!(said.iter().any(|e| e.body.contains("delegated seat")));
        assert!(!said.iter().any(|e| e.body.contains("open questions")));
        Ok(())
    })
    .await;
}

/// Bob's agent held the seat when it chaired `other`. Alice's agent does now.
#[tokio::test]
async fn a_delegation_does_not_name_the_new_chair_of_a_private_committee() {
    on_both(async |w: World| {
        let chair = async |senator: &str| {
            let put = sins::engine::procedure::PutChair {
                committee: at("other"),
                senator: senator.parse().unwrap(),
                acted_by: None,
            };
            let who = w.who("alice");
            Box::pin(invoke(&w.h().requests, &who, None, put)).await
        };
        chair("scout").await?;
        let id = w.room("bob", &["other::chair"], json!({})).await?;
        let attend = json!({"action": "attend", "participant": "senator::scout"});
        w.rsvp("bob", &id, attend).await?;
        w.hide("other", true).await?;
        chair("aide").await?;
        let delegate = json!({"action": "delegate", "senator": "senator::scout"});
        let before = w.record(&id).await;
        let refused = w.rsvp("bob", &id, delegate).await.unwrap_err();
        assert_eq!(refused.status(), 403);
        assert!(!format!("{refused:?}").contains("aide"), "{refused:?}");
        let said = w.events(id.as_str()).await;
        assert!(!said.iter().any(|e| e.body.contains("aide")));
        assert_eq!(w.record(&id).await, before);
        Ok(())
    })
    .await;
}

/// An archived committee takes no reminder. The others still get theirs.
#[tokio::test]
async fn a_reminder_an_archived_committee_refuses_does_not_hold_up_the_others() {
    on_both(async |w: World| {
        let seats = ["other::senator::aide", "third::senator::aide"];
        let id = w.room("bob", &seats, json!({"sla_secs": 0})).await?;
        let sent = w.written_to("third").await.len();
        let archive = SetCommitteeArchive {
            archived: true,
            id: EventId::new(),
        };
        let archive = sins::engine::procedure::SetArchive(at("other"), archive);
        let who = w.who("alice");
        Box::pin(invoke(&w.h().requests, &who, None, archive)).await?;
        let from = body(json!({"from": "senator::bob"}));
        let done = conference::escalate(w.ctx(), w.who("bob"), Ok(id.to_string()), from);
        let done = Box::pin(done).await.map(|_| ()).map_err(|e| e.to_string());
        assert_eq!(
            (done, w.written_to("third").await.len()),
            (Ok(()), sent + 1)
        );
        Ok(())
    })
    .await;
}

/// What an append takes from a person only, an agent does not claim in a room.
#[tokio::test]
async fn an_agent_grants_nothing_in_a_room() {
    on_both(async |w: World| {
        let id = w.room("bob", &[SCOUT], json!({})).await?;
        let attend = json!({"action": "attend", "participant": "senator::scout"});
        w.rsvp("bob", &id, attend).await?;
        let mut taken = Vec::new();
        for key in [
            "seat_grant",
            "seat_grant_revoke",
            "batch_plan",
            "batch_plan_revoke",
            "batch_dispatch",
            "batch_receipt",
            "trigger",
            "thread_operation",
            "action_receipt",
        ] {
            let mut plain = note("open", "scout", "hello");
            plain.meta.insert(key.into(), json!({}));
            // On a committee the last two mean something: these are malformed.
            let status = match key {
                "thread_operation" | "action_receipt" => 400,
                _ => 403,
            };
            assert_eq!(
                w.say("bob", plain).await.unwrap_err().status(),
                status,
                "{key}"
            );
            let post = json!({"from": "senator::scout", "body": "hello", "meta": {key: {}}});
            let done =
                conference::post_event(w.ctx(), w.who("bob"), Ok(id.to_string()), body(post));
            match Box::pin(done).await {
                Err(refused) if refused.status() == 403 => {}
                other => taken.push((key, other.map(drop).map_err(|e| e.status()))),
            }
        }
        assert!(taken.is_empty(), "{taken:?}");
        Ok(())
    })
    .await;
}
