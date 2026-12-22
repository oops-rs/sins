//! Run each case with a new synthetic host. Count the actual registry and
//! events independently of list/get, which can filter rooms or mutate O.
mod probe;

use probe::{Action, Point, Probe};
use serde_json::{Value, json};
use sins::{
    Address, Event, Name, Principal, RosterConfig, SeatedAgent, Seq,
    conference::{ConferenceSummary, CreateConferenceRequest},
    engine::{
        ApiFailure, Server, ServerConfig,
        host::{
            self,
            ops::{Person, conference},
            procedure::invoke,
        },
        procedure::PutChair,
    },
    meta,
    storage::{EngineLease, LogStore},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

fn request() -> CreateConferenceRequest {
    serde_json::from_value(json!({
        "from":"senator::desk", "origin":"alpha", "topic":"Synthetic review",
        "seats":[{"target":"alpha::chair"},{"target":"beta::chair"}],
        "profile":"brief", "sla_secs":3600,
        "linked_threads":[{"committee":"alpha","root":1}]
    }))
    .unwrap()
}

struct App {
    host: host::Hosted<(), ()>,
    log: Arc<Probe>,
    lease: Option<EngineLease>,
}

impl App {
    async fn open(url: &str) -> Self {
        let (log, lease) = Probe::open(url).await.unwrap();
        Self::launch(log, lease).await
    }

    async fn launch(log: Arc<Probe>, lease: Option<EngineLease>) -> Self {
        let names = ["alice", "bob", "carol", "dana", "eve"].map(|s| Name::new(s).unwrap());
        let roster = RosterConfig {
            principals: names.iter().cloned().map(Principal::new).collect(),
            speaker: Some("senator::alice".parse().unwrap()),
            agents: vec![
                SeatedAgent::new("desk".parse().unwrap(), names[0].clone()),
                SeatedAgent::new("late".parse().unwrap(), names[2].clone()),
            ],
            ..Default::default()
        };
        let host = host::launch(
            Server::builder(ServerConfig::new(roster, vec![]), log.clone()),
            Some(names[0].clone()),
            names.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await
        .unwrap();
        Self { host, log, lease }
    }

    async fn setup(&self) {
        self.appoint("alpha", "bob").await;
        self.appoint("beta", "carol").await;
    }

    async fn stop(self) {
        self.host.runtime.shutdown().await.unwrap();
        if let Some(lease) = self.lease {
            lease.release().await;
        }
    }

    fn person(&self, name: &str) -> Person {
        self.host.managed[&Name::new(name).unwrap()]
            .identify(&self.host.requests)
            .unwrap()
    }

    async fn appoint(&self, committee: &str, name: &str) {
        let op = PutChair {
            committee: committee.parse().unwrap(),
            senator: name.parse().unwrap(),
            acted_by: None,
        };
        invoke(&self.host.requests, &self.person("alice"), None, op)
            .await
            .unwrap();
    }

    #[cfg(not(feature = "keyed"))]
    async fn plain(&self, body: CreateConferenceRequest) -> ConferenceSummary {
        self.call("alice", body).await.unwrap().summary
    }

    async fn list(&self, name: &str) -> Vec<ConferenceSummary> {
        conference::list(self.host.requests.clone(), self.person(name))
            .await
            .unwrap()
            .conferences
    }

    async fn records(&self) -> Vec<Value> {
        self.log
            .registry("conference:conf-")
            .await
            .unwrap()
            .into_iter()
            .map(|(_, v)| v)
            .collect()
    }

    async fn events(&self) -> Vec<Event> {
        let mut events = vec![];
        for c in self.log.committees().await.unwrap() {
            let page = self.log.read(&c, Seq::ZERO, 500).await.unwrap();
            assert!(page.len() < 500);
            events.extend(page);
        }
        events
    }

    // One triple per saved room, even when no opening event exists.
    async fn counts(&self, label: &str, expected: &[[usize; 3]]) {
        let mut rooms = BTreeMap::new();
        for record in self.records().await {
            let id = record["id"].as_str().unwrap().to_owned();
            assert!(rooms.insert(id, [0; 3]).is_none());
        }
        for event in self.events().await {
            let index = if let Some(invite) = event.meta.get(meta::CONFERENCE_INVITE) {
                assert_eq!(invite["conference_id"], event.meta[meta::CONFERENCE_ID]);
                assert_eq!(event.to.len(), 1);
                match invite["target"].as_str().unwrap() {
                    "alpha::chair" => {
                        assert_eq!(event.committee.as_str(), "alpha");
                        1
                    }
                    "beta::chair" | "beta::senator::late" => {
                        assert_eq!(event.committee.as_str(), "beta");
                        2
                    }
                    other => panic!("unexpected target {other}"),
                }
            } else if event
                .meta
                .get(meta::CONFERENCE_STATE)
                .is_some_and(|s| s == "convening")
            {
                assert_eq!(event.committee.as_str(), event.meta[meta::CONFERENCE_ID]);
                0
            } else {
                continue;
            };
            let id = event.meta[meta::CONFERENCE_ID].as_str().unwrap();
            rooms.get_mut(id).expect("orphan event")[index] += 1;
        }
        let mut actual: Vec<_> = rooms.into_values().collect();
        let mut expected = expected.to_vec();
        actual.sort();
        expected.sort();
        println!(
            "{label} rooms={} [opening,alpha,beta]={actual:?}",
            actual.len()
        );
        assert_eq!(actual, expected, "{label}");
    }
}

macro_rules! sample {
    ($name:ident, |$app:ident| $body:block) => {
        #[tokio::test]
        async fn $name() {
            let dir = tempfile::tempdir().unwrap();
            let sqlite = format!("sqlite:{}", dir.path().join("log.db").display());
            for url in ["memory:", &sqlite] {
                println!("{} {}", stringify!($name), url.split(':').next().unwrap());
                tokio::time::timeout(Duration::from_secs(20), Box::pin(async {
                    let $app = App::open(url).await;
                    $app.setup().await;
                    $body
                    $app.stop().await;
                })).await.expect("sample timed out");
            }
        }
    }
}

const FULL: [usize; 3] = [1, 1, 1];

#[cfg(not(feature = "keyed"))]
mod ablation;
#[cfg(feature = "keyed")]
mod keyed;

#[derive(Debug)]
struct Receipt {
    summary: ConferenceSummary,
    created: bool,
    #[cfg(feature = "keyed")]
    delivery: Vec<Value>,
}

impl Receipt {
    fn beta(&self, _status: &str) {
        #[cfg(feature = "keyed")]
        assert_eq!(self.delivery, [json!("written"), json!(_status)]);
    }
}

const KEYED: bool = cfg!(feature = "keyed");
const PARTIAL: [usize; 3] = [1, 1, 0];

impl App {
    // O is an explicit plain-create control, never a fallback on a keyed error.
    #[cfg(not(feature = "keyed"))]
    async fn call(&self, who: &str, body: CreateConferenceRequest) -> Result<Receipt, ApiFailure> {
        let summary = conference::create(
            self.host.requests.clone(),
            self.person(who),
            body.review.origin.clone(),
            Ok(body),
        )
        .await?;
        Ok(Receipt {
            summary,
            created: true,
        })
    }

    async fn create(&self) -> Receipt {
        self.call("alice", request()).await.unwrap()
    }

    async fn get(&self, who: &str, id: &str) -> Result<ConferenceSummary, ApiFailure> {
        conference::get(self.host.requests.clone(), self.person(who), Ok(id.into()))
            .await
            .map(|d| d.summary)
    }

    async fn interrupt(&self, point: Point, counts: [usize; 3]) -> String {
        self.log.arm(point, Action::LoseAck);
        let error = self.call("alice", request()).await.unwrap_err();
        assert!(error.status() >= 500, "{error:?}");
        self.counts("interrupted", &[counts]).await;
        let room = &self.records().await[0];
        if !KEYED {
            assert_eq!(room["invited_indices"], json!([0, 1]));
        }
        room["id"].as_str().unwrap().into()
    }

    async fn recover(&self, id: &str, before: [usize; 3]) {
        assert_eq!(self.list("alice").await.len(), 1);
        self.get("alice", id).await.unwrap();
        self.counts("after list + get", &[before]).await;
        let retry = self.create().await;
        assert_eq!(retry.created, !KEYED);
        assert_eq!(retry.summary.id.as_str() == id, KEYED);
        if KEYED {
            retry.beta("written");
            self.counts("recovered", &[FULL]).await;
        } else {
            self.counts("orphan + new", &[before, FULL]).await;
        }
    }
}

sample!(room_saved, |app| {
    let id = app.interrupt(Point::Room, [0; 3]).await;
    app.recover(&id, [0; 3]).await;
});
sample!(opened, |app| {
    let id = app.interrupt(Point::Opening, [1, 0, 0]).await;
    app.recover(&id, [1, 0, 0]).await;
});
sample!(first_invite, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    app.recover(&id, PARTIAL).await;
});
sample!(lost_reply, |app| {
    let lost = app.create().await;
    assert!(lost.created);
    lost.beta("written");
    let retry = app.create().await;
    assert_eq!(retry.created, !KEYED);
    retry.beta("written");
    assert_eq!(retry.summary.id == lost.summary.id, KEYED);
    if KEYED {
        assert_eq!(lost.summary, retry.summary);
    }
    app.counts("lost reply", &[FULL; if KEYED { 1 } else { 2 }])
        .await;
});
sample!(concurrent, |app| {
    // Hold the winner inside the first save. Poll every other call
    // against that in-flight create before releasing its reply.
    app.log.arm(Point::Room, Action::Pause);
    let mut calls: Vec<_> = (0..16).map(|_| Box::pin(app.create())).collect();
    let mut first = calls.pop().unwrap();
    tokio::select! {
        _=app.log.reached.notified()=>{},
        result=&mut first=>panic!("missed save {result:?}"),
    }
    for call in &mut calls {
        std::future::poll_fn(|cx| {
            assert!(call.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    app.log.resume.notify_one();
    let mut replies = vec![first.await];
    for call in calls {
        replies.push(call.await);
    }
    for reply in &replies {
        reply.beta("written");
    }
    let rooms = if KEYED { 1 } else { 16 };
    assert_eq!(replies.iter().filter(|r| r.created).count(), rooms);
    let ids: std::collections::BTreeSet<_> =
        replies.iter().map(|r| r.summary.id.as_str()).collect();
    assert_eq!(ids.len(), rooms);
    app.counts("concurrent", &vec![FULL; rooms]).await;
});
sample!(different_inputs, |app| {
    let first = app.create().await;
    let mut changes = std::array::from_fn::<_, 6, _>(|_| request());
    changes[0].topic = "different".into();
    changes[1].profile = None;
    changes[2].seats.reverse();
    changes[3].linked_threads.clear();
    changes[4].review.sla_secs = Some(3601);
    // Same absolute time, different original deadline input.
    changes[5].review.sla_secs = None;
    changes[5].review.deadline = first.summary.deadline;
    for changed in changes {
        let retry = app.call("alice", changed).await;
        if KEYED {
            redacted(retry.unwrap_err(), 409, first.summary.id.as_str());
        } else {
            assert_ne!(retry.unwrap().summary.id, first.summary.id);
        }
    }
    app.counts("different inputs", &[FULL; if KEYED { 1 } else { 7 }])
        .await;
});

sample!(normalized_inputs, |app| {
    let first = app.create().await;
    let mut same = request();
    same.seats.push(same.seats[0].clone());
    same.topic = format!("  {} ", same.topic);
    let retry = app.call("alice", same).await.unwrap();
    assert_eq!(retry.created, !KEYED);
    if KEYED {
        assert_eq!(retry.summary, first.summary);
    }
    app.counts("normalized", &[FULL; if KEYED { 1 } else { 2 }])
        .await;
});

fn redacted(error: ApiFailure, status: u16, id: &str) {
    assert_eq!(error.status(), status, "{error:?}");
    assert!(!format!("{error:?}").contains(id));
    assert!(!format!("{error:?}").contains(&request().topic));
}

sample!(unauthorized, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    let before = app.log.writes();
    for topic in ["Synthetic review", "different"] {
        let mut body = request();
        body.topic = topic.into();
        redacted(app.call("eve", body).await.unwrap_err(), 403, &id);
    }
    assert_eq!(app.log.writes(), before);
    app.counts("unauthorized", &[PARTIAL]).await;
});

sample!(private_committee, |app| {
    app.make_private("beta").await;
    assert_eq!(
        app.call("alice", request()).await.unwrap_err().status(),
        403
    );
    app.counts("private seat", &[]).await;
    let mut body = request();
    body.seats.pop();
    body.review.origin = Some("beta".parse().unwrap());
    assert_eq!(app.call("alice", body).await.unwrap_err().status(), 403);
    app.counts("private origin", &[]).await;
});

impl App {
    async fn make_private(&self, committee: &str) {
        let ctx = &self.host.requests;
        host::ops::committee_seat::put_visibility(
            ctx.clone(),
            self.host.local.as_ref().unwrap().identify(ctx).unwrap(),
            None,
            Ok(committee.into()),
            Ok(sins::api::SetCommitteeVisibility {
                private: true,
                members: None,
                id: sins::EventId::new(),
            }),
        )
        .await
        .unwrap();
    }
}

sample!(private_origin_retry, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    app.make_private("alpha").await;
    let before = app.log.writes();
    redacted(app.call("alice", request()).await.unwrap_err(), 403, &id);
    assert_eq!(app.log.writes(), before);
    app.counts("private origin retry", &[PARTIAL]).await;
});

sample!(private_retry, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    app.make_private("beta").await;
    let result = app.call("alice", request()).await;
    if KEYED {
        let replay = result.unwrap();
        assert!(!replay.created);
        assert_eq!(replay.summary.id.as_str(), id);
        replay.beta("not_sent");
    } else {
        redacted(result.unwrap_err(), 403, &id);
    }
    app.counts("private on retry", &[PARTIAL]).await;
});

sample!(private_during_delivery, |app| {
    app.log.arm(Point::Invite, Action::Pause);
    let change = async {
        app.log.reached.notified().await;
        app.make_private("beta").await;
        app.log.resume.notify_one();
    };
    let (result, _) = tokio::join!(app.call("alice", request()), change);
    let receipt = result.unwrap();
    assert!(receipt.created);
    receipt.beta("not_sent");
    app.counts(
        "private during delivery",
        &[if KEYED { PARTIAL } else { FULL }],
    )
    .await;
});

sample!(chair_change, |app| {
    app.log.arm(Point::Invite, Action::Pause);
    let change = async {
        app.log.reached.notified().await;
        app.appoint("beta", "dana").await;
        app.log.resume.notify_one();
    };
    let (receipt, _) = tokio::join!(app.create(), change);
    assert!(receipt.created);
    receipt.beta("written");
    let beta: Vec<_> = app
        .events()
        .await
        .into_iter()
        .filter(|e| e.committee.as_str() == "beta" && e.meta.contains_key(meta::CONFERENCE_INVITE))
        .collect();
    let recipient: Address = if KEYED {
        "senator::dana"
    } else {
        "senator::carol"
    }
    .parse()
    .unwrap();
    assert_eq!(beta[0].to, [recipient]);
    app.counts("chair change", &[FULL]).await;
});

// Once Beta's own writer is in append, a public chair change must
// serialize behind that writer. Check the durable order independently.
sample!(chair_change_at_append, |app| {
    app.log.arm(Point::BeforeBetaAppend, Action::Pause);
    let change = async {
        app.log.reached.notified().await;
        let mut change = Box::pin(app.appoint("beta", "dana"));
        std::future::poll_fn(|cx| {
            assert!(change.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        app.log.resume.notify_one();
        change.await;
    };
    let (first, _) = tokio::join!(app.create(), change);
    if KEYED {
        let retry = app.create().await;
        assert!(!retry.created);
        assert_eq!(retry.summary.id, first.summary.id);
    }
    let events = app.events().await;
    let mut beta = events.iter().filter(|e| e.committee.as_str() == "beta");
    let invite = beta
        .find(|e| e.meta.contains_key(meta::CONFERENCE_INVITE))
        .unwrap();
    assert_eq!(invite.to, ["senator::carol".parse::<Address>().unwrap()]);
    assert!(beta.any(|e| e.meta.contains_key(meta::CHAIR) && e.seq > invite.seq));
    app.counts("chair changed after writer admission", &[FULL])
        .await;
});

sample!(adjourned, |app| {
    let id = app.interrupt(Point::Invite, PARTIAL).await;
    conference::adjourn(
        app.host.requests.clone(),
        app.person("alice"),
        Ok(id.clone()),
        Ok(serde_json::from_value(json!({"summary":"closed"})).unwrap()),
    )
    .await
    .unwrap();
    let closed = app.get("alice", &id).await.unwrap();
    assert_eq!(closed.state, sins::conference::ConferenceState::Adjourned);
    let writes = app.log.writes();
    let retry = app.create().await;
    assert_eq!(retry.created, !KEYED);
    if KEYED {
        assert_eq!(app.log.writes(), writes);
        retry.beta("not_sent");
        assert_eq!(retry.summary, closed);
        app.counts("still closed", &[PARTIAL]).await;
    } else {
        assert_ne!(retry.summary.id, closed.id);
        app.counts("closed + new", &[PARTIAL, FULL]).await;
    }
});

fn offline() -> CreateConferenceRequest {
    let mut body = request();
    body.seats[1].target = "beta::senator::late".parse().unwrap();
    body
}

impl App {
    async fn connect_late(&self) -> sins::engine::Subscription {
        let q = sins::api::StreamQuery {
            senator: Some("late".parse().unwrap()),
            after: Seq::ZERO,
        };
        invoke(
            &self.host.requests,
            &self.person("carol"),
            None,
            sins::engine::procedure::Subscribe("beta".parse().unwrap(), q, false),
        )
        .await
        .unwrap()
    }

    async fn read_only(&self, who: &str, list: bool) {
        let room = self.call("alice", offline()).await.unwrap();
        let _online = self.connect_late().await;
        self.counts("online before read", &[PARTIAL]).await;
        let writes = self.log.writes();
        if list {
            assert_eq!(self.list(who).await.len(), usize::from(who == "alice"));
        } else {
            let result = self.get(who, room.summary.id.as_str()).await;
            if who == "alice" {
                result.unwrap();
            } else {
                // A keyed room looks missing to a person with no part in it.
                let hidden = if KEYED { 404 } else { 403 };
                assert_eq!(result.unwrap_err().status(), hidden);
            }
        }
        assert_eq!(self.log.writes() == writes, KEYED);
        self.counts("after read", &[if KEYED { PARTIAL } else { FULL }])
            .await;
    }
}

sample!(denied_get, |app| {
    app.read_only("eve", false).await;
});
sample!(filtered_list, |app| {
    app.read_only("eve", true).await;
});
sample!(participant_get, |app| {
    app.read_only("alice", false).await;
});
sample!(participant_list, |app| {
    app.read_only("alice", true).await;
});

sample!(offline_online, |app| {
    let room = app.call("alice", offline()).await.unwrap();
    room.beta("awaiting_presence");
    app.counts("offline", &[PARTIAL]).await;
    let _online = app.connect_late().await;
    let retry = app.call("alice", offline()).await.unwrap();
    retry.beta("written");
    assert_eq!(retry.summary.id == room.summary.id, KEYED);
    if KEYED {
        app.counts("online retry", &[FULL]).await;
    } else {
        app.counts("online retry", &[PARTIAL, FULL]).await;
    }
});

// Re-exec only this test in a fresh temporary directory. Exit in the
// store, after SQLite commits, without giving the engine a shutdown path.
#[tokio::test]
async fn restart() {
    let cases = [
        ("room", Point::Room, [0; 3]),
        ("opening", Point::Opening, [1, 0, 0]),
        ("invite", Point::Invite, PARTIAL),
    ];
    if let Ok(stage) = std::env::var("S975_CRASH_CHILD") {
        let point = cases.iter().find(|c| c.0 == stage).unwrap().1;
        std::fs::File::create_new("synthetic.db").unwrap();
        let app = App::open("sqlite:synthetic.db").await;
        app.setup().await;
        app.log.arm(point, Action::Exit);
        app.create().await;
        panic!("did not reach {point:?}");
    }
    for (stage, _, before) in cases {
        let dir = tempfile::tempdir().unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "restart"])
            .current_dir(dir.path())
            .env("S975_CRASH_CHILD", stage)
            .status()
            .unwrap();
        assert_eq!(result.code(), Some(73));
        let app = App::open(&format!(
            "sqlite:{}",
            dir.path().join("synthetic.db").display()
        ))
        .await;
        app.counts(stage, &[before]).await;
        let id = app.records().await[0]["id"].as_str().unwrap().to_owned();
        app.recover(&id, before).await;
        app.stop().await;
    }
}

// Raw room and events captured through LogStore on a823f36. Insert into
// an empty store before launch. Only the store-assigned seq and ts change.
#[tokio::test]
async fn legacy() {
    let dir = tempfile::tempdir().unwrap();
    for url in [
        String::from("memory:"),
        format!("sqlite:{}", dir.path().join("log.db").display()),
    ] {
        let (log, lease) = Probe::open(&url).await.unwrap();
        let old: Value = serde_json::from_str(include_str!("v040.json")).unwrap();
        let room = &old["room"];
        let id = room["id"].as_str().unwrap();
        assert!(
            log.insert_registry(&format!("conference:{id}"), room.clone())
                .await
                .unwrap()
        );
        for event in old["events"].as_array().unwrap() {
            let saved = log
                .append(serde_json::from_value(event.clone()).unwrap())
                .await
                .unwrap();
            assert_eq!(json!(saved.event.id), event["id"]);
        }
        let app = App::launch(log, lease).await;
        let before = app.log.writes();
        let summary = app.get("alice", id).await.unwrap();
        assert_eq!(summary.id.as_str(), id);
        assert_eq!(summary.topic, request().topic);
        assert_eq!(app.list("alice").await, [summary]);
        assert_eq!(app.log.writes(), before);
        app.counts("legacy", &[FULL]).await;
        app.stop().await;
    }
}
