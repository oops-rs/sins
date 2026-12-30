#![cfg(all(feature = "assembly", feature = "log"))]
//! Replies in a direct discussion between two committees. What a participant
//! says there reaches the other side, or the call is refused and stores
//! nothing. What only concerns the participant's own committee stays there.
//!
//! Every case runs on an in-memory store and on a SQLite one, for each kind of
//! root and in both directions.
use std::{panic::AssertUnwindSafe, sync::Arc};

use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Admin, Administration, Awaiting, CommitteeId, Event, EventId, ExecutionAuthMode,
    ExecutionAuthPayload, Kind, Locator, Name, NewEvent, Origin, Principal, RosterConfig,
    SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    api::{
        AppointChair, Heartbeat, SetAlias, SetCommitteeArchive, SetCommitteeVisibility,
        SetSecretaryScope, ThreadOperation,
    },
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::roles::{appoint_chair, set_secretary_scope},
            procedure::invoke,
        },
        procedure::{
            AppendEvent, AssignAlias, DeleteAlias, DocketRole, ReadDocket, ReplaceSecretaries,
            SendHeartbeat, SetArchive, SetVisibility,
        },
    },
    meta,
    storage::{self, LogStore},
};

#[path = "support/gate.rs"]
mod gate;
use gate::Gate;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

const ROOTS: [Kind; 3] = [Kind::Question, Kind::Note, Kind::Request];
const REPLIES: [Kind; 3] = [Kind::Question, Kind::Note, Kind::Answer];
/// What a machine writes in a participant's name about itself.
const NOTICES: [&str; 3] = [
    meta::DELIVERY_CHECK,
    meta::HOSTED_APPROVAL,
    meta::APPROVAL_WAIT,
];

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}
fn senator(s: &str) -> Address {
    Address::senator(&seat(s))
}
fn at(s: &str) -> CommitteeId {
    CommitteeId::new(s).unwrap()
}
fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}
fn say(committee: &str, from: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), Kind::Note, senator(from), body)
}

/// One side of a discussion: its root there, and who takes part.
#[derive(Clone)]
struct Side {
    root: Event,
    who: &'static str,
}

impl Side {
    fn committee(&self) -> &str {
        self.root.committee.as_str()
    }

    fn reply(&self, kind: Kind, body: &str) -> NewEvent {
        let from = senator(self.who);
        NewEvent::new(self.root.committee.clone(), kind, from, body).in_thread(self.root.seq)
    }

    /// The participant's secretary answers in its name.
    fn by_secretary(&self, body: &str) -> NewEvent {
        let mut reply = self.reply(Kind::Answer, body);
        reply.from = senator("next");
        reply.on_behalf_of(senator(self.who))
    }
}

struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    log: Arc<Gate>,
    _dir: tempfile::TempDir,
}

impl World {
    /// Alice is the Speaker and runs every agent but `bob-agent`. `ios-lead`
    /// chairs ios, `web-lead` web and Bob, a person, lab. `next` is a secretary
    /// of all three. Carol may use lab only and runs `carol-agent`.
    async fn new(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let log = Gate::on(storage::connect(&url).await?);
        let people = ["alice", "bob", "carol"].map(name);
        let agents = [
            ("clerk", "alice"),
            ("ios-lead", "alice"),
            ("web-lead", "alice"),
            ("worker", "alice"),
            ("next", "alice"),
            ("codex-office", "alice"),
            ("codex-local", "alice"),
            ("codex-third", "alice"),
            ("bob-agent", "bob"),
            ("carol-agent", "carol"),
        ];
        let roster = RosterConfig {
            principals: vec![
                Principal::new(name("alice")),
                Principal::new(name("bob")),
                Principal::new(name("carol")).with_committees([at("lab")]),
            ],
            agents: agents
                .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
                .into(),
            speaker: Some("senator::alice".parse()?),
            secretaries: ["ios-lead", "web-lead", "bob"]
                .map(|who| (seat(who), vec![seat("next")]))
                .into(),
        };
        let mut config = ServerConfig::new(
            roster,
            people
                .iter()
                .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")))
                .collect(),
        );
        config.owners = vec![name("alice")];
        let (host, admin) = assembly::launch(
            Server::builder(config, log.clone()),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let w = Self {
            host,
            admin,
            log,
            _dir: dir,
        };
        for committee in ["ios", "web", "lab"] {
            for agent in ["clerk", "ios-lead", "web-lead", "worker", "next"] {
                w.send(say(committee, agent, "ready")).await?;
                let beat = Heartbeat {
                    agent: seat(agent),
                    dir: None,
                    branch: None,
                    sessions: 1,
                    cursor: Seq::ZERO,
                    left: false,
                    paused: false,
                    hosted: None,
                };
                let beat = SendHeartbeat(at(committee), beat);
                Box::pin(invoke(&w.host.requests, &w.person("alice"), None, beat)).await?;
            }
        }
        w.admin.set_appointed_authority(true).await?;
        w.admin.set_chair(&at("lab"), seat("bob")).await?;
        let local = w.host.local.as_ref().unwrap().identify(&w.host.requests);
        let local = local.unwrap();
        let cover = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat("clerk"),
            committees: [at("ios"), at("web")].into(),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        set_secretary_scope(&w.host.requests, &local, cover).await?;
        for (committee, chair) in [("ios", "ios-lead"), ("web", "web-lead")] {
            let appoint = AppointChair {
                id: EventId::new(),
                committee: at(committee),
                senator: seat(chair),
                acted_by: Some(seat("clerk")),
                expected: None,
                unverified: false,
            };
            appoint_chair(&w.host.requests, &local, appoint).await?;
        }
        Ok(w)
    }

    fn person(&self, who: &str) -> host::ops::Person {
        let who = &self.host.managed[&name(who)];
        who.identify(&self.host.requests).unwrap()
    }

    async fn send_as(&self, who: &str, event: NewEvent) -> Reply<(Event, bool)> {
        let append = AppendEvent(event);
        let who = self.person(who);
        let sent = Box::pin(invoke(&self.host.requests, &who, None, append)).await?;
        Ok((sent.event, sent.duplicate))
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let who = match event.from.as_senator().map(ToString::to_string).as_deref() {
            Some("bob" | "bob-agent") => "bob",
            Some("carol" | "carol-agent") => "carol",
            _ => "alice",
        };
        Ok(self.send_as(who, event).await?.0)
    }

    async fn events(&self, committee: &str) -> Vec<Event> {
        self.log.read(&at(committee), Seq::ZERO, 500).await.unwrap()
    }

    async fn all(&self) -> Vec<Vec<Event>> {
        let mut all = Vec::new();
        for committee in ["ios", "web", "lab", "office"] {
            all.push(self.events(committee).await);
        }
        all
    }

    /// `ios-lead` opens a discussion with the chair of `target`: the asking
    /// side first.
    async fn discuss(&self, kind: Kind, target: &str) -> Result<[Side; 2]> {
        let mut ask = say("ios", "ios-lead", "shall we?")
            .with_meta(meta::INTENDED, format!("{target}::chair").into());
        ask.kind = kind;
        let root = self.send(ask).await?;
        assert!(root.is_chair_discussion(), "{root:?}");
        let copy = self.copy(target, &root).await.expect("delivered");
        let who = if target == "lab" { "bob" } else { "web-lead" };
        Ok([
            Side {
                root,
                who: "ios-lead",
            },
            Side { root: copy, who },
        ])
    }

    /// The copy of the root `sent` on `target`.
    async fn copy(&self, target: &str, sent: &Event) -> Option<Event> {
        self.events(target).await.into_iter().find(|e| {
            e.thread.is_none()
                && Origin::of(e).is_some_and(|o| {
                    o.thread == sent.seq && o.locator.committee() == Some(&sent.committee)
                })
        })
    }

    /// `event` is refused and nothing is stored anywhere.
    async fn refused(&self, event: NewEvent) -> (u16, String) {
        let before = self.all().await;
        let what = format!("{event:?}");
        let refused = match self.send(event).await {
            Err(refused) => refused,
            Ok(stored) => panic!("{what} was stored as {stored:?}"),
        };
        assert_eq!(self.all().await, before, "{what} left something");
        (refused.status(), refused.message().to_owned())
    }

    /// `event` is stored where it was sent, and nowhere else.
    async fn stays(&self, event: NewEvent) -> Event {
        let before = self.all().await;
        let (here, what) = (event.committee.clone(), event.clone());
        let stored = match self.send(event).await {
            Ok(stored) => stored,
            Err(refused) => panic!("{what:?}: {refused}"),
        };
        assert!(!stored.is_chair_discussion(), "{stored:?}");
        let mut meta = stored.meta.clone();
        // What the server notes when a message is for the secretary.
        meta.retain(|key, _| !key.starts_with("secretary_"));
        assert_eq!(
            (&stored.body, &meta, &stored.to),
            (&what.body, &what.meta, &what.to)
        );
        for (committee, before) in ["ios", "web", "lab"].into_iter().zip(before) {
            let added = usize::from(at(committee) == here);
            let now = self.events(committee).await;
            assert_eq!(now.len(), before.len() + added, "{committee}: {what:?}");
        }
        stored
    }

    /// `event` reaches the thread of `there`, without its metadata.
    async fn delivered(&self, event: NewEvent, there: &Side) -> Event {
        let sent = event.clone();
        let receipt = match self.send(event).await {
            Ok(receipt) => receipt,
            Err(refused) => panic!("{sent:?}: {refused}"),
        };
        assert!(receipt.meta.contains_key(meta::CHAIR_DISCUSSION));
        let last = self.events(there.committee()).await.pop().unwrap();
        assert_eq!(
            (last.body, last.kind, last.thread, last.to),
            (
                sent.body,
                sent.kind,
                Some(there.root.seq),
                vec![senator(there.who)]
            )
        );
        for key in sent.meta.keys() {
            assert!(!last.meta.contains_key(key), "{key} crossed");
        }
        receipt
    }

    async fn hide(&self, committee: &str, private: bool) -> Reply<()> {
        let change = SetCommitteeVisibility {
            private,
            members: None,
            id: EventId::new(),
        };
        let change = SetVisibility(at(committee), change);
        let local = self.host.local.as_ref().unwrap();
        let who = local.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &who, None, change)).await?;
        Ok(())
    }

    async fn archive(&self, committee: &str) -> Reply<()> {
        for agent in ["clerk", "ios-lead", "web-lead", "worker", "next"] {
            let beat = Heartbeat {
                agent: seat(agent),
                dir: None,
                branch: None,
                sessions: 0,
                cursor: Seq::ZERO,
                left: true,
                paused: false,
                hosted: None,
            };
            let beat = SendHeartbeat(at(committee), beat);
            let who = self.person("alice");
            Box::pin(invoke(&self.host.requests, &who, None, beat)).await?;
        }
        let change = SetCommitteeArchive {
            archived: true,
            id: EventId::new(),
        };
        let change = SetArchive(at(committee), change);
        let local = self.host.local.as_ref().unwrap();
        let who = local.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &who, None, change)).await?;
        Ok(())
    }

    /// `codex-office` is the office's secretary, whom `@secretary` calls from
    /// every committee. It has no open session.
    async fn call_office(&self) -> Result {
        self.make_secretary("codex-office").await
    }

    /// `agent` is the office's secretary now, and nobody else.
    async fn make_secretary(&self, agent: &str) -> Result {
        for primary in ["codex-office", "codex-local", "codex-third"] {
            let drop = DeleteAlias {
                primary: seat(primary),
                alias: seat("secretary"),
                params: serde_json::from_value(json!({"committee": "office"}))?,
            };
            // Most often it does not have the alias.
            let _ = Box::pin(invoke(
                &self.host.requests,
                &self.person("alice"),
                None,
                drop,
            ))
            .await;
        }
        let set = serde_json::from_value(json!({"secretaries": [agent]}))?;
        let set = ReplaceSecretaries(seat("alice"), set);
        let alice = self.person("alice");
        Box::pin(invoke(&self.host.requests, &alice, None, set)).await?;
        self.call_secretary(agent, "office").await
    }

    /// `agent` is who `@secretary` calls on `committee`, or from everywhere
    /// when that is the office.
    async fn call_secretary(&self, agent: &str, committee: &str) -> Result {
        let alias = SetAlias {
            alias: seat("secretary"),
            initial: false,
            committee: Some(at(committee)),
            acted_by: None,
        };
        let alias = AssignAlias(seat(agent), alias);
        let alice = self.person("alice");
        Box::pin(invoke(&self.host.requests, &alice, None, alias)).await?;
        Ok(())
    }

    /// A question on ios whose copy never reached web.
    async fn cut_off(&self, body: &str) -> Result<Side> {
        let pinned: Locator = "web::senator::web-lead".parse()?;
        let path = self.admin.senate_path().expect("a running Senate");
        let pinned = Locator::at(path.clone(), at("web"), pinned.address().clone());
        let intended = Locator::at(path, at("web"), Address::Chair);
        let from = senator("ios-lead");
        let root = NewEvent::new(at("ios"), Kind::Question, from, body)
            .with_meta(meta::INTENDED, intended.to_string().into())
            .with_meta(meta::CHAIR_DISCUSSION, pinned.to_string().into());
        let root = self.admin.append(root).await?.event;
        assert_eq!(self.copy("web", &root).await, None);
        Ok(Side {
            root,
            who: "ios-lead",
        })
    }
}

async fn on_both(case: impl AsyncFn(World) -> Result) {
    let mut failed = Vec::new();
    for sqlite in [false, true] {
        let world = Box::pin(World::new(sqlite)).await.unwrap();
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(world))).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("sqlite={sqlite}: {error}")),
            Err(_) => failed.push(format!("sqlite={sqlite}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_reply_with_another_key_is_refused_and_names_it() {
    on_both(async |w: World| {
        for root in ROOTS {
            for side in w.discuss(root, "web").await? {
                let duty = json!({"senator": side.who, "duty": "reviews the web client"});
                for kind in REPLIES {
                    let mut keys = vec![
                        ("awaiting_acceptance_by", json!("senator::ios-lead")),
                        ("x", Value::Null),
                        (meta::TAKEOVER, true.into()),
                        (meta::STATUS, json!({"state": "active"})),
                        (meta::PROPOSAL, "decision".into()),
                        (meta::CHECKPOINT, json!({})),
                        (meta::RELAYED_FROM, 1.into()),
                        // It names a seat here: the reply would stay here.
                        (meta::INTENDED, "senator::worker".into()),
                    ];
                    match kind {
                        Kind::Answer => keys.push((meta::COMPANION, true.into())),
                        Kind::Note => keys.push((meta::DUTY, duty.clone())),
                        _ => {}
                    }
                    for (key, value) in keys {
                        let reply = side.reply(kind.clone(), "lost").with_meta(key, value);
                        let seen = reply.clone().with_meta(meta::SEEN, side.root.seq.0.into());
                        for reply in [reply, seen] {
                            let (status, why) = w.refused(reply).await;
                            assert_eq!(status, 400, "{why}");
                            assert!(why.contains(&format!("meta.{key} ")), "{key}: {why}");
                        }
                    }
                }
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_reply_that_has_seen_nothing_of_the_thread_is_refused() {
    on_both(async |w: World| {
        for root in ROOTS {
            let [here, there] = w.discuss(root, "web").await?;
            for (side, other) in [(&here, &there), (&there, &here)] {
                let elsewhere = w.send(say(side.committee(), side.who, "elsewhere")).await?;
                for seen in [
                    json!("2"),
                    json!(-1),
                    json!(1.5),
                    json!(u64::MAX),
                    Value::Null,
                    json!(1),
                    json!(elsewhere.seq.0),
                    json!(elsewhere.seq.0 + 100),
                ] {
                    for kind in REPLIES {
                        let reply = side.reply(kind, "lost");
                        let reply = reply.with_meta(meta::SEEN, seen.clone());
                        let (status, why) = w.refused(reply).await;
                        assert_eq!(status, 400, "{why}");
                        let expected = "meta.seen is no event of this thread";
                        assert!(why.contains(expected), "{seen}: {why}");
                    }
                }
                // What it may say goes through.
                let mut last = side.root.seq;
                for kind in REPLIES {
                    for seen in [Seq::ZERO, side.root.seq, last] {
                        let reply = side.reply(kind.clone(), "seen");
                        let reply = reply.with_meta(meta::SEEN, seen.0.into());
                        last = w.delivered(reply, other).await.seq;
                    }
                    w.delivered(side.reply(kind, "plain"), other).await;
                }
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_secretary_does_not_answer_for_a_participant() {
    on_both(async |w: World| {
        for target in ["web", "lab"] {
            for root in ROOTS {
                if target == "lab" && root == Kind::Request {
                    continue; // A person's chair takes no handed request.
                }
                for side in w.discuss(root, target).await? {
                    for kind in REPLIES {
                        let mut reply = side.by_secretary("lost");
                        reply.kind = kind;
                        let takeover = reply.clone().with_meta(meta::TAKEOVER, true.into());
                        let other = reply.clone().with_meta("x", 1.into());
                        for reply in [reply, takeover, other] {
                            let (status, why) = w.refused(reply).await;
                            assert_eq!(status, 403, "{why}");
                            let who = senator(side.who);
                            assert!(why.contains(&format!("{who} ")), "{why}");
                            assert!(why.contains("has to answer itself"), "{why}");
                        }
                    }
                }
            }
        }
        Ok(())
    })
    .await;
}

/// Whom a message speaks for decides. A participant may be somebody else's
/// secretary, and that person's answer is not for the other committee.
#[tokio::test]
async fn a_participant_answers_there_for_somebody_who_takes_no_part() {
    on_both(async |w: World| {
        w.admin.set_chair(&at("lab"), seat("next")).await?;
        for (asker, target) in [("ios-lead", "lab"), ("next", "web")] {
            for kind in [Kind::Question, Kind::Note] {
                let mut ask = say("ios", asker, "shall we?")
                    .with_meta(meta::INTENDED, format!("{target}::chair").into());
                ask.kind = kind;
                let root = w.send(ask).await?;
                let copy = w.copy(target, &root).await.expect("delivered");
                let root = if asker == "next" { root } else { copy };
                let side = Side { root, who: "next" };
                for kind in REPLIES {
                    let reply = || {
                        let reply = side.reply(kind.clone(), "Bob says no");
                        reply.to(senator("worker")).on_behalf_of(senator("bob"))
                    };
                    w.stays(reply()).await;
                    w.stays(reply().with_meta("x", 1.into())).await;
                }
            }
        }
        Ok(())
    })
    .await;
}

/// The server adds the secretary that the text calls to the recipients of the
/// message. It is no less a message to the other committee.
#[tokio::test]
async fn a_message_that_calls_the_secretary_is_delivered_too() {
    on_both(async |w: World| {
        // The office's secretary, then one of each committee.
        for local in [false, true] {
            if local {
                w.call_secretary("codex-local", "ios").await?;
                w.call_secretary("codex-local", "web").await?;
            } else {
                w.call_office().await?;
            }
            let called = [senator(if local { "codex-local" } else { "codex-office" })];
            for kind in [Kind::Question, Kind::Note] {
                let mut ask = say("ios", "ios-lead", "shall we, @secretary?")
                    .with_meta(meta::INTENDED, "web::chair".into());
                ask.kind = kind;
                let root = w.send(ask.clone()).await?;
                assert_eq!(root.to, called);
                let copy = w.copy("web", &root).await.expect("delivered");
                let before = w.all().await;
                assert_eq!(w.send_as("alice", ask).await?, (root.clone(), true));
                assert_eq!(w.all().await, before);

                let here = Side {
                    root,
                    who: "ios-lead",
                };
                let there = Side {
                    root: copy,
                    who: "web-lead",
                };
                for (side, other) in [(&here, &there), (&there, &here)] {
                    for kind in REPLIES {
                        let reply = side.reply(kind.clone(), "@secretary, take a note");
                        let receipt = w.delivered(reply.clone(), other).await;
                        assert_eq!(receipt.to, called);
                        let before = w.all().await;
                        assert_eq!(w.send_as("alice", reply).await?, (receipt, true));
                        assert_eq!(w.all().await, before);
                        // Its copy was lost: the same ID completes it.
                        let lost = side.reply(kind.clone(), "@secretary, and this one");
                        let peer = Locator::at(
                            w.admin.senate_path().unwrap(),
                            other.root.committee.clone(),
                            senator(other.who),
                        );
                        let marked = lost
                            .clone()
                            .with_meta(meta::INTENDED, peer.to_string().into())
                            .with_meta(meta::CHAIR_DISCUSSION, true.into());
                        let stored = w.admin.append(marked).await?.event;
                        assert_eq!(w.delivered(lost, other).await, stored);
                        let keyed = side.reply(kind, "@secretary").with_meta("x", 1.into());
                        assert_eq!(w.refused(keyed).await.0, 400);
                    }
                }
            }
            // A request to that chair may not call anybody else.
            let ask = say("ios", "ios-lead", "do it, @secretary")
                .with_meta(meta::INTENDED, "web::chair".into());
            let ask = NewEvent {
                kind: Kind::Request,
                ..ask
            };
            let (_, why) = w.refused(ask).await;
            assert!(why.contains("is put to one appointed chair"), "{why}");
        }
        // A repeat goes to the chair who was asked, not to the next one.
        let ask = say("ios", "ios-lead", "and you, @secretary?")
            .with_meta(meta::INTENDED, "lab::chair".into());
        let root = w.send(ask.clone()).await?;
        w.admin.set_chair(&at("lab"), seat("worker")).await?;
        let before = w.all().await;
        assert_eq!(w.send_as("alice", ask).await?, (root, true));
        assert_eq!(w.all().await, before);
        // Before the server reserved the mark, a client could write it on a
        // message that the desk holds. It opens nothing.
        let path = w.admin.senate_path().unwrap();
        let chair = |a| Locator::at(path.clone(), at("web"), a).to_string();
        let old = say("ios", "ios-lead", "old, @secretary")
            .to(Address::Speaker)
            .with_meta(meta::INTENDED, chair(Address::Chair).into())
            .with_meta(meta::CHAIR_DISCUSSION, chair(senator("web-lead")).into());
        let root = w.admin.append(old).await?.event;
        assert!(!root.is_chair_discussion());
        let old = Side {
            root,
            who: "ios-lead",
        };
        w.stays(old.reply(Kind::Note, "aside")).await;
        Ok(())
    })
    .await;
}

/// A participant can be the office's secretary too. Once its thread calls the
/// secretary, its notes and answers there are signed as the office. A repeat
/// gets its first receipt, whichever way that one was signed.
#[tokio::test]
async fn a_participant_who_is_the_secretary_can_repeat_a_reply() {
    on_both(async |w: World| {
        w.send(say("ios", "codex-office", "ready")).await?;
        w.send(say("lab", "codex-local", "ready")).await?;
        w.admin.set_chair(&at("lab"), seat("codex-local")).await?;
        for root in [Kind::Question, Kind::Note] {
            // The one who asks, then the chair who is asked.
            for (at_side, who) in ["codex-office", "codex-local"].into_iter().enumerate() {
                w.make_secretary(who).await?;
                let mut ask = say("ios", "codex-office", "shall we?")
                    .with_meta(meta::INTENDED, "lab::chair".into());
                ask.kind = root.clone();
                let asked = w.send(ask).await?;
                let copy = w.copy("lab", &asked).await.expect("delivered");
                let sides = [(asked, "codex-office"), (copy, "codex-local")]
                    .map(|(root, who)| Side { root, who });
                let (side, other) = (&sides[at_side], &sides[1 - at_side]);
                let lost = async |kind| -> Result<(NewEvent, Event)> {
                    let reply = side.reply(kind, "lost");
                    let peer = Locator::at(
                        w.admin.senate_path().unwrap(),
                        other.root.committee.clone(),
                        senator(other.who),
                    );
                    let marked = reply
                        .clone()
                        .with_meta(meta::INTENDED, peer.to_string().into())
                        .with_meta(meta::CHAIR_DISCUSSION, true.into());
                    Ok((reply, w.admin.append(marked).await?.event))
                };
                let early = lost(Kind::Answer).await?;
                let mut sent = Vec::new();
                for called in [false, true] {
                    if called {
                        let aside = side.reply(Kind::Note, "@secretary, a word");
                        let aside = NewEvent {
                            from: senator("worker"),
                            ..aside
                        };
                        assert_eq!(w.send(aside).await?.to, [senator(who)]);
                    }
                    if called {
                        let (reply, stored) = &early;
                        assert_eq!(stored.from, senator(who));
                        assert_eq!(&w.delivered(reply.clone(), other).await, stored);
                    }
                    for kind in REPLIES {
                        for body in ["done", "done, says @secretary"] {
                            let reply = side.reply(kind.clone(), body);
                            let receipt = w.delivered(reply.clone(), other).await;
                            let signed = called && kind != Kind::Question;
                            let by = receipt.meta.get(meta::ACTED_BY);
                            assert_eq!(receipt.from == Address::Speaker, signed, "{receipt:?}");
                            assert_eq!(by == Some(&json!(who)), signed, "{receipt:?}");
                            sent.push((reply, receipt));
                        }
                        // Its copy was lost: the same ID completes it.
                        let (reply, stored) = lost(kind.clone()).await?;
                        assert_eq!(w.delivered(reply, other).await, stored);
                    }
                    let before = w.all().await;
                    for (reply, receipt) in &sent {
                        let again = w.send_as("alice", reply.clone()).await?;
                        assert_eq!(again, (receipt.clone(), true));
                        // The ID is still good for this message only.
                        let mut changed = reply.clone();
                        changed.body.push('!');
                        assert_eq!(w.refused(changed).await.0, 409);
                    }
                    assert_eq!(w.all().await, before);
                }
                // Nor does it matter who is the secretary by now.
                w.make_secretary("codex-third").await?;
                let before = w.all().await;
                for (reply, receipt) in sent {
                    let again = w.send_as("alice", reply).await?;
                    assert_eq!(again, (receipt, true));
                }
                assert_eq!(w.all().await, before);
            }
        }
        Ok(())
    })
    .await;
}

/// The same in a thread of one committee.
#[tokio::test]
async fn the_secretary_can_repeat_a_reply_in_any_thread() {
    on_both(async |w: World| {
        w.make_secretary("codex-local").await?;
        let root = w.send(say("ios", "worker", "who has time?")).await?;
        let side = Side {
            root,
            who: "codex-local",
        };
        let mut sent = Vec::new();
        for called in [false, true] {
            if called {
                let aside = side.reply(Kind::Note, "@secretary, a word");
                let from = senator("worker");
                w.send(NewEvent { from, ..aside }).await?;
            }
            for kind in REPLIES {
                let reply = side.reply(kind.clone(), "me");
                let stored = w.send(reply.clone()).await?;
                let signed = called && kind != Kind::Question;
                assert_eq!(stored.from == Address::Speaker, signed, "{stored:?}");
                sent.push((reply, stored));
            }
        }
        for secretary in ["codex-local", "codex-third"] {
            w.make_secretary(secretary).await?;
            let before = w.all().await;
            for (reply, stored) in &sent {
                let again = w.send_as("alice", reply.clone()).await?;
                assert_eq!(again, (stored.clone(), true));
                // Somebody else's message is another one, and so is the
                // secretary's own in the name of the office.
                let from = senator("worker");
                let other = NewEvent {
                    from,
                    ..reply.clone()
                };
                assert_eq!(w.refused(other).await.0, 409);
                if secretary == "codex-local" {
                    let office = NewEvent {
                        from: Address::Speaker,
                        ..reply.clone()
                    };
                    let office = office.with_meta(meta::ACTED_BY, json!("codex-local"));
                    assert_eq!(w.refused(office).await.0, 409);
                }
            }
            assert_eq!(w.all().await, before);
        }
        Ok(())
    })
    .await;
}

/// Whom `@secretary`, an alias or a direct message calls can change after a
/// message is stored. Its repeat still means whom it reached.
#[tokio::test]
async fn a_repeat_keeps_the_recipients_of_the_first_write() {
    on_both(async |w: World| {
        let help = async |agent: &str| -> Result {
            for primary in ["codex-local", "codex-third"] {
                let drop = DeleteAlias {
                    primary: seat(primary),
                    alias: seat("helper"),
                    params: serde_json::from_value(json!({"committee": "ios"}))?,
                };
                let alice = w.person("alice");
                let _ = Box::pin(invoke(&w.host.requests, &alice, None, drop)).await;
            }
            let alias = SetAlias {
                alias: seat("helper"),
                initial: false,
                committee: Some(at("ios")),
                acted_by: None,
            };
            let set = AssignAlias(seat(agent), alias);
            Box::pin(invoke(&w.host.requests, &w.person("alice"), None, set)).await?;
            Ok(())
        };
        w.make_secretary("codex-local").await?;
        help("codex-local").await?;
        let root = w.send(say("ios", "worker", "a thread")).await?;
        let to = |event: NewEvent, who: &str| event.to(senator(who));
        let hello = || say("ios", "worker", "hello");
        // What is sent, and whom it reaches at first.
        let messages = [
            (say("ios", "worker", "@secretary, please"), "codex-local"),
            (
                say("ios", "worker", "@office::secretary, please"),
                "codex-local",
            ),
            (
                say("ios", "worker", "@secretary?").in_thread(root.seq),
                "codex-local",
            ),
            // It becomes the secretary, or no longer is.
            (to(hello(), "codex-third"), "codex-third"),
            (to(hello(), "codex-local"), "codex-local"),
            (to(hello(), "helper"), "codex-local"),
            // Named in the metadata, as agents do.
            (
                hello().with_meta(meta::INTENDED, "senator::secretary".into()),
                "codex-local",
            ),
            (
                hello().with_meta(meta::INTENDED, "senator::helper".into()),
                "codex-local",
            ),
        ];
        let mut sent = Vec::new();
        for (message, reached) in messages {
            let stored = w.send(message.clone()).await?;
            assert_eq!(stored.to, [senator(reached)], "{stored:?}");
            sent.push((message, stored));
        }
        // The first message of a discussion that the other side did not take.
        let mut ask = say("ios", "ios-lead", "@secretary, a question for the web")
            .with_meta(meta::INTENDED, "web::chair".into());
        ask.kind = Kind::Question;
        *w.log.fail.lock().unwrap() = Some(at("web"));
        assert!(w.send(ask.clone()).await.is_err());
        let asked = w.events("ios").await.pop().unwrap();
        assert_eq!(
            (&asked.id, asked.to.as_slice()),
            (&ask.id, &[senator("codex-local")][..])
        );
        assert_eq!(w.copy("web", &asked).await, None);
        // A forward to an alias, of a text that calls the secretary.
        let calls = w.send(say("web", "worker", "@secretary, look")).await?;
        let forward = ThreadOperation::Forward {
            to: "ios::senator::helper".parse()?,
            authorize: false,
            note: None,
        };
        let from = senator("web-lead");
        let forward = forward.append_command(at("web"), from, calls.seq, EventId::new());
        let forwarded = w.send(forward.clone()).await?;
        assert_eq!(forwarded.to, [senator("codex-local")]);
        let to_lead = ThreadOperation::Forward {
            to: "ios::senator::ios-lead".parse()?,
            authorize: false,
            note: None,
        };
        let from = senator("web-lead");
        let to_lead = to_lead.append_command(at("web"), from, calls.seq, EventId::new());
        // Its receipt in the thread was lost, as in versions up to 0.9.1.
        *w.log.fail.lock().unwrap() = Some(at("web"));
        assert!(w.send(to_lead.clone()).await.is_err());
        let led = w.send(to_lead.clone()).await?;
        let receipt = w.events("web").await.pop().unwrap();
        assert!(receipt.meta.contains_key(meta::FORWARDED_TO));
        assert_eq!(led.to, [senator("ios-lead"), senator("codex-local")]);
        // One without a record of the command that wrote it.
        let bare = to(hello(), "codex-third");
        w.admin.append(bare.clone()).await?;

        w.make_secretary("codex-third").await?;
        help("codex-third").await?;
        assert_eq!(w.send(ask.clone()).await?, asked);
        assert!(w.copy("web", &asked).await.is_some());
        sent.push((ask, asked));
        let before = w.all().await;
        for (message, stored) in sent {
            let again = w.send_as("alice", message.clone()).await?;
            assert_eq!(again, (stored.clone(), true));
            // Anything else under the ID is another message, also one that
            // names the first recipient itself.
            let mut body = message.clone();
            body.body.push('!');
            let mut named = message.clone();
            named.to = vec![senator("clerk")];
            let mut from = message.clone();
            from.from = senator("next");
            let mut other = vec![body, named, from];
            if message.to != stored.to {
                let mut named = message;
                named.to = stored.to;
                other.push(named);
            }
            for other in other {
                assert_eq!(w.refused(other).await.0, 409);
            }
        }
        for (forward, stored) in [(forward, forwarded), (to_lead, led)] {
            assert_eq!(w.send_as("alice", forward).await?, (stored, true));
        }
        assert_eq!(w.refused(bare).await.0, 409);
        assert_eq!(w.all().await, before);
        // A new message calls the new secretary.
        let new = w.send(say("ios", "worker", "@secretary, please")).await?;
        assert_eq!(new.to, [senator("codex-third")]);
        Ok(())
    })
    .await;
}

/// An approval is for one seat. A text that calls the secretary would show the
/// work as approved for both.
#[tokio::test]
async fn an_authorized_forward_does_not_call_the_secretary() {
    on_both(async |w: World| {
        let calls = w.send(say("ios", "worker", "@secretary, look")).await?;
        let forward = |who: &str| -> Result<NewEvent> {
            let to = format!("web::senator::{who}").parse()?;
            let forward = ThreadOperation::Forward {
                to,
                authorize: true,
                note: None,
            };
            Ok(forward.append_command(at("ios"), senator("alice"), calls.seq, EventId::new()))
        };
        // Nobody is called yet. That one can be repeated later.
        let early = forward("worker")?;
        let stored = w.send(early.clone()).await?;
        assert_eq!(stored.to, [senator("worker")]);
        w.make_secretary("codex-local").await?;
        assert_eq!(w.send_as("alice", early).await?, (stored, true));
        let (status, why) = w.refused(forward("worker")?).await;
        assert_eq!(status, 400, "{why}");
        // The secretary may be the one it is for.
        let own = w.send(forward("codex-local")?).await?;
        assert_eq!(own.to, [senator("codex-local")]);
        assert!(own.meta.contains_key(meta::EXECUTION_AUTH));
        Ok(())
    })
    .await;
}

/// Nor when the office itself sends a request on, at once with the approval or
/// approved later.
#[tokio::test]
async fn an_approval_by_the_office_is_for_whom_it_names() {
    on_both(async |w: World| {
        w.make_secretary("codex-local").await?;
        let ask = NewEvent {
            kind: Kind::Request,
            ..say("ios", "worker", "@secretary, build it")
        };
        let ask = w.send(ask.to(Address::Speaker)).await?;
        assert_eq!(ask.to, [Address::Speaker, senator("codex-local")]);
        let path = w.admin.senate_path().expect("a running Senate");
        let origin = Origin {
            locator: Locator::at(path, at("ios"), ask.from.clone()),
            thread: ask.seq,
        };
        let by_alice = |event: NewEvent| {
            let event = event.with_meta(meta::ACTED_BY, "alice".into());
            event.with_meta(meta::DESK_PERSON, "alice".into())
        };
        let sent_on = |to: &str| {
            let copy = NewEvent::new(at("web"), Kind::Request, Address::Speaker, &ask.body);
            by_alice(copy.to(senator(to))).with_meta(meta::ORIGIN, origin.value())
        };
        let approval = |of: Option<&Event>| ExecutionAuthPayload {
            authorized_by: sins::Name::new("alice").unwrap(),
            mode: ExecutionAuthMode::Direct,
            note: None,
            target_event_id: of.map(|request| request.id.clone()),
        };
        // The secretary may be the one it is for, by any name.
        for (to, stored) in [
            ("worker", "worker"),
            ("codex-local", "codex-local"),
            ("secretary", "codex-local"),
        ] {
            let copy = sent_on(to).with_meta(meta::EXECUTION_AUTH, approval(None).value());
            let sent = w.send(copy.clone()).await?;
            assert_eq!(sent.to, [senator(stored)], "{to}");
            assert!(sent.meta.contains_key(meta::EXECUTION_AUTH), "{to}");
            assert_eq!(w.send_as("alice", copy).await?, (sent, true), "{to}");
        }

        let approves = |request: &Event| {
            let grant = NewEvent::new(at("web"), Kind::Note, Address::Speaker, "go ahead");
            by_alice(grant.with_to(request.to.clone()))
                .in_thread(request.seq)
                .with_meta(meta::EXECUTION_AUTH, approval(Some(request)).value())
        };
        // Without the approval it calls the secretary there too.
        let called = w.send(sent_on("worker")).await?;
        assert_eq!(called.to, [senator("worker"), senator("codex-local")]);
        let (status, why) = w.refused(approves(&called)).await;
        assert_eq!(status, 400, "{why}");
        let mut plain = sent_on("worker");
        plain.body = "build it".into();
        let old = w
            .send(NewEvent {
                id: EventId::new(),
                ..plain.clone()
            })
            .await?;
        let plain = w.send(plain).await?;
        w.send(approves(&plain)).await?;
        // A request has one decision.
        let (status, why) = w.refused(approves(&plain)).await;
        assert_eq!(status, 400, "{why}");
        // A version without receipts has only the approval itself.
        let approved = approves(&old);
        let stored = w.log.append(approved.clone()).await?.event;
        assert_eq!(w.send_as("alice", approved).await?, (stored, true));
        Ok(())
    })
    .await;
}

/// The secretary can be named after the forward was checked, too.
#[tokio::test]
async fn a_secretary_named_during_an_authorized_forward_does_not_share_the_approval() {
    on_both(async |w: World| {
        let calls = w.send(say("ios", "worker", "@secretary, look")).await?;
        let forward = ThreadOperation::Forward {
            to: "web::senator::worker".parse()?,
            authorize: true,
            note: None,
        };
        let forward =
            forward.append_command(at("ios"), senator("alice"), calls.seq, EventId::new());
        let before = [w.events("ios").await, w.events("web").await];
        // Held while it looks for its receipt, just before it is written.
        *w.log.hold_lookup.lock().unwrap() = Some(at("ios"));
        let name = async {
            w.log.held.notified().await;
            let named = w.make_secretary("codex-local").await;
            w.log.go_on.notify_one();
            named
        };
        let both = async { tokio::join!(w.refused(forward), name) };
        let (refused, named) =
            tokio::time::timeout(std::time::Duration::from_secs(30), both).await?;
        named?;
        assert_eq!(refused.0, 400, "{}", refused.1);
        assert_eq!([w.events("ios").await, w.events("web").await], before);
        Ok(())
    })
    .await;
}

/// The receipt of a forward goes to the author of the thread, who can become
/// the secretary, or no longer be it, before the forward is repeated.
#[tokio::test]
async fn a_forward_can_be_repeated_after_the_author_became_the_secretary() {
    on_both(async |w: World| {
        let mut sent = Vec::new();
        for secretary in [None, Some("codex-local"), Some("codex-third")] {
            if let Some(agent) = secretary {
                w.make_secretary(agent).await?;
            }
            let before = w.all().await;
            for (forward, stored) in &sent {
                let forward: &NewEvent = forward;
                let again = w.send_as("alice", forward.clone()).await?;
                assert_eq!(again, (Event::clone(stored), true));
                let mut other = forward.clone();
                other.from = senator("next");
                assert_eq!(w.refused(other).await.0, 409);
            }
            assert_eq!(w.all().await, before);
            let root = w.send(say("ios", "codex-local", "a thread")).await?;
            let forward = ThreadOperation::Forward {
                to: "web::senator::worker".parse()?,
                authorize: false,
                note: None,
            };
            let from = senator("ios-lead");
            let forward = forward.append_command(at("ios"), from, root.seq, EventId::new());
            let stored = w.send(forward.clone()).await?;
            let receipt = w.events("ios").await.pop().unwrap();
            assert!(receipt.meta.contains_key(meta::FORWARDED_TO));
            assert_eq!(receipt.to, [senator("codex-local")]);
            sent.push((forward, stored));
        }
        Ok(())
    })
    .await;
}

/// The office signs the receipt of a forward too, which is a note.
#[tokio::test]
async fn the_secretary_can_forward_a_thread_that_calls_it() {
    on_both(async |w: World| {
        w.make_secretary("codex-local").await?;
        let root = w.send(say("ios", "worker", "who has time?")).await?;
        let mut sent = Vec::new();
        for called in [false, true] {
            if called {
                let aside = say("ios", "worker", "@secretary, a word").in_thread(root.seq);
                w.send(aside).await?;
            }
            let forward = ThreadOperation::Forward {
                to: "web::senator::worker".parse()?,
                authorize: false,
                note: None,
            };
            let from = senator("codex-local");
            let forward = forward.append_command(at("ios"), from.clone(), root.seq, EventId::new());
            let delivered = w.send(forward.clone()).await?;
            assert_eq!((&delivered.committee, &delivered.from), (&at("web"), &from));
            let receipt = w.events("ios").await.pop().unwrap();
            assert!(receipt.meta.contains_key(meta::FORWARDED_TO));
            assert_eq!(receipt.from == Address::Speaker, called, "{receipt:?}");
            sent.push((forward, delivered));
        }
        let before = w.all().await;
        for (forward, delivered) in sent {
            assert_eq!(w.send_as("alice", forward).await?, (delivered, true));
        }
        assert_eq!(w.all().await, before);
        Ok(())
    })
    .await;
}

/// Versions up to 0.8.1 stored such a message on one side only. Its thread went
/// on as a local one, and what is said there now is not for the other side.
#[tokio::test]
async fn a_thread_that_never_reached_the_other_side_stays_local() {
    on_both(async |w: World| {
        w.call_office().await?;
        let side = w.cut_off("an old draft, @secretary?").await?;
        let office = [senator("codex-office")];
        assert_eq!(side.root.to, office);
        let mut answer = side.reply(Kind::Answer, "I have it");
        answer.from = office[0].clone();
        w.send(answer).await?;
        let aside = async || {
            for kind in REPLIES {
                let aside = side.reply(kind, "only for you").to(office[0].clone());
                w.stays(aside.clone().with_id(EventId::new())).await;
                w.stays(aside.with_meta("x", 1.into())).await;
            }
        };
        aside().await;
        w.hide("web", true).await?;
        aside().await;
        w.hide("web", false).await?;
        aside().await;

        // Its author repeats the message itself: that delivers it.
        let from = senator("ios-lead");
        let again = NewEvent::new(at("ios"), Kind::Question, from, &side.root.body)
            .with_id(side.root.id.clone())
            .with_meta(meta::INTENDED, "web::chair".into());
        assert_eq!(w.send_as("alice", again).await?, (side.root.clone(), true));
        let there = Side {
            root: w.copy("web", &side.root).await.expect("delivered"),
            who: "web-lead",
        };
        w.delivered(side.reply(Kind::Note, "and now?"), &there)
            .await;
        w.delivered(there.reply(Kind::Answer, "yes"), &side).await;

        let side = w.cut_off("another draft, @secretary?").await?;
        w.archive("web").await?;
        for kind in REPLIES {
            w.stays(side.reply(kind, "only for you").to(office[0].clone()))
                .await;
        }
        Ok(())
    })
    .await;
}

/// The secretary owes an answer on its own committee, whoever else is asked.
#[tokio::test]
async fn a_question_to_the_secretary_is_triaged_and_covered_as_any_other() {
    on_both(async |w: World| {
        w.call_office().await?;
        w.send(say("ios", "bob-agent", "ready")).await?;
        let people = w.admin.roster().await?.people();
        let mut asked = vec![w.cut_off("old, @secretary?").await?.root.seq];
        for to_chair in [false, true] {
            let mut ask = say("ios", "bob-agent", "help, @secretary?");
            ask.kind = Kind::Question;
            if to_chair {
                ask = ask.with_meta(meta::INTENDED, "web::chair".into());
            }
            let root = w.send(ask).await?;
            assert!(sins::needs_triage(&root, &people), "{root:?}");
            assert_eq!(w.copy("web", &root).await.is_some(), to_chair);
            asked.push(root.seq);
        }
        // Without the secretary nobody here owes an answer.
        let mut ask =
            say("ios", "bob-agent", "help?").with_meta(meta::INTENDED, "web::chair".into());
        ask.kind = Kind::Question;
        let plain = w.send(ask).await?;
        assert!(!sins::needs_triage(&plain, &people));
        let away = Awaiting::Away {
            agents: vec![seat("codex-office")],
        };
        let read = ReadDocket(at("ios"), DocketRole::Chair);
        let docket = Box::pin(invoke(&w.host.requests, &w.person("alice"), None, read)).await?;
        let mut listed = Vec::new();
        for item in docket.items {
            assert_eq!(item.awaiting, away);
            listed.push(item.event.seq);
        }
        assert_eq!(listed, asked);

        // Nobody stands in for the other side of a discussion.
        w.discuss(Kind::Question, "web").await?;
        for role in [DocketRole::Chair, DocketRole::Speaker] {
            let read = ReadDocket(at("web"), role);
            let page = Box::pin(invoke(&w.host.requests, &w.person("alice"), None, read)).await?;
            assert_eq!(page.items, []);
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn what_others_say_and_a_status_stay_where_they_are() {
    on_both(async |w: World| {
        for root in ROOTS {
            for side in w.discuss(root, "web").await? {
                for kind in REPLIES {
                    let mut other = side.reply(kind, "aside").to(Address::Committee);
                    other.from = senator("worker");
                    w.stays(other.clone().with_id(EventId::new())).await;
                    let keyed = other.with_id(EventId::new()).with_meta("x", 1.into());
                    w.stays(keyed.clone()).await;
                    let keyed = keyed.with_id(EventId::new());
                    w.stays(keyed.with_meta(meta::SEEN, "lots".into())).await;
                }
                // A secretary in its own name, and for somebody else.
                let mut own = side.by_secretary("aside").with_meta("x", 1.into());
                own.on_behalf_of = None;
                w.stays(own).await;
                let mut for_other = side.by_secretary("aside");
                for_other.on_behalf_of = Some(senator("bob"));
                w.stays(for_other).await;
                // The Speaker's office is nobody's secretary.
                let mut office = side.reply(Kind::Answer, "from the desk");
                office.from = Address::Speaker;
                office = office
                    .on_behalf_of(senator(side.who))
                    .with_meta(meta::ACTED_BY, "alice".into());
                let office = w.send(office).await?;
                assert!(!office.is_chair_discussion());
                let status = side.reply(Kind::Status, "");
                let status = status.with_meta(
                    meta::STATUS,
                    StatusPayload::new(StatusState::Archived).value(),
                );
                if side.who == "ios-lead" {
                    w.stays(status).await;
                }
                let more = side.reply(Kind::Request, "do it").to(senator("worker"));
                let keyed = more.clone().with_id(EventId::new());
                for more in [more, keyed.with_meta("x", 1.into())] {
                    let before = w.all().await;
                    assert!(!w.send(more).await?.is_chair_discussion());
                    for (before, now) in before.iter().zip(w.all().await).take(3) {
                        let here = now[0].committee == side.root.committee;
                        assert_eq!(now.len(), before.len() + usize::from(here));
                    }
                }
            }
        }
        // A participant's message for a third committee goes to the desk.
        let [here, _] = w.discuss(Kind::Question, "web").await?;
        let third = here.reply(Kind::Note, "and you?");
        let third = third.with_meta(meta::INTENDED, "lab::chair".into());
        let third = w.send(third).await?;
        assert_eq!(third.to, [Address::Speaker]);
        assert!(!third.is_chair_discussion());
        // No thread has such a number, whatever the message carries.
        let mut nowhere = here.reply(Kind::Note, "lost");
        nowhere.thread = Some(Seq(u64::MAX));
        assert_eq!(w.refused(nowhere.clone()).await.0, 400);
        let nowhere = nowhere.with_id(EventId::new()).with_meta("x", 1.into());
        assert_eq!(w.refused(nowhere).await.0, 400);
        // No such discussion: a plain thread, and one the desk holds.
        let plain = w.send(say("web", "web-lead", "plain")).await?;
        let held =
            say("ios", "worker", "held").with_meta(meta::INTENDED, "web::senator::next".into());
        let held = w.send(held).await?;
        assert_eq!(held.to, [Address::Speaker]);
        for (root, who) in [(plain, "web-lead"), (held, "worker")] {
            let side = Side { root, who };
            w.stays(side.reply(Kind::Note, "aside").with_meta("x", 1.into()))
                .await;
        }
        let root = w.send(say("web", "web-lead", "plain")).await?;
        let side = Side {
            root,
            who: "web-lead",
        };
        w.stays(side.by_secretary("covered")).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn what_a_machine_says_of_itself_never_reaches_the_other_side() {
    on_both(async |w: World| {
        for root in ROOTS {
            for side in w.discuss(root, "web").await? {
                let there = if side.committee() == "ios" {
                    "web"
                } else {
                    "ios"
                };
                let thread = side.root.seq.0;
                for key in NOTICES {
                    let value = match key {
                        meta::DELIVERY_CHECK => json!({"state": "stuck", "seqs": [thread]}),
                        meta::HOSTED_APPROVAL => json!(true),
                        _ => json!({"thread": thread, "label": "rm -r build"}),
                    };
                    for kind in REPLIES {
                        let notice = || {
                            side.reply(kind.clone(), "the terminal of this machine waits")
                                .to(Address::Chair)
                                .with_meta(key, value.clone())
                        };
                        w.stays(notice()).await;
                        w.stays(notice().with_meta("x", 1.into())).await;
                        w.stays(notice().with_meta(meta::SEEN, "lots".into())).await;
                    }
                }
                let mut heard = w.events(there).await;
                heard.retain(|e| e.from == Address::Committee);
                let heard = serde_json::to_string(&heard)?;
                assert!(!heard.contains("terminal") && !heard.contains("rm -r"));
            }
        }
        Ok(())
    })
    .await;
}

/// A message that names a seat elsewhere is no reply, also a machine's notice.
#[tokio::test]
async fn a_notice_that_names_a_seat_goes_where_any_message_does() {
    on_both(async |w: World| {
        w.call_office().await?;
        let [_, lab] = w.discuss(Kind::Question, "lab").await?;
        let [ios, _] = w.discuss(Kind::Question, "web").await?;
        for key in NOTICES {
            for kind in REPLIES {
                let notice = |side: &Side, name: &str| {
                    side.reply(kind.clone(), "stuck")
                        .with_meta(key, json!({}))
                        .with_meta(meta::INTENDED, name.into())
                };
                // A person's goes to the seat, or calls the office's secretary
                // in this thread. An agent's goes to the desk.
                let secretary = "office::senator::secretary";
                let thread = lab.root.seq;
                for (event, committee, to, thread) in [
                    (notice(&lab, "ios::chair"), "ios", Address::Chair, None),
                    (
                        notice(&lab, secretary),
                        "lab",
                        senator("codex-office"),
                        Some(thread),
                    ),
                    (
                        notice(&ios, "web::chair"),
                        "ios",
                        Address::Speaker,
                        Some(ios.root.seq),
                    ),
                ] {
                    let who = if event.from == senator("bob") {
                        "bob"
                    } else {
                        "alice"
                    };
                    let stored = w.send(event.clone()).await?;
                    assert_eq!(
                        (&stored.committee, stored.to.as_slice(), stored.thread),
                        (&at(committee), &[to][..], thread)
                    );
                    assert_eq!(w.send_as(who, event).await?, (stored, true));
                }
            }
        }
        Ok(())
    })
    .await;
}

/// What a note may set as a duty is judged on the note's own committee, and a
/// request to oneself by where it goes.
#[tokio::test]
async fn an_intended_seat_passes_no_rule_by() {
    on_both(async |w: World| {
        let duty = |seat: &str| {
            say("ios", "bob", "duty")
                .with_meta(
                    meta::DUTY,
                    json!({"senator": "bob-agent", "duty": "reviews"}),
                )
                .with_meta(meta::INTENDED, seat.into())
        };
        w.send(say("ios", "bob-agent", "ready")).await?;
        let (status, why) = w.refused(duty("web::chair")).await;
        assert_eq!(status, 400, "{why}");
        assert!(why.contains("meta.duty belongs on ios"), "{why}");
        w.send(duty("ios::senator::worker")).await?;

        // Only the chair may ask itself.
        let mut own = say("ios", "bob-agent", "mine");
        own.kind = Kind::Request;
        let elsewhere = own.clone();
        let there = elsewhere.with_meta(meta::INTENDED, "ios::senator::bob-agent".into());
        for own in [own.to(senator("bob-agent")), there] {
            let (status, why) = w.refused(own).await;
            assert_eq!(status, 403, "{why}");
        }
        Ok(())
    })
    .await;
}

/// It needs this very thread: a seat takes over the thread it is named in.
#[tokio::test]
async fn a_participant_can_still_hand_the_thread_on() {
    on_both(async |w: World| {
        for side in w.discuss(Kind::Question, "web").await? {
            let handed = side.reply(Kind::Note, "yours now").to(senator("worker"));
            let handed = handed.with_meta(meta::HANDED_TO, "worker".into());
            w.stays(handed).await;
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_refused_reply_does_not_finish_the_delivery_of_the_root() {
    on_both(async |w: World| {
        let side = w.cut_off("cut off").await?;
        let plain = side.reply(Kind::Note, "still there?");
        let keyed = plain.clone().with_id(EventId::new());
        assert_eq!(w.refused(keyed.with_meta("x", 1.into())).await.0, 400);
        let unseen = plain.clone().with_id(EventId::new());
        let unseen = unseen.with_meta(meta::SEEN, "lots".into());
        assert_eq!(w.refused(unseen).await.0, 400);
        assert_eq!(w.refused(side.by_secretary("for it")).await.0, 403);
        let notice = plain.clone().with_id(EventId::new());
        w.stays(notice.with_meta(meta::DELIVERY_CHECK, json!({})))
            .await;
        // Nor does one refused because the other committee is private now.
        w.hide("web", true).await?;
        assert_eq!(w.refused(plain.clone()).await.0, 404);
        w.hide("web", false).await?;

        // A valid one does.
        w.send(plain).await?;
        let copy = w.copy("web", &side.root).await.expect("finished");
        let last = w.events("web").await.pop().unwrap();
        assert_eq!(
            (last.body.as_str(), last.thread),
            ("still there?", Some(copy.seq))
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_retry_keeps_its_first_answer() {
    on_both(async |w: World| {
        for root in ROOTS {
            let [here, there] = w.discuss(root, "web").await?;
            for (side, other) in [(&here, &there), (&there, &here)] {
                // Stored here only, as earlier versions did.
                let next = w.events(side.committee()).await.last().unwrap().seq.0 + 4;
                let mut kept = Vec::new();
                for earlier in [
                    side.reply(Kind::Answer, "early").with_meta("x", 1.into()),
                    side.reply(Kind::Answer, "early")
                        .with_meta(meta::SEEN, "lots".into()),
                    // The thread reaches what it named with the next one.
                    side.reply(Kind::Answer, "early")
                        .with_meta(meta::SEEN, next.into()),
                    side.by_secretary("early")
                        .with_meta(meta::TAKEOVER, true.into()),
                ] {
                    let stored = w.admin.append(earlier.clone()).await?.event;
                    let before = w.all().await;
                    let again = w.send_as("alice", earlier.clone()).await?;
                    assert_eq!(again, (stored.clone(), true));
                    kept.push((earlier.clone(), stored));
                    let mut changed = earlier;
                    changed.body = "other words".into();
                    assert_eq!(w.send(changed.clone()).await.unwrap_err().status(), 409);
                    changed.meta.clear();
                    assert_eq!(w.send(changed).await.unwrap_err().status(), 409);
                    assert_eq!(w.all().await, before);
                }
                // Also the one that would be delivered by now.
                let reached = w.log.get(&side.root.committee, Seq(next)).await?;
                assert_eq!(reached.unwrap().thread, Some(side.root.seq));
                let before = w.all().await;
                for (earlier, stored) in kept {
                    assert_eq!(w.send_as("alice", earlier).await?, (stored, true));
                }
                assert_eq!(w.all().await, before);
                // One that was delivered.
                let reply = side.reply(Kind::Answer, "delivered");
                let receipt = w.delivered(reply.clone(), other).await;
                assert_eq!(receipt.seq.0, next + 1);
                let before = w.all().await;
                let again = w.send_as("alice", reply.clone()).await?;
                assert_eq!(again, (receipt, true));
                let keyed = reply.with_meta("x", 1.into());
                assert_eq!(w.send(keyed).await.unwrap_err().status(), 409);
                assert_eq!(w.all().await, before);
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_refusal_says_nothing_about_the_other_committee() {
    on_both(async |w: World| {
        let [here, _] = w.discuss(Kind::Question, "web").await?;
        let ask = || {
            let keyed = here.reply(Kind::Note, "a").with_meta("x", 1.into());
            let unseen = here.reply(Kind::Note, "b");
            let unseen = unseen.with_meta(meta::SEEN, 1.into());
            [keyed, unseen, here.by_secretary("c")]
        };
        let mut open = Vec::new();
        for event in ask() {
            let told = w.refused(event).await;
            assert!(!told.1.contains("web"), "{told:?}");
            open.push(told);
        }
        // Somebody who may not write here learns nothing about the thread.
        for event in ask() {
            for (who, from) in [("carol", "carol-agent"), ("bob", "ios-lead")] {
                let mut event = event.clone();
                event.from = senator(from);
                let mut plain = event.clone();
                plain.meta.clear();
                plain.on_behalf_of = None;
                plain.thread = Some(Seq(9999));
                let before = w.all().await;
                let told = w.send_as(who, event).await.unwrap_err();
                assert_eq!(told, w.send_as(who, plain).await.unwrap_err());
                assert_eq!(told.status(), 403);
                assert_eq!(w.all().await, before);
            }
        }
        // Private or archived, the other side changes none of these answers.
        w.hide("web", true).await?;
        for (event, told) in ask().into_iter().zip(&open) {
            assert_eq!(&w.refused(event).await, told);
        }
        w.hide("web", false).await?;
        w.archive("web").await?;
        for (event, told) in ask().into_iter().zip(&open) {
            assert_eq!(&w.refused(event).await, told);
        }
        // Nothing could be delivered to a side that cannot be told.
        let path = w.admin.senate_path().unwrap();
        let intended = Locator::at(path, at("web"), Address::Chair);
        let odd = say("ios", "ios-lead", "odd")
            .with_meta(meta::INTENDED, intended.to_string().into())
            .with_meta(meta::CHAIR_DISCUSSION, "nowhere to be found".into());
        let odd = w.admin.append(odd).await?.event;
        assert!(odd.is_chair_discussion());
        let odd = Side {
            root: odd,
            who: "ios-lead",
        };
        let keyed = odd.reply(Kind::Note, "aside").with_meta("x", 1.into());
        w.stays(keyed).await;
        w.stays(odd.by_secretary("aside")).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_mailbox_reply_of_a_participant_is_delivered() {
    on_both(async |w: World| {
        let [here, there] = w.discuss(Kind::Request, "web").await?;
        for (side, other) in [(&here, &there), (&there, &here)] {
            let reply = ThreadOperation::ReplyTo {
                to: "senator::worker".parse()?,
                body: "by mailbox".into(),
            };
            let reply = reply.append_command(
                side.root.committee.clone(),
                senator(side.who),
                side.root.seq,
                EventId::new(),
            );
            assert!(w.send(reply).await?.is_chair_discussion());
            let last = w.events(other.committee()).await.pop().unwrap();
            assert_eq!(
                (last.body.as_str(), last.thread),
                ("by mailbox", Some(other.root.seq))
            );
        }
        Ok(())
    })
    .await;
}
