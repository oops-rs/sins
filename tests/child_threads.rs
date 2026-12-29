#![cfg(feature = "host")]
//! In which threads a child Senate's office may write in the Senate above it.
//! Statuses have their own, stricter rule.
//!
//! The legitimate writes are shaped like those of a deployed child: answers,
//! notes about permission prompts, waits on a person and their end, notices
//! that a committee is archived, and questions its desk passes up.
//!
//! Every case runs on an in-memory store and on a SQLite one.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt as _;
use serde_json::{Value, json};
use sins::{
    Address, Appended, CommitteeId, Event, EventId, Kind, Locator, MirrorRef, Name, NewEvent,
    Origin, Principal, RosterConfig, SeatedAgent, SenatorName, Seq, StatusPayload, StatusState,
    ThreadSummary, WaitsOn,
    api::{AppendResponse, Heartbeat, RegisterChild, SetCommitteeVisibility, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerBuilder, ServerConfig, TokenConfig,
        host::{self, ops::roles, procedure::invoke},
        procedure::{AppendEvent, PutChair, ReadThreads, SetVisibility},
    },
    meta,
    storage::{CursorOwner, HeartbeatRecord, LogError, LogStore},
};
use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
type Stored<T> = std::result::Result<T, LogError>;

const REFUSED: &str = "may only write in threads it opened or that were addressed to it";

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn person(who: &str) -> Address {
    Address::senior(&name(who))
}

/// `<child>::<committee>::speaker`.
fn office(child: &str, committee: &str) -> Address {
    Address::child(name(child), at(committee))
}

fn event(kind: Kind, from: Address, body: &str) -> NewEvent {
    NewEvent::new(at("plans"), kind, from, body)
}

/// What a child's seat wrote below, as the child passes it up.
fn passed_up(kind: Kind, from: &Address, root: Seq, body: &str) -> NewEvent {
    event(kind, from.clone(), body)
        .to(person("alice"))
        .in_thread(root)
        .with_meta(
            meta::ANSWERED_BY,
            json!("/acme/north::ledger::senator::codex"),
        )
}

fn status(from: &Address, root: Seq, payload: &StatusPayload) -> NewEvent {
    event(Kind::Status, from.clone(), "")
        .in_thread(root)
        .with_meta(meta::STATUS, payload.value())
}

/// A seat below waits on `who`, as the child passes it up.
fn waits_on(from: &Address, root: Seq, who: &str) -> NewEvent {
    let mut wait = StatusPayload::new(StatusState::Suspended);
    wait.escalated_to = Some(name(who));
    wait.reason = Some("which one?".into());
    let mut up = status(from, root, &wait).with_meta(
        meta::ANSWERED_BY,
        json!("/acme/north::plans::senator::codex"),
    );
    up.body = "which one?".into();
    up
}

/// It no longer does.
fn takes_back(from: &Address, root: Seq) -> NewEvent {
    let mut over = StatusPayload::new(StatusState::Processing);
    over.withdraw = true;
    status(from, root, &over)
}

/// Forwards to a log and keeps the root of every thread that was read whole.
struct Watched {
    inner: Arc<dyn LogStore>,
    threads: Mutex<Vec<Seq>>,
    /// Leave behind what versions up to 0.8.0 did of a thread that a child
    /// opened and that is sent on: an origin they could not read, no receipt.
    older: AtomicBool,
    /// How many of the next reads of a whole thread wait for each other.
    together: Mutex<usize>,
    met: tokio::sync::Barrier,
}

impl Watched {
    fn as_stored(&self, mut event: NewEvent) -> Stored<NewEvent> {
        if self.older.load(Ordering::SeqCst) {
            if event.meta.contains_key(meta::FORWARDED_TO) {
                return Err(LogError::Invalid("an older version stops here".into()));
            }
            if let Some(origin) = event.meta.get_mut(meta::ORIGIN) {
                let writer = origin["locator"].as_str().unwrap();
                let writer = writer.strip_suffix("speaker").unwrap();
                let child = origin["child"].as_str().unwrap();
                *origin = json!({
                    "locator": format!("{writer}{child}"),
                    "thread": origin["thread"],
                });
            }
        }
        Ok(event)
    }
}

struct World {
    host: Option<Host>,
    log: Arc<Watched>,
    _dir: tempfile::TempDir,
}

fn people() -> Vec<Principal> {
    vec![
        Principal::new(name("alice")),
        Principal::new(name("bob")),
        Principal::new(name("carol")),
        Principal::new(name("dave")).with_committees([at("trips")]),
    ]
}

/// Alice is the Speaker of `acme` and owns the agents `scout` and `pilot`. Bob
/// and carol run child Senates. Dave may not use `plans`.
fn server(log: Arc<dyn LogStore>) -> ServerBuilder {
    let roster = RosterConfig {
        principals: people(),
        agents: ["scout", "pilot"]
            .map(|agent| SeatedAgent::new(agent.parse().unwrap(), name("alice")))
            .into(),
        speaker: Some("senator::alice".parse().unwrap()),
        ..Default::default()
    };
    let tokens = vec![TokenConfig::with_token(name("alice"), "test-only")];
    let mut config = ServerConfig::new(roster, tokens);
    config.name = Some(name("acme"));
    Server::builder(config, log)
}

async fn launch(log: Arc<dyn LogStore>) -> Result<Host> {
    let launched = host::launch(
        server(log),
        Some(name("alice")),
        ["bob", "carol"].map(name).into(),
        |_| Ok(()),
        async { Ok(()) },
    );
    Ok(Box::pin(launched).await?)
}

impl World {
    /// Bob's child `north` and carol's `south` are registered.
    async fn new(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let log = Arc::new(Watched {
            inner: sins::storage::connect(&url).await?,
            threads: Mutex::default(),
            older: AtomicBool::default(),
            together: Mutex::default(),
            met: tokio::sync::Barrier::new(2),
        });
        let w = Self {
            host: Some(launch(log.clone()).await?),
            log,
            _dir: dir,
        };
        w.register("bob", "north").await?;
        w.register("carol", "south").await?;
        Ok(w)
    }

    fn h(&self) -> &Host {
        self.host.as_ref().unwrap()
    }

    fn who(&self, person: &str) -> host::ops::Person {
        let id = match person {
            "alice" => self.h().local.as_ref().unwrap(),
            other => &self.h().managed[&name(other)],
        };
        id.identify(&self.h().requests).unwrap()
    }

    async fn restart(&mut self) -> Result {
        self.host.take().unwrap().runtime.shutdown().await?;
        self.host = Some(launch(self.log.clone()).await?);
        Ok(())
    }

    /// Starts again, with the handle that only a trusted host has.
    #[cfg(feature = "assembly")]
    async fn assembled(&mut self) -> Result<Arc<sins::Admin>> {
        self.host.take().unwrap().runtime.shutdown().await?;
        let launched = sins::engine::assembly::launch(
            server(self.log.clone()),
            sins::Administration::ServicesAndGovernance,
            Some(name("alice")),
            ["bob", "carol"].map(name).into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        let (host, admin) = Box::pin(launched).await?;
        self.host = Some(host);
        Ok(admin)
    }

    async fn register(&self, who: &str, child: &str) -> Reply<()> {
        let speaker = format!("/acme::senator::{who}").parse().unwrap();
        let ctx = self.h().requests.clone();
        let body = Ok(RegisterChild { speaker });
        let done = roles::put_child(ctx, self.who(who), Ok(child.into()), body);
        Box::pin(done).await?;
        Ok(())
    }

    async fn append(&self, who: &str, event: NewEvent) -> Reply<AppendResponse> {
        let who = self.who(who);
        Box::pin(invoke(&self.h().requests, &who, None, AppendEvent(event))).await
    }

    async fn say(&self, who: &str, event: NewEvent) -> Reply<Event> {
        Ok(self.append(who, event).await?.event)
    }

    /// Alice opens a thread to `to`.
    async fn opened(&self, kind: Kind, to: Address) -> Reply<Seq> {
        let root = event(kind, person("alice"), "how far is it?").to(to);
        Ok(self.say("alice", root).await?.seq)
    }

    /// Alice puts the thread `root` to `to` as well.
    async fn put_to(&self, root: Seq, to: &Address) -> Reply<()> {
        let more = event(Kind::Question, person("alice"), "what about you?");
        self.say("alice", more.to(to.clone()).in_thread(root))
            .await?;
        Ok(())
    }

    /// The task `root`, as the server shows it to a reader.
    async fn task(&self, root: Seq) -> ThreadSummary {
        let read = ReadThreads(at("plans"), Default::default());
        let alice = self.who("alice");
        let page = invoke(&self.h().requests, &alice, None, read);
        let page = Box::pin(page).await.unwrap();
        page.threads.into_iter().find(|t| t.root == root).unwrap()
    }

    /// `event` is answered with `status`, and nothing of it is kept.
    async fn turned_down(&self, who: &str, event: NewEvent, status: u16, words: &str) {
        let what = format!("{} in {:?}: {:?}", event.from, event.thread, event.meta);
        let (id, committee) = (event.id.clone(), event.committee.clone());
        let error = self.append(who, event).await.expect_err(&what);
        assert_eq!(error.status(), status, "{what}: {error:?}");
        assert!(error.message().contains(words), "{what}: {error:?}");
        let kept = self.log.inner.get_by_id(&committee, &id).await.unwrap();
        assert!(kept.is_none(), "{what} was stored");
    }

    async fn stored(&self, committee: &str) -> Vec<Event> {
        let log = &self.log.inner;
        log.read(&at(committee), Seq::ZERO, 500).await.unwrap()
    }

    /// `event` is refused as one in a thread that is none of the child's,
    /// and nothing of it is kept.
    async fn refused(&self, who: &str, event: NewEvent) {
        let (id, committee) = (event.id.clone(), event.committee.clone());
        let what = format!("{} in {:?}: {}", event.from, event.thread, event.body);
        let from = event.from.clone();
        let error = match self.append(who, event).await {
            Ok(stored) => panic!("{what} was stored: {:?}", stored.event),
            Err(error) => error,
        };
        assert_eq!(error.status(), 403, "{what}: {error:?}");
        assert_eq!(error.message(), format!("{from} {REFUSED}"), "{what}");
        let kept = self.log.inner.get_by_id(&committee, &id).await.unwrap();
        assert!(kept.is_none(), "{what} was stored");
    }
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

/// Everything a child says in a thread that concerns `from`, one of its
/// offices. `task`: the root is a question or a request to that office.
async fn says_everything(w: &World, who: &str, from: &Address, root: Seq, task: bool) -> Result {
    let up = |kind, body: &str| passed_up(kind, from, root, body);
    w.say(who, up(Kind::Answer, "half way")).await?;
    // A permission prompt below, and its end.
    for body in ["Waiting for approval: build", "Approved: build (by bob)"] {
        let prompt = up(Kind::Note, body).with_meta(meta::APPROVAL_WAIT, json!(true));
        w.say(who, prompt).await?;
    }
    // A seat waits on a person: a status, or a note where none is taken.
    let mut wait = StatusPayload::new(StatusState::Suspended);
    wait.escalated_to = Some(name("bob"));
    wait.reason = Some("which one?".into());
    let waits = w.append(who, status(from, root, &wait)).await;
    if task {
        waits?;
        let mut over = StatusPayload::new(StatusState::Processing);
        over.withdraw = true;
        w.say(who, status(from, root, &over)).await?;
    } else {
        assert!(waits.is_err(), "a status in a thread that is no task");
    }
    let asks = up(Kind::Note, "[senator::bob]: which one?")
        .with_meta(meta::RELAY_ASKED_PERSON, "bob".into());
    w.say(who, asks).await?;
    // Its committee is archived.
    w.say(who, up(Kind::Note, "The committee is archived."))
        .await?;
    // An answer after a later item, by somebody else.
    let later = event(Kind::Note, person("alice"), "and the rest?").in_thread(root);
    w.say("alice", later).await?;
    w.say(who, up(Kind::Answer, "all of it")).await?;
    Ok(())
}

#[tokio::test]
async fn a_child_writes_in_threads_put_to_it() {
    on_both(async |w| {
        for kind in [Kind::Question, Kind::Request, Kind::Note] {
            let task = kind != Kind::Note;
            // One child has an office for each committee.
            for committee in ["ledger", "plans"] {
                let north = office("north", committee);
                let root = w.opened(kind.clone(), north.clone()).await?;
                says_everything(&w, "bob", &north, root, task).await?;
            }
        }
        // By its qualified name: the Senate itself addresses the office.
        let named = event(Kind::Question, person("alice"), "and this?")
            .with_meta(meta::INTENDED, json!("north::ledger::speaker"));
        let root = w.say("alice", named).await?;
        assert_eq!(root.to, [office("north", "ledger")]);
        says_everything(&w, "bob", &office("north", "ledger"), root.seq, true).await
    })
    .await;
}

#[tokio::test]
async fn a_child_writes_in_a_thread_that_reached_it_in_the_middle() {
    on_both(async |w| {
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        let root = w.opened(Kind::Note, person("scout")).await?;
        let early = passed_up(Kind::Answer, &ledger, root, "too early");
        w.refused("bob", early.clone()).await;
        let put = |to: &Address| {
            event(Kind::Question, person("alice"), "what about you?")
                .to(person("scout"))
                .to(to.clone())
                .in_thread(root)
        };
        w.say("alice", put(&ledger)).await?;
        // The refusal did not use up the ID.
        w.say("bob", early).await?;
        says_everything(&w, "bob", &ledger, root, false).await?;
        // Only that office was asked, until the other one is as well.
        w.refused("bob", passed_up(Kind::Answer, &plans, root, "no"))
            .await;
        w.say("alice", put(&plans)).await?;
        says_everything(&w, "bob", &plans, root, false).await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_child_writes_in_threads_it_opened() {
    on_both(async |w| {
        // The desk below passes a question up.
        let forward = event(Kind::Question, office("north", "ledger"), "may we?")
            .to(person("scout"))
            .with_meta(
                meta::ORIGIN,
                json!({"locator": "/acme/north::ledger::senator::codex", "thread": 4}),
            )
            .with_meta(meta::ACTED_BY, json!("senator::bob"));
        let root = w.say("bob", forward).await?.seq;
        // The child opened it, so each of its offices may go on in it.
        for committee in ["ledger", "plans"] {
            let more = passed_up(Kind::Note, &office("north", committee), root, "please");
            w.say("bob", more).await?;
        }
        let other = passed_up(Kind::Answer, &office("south", "ledger"), root, "yes");
        w.refused("carol", other).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_child_does_not_write_in_threads_of_others() {
    on_both(async |w| {
        let north = office("north", "ledger");
        let foreign = [
            w.opened(Kind::Question, person("scout")).await?,
            w.opened(Kind::Note, person("bob")).await?,
            w.opened(Kind::Question, office("south", "ledger")).await?,
            w.opened(Kind::Question, office("north", "plans")).await?,
            // Not stored: the same words as for a thread that is.
            Seq(9_000),
        ];
        for root in foreign {
            for kind in [Kind::Answer, Kind::Note, Kind::Question, Kind::Request] {
                w.refused("bob", passed_up(kind, &north, root, "PLANTED"))
                    .await;
            }
            // A name that resolves to a seat on the same committee, and one
            // that resolves to another child.
            for named in ["senator::scout", "south::ledger::speaker"] {
                let named = passed_up(Kind::Note, &north, root, "PLANTED")
                    .with_meta(meta::INTENDED, json!(named));
                w.refused("bob", named).await;
            }
        }
        // To be named in the text, or as the one meant, is not to be addressed.
        let root = w.opened(Kind::Note, person("scout")).await?;
        let about = event(
            Kind::Note,
            person("alice"),
            "[north::ledger::speaker] knows",
        );
        w.say("alice", about.in_thread(root)).await?;
        w.refused("bob", passed_up(Kind::Note, &north, root, "PLANTED"))
            .await;
        // Nor does what the child wrote elsewhere open that thread to it.
        let own = w.opened(Kind::Question, north.clone()).await?;
        w.say("bob", passed_up(Kind::Answer, &north, own, "here"))
            .await?;
        w.refused("bob", passed_up(Kind::Note, &north, root, "PLANTED"))
            .await;
        Ok(())
    })
    .await;
}

/// A name may lead to another committee. There the message opens a thread of
/// its own, so the one it was written in does not matter.
#[tokio::test]
async fn the_thread_that_counts_is_the_one_it_is_stored_in() {
    on_both(async |w| {
        let hello = NewEvent::new(at("other"), Kind::Note, person("alice"), "hello");
        w.say("alice", hello).await?;
        let foreign = w.opened(Kind::Note, person("scout")).await?;
        let elsewhere = passed_up(Kind::Note, &office("north", "ledger"), foreign, "for you")
            .with_meta(meta::INTENDED, json!("other::senator::alice"));
        let stored = w.say("bob", elsewhere).await?;
        assert_eq!((stored.committee, stored.thread), (at("other"), None));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_renamed_child_goes_on_in_its_old_threads() {
    on_both(async |mut w| {
        let (old, new) = (office("north", "ledger"), office("north2", "ledger"));
        let asked = w.opened(Kind::Question, old.clone()).await?;
        let middle = w.opened(Kind::Note, person("scout")).await?;
        let put = event(Kind::Note, person("alice"), "you too").to(old.clone());
        w.say("alice", put.in_thread(middle)).await?;
        let forward = event(Kind::Question, old.clone(), "may we?").to(person("scout"));
        let forwarded = w.say("bob", forward).await?.seq;
        let mine = [asked, middle, forwarded];

        w.register("bob", "north2").await?;
        for restarted in [false, true] {
            if restarted {
                w.restart().await?;
            }
            for root in mine {
                for kind in [Kind::Answer, Kind::Note] {
                    w.say("bob", passed_up(kind, &new, root, "still here"))
                        .await?;
                }
                // The committee must be the same one.
                let other = office("north2", "plans");
                w.refused("bob", passed_up(Kind::Answer, &other, root, "no"))
                    .await;
                // Another account does not inherit them.
                let south = office("south", "ledger");
                w.refused("carol", passed_up(Kind::Answer, &south, root, "no"))
                    .await;
            }
            // A status still needs a task put to this very office.
            let done = StatusPayload::new(StatusState::Processing);
            let refused = w.say("bob", status(&new, asked, &done)).await.unwrap_err();
            assert_eq!(refused.status(), 403);
        }
        // Nor does a name that belongs to somebody else lead to its threads.
        let theirs = w.opened(Kind::Question, office("south", "ledger")).await?;
        w.refused("bob", passed_up(Kind::Answer, &new, theirs, "no"))
            .await;
        Ok(())
    })
    .await;
}

/// The old name can be somebody else's by now: the store of the Senate above
/// was set back, and another machine registered first.
#[tokio::test]
async fn an_old_name_that_changed_hands_opens_nothing() {
    on_both(async |mut w| {
        let root = w.opened(Kind::Question, office("north", "ledger")).await?;
        w.register("bob", "north2").await?;
        let new = office("north2", "ledger");
        w.say("bob", passed_up(Kind::Answer, &new, root, "yes"))
            .await?;

        for owner in [Some("carol"), None] {
            w.host.take().unwrap().runtime.shutdown().await?;
            let record = owner.map(|who| json!({"name": "north", "speaker": who}));
            w.log.inner.put_registry("child:north", record).await?;
            w.host = Some(launch(w.log.clone()).await?);
            w.refused("bob", passed_up(Kind::Answer, &new, root, "no"))
                .await;
        }
        Ok(())
    })
    .await;
}

/// The rule is newer than the log: what an earlier version stored stays, and
/// its author, who lost the reply, still gets it.
#[tokio::test]
async fn a_retry_gets_its_first_answer() {
    on_both(async |mut w| {
        let north = office("north", "ledger");
        let own = w.opened(Kind::Question, north.clone()).await?;
        let foreign = w.opened(Kind::Question, person("scout")).await?;
        let answer = passed_up(Kind::Answer, &north, own, "done");
        let first = w.append("bob", answer.clone()).await?;
        let again = w.append("bob", answer).await?;
        assert!(!first.duplicate && again.duplicate);
        assert_eq!(first.event, again.event);

        let before = passed_up(Kind::Answer, &north, foreign, "from before");
        w.host.take().unwrap().runtime.shutdown().await?;
        let stored = w.log.inner.append(before.clone()).await?.event;
        w.host = Some(launch(w.log.clone()).await?);
        let again = w.append("bob", before.clone()).await?;
        assert!(again.duplicate);
        assert_eq!(again.event, stored);
        // The same ID with other words is a conflict, as before.
        let mut changed = before;
        changed.body = "PLANTED".into();
        let conflict = w.append("bob", changed).await.unwrap_err();
        assert_eq!(conflict.status(), 409);
        // It opens nothing, neither the thread it is in nor one of its own.
        for root in [foreign, stored.seq] {
            w.refused("bob", passed_up(Kind::Answer, &north, root, "new"))
                .await;
        }
        Ok(())
    })
    .await;
}

/// The office `north::ledger` asks alice something on `plans`, and there is a
/// second committee, `trips`.
async fn asked(w: &World) -> Result<Event> {
    let open = NewEvent::new(at("trips"), Kind::Note, person("alice"), "hello");
    w.say("alice", open).await?;
    let question = event(Kind::Question, office("north", "ledger"), "how far is it?");
    Ok(w.say("bob", question.to(person("alice"))).await?)
}

/// Alice sends that thread on to scout on `trips`.
fn sent_on(root: &Event, id: &EventId) -> NewEvent {
    let to = "trips::senator::scout".parse().unwrap();
    let (authorize, note) = (false, None);
    let forward = ThreadOperation::Forward {
        to,
        authorize,
        note,
    };
    forward.append_command(at("plans"), person("alice"), root.seq, id.clone())
}

fn origin(root: &Event) -> Origin {
    let acme = "/acme".parse().unwrap();
    Origin {
        locator: Locator::at(acme, root.committee.clone(), root.from.clone()),
        thread: root.seq,
    }
}

/// How versions up to 0.8.0 wrote that origin, and could not read it.
fn unreadable(root: &Event) -> Value {
    json!({"locator": format!("/acme::plans::{}", root.from), "thread": root.seq})
}

/// One forward of `root`, and one receipt in its thread.
async fn sent_once(w: &World, root: &Event) -> Event {
    let there = w.stored("trips").await;
    let mut sent = there.into_iter().filter(|e| e.kind == Kind::Question);
    let forward = sent.next().unwrap();
    assert!(sent.next().is_none(), "sent on twice");
    assert_eq!(Origin::of(&forward), Some(origin(root)));
    let here = w.stored("plans").await;
    let receipts = (here.iter())
        .filter(|e| e.thread == Some(root.seq) && e.meta.contains_key(meta::FORWARDED_TO));
    assert_eq!(receipts.count(), 1);
    forward
}

#[tokio::test]
async fn a_question_of_a_child_can_be_sent_on() {
    on_both(async |mut w| {
        let root = asked(&w).await?;
        let command = sent_on(&root, &EventId::new());
        let first = w.say("alice", command.clone()).await?;
        assert_eq!(sent_once(&w, &root).await, first);
        // A version up to 0.8.0 reads where it is from, without the child.
        let origin = &first.meta[meta::ORIGIN];
        assert_eq!(origin["locator"], json!("/acme::plans::speaker"));
        assert_eq!(w.say("alice", command.clone()).await?, first);
        w.restart().await?;
        assert_eq!(w.say("alice", command).await?, first);
        sent_once(&w, &root).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn sending_on_that_an_older_version_left_half_done_is_finished() {
    on_both(async |mut w| {
        let root = asked(&w).await?;
        let command = sent_on(&root, &EventId::new());
        w.log.older.store(true, Ordering::SeqCst);
        let error = w.say("alice", command.clone()).await.unwrap_err();
        assert_eq!(error.status(), 409, "{error:?}");
        w.log.older.store(false, Ordering::SeqCst);
        w.restart().await?;
        let there = w.stored("trips").await;
        let older = there.iter().find(|e| e.kind == Kind::Question).unwrap();
        assert_eq!(older.meta[meta::ORIGIN], unreadable(&root));
        assert_eq!(&w.say("alice", command).await?, older);
        assert_eq!(&sent_once(&w, &root).await, older);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_answer_goes_back_to_the_child_that_asked() {
    on_both(async |mut w| {
        let root = asked(&w).await?;
        let answer = |to: &Event, body: &str| {
            NewEvent::new(at("trips"), Kind::Answer, person("alice"), body).in_thread(to.seq)
        };
        // Sent on and answered under an older version, which relayed nothing.
        w.host.take().unwrap().runtime.shutdown().await?;
        let log = w.log.inner.clone();
        let older = log
            .append(asked_again("trips", unreadable(&root)))
            .await?
            .event;
        log.append(answer(&older, "a mile")).await?;
        w.host = Some(launch(w.log.clone()).await?);
        let newer = asked_again("trips", origin(&root).value());
        let newer = w.say("alice", newer).await?;
        w.say("alice", answer(&newer, "two miles")).await?;
        let mut given = Vec::new();
        for _ in 0..200 {
            given = w.stored("plans").await;
            given.retain(|e| e.kind == Kind::Answer);
            if given.len() == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let bodies: Vec<_> = given.iter().map(|e| e.body.as_str()).collect();
        assert_eq!(bodies, ["a mile", "two miles"]);
        for answer in given {
            assert_eq!(answer.thread, Some(root.seq));
            assert_eq!(answer.to, [office("north", "ledger")]);
        }
        Ok(())
    })
    .await;
}

/// Alice makes `committee` private, for herself and bob.
async fn close_to_others(w: &World, committee: &str) -> Reply<()> {
    let change = SetCommitteeVisibility {
        private: true,
        members: Some(vec![name("alice"), name("bob")]),
        id: EventId::new(),
    };
    let change = SetVisibility(at(committee), change);
    Box::pin(invoke(&w.h().requests, &w.who("alice"), None, change)).await?;
    Ok(())
}

/// The Speaker's office asks what `root` asks again, on `committee`.
fn asked_again(committee: &str, origin: Value) -> NewEvent {
    NewEvent::new(at(committee), Kind::Question, Address::Speaker, "how far?")
        .to(person("scout"))
        .with_meta(meta::ORIGIN, origin)
        .with_meta(meta::ACTED_BY, json!("alice"))
}

#[tokio::test]
async fn both_forms_of_an_origin_are_one_request() {
    on_both(async |w| {
        let root = asked(&w).await?;
        let (older, newer) = (unreadable(&root), origin(&root).value());
        assert_ne!(older, newer);
        for (first, second) in [(&older, &newer), (&newer, &older)] {
            let first = asked_again("trips", first.clone());
            let again = first.clone().with_meta(meta::ORIGIN, second.clone());
            let stored = w.say("alice", first).await?;
            assert_eq!(w.say("alice", again.clone()).await?, stored);
            for other in [
                "/acme::plans::speaker",
                "/acme::plans::south::ledger::speaker",
            ] {
                let other = json!({"locator": other, "thread": root.seq});
                let other = again.clone().with_meta(meta::ORIGIN, other);
                assert_eq!(w.say("alice", other).await.unwrap_err().status(), 409);
            }
        }
        // The digests that version 0.8.0 stored for these two requests.
        for (id, origin, digest) in [
            (
                "01JGFJJZ000000000000000001",
                &older,
                "5e73c92944840a562ef234706dfcbac161d6cb2d9203c2266d4af88b4dda6039",
            ),
            (
                "01JGFJJZ000000000000000002",
                &json!({"locator": "/acme::plans::speaker", "thread": 1}),
                "da770ecf3919cdf88b08ab16386423220d2f296ea80e24e5a08408025d8f01ca",
            ),
        ] {
            let id: EventId = id.parse()?;
            let request = asked_again("trips", origin.clone()).with_id(id.clone());
            w.say("alice", request).await?;
            let key = format!("append-receipt:trips:{id}");
            let stored = w.log.inner.registry_value(&key).await?.unwrap();
            assert_eq!(stored["v1"], json!(digest));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_answer_on_a_private_committee_goes_to_no_child() {
    on_both(async |mut w| {
        let root = asked(&w).await?;
        let again = asked_again("plans", origin(&root).value());
        let again = w.say("alice", again).await?;
        close_to_others(&w, "plans").await?;
        let answer = event(Kind::Answer, person("alice"), "secret").in_thread(again.seq);
        w.say("alice", answer).await?;
        w.restart().await?;
        // The start looks for answers to send back. This one comes after it.
        let more = event(Kind::Answer, person("alice"), "secret too").in_thread(again.seq);
        w.say("alice", more).await?;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let stored = w.stored("plans").await;
        let to_child = |e: &&Event| e.to.contains(&office("north", "ledger"));
        assert_eq!(stored.iter().find(to_child), None);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_private_committee_does_not_stand_for_one_of_another_senate() {
    on_both(async |w| {
        asked(&w).await?;
        let open = NewEvent::new(at("ledger"), Kind::Note, person("alice"), "hello");
        w.say("alice", open).await?;
        close_to_others(&w, "ledger").await?;
        let asks = |locator: &str| {
            event(Kind::Question, office("north", "ledger"), "may we?")
                .to(person("scout"))
                .with_meta(meta::ORIGIN, json!({"locator": locator, "thread": 1}))
        };
        for below in ["senator::codex", "west::x::speaker"] {
            w.say("bob", asks(&format!("/acme/north::ledger::{below}")))
                .await?;
        }
        for here in ["/acme::ledger::speaker", "ledger::speaker"] {
            let error = w.append("bob", asks(here)).await.unwrap_err();
            assert_eq!(error.status(), 403, "{here}: {error:?}");
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_private_committee_answers_as_if_it_did_not_exist() {
    on_both(async |w| {
        let hide = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        let alice = w.who("alice");
        let hide = SetVisibility(at("payroll"), hide);
        Box::pin(invoke(&w.h().requests, &alice, None, hide)).await?;
        let salaries = NewEvent::new(at("payroll"), Kind::Note, person("alice"), "salaries");
        let there = w.say("alice", salaries).await?.seq;
        for root in [there, Seq(9_000)] {
            let mut planted = passed_up(Kind::Note, &office("north", "ledger"), root, "PLANTED");
            planted.committee = at("payroll");
            let error = w.say("bob", planted).await.unwrap_err();
            assert_eq!(
                (error.status(), error.message()),
                (404, "unknown committee payroll")
            );
        }
        assert!(
            w.stored("payroll")
                .await
                .iter()
                .all(|e| e.body != "PLANTED")
        );
        Ok(())
    })
    .await;
}

/// A private committee keeps to itself: what is said on it goes to no child
/// Senate, named in `to` or in `meta.intended`, in a new thread or an old one.
#[tokio::test]
async fn a_private_committee_writes_to_no_child() {
    on_both(async |w| {
        let north = office("north", "ledger");
        let before = event(Kind::Question, person("alice"), "how far is it?").to(north.clone());
        let first = w.append("alice", before.clone()).await?;
        let meant = event(Kind::Question, person("alice"), "and there?")
            .with_meta(meta::INTENDED, json!("north::ledger::speaker"));
        let meant_first = w.append("alice", meant.clone()).await?;
        let set = async |private| {
            let change = SetCommitteeVisibility {
                private,
                members: private.then(|| vec![name("alice"), name("bob")]),
                id: EventId::new(),
            };
            let change = SetVisibility(at("plans"), change);
            Box::pin(invoke(&w.h().requests, &w.who("alice"), None, change)).await
        };
        set(true).await?;
        let to_child = |kind| event(kind, person("alice"), "PLANTED").to(north.clone());
        let intended = event(Kind::Note, person("alice"), "PLANTED")
            .with_meta(meta::INTENDED, json!("north::ledger::speaker"));
        for said in [
            to_child(Kind::Question),
            to_child(Kind::Note).in_thread(first.event.seq),
            to_child(Kind::Note).to(person("bob")),
            intended,
        ] {
            let error = w.say("alice", said).await.unwrap_err();
            assert_eq!(
                (error.status(), error.message()),
                (
                    403,
                    "private committees cannot communicate with other committees or child Senates"
                )
            );
        }
        // Whoever lost the reply from before still gets it.
        for (sent, first) in [(before, &first), (meant, &meant_first)] {
            let again = w.append("alice", sent).await?;
            assert!(again.duplicate);
            assert_eq!(again.event, first.event);
        }
        // Its members go on among themselves, and a child after it is public.
        let own = event(Kind::Note, person("alice"), "for us").in_thread(first.event.seq);
        w.say("alice", own.to(person("bob"))).await?;
        assert!(w.stored("plans").await.iter().all(|e| e.body != "PLANTED"));
        set(false).await?;
        w.say("alice", to_child(Kind::Question)).await?;
        Ok(())
    })
    .await;
}

const NOT_ITS_THREAD: &str = "may only report on threads addressed to it";
const NOTHING_ELSE: &str = "it may hand it on for a decision or take that back";

/// A status needs a task put to that very office. One that was asked later in
/// the thread reports no progress on it and does not close it.
#[tokio::test]
async fn a_status_still_needs_a_task_of_that_office() {
    on_both(async |w| {
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        let task = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(task, &ledger).await?;
        let of_plans = w.opened(Kind::Question, plans).await?;
        for (root, words) in [(task, NOTHING_ELSE), (of_plans, NOT_ITS_THREAD)] {
            for state in [StatusState::Processing, StatusState::Archived] {
                let report = status(&ledger, root, &StatusPayload::new(state));
                w.turned_down("bob", report, 403, words).await;
            }
        }
        Ok(())
    })
    .await;
}

/// A thread was put to somebody, and later to a second committee of a child.
/// That committee may put its question to a person, who finds it in the inbox.
#[tokio::test]
async fn an_office_that_was_asked_later_puts_a_question_to_a_person() {
    on_both(async |mut w| {
        let plans = office("north", "plans");
        let alice = name("alice");
        for (kind, first) in [
            (Kind::Question, office("north", "ledger")),
            (Kind::Question, person("scout")),
            (Kind::Request, person("scout")),
        ] {
            let root = w.opened(kind, first).await?;
            let asks = waits_on(&plans, root, "alice");
            w.turned_down("bob", asks.clone(), 403, NOT_ITS_THREAD)
                .await;
            w.put_to(root, &plans).await?;
            // The refusal did not use up the ID.
            let stored = w.append("bob", asks.clone()).await?;
            assert!(!stored.duplicate);
            let seq = stored.event.seq;

            let task = w.task(root).await;
            assert_eq!(task.state, StatusState::Suspended);
            assert_eq!(task.waits(), Some(WaitsOn::Person));
            // It is there whatever she has seen, until she acts.
            let wait = task
                .waits_on_person(&alice, seq)
                .ok_or("not in her inbox")?;
            let held = wait.escalation.ok_or("no escalation")?;
            assert_eq!((&held.by, held.seq), (&plans, seq));
            assert_eq!(held.reason.as_deref(), Some("which one?"));
            assert!(wait.unread.is_none());
            let wait = task.waits_on_person(&alice, Seq(seq.0 - 1)).unwrap();
            let unread = wait.unread.ok_or("nothing unread")?;
            assert!(unread.escalated && unread.line == "which one?");
            assert!(task.waits_on_person(&name("bob"), Seq::ZERO).is_none());

            // She answers, and the thread waits on her no more.
            let word = event(Kind::Note, person("alice"), "the first").in_thread(root);
            w.say("alice", word).await?;
            let task = w.task(root).await;
            assert!(task.waits_on_person(&alice, Seq::ZERO).is_none());
            assert_eq!(task.state, StatusState::Processing);
            // Whoever lost the reply gets it, and she is not asked again.
            w.restart().await?;
            let again = w.append("bob", asks).await?;
            assert!(again.duplicate);
            assert_eq!(again.event, stored.event);
            assert_eq!(w.task(root).await.escalation, None);
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_office_that_was_asked_later_takes_only_its_own_question_back() {
    on_both(async |w| {
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        let root = w.opened(Kind::Question, ledger.clone()).await?;
        w.put_to(root, &plans).await?;
        let nothing = "waits on nobody for north::plans::speaker";
        w.turned_down("bob", takes_back(&plans, root), 409, nothing)
            .await;

        // Its own question may be put again, to somebody else too.
        w.say("bob", waits_on(&plans, root, "alice")).await?;
        w.say("bob", waits_on(&plans, root, "bob")).await?;
        assert_eq!(w.task(root).await.escalated_now(), Some(&name("bob")));
        let over = takes_back(&plans, root);
        let first = w.append("bob", over.clone()).await?;
        let task = w.task(root).await;
        assert_eq!(
            (task.state, &task.escalation),
            (StatusState::Processing, &None)
        );
        assert_eq!(task.waits(), Some(WaitsOn::Agents));
        // A retry gets its first answer, and a second one finds nothing.
        let again = w.append("bob", over).await?;
        assert!(again.duplicate);
        assert_eq!(again.event, first.event);
        w.turned_down("bob", takes_back(&plans, root), 409, nothing)
            .await;

        // The thread was answered before: it can go back to that.
        w.say("bob", passed_up(Kind::Answer, &ledger, root, "ten"))
            .await?;
        w.say("bob", waits_on(&plans, root, "alice")).await?;
        let mut over = StatusPayload::new(StatusState::Active);
        over.withdraw = true;
        w.say("bob", status(&plans, root, &over)).await?;
        assert!(w.task(root).await.is_settled());

        // Somebody else's stays.
        w.say("bob", waits_on(&ledger, root, "alice")).await?;
        for mine in [
            waits_on(&plans, root, "alice"),
            waits_on(&plans, root, "bob"),
        ] {
            let held = "already waits on alice for north::ledger::speaker";
            w.turned_down("bob", mine, 409, held).await;
        }
        w.turned_down("bob", takes_back(&plans, root), 409, nothing)
            .await;
        assert_eq!(w.task(root).await.escalation.unwrap().by, ledger);
        // An office that the root names is not held to this, as before.
        w.say("bob", takes_back(&ledger, root)).await?;
        w.say("bob", waits_on(&plans, root, "alice")).await?;
        w.say("bob", waits_on(&ledger, root, "alice")).await?;
        assert_eq!(w.task(root).await.escalation.unwrap().by, ledger);
        Ok(())
    })
    .await;
}

/// It may put its question to the chair here as well, by the same rules.
#[tokio::test]
async fn an_office_that_was_asked_later_puts_a_question_to_the_chair() {
    on_both(async |w| {
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        let root = w.opened(Kind::Question, person("scout")).await?;
        for asked in [&ledger, &plans] {
            w.put_to(root, asked).await?;
        }
        let mut asks = StatusPayload::new(StatusState::Suspended);
        asks.waiting_on = Some(Address::Chair);
        let asked = w.say("bob", status(&plans, root, &asks)).await?;
        assert_eq!(asked.to, [Address::Chair]);
        let task = w.task(root).await;
        let waiting = task.waiting.as_ref().map(|w| (&w.on, &w.by));
        assert_eq!(waiting, Some((&Address::Chair, &plans)));

        let held = "already waits on chair for north::plans::speaker";
        for another in [
            waits_on(&ledger, root, "alice"),
            status(&ledger, root, &asks),
        ] {
            w.turned_down("bob", another, 409, held).await;
        }
        let nothing = "waits on nobody for north::ledger::speaker";
        w.turned_down("bob", takes_back(&ledger, root), 409, nothing)
            .await;
        w.say("bob", takes_back(&plans, root)).await?;
        let task = w.task(root).await;
        assert_eq!((task.waiting, task.state), (None, StatusState::Processing));

        // Once the chair has decided, the thread is free again. Who chairs is
        // no matter of the thread: scout was the first agent to speak in it.
        let word = |from| event(Kind::Note, person(from), "ten").in_thread(root);
        w.say("alice", word("scout")).await?;
        let put = PutChair {
            committee: at("plans"),
            senator: "pilot".parse().unwrap(),
            acted_by: None,
        };
        Box::pin(invoke(&w.h().requests, &w.who("alice"), None, put)).await?;
        w.say("bob", status(&plans, root, &asks)).await?;
        w.say("alice", word("scout")).await?;
        assert!(w.task(root).await.waiting.is_some(), "scout does not chair");
        w.turned_down("bob", waits_on(&ledger, root, "alice"), 409, held)
            .await;
        w.say("alice", word("pilot")).await?;
        assert_eq!(w.task(root).await.waiting, None);
        w.say("bob", waits_on(&ledger, root, "alice")).await?;
        Ok(())
    })
    .await;
}

/// What somebody else delivered in the thread still awaits acceptance when the
/// office has taken its question back.
#[tokio::test]
async fn an_office_that_was_asked_later_leaves_what_awaits_acceptance() {
    on_both(async |w| {
        let (scout, plans) = (person("scout"), office("north", "plans"));
        let mut done = StatusPayload::new(StatusState::Active);
        done.awaiting_acceptance = true;
        for (delivered_first, back_to) in [
            (true, StatusState::Processing),
            (false, StatusState::Processing),
            (true, StatusState::Active),
        ] {
            let root = w.opened(Kind::Question, scout.clone()).await?;
            w.put_to(root, &plans).await?;
            let answer = event(Kind::Answer, scout.clone(), "ten").in_thread(root);
            let deliver = [answer, status(&scout, root, &done)];
            let asks = waits_on(&plans, root, "alice");
            if delivered_first {
                for event in deliver {
                    w.say("alice", event).await?;
                }
                w.say("bob", asks).await?;
            } else {
                w.say("bob", asks).await?;
                for event in deliver {
                    w.say("alice", event).await?;
                }
            }
            assert_eq!(w.task(root).await.waits(), Some(WaitsOn::Person));
            let mut over = StatusPayload::new(back_to);
            over.withdraw = true;
            w.say("bob", status(&plans, root, &over)).await?;
            let task = w.task(root).await;
            assert!(task.awaiting_acceptance, "{delivered_first} {back_to}");
            let owner = person("alice");
            assert_eq!(task.waits(), Some(WaitsOn::Acceptance { owner }));
        }
        Ok(())
    })
    .await;
}

/// Whom it may name can change after it was stored. A retry is still that
/// event, and another one under its ID is not.
#[cfg(feature = "assembly")]
#[tokio::test]
async fn a_stored_question_gets_its_answer_when_the_person_lost_access() {
    on_both(async |mut w| {
        let admin = w.assembled().await?;
        let plans = office("north", "plans");
        let root = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(root, &plans).await?;
        let asks = waits_on(&plans, root, "carol");
        let first = w.append("bob", asks.clone()).await?;
        let mut fewer = people();
        fewer[2] = Principal::new(name("carol")).with_committees([at("trips")]);
        admin.set_principals(fewer).await?;

        let again = w.append("bob", asks.clone()).await?;
        assert!(again.duplicate);
        assert_eq!(again.event, first.event);
        let other = waits_on(&plans, root, "alice").with_id(asks.id);
        assert_eq!(w.append("bob", other).await.unwrap_err().status(), 409);
        let more = waits_on(&plans, root, "carol");
        w.turned_down("bob", more, 403, "carol is none of them")
            .await;
        Ok(())
    })
    .await;
}

/// What the trusted host writes itself is not held to what an office may.
#[cfg(feature = "assembly")]
#[tokio::test]
async fn the_host_writes_for_an_office_that_was_asked_later() {
    on_both(async |mut w| {
        let admin = w.assembled().await?;
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        let root = w.opened(Kind::Question, ledger.clone()).await?;
        w.put_to(root, &plans).await?;
        w.say("bob", waits_on(&ledger, root, "alice")).await?;
        let asks = waits_on(&plans, root, "bob");
        w.turned_down("bob", asks.clone(), 409, "already waits on alice")
            .await;
        admin.append(asks).await?;
        assert_eq!(w.task(root).await.escalation.unwrap().by, plans);
        Ok(())
    })
    .await;
}

/// A thread that is closed or parked by somebody would come out of that when
/// the office takes its question back.
#[tokio::test]
async fn an_office_that_was_asked_later_opens_no_thread_again() {
    on_both(async |w| {
        let plans = office("north", "plans");
        for state in [StatusState::Archived, StatusState::Suspended] {
            let root = w.opened(Kind::Question, person("scout")).await?;
            w.put_to(root, &plans).await?;
            let shut = status(&person("alice"), root, &StatusPayload::new(state));
            w.say("alice", shut).await?;
            let words = format!("thread #{root} is {state}");
            for more in [waits_on(&plans, root, "alice"), takes_back(&plans, root)] {
                let words = if more.body.is_empty() {
                    "waits on nobody"
                } else {
                    &words
                };
                w.turned_down("bob", more, 409, words).await;
            }
            assert_eq!(w.task(root).await.state, state);
        }
        // Closed while it waits: there is nothing left to take back.
        let root = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(root, &plans).await?;
        w.say("bob", waits_on(&plans, root, "alice")).await?;
        let shut = StatusPayload::new(StatusState::Archived);
        w.say("alice", status(&person("alice"), root, &shut))
            .await?;
        w.turned_down("bob", takes_back(&plans, root), 409, "waits on nobody")
            .await;
        assert_eq!(w.task(root).await.state, StatusState::Archived);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_office_that_was_asked_later_reports_nothing_else() {
    on_both(async |w| {
        let plans = office("north", "plans");
        let root = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(root, &plans).await?;
        // Whom it may ask is what it is for every office of a child.
        let nobody = waits_on(&plans, root, "zed");
        w.turned_down("bob", nobody, 400, "names a person of this Senate")
            .await;
        let stranger = waits_on(&plans, root, "dave");
        w.turned_down("bob", stranger, 403, "dave is none of them")
            .await;

        w.say("bob", waits_on(&plans, root, "alice")).await?;
        let before = w.task(root).await;
        let extras = [
            json!({"title": "PLANTED"}),
            json!({"steps": [{"id": "1", "label": "PLANTED"}]}),
            json!({"steps": []}),
            json!({"links": [{"label": "PLANTED", "url": "https://example.invalid"}]}),
            json!({"phase": "PLANTED"}),
            json!({"artifacts": [{"label": "commit", "value": "PLANTED"}]}),
            json!({"next_owner": "senator::scout"}),
            json!({"awaiting_acceptance": true}),
            json!({"takeover": "bob"}),
            json!({"session": "PLANTED"}),
        ];
        let asks = json!({"state": "suspended", "escalated_to": "alice"});
        let asks_chair = json!({"state": "suspended", "waiting_on": "chair"});
        let over = json!({"state": "processing", "withdraw": true});
        let mut refused = vec![
            json!({"state": "processing"}),
            json!({"state": "active"}),
            json!({"state": "suspended"}),
            json!({"state": "archived"}),
            json!({"state": "archived", "withdraw": true}),
            json!({"state": "archived", "escalated_to": "alice"}),
            json!({"state": "processing", "escalated_to": "alice"}),
            json!({"state": "processing", "waiting_on": "chair"}),
        ];
        for allowed in [asks.clone(), asks_chair, over] {
            for extra in &extras {
                let mut both = allowed.clone();
                let extra = extra.as_object().unwrap().clone();
                both.as_object_mut().unwrap().extend(extra);
                refused.push(both);
            }
        }
        let report = |payload: &Value| {
            event(Kind::Status, plans.clone(), "")
                .in_thread(root)
                .with_meta(meta::STATUS, payload.clone())
        };
        for payload in &refused {
            // Neither of these with a takeover is a status at all.
            let takeover = payload.get("takeover").is_some();
            let (status, words) = if takeover && payload["withdraw"] == true {
                (400, "a withdrawal")
            } else if takeover && payload.get("waiting_on").is_some() {
                (400, "waiting_on says who decides next")
            } else {
                (403, NOTHING_ELSE)
            };
            w.turned_down("bob", report(payload), status, words).await;
        }
        // Nor may the message around it say more.
        for more in [
            report(&asks).to(office("south", "ledger")),
            report(&asks).with_meta(meta::INTENDED, json!("trips::senator::alice")),
            report(&asks).with_meta(meta::FORWARDED_TO, json!("PLANTED")),
        ] {
            w.turned_down("bob", more, 403, NOTHING_ELSE).await;
        }
        assert_eq!(w.task(root).await, before);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn only_that_office_was_asked_later_and_not_by_itself() {
    on_both(async |w| {
        let (ledger, plans) = (office("north", "ledger"), office("north", "plans"));
        // Another office, and the same one under a new name.
        let root = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(root, &plans).await?;
        w.register("bob", "north2").await?;
        for other in [ledger.clone(), office("north2", "plans")] {
            let asks = waits_on(&other, root, "alice");
            w.turned_down("bob", asks, 403, NOT_ITS_THREAD).await;
        }
        let asks = waits_on(&office("south", "plans"), root, "alice");
        w.turned_down("carol", asks, 403, NOT_ITS_THREAD).await;

        // The child asks scout something, and puts that to itself.
        let own = event(Kind::Question, ledger.clone(), "may we?").to(person("scout"));
        let own = w.say("bob", own).await?.seq;
        for from in [&ledger, &office("north2", "ledger")] {
            let note = event(Kind::Note, from.clone(), "you too").in_thread(own);
            w.say("bob", note.to(ledger.clone()).to(plans.clone()))
                .await?;
        }
        for from in [&ledger, &plans] {
            let asks = waits_on(from, own, "alice");
            w.turned_down("bob", asks, 403, NOT_ITS_THREAD).await;
        }

        // A thread that is no task stays one, whoever is asked later.
        for (kind, to) in [(Kind::Note, "scout"), (Kind::Question, "carol")] {
            let root = w.opened(kind, person(to)).await?;
            w.put_to(root, &plans).await?;
            let asks = waits_on(&plans, root, "alice");
            w.turned_down("bob", asks, 400, "is not the root of a task thread")
                .await;
        }
        Ok(())
    })
    .await;
}

/// Both offices find the thread free. The committee's writer takes one.
#[tokio::test]
async fn two_offices_that_ask_at_the_same_time_do_not_replace_each_other() {
    on_both(async |w| {
        let (plans, south) = (office("north", "plans"), office("south", "ledger"));
        let root = w.opened(Kind::Question, person("scout")).await?;
        w.put_to(root, &plans).await?;
        w.put_to(root, &south).await?;
        // Each reads the thread before either of them writes.
        *w.log.together.lock().unwrap() = 2;
        let (one, other) = tokio::join!(
            w.append("bob", waits_on(&plans, root, "alice")),
            w.append("carol", waits_on(&south, root, "alice")),
        );
        assert_eq!(*w.log.together.lock().unwrap(), 0);
        let (stored, refused) = match (one, other) {
            (Ok(stored), Err(refused)) | (Err(refused), Ok(stored)) => (stored, refused),
            both => panic!("not one of them: {both:?}"),
        };
        assert_eq!(refused.status(), 409);
        let held = w.task(root).await.escalation.unwrap();
        assert_eq!((held.by, held.seq), (stored.event.from, stored.event.seq));
        Ok(())
    })
    .await;
}

/// A child puts nothing new to a person on a private committee. What waited
/// there before can still be taken back by a member.
#[tokio::test]
async fn an_office_that_was_asked_later_gains_nothing_on_a_private_committee() {
    on_both(async |w| {
        let (plans, south) = (office("north", "plans"), office("south", "ledger"));
        let free = w.opened(Kind::Question, person("scout")).await?;
        let waits = w.opened(Kind::Question, person("scout")).await?;
        for root in [free, waits] {
            w.put_to(root, &plans).await?;
            w.put_to(root, &south).await?;
        }
        let asks = waits_on(&plans, waits, "alice");
        let first = w.append("bob", asks.clone()).await?;
        close_to_others(&w, "plans").await?;

        // Carol is no member, and learns nothing.
        let asks_too = waits_on(&south, free, "alice");
        w.turned_down("carol", asks_too, 404, "unknown committee plans")
            .await;
        // Bob is one.
        for root in [free, waits] {
            let more = waits_on(&plans, root, "alice");
            w.turned_down("bob", more, 409, "is on a private committee")
                .await;
        }
        let again = w.append("bob", asks).await?;
        assert!(again.duplicate);
        assert_eq!(again.event, first.event);
        w.say("bob", takes_back(&plans, waits)).await?;
        assert_eq!(w.task(waits).await.escalation, None);
        Ok(())
    })
    .await;
}

/// The root alone settles most writes, however long the thread is. The rest
/// of the thread is read once where the root does not.
#[tokio::test]
async fn a_long_thread_is_read_only_when_its_root_does_not_settle_it() {
    on_both(async |w| {
        let north = office("north", "ledger");
        let own = w.opened(Kind::Note, north.clone()).await?;
        let foreign = w.opened(Kind::Note, person("scout")).await?;
        let reads = async |who, event: NewEvent| {
            w.log.threads.lock().unwrap().clear();
            let done = w.append(who, event).await.is_ok();
            (done, w.log.threads.lock().unwrap().len())
        };
        let alices = event(Kind::Note, person("alice"), "a word");
        let (_, usual) = reads("alice", alices.in_thread(own)).await;
        let word = |root| passed_up(Kind::Note, &north, root, "a word");
        assert_eq!(reads("bob", word(own)).await, (true, usual));
        assert_eq!(reads("bob", word(foreign)).await, (false, 1));
        let put = event(Kind::Note, person("alice"), "you too").to(north.clone());
        w.say("alice", put.in_thread(foreign)).await?;
        assert_eq!(reads("bob", word(foreign)).await, (true, usual + 1));
        Ok(())
    })
    .await;
}

#[async_trait]
impl LogStore for Watched {
    fn supports_organization_id(&self) -> bool {
        self.inner.supports_organization_id()
    }
    async fn close(&self) -> Stored<()> {
        self.inner.close().await
    }
    async fn append(&self, event: NewEvent) -> Stored<Appended> {
        self.inner.append(self.as_stored(event)?).await
    }
    async fn append_bound(
        &self,
        event: NewEvent,
        bindings: &[(String, Value)],
    ) -> Stored<Option<Appended>> {
        let event = self.as_stored(event)?;
        self.inner.append_bound(event, bindings).await
    }
    async fn put_registry(&self, key: &str, value: Option<Value>) -> Stored<()> {
        self.inner.put_registry(key, value).await
    }
    async fn insert_registry(&self, key: &str, value: Value) -> Stored<bool> {
        self.inner.insert_registry(key, value).await
    }
    async fn bind_registry(&self, entries: &[(String, Value)]) -> Stored<bool> {
        self.inner.bind_registry(entries).await
    }
    async fn registry(&self, prefix: &str) -> Stored<Vec<(String, Value)>> {
        self.inner.registry(prefix).await
    }
    async fn registry_value(&self, key: &str) -> Stored<Option<Value>> {
        self.inner.registry_value(key).await
    }
    async fn read(&self, c: &CommitteeId, after: Seq, limit: usize) -> Stored<Vec<Event>> {
        self.inner.read(c, after, limit).await
    }
    async fn get(&self, c: &CommitteeId, seq: Seq) -> Stored<Option<Event>> {
        self.inner.get(c, seq).await
    }
    async fn get_by_id(&self, c: &CommitteeId, id: &EventId) -> Stored<Option<Event>> {
        self.inner.get_by_id(c, id).await
    }
    async fn head(&self, c: &CommitteeId) -> Stored<Seq> {
        self.inner.head(c).await
    }
    async fn committees(&self) -> Stored<Vec<CommitteeId>> {
        self.inner.committees().await
    }
    async fn cursor(&self, c: &CommitteeId, o: &CursorOwner, name: &str) -> Stored<Option<Seq>> {
        self.inner.cursor(c, o, name).await
    }
    async fn set_cursor(
        &self,
        c: &CommitteeId,
        o: &CursorOwner,
        name: &str,
        seq: Seq,
    ) -> Stored<()> {
        self.inner.set_cursor(c, o, name, seq).await
    }
    async fn epoch(&self) -> Stored<String> {
        self.inner.epoch().await
    }
    async fn thread(&self, c: &CommitteeId, root: Seq) -> Stored<Vec<Event>> {
        self.threads.lock().unwrap().push(root);
        let events = self.inner.thread(c, root).await;
        let waits = {
            let mut together = self.together.lock().unwrap();
            let waits = *together > 0;
            *together = together.saturating_sub(1);
            waits
        };
        if waits {
            self.met.wait().await;
        }
        events
    }
    async fn bindings(&self) -> Stored<Vec<Event>> {
        self.inner.bindings().await
    }
    async fn search(&self, c: &CommitteeId, query: &str, limit: usize) -> Stored<Vec<Event>> {
        self.inner.search(c, query, limit).await
    }
    async fn put_mirror(&self, mirror: MirrorRef) -> Stored<()> {
        self.inner.put_mirror(mirror).await
    }
    async fn mirrors_of_seq(
        &self,
        c: &CommitteeId,
        seq: Seq,
        platform: &str,
    ) -> Stored<Vec<MirrorRef>> {
        self.inner.mirrors_of_seq(c, seq, platform).await
    }
    async fn mirror_of_message(&self, platform: &str, id: &str) -> Stored<Option<MirrorRef>> {
        self.inner.mirror_of_message(platform, id).await
    }
    async fn record_heartbeat(
        &self,
        c: &CommitteeId,
        beat: Heartbeat,
        at: DateTime<Utc>,
    ) -> Stored<()> {
        self.inner.record_heartbeat(c, beat, at).await
    }
    async fn heartbeats(&self, c: &CommitteeId) -> Stored<Vec<HeartbeatRecord>> {
        self.inner.heartbeats(c).await
    }
    async fn last_heartbeat(
        &self,
        c: &CommitteeId,
        agent: &SenatorName,
    ) -> Stored<Option<HeartbeatRecord>> {
        self.inner.last_heartbeat(c, agent).await
    }
}
