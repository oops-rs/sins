#![cfg(all(feature = "assembly", feature = "log"))]
//! A command that is sent again with the same ID gets its first receipt,
//! whatever has changed since: whom a name stands for, who chairs, who sits
//! where, what became of the thread or the committee. Nothing is stored twice,
//! and anything else under the ID is refused.
//!
//! Every case runs on an in-memory store and on a SQLite one.
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, atomic::Ordering::SeqCst},
};

use futures::FutureExt as _;
use serde_json::json;
use sins::{
    Address, Admin, Administration, CommitteeId, CommitteeSeatAction, Event, EventId, Kind,
    Locator, Name, NewEvent, Origin, Principal, RosterConfig, SeatedAgent, SenatorName, Seq,
    StatusPayload, StatusState,
    api::{
        AppointChair, Heartbeat, SetAlias, SetCommitteeArchive, SetCommitteeSeat,
        SetSecretaryScope, ThreadOperation,
    },
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{
            self,
            ops::{
                mandates,
                roles::{appoint_chair, set_secretary_scope},
            },
            procedure::invoke,
        },
        procedure::{
            AppendEvent, AssignAlias, DeleteAlias, Procedure, ReplaceSecretaries, ResolveProposal,
            SendHeartbeat, SetArchive, SetBotSeat, SetSeat, SetSeatPolicy, SetVisibility,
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

/// Every agent, all of them Alice's, and where each has a seat at first.
const SEATS: [(&str, &[&str]); 13] = [
    ("lead", &["ios"]),
    ("codex-worker", &["ios"]),
    ("aide", &["ios"]),
    ("codex-spare", &["ios"]),
    ("next", &["ios"]),
    ("clerk", &["ios", "web"]),
    ("web-lead", &["web"]),
    ("codex-web", &["web"]),
    ("codex-pal", &["web"]),
    ("solo", &["one"]),
    ("extra", &[]),
    ("codex-desk", &[]),
    ("codex-later", &[]),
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
fn event(committee: &str, kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(at(committee), kind, senator(from), body)
}
fn note(committee: &str, from: &str, body: &str) -> NewEvent {
    event(committee, Kind::Note, from, body)
}
fn meant_for(event: NewEvent, there: &str) -> NewEvent {
    event.with_meta(meta::INTENDED, there.into())
}
fn on_thread(operation: ThreadOperation, from: &str, root: &Event) -> NewEvent {
    operation.append_command(
        root.committee.clone(),
        senator(from),
        root.seq,
        EventId::new(),
    )
}

/// A command, and what its first call returned.
struct Sent {
    what: &'static str,
    command: NewEvent,
    receipt: Event,
}

struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    log: Arc<Gate>,
}

impl World {
    async fn open(log: Arc<Gate>, speaker: &str) -> Result<Self> {
        let people = ["alice", "bob"].map(name);
        let roster = RosterConfig {
            principals: people.iter().cloned().map(Principal::new).collect(),
            agents: SEATS
                .map(|(agent, _)| SeatedAgent::new(seat(agent), name("alice")))
                .into(),
            speaker: Some(format!("senator::{speaker}").parse()?),
            secretaries: [(seat("lead"), vec![seat("next")])].into(),
        };
        let tokens = people
            .iter()
            .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")));
        let mut config = ServerConfig::new(roster, tokens.collect());
        config.owners = vec![name(speaker)];
        let (host, admin) = assembly::launch(
            Server::builder(config, log.clone()),
            Administration::ServicesAndGovernance,
            Some(name(speaker)),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, admin, log })
    }

    /// `lead` chairs ios and `web-lead` web, both appointed, and `clerk` is
    /// the secretary of both. `helper` is an alias of `codex-worker` on ios, `pal` one of `codex-web` on web, and
    /// `@secretary` calls `codex-desk`.
    async fn new(log: Arc<Gate>) -> Result<Self> {
        let w = Self::open(log, "alice").await?;
        for (agent, committees) in SEATS {
            for committee in committees {
                w.join(committee, agent).await?;
            }
        }
        w.admin.set_appointed_authority(true).await?;
        w.cover(&["ios", "web"]).await?;
        w.appoint("ios", "lead").await?;
        w.appoint("web", "web-lead").await?;
        w.alias("ios", "helper", "codex-worker").await?;
        w.alias("web", "pal", "codex-web").await?;
        w.alias("office", "secretary", "codex-desk").await?;
        w.secretaries("alice", &["codex-desk"]).await?;
        Ok(w)
    }

    async fn restart(self, speaker: &str) -> Result<Self> {
        let Self { host, log, .. } = self;
        host.runtime.shutdown().await?;
        Self::open(log, speaker).await
    }

    fn local(&self) -> host::ops::Person {
        let local = self.host.local.as_ref().unwrap();
        local.identify(&self.host.requests).unwrap()
    }

    async fn call<P: Procedure>(&self, what: P) -> Reply<P::Output> {
        self.call_as("alice", what).await
    }

    async fn call_as<P: Procedure>(&self, who: &str, what: P) -> Reply<P::Output> {
        let who = &self.host.managed[&name(who)];
        let who = who.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &who, None, what)).await
    }

    /// Alice's machine sends `event`, for her or for one of her agents.
    async fn send(&self, event: NewEvent) -> Reply<(Event, bool)> {
        let sent = self.call(AppendEvent(event)).await?;
        Ok((sent.event, sent.duplicate))
    }

    async fn first(&self, event: NewEvent) -> Result<Event> {
        let what = format!("{event:?}");
        match self.send(event).await {
            Ok((stored, false)) => Ok(stored),
            other => Err(format!("{what}: {other:?}").into()),
        }
    }

    async fn beat(&self, committee: &str, agent: &str, left: bool) -> Reply<()> {
        let beat = Heartbeat {
            agent: seat(agent),
            dir: None,
            branch: None,
            sessions: u32::from(!left),
            cursor: Seq::ZERO,
            left,
            paused: false,
            hosted: None,
        };
        self.call(SendHeartbeat(at(committee), beat)).await
    }

    async fn join(&self, committee: &str, agent: &str) -> Result {
        self.first(note(committee, agent, "ready")).await?;
        Ok(self.beat(committee, agent, false).await?)
    }

    async fn appoint(&self, committee: &str, chair: &str) -> Reply<()> {
        let change = AppointChair {
            id: EventId::new(),
            committee: at(committee),
            senator: seat(chair),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        appoint_chair(&self.host.requests, &self.local(), change).await?;
        Ok(())
    }

    async fn cover(&self, committees: &[&str]) -> Reply<()> {
        let change = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat("clerk"),
            committees: committees.iter().map(|c| at(c)).collect(),
            acted_by: None,
            expected: None,
            unverified: false,
        };
        set_secretary_scope(&self.host.requests, &self.local(), change).await?;
        Ok(())
    }

    /// A standing mandate that covers ios and web.
    async fn mandate(&self) -> Result {
        self.mandate_named("apps").await
    }

    async fn mandate_named(&self, name: &str) -> Result {
        let mandate = json!({"name": name, "committees": ["ios", "web"], "participants": "all"});
        let mandate = serde_json::from_value(mandate)?;
        mandates::open(self.host.requests.clone(), self.local(), mandate).await?;
        Ok(())
    }

    async fn alias(&self, committee: &str, alias: &str, agent: &str) -> Reply<()> {
        let set = SetAlias {
            alias: seat(alias),
            initial: false,
            committee: Some(at(committee)),
            acted_by: None,
        };
        self.call(AssignAlias(seat(agent), set)).await?;
        Ok(())
    }

    async fn drop_alias(&self, committee: &str, alias: &str, agent: &str) -> Reply<()> {
        let drop = DeleteAlias {
            primary: seat(agent),
            alias: seat(alias),
            params: serde_json::from_value(json!({"committee": committee})).unwrap(),
        };
        self.call(drop).await?;
        Ok(())
    }

    async fn secretaries(&self, of: &str, agents: &[&str]) -> Reply<()> {
        let set = serde_json::from_value(json!({"secretaries": agents})).unwrap();
        self.call(ReplaceSecretaries(seat(of), set)).await?;
        Ok(())
    }

    async fn unseat(&self, committee: &str, agent: &str) -> Reply<()> {
        let change = SetCommitteeSeat {
            id: EventId::new(),
            senator: seat(agent),
            action: CommitteeSeatAction::Unseat,
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        self.call(SetSeat(at(committee), change)).await?;
        Ok(())
    }

    async fn archive(&self, committee: &str) -> Reply<()> {
        for (agent, _) in SEATS {
            // An agent without a seat there has nothing to leave.
            let _ = self.beat(committee, agent, true).await;
        }
        let change = SetCommitteeArchive {
            archived: true,
            id: EventId::new(),
        };
        let change = SetArchive(at(committee), change);
        Box::pin(invoke(&self.host.requests, &self.local(), None, change)).await?;
        Ok(())
    }

    async fn all(&self) -> Vec<Vec<Event>> {
        let mut all = Vec::new();
        for committee in ["ios", "web", "one", "office"] {
            all.push(self.log.read(&at(committee), Seq::ZERO, 900).await.unwrap());
        }
        all
    }

    /// The copy on web of what was sent from ios.
    async fn copy(&self, sent: &Event) -> Option<Event> {
        let root = sent.thread.unwrap_or(sent.seq);
        let web = self.log.read(&at("web"), Seq::ZERO, 900).await.unwrap();
        web.into_iter().find(|copy| {
            copy.body == sent.body
                && Origin::of(copy).is_some_and(|origin| {
                    origin.thread == root && origin.locator.committee() == Some(&sent.committee)
                })
        })
    }

    /// What the mandate delivers of `root`, for `to`. No call stores it like that.
    fn copy_of(&self, root: &Event, to: &[&str]) -> NewEvent {
        let at_ms = root.ts.timestamp_millis().cast_unsigned();
        let id = EventId::derived(at_ms, &format!("joint:ios:{}", root.id));
        let origin = Origin {
            locator: Locator::at(
                self.admin.senate_path().unwrap(),
                at("ios"),
                root.from.clone(),
            ),
            thread: root.seq,
        };
        NewEvent::new(at("web"), root.kind.clone(), Address::Speaker, &root.body)
            .with_id(id)
            .with_to(to.iter().map(|to| senator(to)).collect())
            .with_meta(meta::JOINT, root.meta[meta::JOINT].clone())
            .with_meta(meta::ORIGIN, origin.value())
    }

    /// What is wrong when every command is sent again.
    async fn wrong(&self, sent: &[Sent], after: &str) -> Vec<String> {
        let before = self.all().await;
        let mut wrong = Vec::new();
        for Sent {
            what,
            command,
            receipt,
        } in sent
        {
            match self.send(command.clone()).await {
                Ok((event, true)) if &event == receipt => {}
                Ok((event, duplicate)) => {
                    wrong.push(format!(
                        "{what}, after {after}: duplicate={duplicate} {event:?}"
                    ));
                }
                Err(refused) => {
                    let (status, why) = (refused.status(), refused.message());
                    wrong.push(format!("{what}, after {after}: {status} {why}"));
                }
            }
            let mut other = command.clone();
            other.body.push('!');
            if let Ok(stored) = self.send(other).await {
                wrong.push(format!("another {what}, after {after}: {stored:?}"));
            }
        }
        if self.all().await != before {
            wrong.push(format!("after {after} a repeat stored something"));
        }
        wrong
    }
}

async fn on_both(case: impl AsyncFn(World) -> Result) {
    let dir = tempfile::tempdir().unwrap();
    let file = format!("sqlite:{}", dir.path().join("log.db").display());
    let mut failed = Vec::new();
    for url in ["memory:", &file] {
        let log = Gate::on(storage::connect(url).await.unwrap());
        let world = Box::pin(World::new(log)).await.unwrap();
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(world))).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("{url}: {error}")),
            Err(_) => failed.push(format!("{url}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// One command of every kind whose meaning or permission depends on something
/// that can change.
async fn commands(w: &World) -> Result<Vec<Sent>> {
    let mut sent = Vec::new();
    macro_rules! send {
        ($what:literal, $command:expr) => {{
            let command: NewEvent = $command;
            let receipt = w.first(command.clone()).await;
            let receipt = receipt.map_err(|e| format!("{}: {e}", $what))?;
            sent.push(Sent {
                what: $what,
                command,
                receipt: receipt.clone(),
            });
            receipt
        }};
    }
    let request = |from: &str, to: &str| event("ios", Kind::Request, from, "do it").to(senator(to));

    // Names.
    let anyone = event("one", Kind::Question, "alice", "anyone?").to(Address::AnyAgent);
    let asked = send!("a person's question to any agent", anyone);
    assert_eq!(asked.to, [senator("solo")]);
    let anyone = note("one", "aide", "hello").to(Address::AnyAgent);
    let asked = send!("the first message of an agent, to any agent", anyone);
    assert_eq!(asked.to, [senator("solo")]);
    let to_alias = note("ios", "aide", "to an alias").to(senator("helper"));
    assert_eq!(
        send!("a note to an alias", to_alias).to,
        [senator("codex-worker")]
    );
    let to_alias = meant_for(note("ios", "aide", "to an alias"), "senator::helper");
    send!("a note meant for an alias", to_alias);
    let work = send!("the chair's work for an alias", request("lead", "helper"));
    assert!(work.meta.contains_key(meta::EXECUTION_AUTH), "{work:?}");
    let call = note("ios", "aide", "@secretary, please");
    assert_eq!(
        send!("a call of the secretary", call).to,
        [senator("codex-desk")]
    );
    let there = meant_for(note("ios", "alice", "from alice"), "web::senator::pal");
    let there = send!("a person's note to another committee", there);
    assert_eq!(
        (there.committee, there.to),
        (at("web"), vec![senator("codex-web")])
    );

    // Between committees.
    let ask = meant_for(
        event("ios", Kind::Question, "lead", "shall we?"),
        "web::chair",
    );
    let ask = send!("a question to another chair", ask);
    assert!(ask.meta.contains_key(meta::CHAIR_DISCUSSION), "{ask:?}");
    let copy = w.copy(&ask).await.expect("delivered");
    let reply = event("ios", Kind::Note, "lead", "well?").in_thread(ask.seq);
    send!("a reply in a discussion", reply);
    let answer = event("web", Kind::Answer, "web-lead", "yes").in_thread(copy.seq);
    send!("the other chair's reply", answer);
    let hand = meant_for(event("ios", Kind::Request, "lead", "take it"), "web::chair");
    let hand = send!("a request to another chair", hand);
    assert!(hand.meta.contains_key(meta::HANDOFF), "{hand:?}");
    // The text of these calls somebody else as well.
    let call = |kind: Kind, from: &str, to: &str| {
        let call = event("ios", kind.clone(), from, &format!("@secretary, a {kind}"));
        meant_for(call, to)
    };
    let ask = call(Kind::Question, "lead", "web::chair");
    let ask = send!("a question to another chair that calls the secretary", ask);
    assert!(ask.meta.contains_key(meta::CHAIR_DISCUSSION), "{ask:?}");
    w.mandate().await?;
    let across = event("ios", Kind::Question, "codex-worker", "how?");
    let across = meant_for(across, "web::senator::codex-web");
    let across = send!("a question under a mandate", across);
    assert!(across.meta.contains_key(meta::JOINT), "{across:?}");
    let across = call(Kind::Note, "codex-worker", "web::senator::codex-web");
    let across = send!("a note under a mandate that calls the secretary", across);
    assert!(across.meta.contains_key(meta::JOINT), "{across:?}");
    assert_eq!(across.to, [senator("codex-desk")]);
    // The secretary is called where it was written.
    let copy = w.copy(&across).await.expect("delivered");
    assert_eq!(copy.to, [senator("codex-web")]);
    let desk = event("ios", Kind::Question, "aide", "who knows?");
    let desk = send!("a question to the desk", desk.to(Address::Speaker));
    let path = w.admin.senate_path().unwrap();
    let origin = Origin {
        locator: Locator::at(path, at("ios"), senator("aide")),
        thread: desk.seq,
    };
    let sent_on = NewEvent::new(at("web"), Kind::Question, Address::Speaker, "who knows?")
        .to(senator("pal"))
        .with_meta(meta::ACTED_BY, "alice".into())
        .with_meta(meta::ORIGIN, origin.value());
    send!("what the office sends on", sent_on);

    // Threads.
    let thread =
        w.first(event("ios", Kind::Question, "codex-spare", "ready?").to(senator("codex-worker")));
    let thread = thread.await?;
    let to_helper = || "senator::helper".parse::<Locator>().unwrap();
    let reply = ThreadOperation::ReplyTo {
        to: to_helper(),
        body: "look".into(),
    };
    send!("a reply to an alias", on_thread(reply, "aide", &thread));
    for authorize in [false, true] {
        let forward = ThreadOperation::Forward {
            to: "web::senator::pal".parse()?,
            authorize,
            note: None,
        };
        let forward = on_thread(forward, "alice", &thread);
        let forward = send!("a forward to an alias", forward);
        assert_eq!(forward.to, [senator("codex-web")]);
    }
    let assign = ThreadOperation::Assign { to: to_helper() };
    let other =
        w.first(event("ios", Kind::Question, "codex-spare", "and this?").to(senator("next")));
    let other = other.await?;
    send!(
        "an assignment to an alias",
        on_thread(assign, "alice", &other)
    );
    let status = StatusPayload::new(StatusState::Processing);
    let status = event("ios", Kind::Status, "codex-worker", "")
        .in_thread(other.seq)
        .with_meta(meta::STATUS, status.value());
    send!("a report by whom it was assigned to", status);
    let stale = w
        .first(note("ios", "codex-spare", "old news").to(Address::Chair))
        .await?;
    let close = StatusPayload::new(StatusState::Archived);
    let close = event("ios", Kind::Status, "lead", "")
        .in_thread(stale.seq)
        .with_meta(meta::STATUS, close.value());
    send!("the chair closes what it was asked", close);

    // Offices.
    let plan = json!({"v": 1, "title": "plan", "resolution": "r", "effect": {"kind": "decision"}});
    let plan = note("ios", "aide", "a plan").with_meta(meta::PROPOSAL, plan);
    let plan = send!("a proposal", plan);
    let better =
        json!({"v": 1, "title": "plan", "resolution": "s", "effect": {"kind": "decision"}});
    let better = note("ios", "lead", "a better plan")
        .in_thread(plan.seq)
        .with_meta(meta::PROPOSAL, better);
    send!("the chair's revision of a proposal", better);
    let duty = json!({"senator": "codex-spare", "duty": "reviews"});
    let duty = note("ios", "lead", "").with_meta(meta::DUTY, duty);
    send!("the chair sets a duty", duty);
    let behalf = note("ios", "next", "lead agrees").on_behalf_of(senator("lead"));
    send!("a secretary writes for its principal", behalf);
    Ok(sent)
}

#[tokio::test]
async fn a_repeat_gets_its_first_receipt_whatever_has_changed() {
    on_both(async |mut w: World| {
        let mut sent = commands(&w).await?;
        let mut wrong = w.wrong(&sent, "nothing").await;
        for change in 0.. {
            let after = match change {
                0 => {
                    w.join("one", "extra").await?;
                    "another agent joined"
                }
                1 => {
                    w.drop_alias("ios", "helper", "codex-worker").await?;
                    w.alias("ios", "helper", "codex-spare").await?;
                    w.drop_alias("web", "pal", "codex-web").await?;
                    w.alias("web", "pal", "codex-pal").await?;
                    "the aliases moved"
                }
                2 => {
                    w.drop_alias("ios", "helper", "codex-spare").await?;
                    w.drop_alias("web", "pal", "codex-pal").await?;
                    "the aliases were removed"
                }
                3 => {
                    w.drop_alias("office", "secretary", "codex-desk").await?;
                    w.alias("office", "secretary", "codex-later").await?;
                    w.secretaries("alice", &["codex-later"]).await?;
                    w.secretaries("lead", &[]).await?;
                    "the secretaries changed"
                }
                4 => {
                    let reports = sent
                        .iter()
                        .find(|s| s.what.starts_with("a report"))
                        .unwrap();
                    let assign = ThreadOperation::Assign {
                        to: "senator::aide".parse()?,
                    };
                    let root = Event {
                        seq: reports.receipt.thread.unwrap(),
                        ..reports.receipt.clone()
                    };
                    w.first(on_thread(assign, "alice", &root)).await?;
                    let revised = sent.iter().find(|s| s.what.contains("revision")).unwrap();
                    let approve = json!({
                        "action": "approve", "expected_revision": revised.receipt.id,
                    });
                    let approve = serde_json::from_value(approve)?;
                    let root = revised.receipt.thread.unwrap();
                    w.call(ResolveProposal(at("ios"), root, approve)).await?;
                    "the threads went on"
                }
                5 => {
                    w.appoint("ios", "aide").await?;
                    w.appoint("web", "codex-web").await?;
                    "the chairs changed"
                }
                6 => {
                    w.cover(&[]).await?;
                    let ctx = w.host.requests.clone();
                    Box::pin(mandates::dissolve(ctx, w.local(), at("apps"), None)).await?;
                    "what covered both committees ended"
                }
                7 => {
                    w.admin.set_appointed_authority(false).await?;
                    "appointed authority was switched off"
                }
                8 => {
                    w.unseat("ios", "codex-worker").await?;
                    w.unseat("ios", "lead").await?;
                    w.unseat("web", "codex-web").await?;
                    "agents were removed"
                }
                9 => {
                    w.archive("web").await?;
                    w.archive("ios").await?;
                    "the committees were archived"
                }
                10 => {
                    w = w.restart("bob").await?;
                    // Alice no longer speaks for the office.
                    let office = sent.iter().position(|s| s.command.from == Address::Speaker);
                    let office = sent.remove(office.unwrap());
                    let refused = w.send(office.command).await.unwrap_err();
                    assert_eq!(refused.status(), 403, "{refused}");
                    "a restart with another Speaker"
                }
                _ => break,
            };
            wrong.extend(w.wrong(&sent, after).await);
        }
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(format!("{} wrong\n{}", wrong.len(), wrong.join("\n")).into())
        }
    })
    .await;
}

/// The first call stored its own event, and then the other committee's log or
/// the thread's failed.
#[tokio::test]
async fn a_repeat_finishes_what_the_first_call_began_for_whom_it_was_meant() {
    on_both(async |w: World| {
        let mut sent = Vec::new();
        let mut cut_off = async |what, command: NewEvent, fails: &str| -> Result<Event> {
            *w.log.fail.lock().unwrap() = Some(at(fails));
            assert!(w.send(command.clone()).await.is_err(), "{what}");
            assert_eq!(*w.log.fail.lock().unwrap(), None, "{what}");
            let mut all = w.all().await.into_iter().flatten();
            let receipt = all.find(|stored| stored.id == command.id);
            let receipt = receipt.ok_or_else(|| format!("{what}: nothing is stored"))?;
            sent.push(Sent {
                what,
                command,
                receipt: receipt.clone(),
            });
            Ok(receipt)
        };
        let ask = |body: &str| {
            let ask = event("ios", Kind::Question, "lead", body);
            meant_for(ask, "web::chair")
        };
        let asked = cut_off("a question", ask("shall we?"), "web").await?;
        assert_eq!(w.copy(&asked).await, None);
        let open = w.first(ask("and that?")).await?;
        let reply = event("ios", Kind::Note, "lead", "well?").in_thread(open.seq);
        let replied = cut_off("a reply", reply, "web").await?;
        assert_eq!(w.copy(&replied).await, None);
        let thread = w.first(note("ios", "codex-spare", "a thread")).await?;
        let forward = ThreadOperation::Forward {
            to: "web::senator::pal".parse()?,
            authorize: false,
            note: None,
        };
        let forward = on_thread(forward, "alice", &thread);
        let forwarded = cut_off("a forward", forward, "ios").await?;
        assert_eq!(forwarded.to, [senator("codex-web")]);

        // Everybody they were meant for has moved on.
        w.drop_alias("web", "pal", "codex-web").await?;
        w.appoint("ios", "aide").await?;
        w.appoint("web", "codex-pal").await?;
        let before = w.all().await.concat().len();
        for Sent {
            what,
            command,
            receipt,
        } in &sent
        {
            let again = w.send(command.clone()).await?;
            assert_eq!(again, (receipt.clone(), true), "{what}");
        }
        for (message, thread) in [(&asked, None), (&replied, w.copy(&open).await)] {
            let copy = w.copy(message).await.expect("delivered");
            assert_eq!(copy.to, [senator("web-lead")]);
            assert_eq!(copy.thread, thread.map(|root| root.seq));
        }
        let ios = w.log.read(&at("ios"), Seq::ZERO, 900).await?;
        let recorded = |e: &&Event| e.meta.contains_key(meta::FORWARDED_TO);
        let recorded: Vec<_> = ios.iter().filter(recorded).collect();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].thread, Some(thread.seq));
        assert_eq!(w.all().await.concat().len(), before + 3);
        assert_eq!(w.wrong(&sent, "all of it").await, Vec::<String>::new());
        Ok(())
    })
    .await;
}

/// Both calls find nothing stored. The one that comes second to the writer has
/// read a name that stands for somebody else by then.
#[tokio::test]
async fn a_repeat_that_overtakes_the_first_call_is_the_same_command() {
    on_both(async |w: World| {
        let thread = w.first(note("ios", "aide", "a thread")).await?;
        let command = note("ios", "aide", "look").in_thread(thread.seq);
        let command = command.to(senator("helper"));
        *w.log.hold_get.lock().unwrap() = Some(at("ios"));
        let meanwhile = async {
            w.log.held.notified().await;
            let stored = w.first(command.clone()).await?;
            w.drop_alias("ios", "helper", "codex-worker").await?;
            w.alias("ios", "helper", "codex-spare").await?;
            w.log.go_on.notify_one();
            Ok::<_, Box<dyn std::error::Error>>(stored)
        };
        let both = async { tokio::join!(w.send(command.clone()), meanwhile) };
        let limit = std::time::Duration::from_secs(30);
        let (late, stored) = tokio::time::timeout(limit, both).await?;
        let stored = stored?;
        assert_eq!(stored.to, [senator("codex-worker")]);
        assert_eq!(late?, (stored, true));
        Ok(())
    })
    .await;
}

/// A command takes its ID in the write that stores it. One that was not stored
/// leaves the ID to whatever comes next.
#[tokio::test]
async fn a_command_that_was_not_stored_takes_no_id() {
    on_both(async |w: World| {
        let taken = async || w.log.registry("append-receipt:").await.unwrap();
        let fail = |on: &str| *w.log.fail.lock().unwrap() = Some(at(on));
        let has_failed = || w.log.fail.lock().unwrap().is_none();

        let ask = event("ios", Kind::Request, "aide", "do it").to(senator("codex-worker"));
        let asked = w.first(ask.clone()).await?;
        let of_alice = |operation| on_thread(operation, "alice", &asked);
        let there = meant_for(note("ios", "alice", "hi"), "web::senator::codex-web");
        let forward = ThreadOperation::Forward {
            to: "web::senator::codex-web".parse()?,
            authorize: false,
            note: None,
        };
        let close = ThreadOperation::Close {
            hold: false,
            decision: Some("no".into()),
            reason: None,
        };
        for (on, command) in [
            ("ios", note("ios", "aide", "here")),
            ("ios", ask.with_id(EventId::new())),
            ("web", there),
            ("web", of_alice(forward)),
            (
                "ios",
                of_alice(ThreadOperation::Authorize { refuse: false }),
            ),
            ("ios", of_alice(close)),
        ] {
            let before = taken().await;
            fail(on);
            assert!(w.send(command.clone()).await.is_err(), "{command:?}");
            assert!(has_failed(), "{command:?}");
            assert_eq!(taken().await, before, "{command:?}");
            w.first(note("ios", "aide", "next").with_id(command.id))
                .await?;
        }

        // Changes of the committee itself.
        let change = async |what: &str, id: &EventId| -> Reply<()> {
            let (ctx, local) = (&w.host.requests, w.local());
            let of = |change: serde_json::Value| {
                let mut change = change;
                change["id"] = json!(id);
                change
            };
            macro_rules! set {
                ($call:ident, $change:tt) => {{
                    let change = serde_json::from_value(of(json!($change))).unwrap();
                    let change = invoke(ctx, &local, None, $call(at("one"), change));
                    Box::pin(change).await.map(drop)
                }};
            }
            match what {
                "a bot" => set!(SetBotSeat, {"change": {"action": "register",
                    "platform": "feishu", "bot_id": "b1", "alias": "bot",
                    "duty": "answers questions", "registered_by": "alice"}}),
                "a policy" => set!(SetSeatPolicy, {"policy": {"owners": ["alice"]}}),
                "a seat" => set!(SetSeat, {"senator": "solo", "action": "unseat"}),
                "the visibility" => set!(SetVisibility, {"private": true}),
                _ => set!(SetArchive, {"archived": true}),
            }
        };
        for what in [
            "a bot",
            "a policy",
            "a seat",
            "the visibility",
            "the archive",
        ] {
            let (id, before) = (EventId::new(), taken().await);
            fail("one");
            assert!(change(what, &id).await.is_err() && has_failed(), "{what}");
            assert_eq!(taken().await, before, "{what}");
            change(what, &id)
                .await
                .map_err(|e| format!("{what}: {e}"))?;
            let key = format!("append-receipt:one:{id}");
            assert!(taken().await.iter().any(|(k, _)| *k == key), "{what}");
        }
        Ok(())
    })
    .await;
}

/// An ID stands for one command, whatever that one stored and wherever.
#[tokio::test]
async fn no_other_command_gets_an_id_that_is_taken() {
    on_both(async |w: World| {
        let refused = async |other: NewEvent, what: &str| -> Result {
            let before = w.all().await;
            let answer = w.send(other).await;
            assert_eq!(answer.unwrap_err().status(), 409, "{what}");
            assert_eq!(w.all().await, before, "{what}");
            Ok(())
        };
        let next = |id: &EventId| note("ios", "aide", "next").with_id(id.clone());

        // What the host wrote has no receipt.
        let own = w.admin.append(note("ios", "aide", "by the host")).await?;
        let there = meant_for(note("ios", "alice", "hi"), "web::senator::codex-web");
        let there = there.with_id(own.event.id.clone());
        refused(there, "a message to another committee").await?;

        // A close that got as far as its decision.
        let ask = event("ios", Kind::Request, "aide", "do it").to(senator("codex-worker"));
        let root = w.first(ask).await?;
        let close = ThreadOperation::Close {
            hold: false,
            decision: Some("no".into()),
            reason: None,
        };
        let close = on_thread(close, "alice", &root);
        w.log.hold_stored.store(true, SeqCst);
        let cut_off = async {
            w.log.held.notified().await;
            *w.log.fail.lock().unwrap() = Some(at("ios"));
            w.log.go_on.notify_one();
        };
        let (answer, ()) = tokio::join!(w.send(close.clone()), cut_off);
        assert!(answer.is_err() && w.log.fail.lock().unwrap().is_none());
        refused(next(&close.id), "half a close").await?;
        let (closed, _) = w.send(close).await?;
        assert_eq!(closed.kind, Kind::Status);

        // An approval that was made before by another call of hers.
        let ask = event("ios", Kind::Request, "aide", "and this").to(senator("codex-worker"));
        let root = w.first(ask).await?;
        let approve = || on_thread(ThreadOperation::Authorize { refuse: false }, "alice", &root);
        let (first, again) = (approve(), approve());
        let made = w.first(first).await?;
        assert_eq!(w.send(again.clone()).await?, (made, true));
        refused(next(&again.id), "a second approval").await?;

        // One that an earlier version could not store.
        let cut_off = note("ios", "aide", "cut off");
        w.log.leave_bound.store(true, SeqCst);
        *w.log.fail.lock().unwrap() = Some(at("ios"));
        assert!(w.send(cut_off.clone()).await.is_err());
        refused(next(&cut_off.id), "an older receipt without an event").await?;
        w.first(cut_off).await?;
        Ok(())
    })
    .await;
}

/// A request has one decision, and it is the receipt of whoever made it. Somebody
/// whose own call was cut off learns that the request was decided by another person.
#[tokio::test]
async fn the_decision_of_another_person_is_no_receipt() {
    on_both(async |w: World| {
        for (refuse, older) in [(false, false), (true, false), (false, true), (true, true)] {
            w.log.leave_bound.store(older, SeqCst);
            let ask = event("ios", Kind::Request, "aide", "do it").to(senator("codex-worker"));
            let root = w.first(ask).await?;
            let decide = |who: &str| on_thread(ThreadOperation::Authorize { refuse }, who, &root);
            let cut_off = decide("alice");
            *w.log.fail.lock().unwrap() = Some(at("ios"));
            assert!(w.send(cut_off.clone()).await.is_err());
            assert_eq!(*w.log.fail.lock().unwrap(), None);
            let theirs = w.call_as("bob", AppendEvent(decide("bob"))).await?;
            assert_eq!(
                (&theirs.event.from, theirs.duplicate),
                (&senator("bob"), false)
            );
            let before = w.all().await;
            let again = w.send(cut_off).await;
            assert_eq!(
                again.unwrap_err().status(),
                409,
                "refuse={refuse} older={older}"
            );

            // Her own decision is hers, whichever of her calls made it.
            let ask = event("ios", Kind::Request, "aide", "and this").to(senator("codex-worker"));
            let root = w.first(ask).await?;
            assert_eq!(w.all().await.concat().len(), before.concat().len() + 3);
            let decide = || on_thread(ThreadOperation::Authorize { refuse }, "alice", &root);
            let cut_off = decide();
            *w.log.fail.lock().unwrap() = Some(at("ios"));
            assert!(w.send(cut_off.clone()).await.is_err());
            let own = w.first(decide()).await?;
            assert_eq!(
                w.send(cut_off).await?,
                (own, true),
                "refuse={refuse} older={older}"
            );

            // Unless she decided otherwise by that one.
            let ask = event("ios", Kind::Request, "aide", "or this").to(senator("codex-worker"));
            let root = w.first(ask).await?;
            let decide = |refuse| on_thread(ThreadOperation::Authorize { refuse }, "alice", &root);
            let cut_off = decide(refuse);
            *w.log.fail.lock().unwrap() = Some(at("ios"));
            assert!(w.send(cut_off.clone()).await.is_err());
            w.first(decide(!refuse)).await?;
            let again = w.send(cut_off).await;
            assert_eq!(
                again.unwrap_err().status(),
                409,
                "refuse={refuse} older={older}"
            );
        }
        Ok(())
    })
    .await;
}

/// The first call stored a message under a mandate, and the other committee's log
/// failed. What is left goes to whom it was meant for, while the mandate holds and
/// they are there.
#[tokio::test]
async fn a_mandate_delivers_the_rest_to_whom_it_was_meant_for() {
    let changes = [
        ("the chair changed", Some("web-lead")),
        ("the alias moved", Some("codex-web")),
        ("the alias was removed", Some("codex-web")),
        // Older versions kept no receipt.
        ("the chair changed in an older log", Some("web-lead")),
        // It has arrived.
        ("an older copy called the secretary too", Some("codex-web")),
        ("another message has the ID", None),
        ("somebody else has the copy", None),
        ("it lost its seat", None),
        ("the mandate ended", None),
        ("another mandate took its place", None),
        ("it is private", None),
    ];
    for (change, arrives) in changes {
        on_both(async |w: World| {
            w.mandate().await?;
            let ask = event("ios", Kind::Question, "aide", "how?");
            let there = match change {
                "the chair changed" | "the chair changed in an older log" => "web::chair",
                _ => "web::senator::pal",
            };
            let ask = meant_for(ask, there);
            *w.log.fail.lock().unwrap() = Some(at("web"));
            assert!(w.send(ask.clone()).await.is_err(), "{change}");
            let mut stored = w.log.read(&at("ios"), Seq::ZERO, 900).await?.into_iter();
            let stored = stored.find(|e| e.id == ask.id).expect("its own copy");
            assert_eq!(w.copy(&stored).await, None, "{change}");
            match change {
                "the chair changed" => w.appoint("web", "codex-pal").await?,
                "the alias moved" => {
                    w.drop_alias("web", "pal", "codex-web").await?;
                    w.alias("web", "pal", "codex-pal").await?;
                }
                "the alias was removed" => w.drop_alias("web", "pal", "codex-web").await?,
                "the chair changed in an older log" => {
                    let key = format!("append-receipt:ios:{}", ask.id);
                    assert!(w.log.registry_value(&key).await?.is_some());
                    w.log.put_registry(&key, None).await?;
                    w.appoint("web", "codex-pal").await?;
                }
                "another message has the ID" => {
                    let id = w.copy_of(&stored, &[]).id;
                    w.first(event("web", Kind::Note, "codex-web", "mine").with_id(id))
                        .await?;
                }
                "somebody else has the copy" => {
                    w.log.append(w.copy_of(&stored, &["codex-pal"])).await?;
                }
                "an older copy called the secretary too" => {
                    let copy = w.copy_of(&stored, &["codex-web", "codex-desk"]);
                    w.log.append(copy).await?;
                }
                "it lost its seat" => w.unseat("web", "codex-web").await?,
                "the mandate ended" | "another mandate took its place" => {
                    if change != "the mandate ended" {
                        w.mandate_named("tools").await?;
                    }
                    let ctx = w.host.requests.clone();
                    Box::pin(mandates::dissolve(ctx, w.local(), at("apps"), None)).await?;
                }
                _ => {
                    let hide = json!({"private": true, "id": EventId::new()});
                    let hide = SetVisibility(at("web"), serde_json::from_value(hide)?);
                    Box::pin(invoke(&w.host.requests, &w.local(), None, hide)).await?;
                }
            }
            let before = w.all().await.concat().len();
            let Some(to) = arrives else {
                for _ in 0..2 {
                    let refused = w.send(ask.clone()).await.expect_err(change);
                    let status = if change == "it is private" { 404 } else { 409 };
                    assert_eq!(refused.status(), status, "{change}: {refused}");
                }
                assert_eq!(w.all().await.concat().len(), before, "{change}");
                return Ok(());
            };
            for _ in 0..2 {
                assert_eq!(
                    w.send(ask.clone()).await?,
                    (stored.clone(), true),
                    "{change}"
                );
                let copy = w.copy(&stored).await.expect("delivered");
                assert_eq!((&copy.from, &copy.to[0]), (&Address::Speaker, &senator(to)));
                let was_there = change == "an older copy called the secretary too";
                assert_eq!(copy.to.len(), if was_there { 2 } else { 1 }, "{change}");
                let after = w.all().await.concat().len();
                assert_eq!(after, before + usize::from(!was_there), "{change}");
            }
            Ok(())
        })
        .await;
    }
}

/// A mandate authorizes a request only while appointed authority is off, also the
/// rest of one that was cut off.
#[tokio::test]
async fn a_mandate_authorizes_no_rest_of_a_request_that_a_chair_decides_on() {
    on_both(async |w: World| {
        w.admin.set_appointed_authority(false).await?;
        w.mandate().await?;
        let cut_off = async |body: &str| -> Result<(NewEvent, Event)> {
            let ask = event("ios", Kind::Request, "aide", &format!("@secretary, {body}"));
            let ask = meant_for(ask, "web::senator::codex-web");
            *w.log.fail.lock().unwrap() = Some(at("web"));
            assert!(w.send(ask.clone()).await.is_err());
            let mut stored = w.log.read(&at("ios"), Seq::ZERO, 900).await?.into_iter();
            let stored = stored.find(|e| e.id == ask.id).expect("its own copy");
            Ok((ask, stored))
        };
        let (ask, stored) = cut_off("one").await?;
        assert_eq!(w.send(ask).await?, (stored.clone(), true));
        let copy = w.copy(&stored).await.expect("delivered");
        assert!(copy.meta.contains_key(meta::EXECUTION_AUTH), "{copy:?}");
        // The mandate does not cover the seat of the secretary.
        assert_eq!(copy.to, [senator("codex-web")]);
        assert_eq!(stored.to, [senator("codex-desk")]);
        assert!(!stored.meta.contains_key(meta::EXECUTION_AUTH));
        let (ask, stored) = cut_off("two").await?;
        w.admin.set_appointed_authority(true).await?;
        assert_eq!(w.send(ask).await.unwrap_err().status(), 409);
        assert_eq!(w.copy(&stored).await, None);
        Ok(())
    })
    .await;
}

/// The same command twice at once: the first call changes what lets the second one in.
#[tokio::test]
async fn a_call_that_is_too_late_for_itself_is_a_repeat() {
    on_both(async |w: World| {
        let twice = async |command: NewEvent, what: &str| -> Result {
            *w.log.hold_get.lock().unwrap() = Some(at("ios"));
            let meanwhile = async {
                w.log.held.notified().await;
                let stored = w.first(command.clone()).await;
                w.log.go_on.notify_one();
                stored
            };
            let both = async { tokio::join!(w.send(command.clone()), meanwhile) };
            let limit = std::time::Duration::from_secs(30);
            let (late, stored) = tokio::time::timeout(limit, both).await?;
            assert_eq!(
                late.map_err(|e| format!("{what}: {e}"))?,
                (stored?, true),
                "{what}"
            );
            Ok(())
        };
        let ask = |to: &str| event("ios", Kind::Question, "codex-spare", "well?").to(senator(to));
        let root = w.first(ask("aide")).await?;
        let gives_away = ThreadOperation::Assign {
            to: "senator::codex-worker".parse()?,
        };
        w.first(on_thread(
            ThreadOperation::Assign {
                to: "senator::next".parse()?,
            },
            "alice",
            &root,
        ))
        .await?;
        twice(on_thread(gives_away, "next", &root), "an assignment").await?;

        let request = event("ios", Kind::Request, "aide", "do it").to(senator("codex-worker"));
        let root = w.first(request).await?;
        let allows = ThreadOperation::Authorize { refuse: false };
        twice(on_thread(allows, "alice", &root), "an approval").await?;

        let says = |who: &str, on: Address, root: &Event| {
            let mut asks = StatusPayload::new(StatusState::Suspended);
            asks.waiting_on = Some(on);
            let asks = event("ios", Kind::Status, who, "").with_meta(meta::STATUS, asks.value());
            asks.in_thread(root.seq)
        };
        let root = w.first(ask("aide")).await?;
        w.first(says("aide", Address::Chair, &root)).await?;
        let passes_on = says("lead", Address::Speaker, &root);
        twice(passes_on, "a question that was passed on").await?;
        Ok(())
    })
    .await;
}
