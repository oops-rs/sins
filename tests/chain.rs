#![cfg(all(feature = "assembly", feature = "log"))]
//! The command chain: work goes down and questions go up one level at a time,
//! from an agent to the appointed chair of its committee, to the Speaker, and
//! only from there to the Speaker's person.
//!
//! Every case runs on an in-memory store and on a SQLite one.
use std::{panic::AssertUnwindSafe, sync::Arc};

use futures::FutureExt as _;
use serde_json::json;
use sins::{
    Address, Admin, Administration, CommitteeId, CommitteeSeatAction, DocketItem, Event, EventId,
    InPerson, Kind, Name, NewEvent, Principal, PrincipalKind, RosterConfig, SeatedAgent,
    SenatorName, Seq, StatusPayload, StatusState, ThreadSummary, WaitsOn,
    api::{AppointChair, Heartbeat, Me, SetCommitteeSeat, ThreadsQuery},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, ops::roles::appoint_chair, procedure::invoke},
        procedure::{
            AppendEvent, DocketRole, GetTask, Procedure, PutChair, ReadDocket, ReadThreads,
            ResolveTask, SendHeartbeat, SetSeat, WhoAmI,
        },
    },
    meta,
    storage::{self, LogStore},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

/// Every agent with who runs it and where it has a seat.
const AGENTS: [(&str, &str, &[&str]); 9] = [
    ("claude", "alice", &["ios", "web"]),
    ("lead", "alice", &["ios"]),
    ("worker", "alice", &["ios"]),
    ("other", "alice", &["ios"]),
    ("next", "alice", &["ios"]),
    ("codex-clerk", "alice", &["ios"]),
    ("web-lead", "alice", &["web"]),
    ("web-worker", "alice", &["web"]),
    ("bobs", "bob", &["ios"]),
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

/// What `from` says of a thread.
fn status(committee: &str, from: &str, root: Seq, status: &StatusPayload) -> NewEvent {
    let event = event(committee, Kind::Status, from, "").in_thread(root);
    event.with_meta(meta::STATUS, status.value())
}
fn waits_for(on: &str) -> StatusPayload {
    let mut status = StatusPayload::new(StatusState::Suspended);
    status.waiting_on = Some(on.parse().unwrap());
    status.reason = Some("A or B?".into());
    status
}
/// The Speaker's office, for which `claude` acts.
fn office(committee: &str, kind: Kind, body: &str) -> NewEvent {
    let event = NewEvent::new(at(committee), kind, Address::Speaker, body);
    event.with_meta(meta::ACTED_BY, json!("claude"))
}

/// Whose machine writes as `from`. A child Senate here is Bob's.
fn runs(from: &Address) -> String {
    let other = if from.as_child().is_some() {
        "bob"
    } else {
        "alice"
    };
    let from = from.as_senator().map_or(other, SenatorName::as_str);
    let owner = AGENTS.iter().find(|(agent, ..)| *agent == from);
    owner.map_or(from, |(_, owner, _)| owner).to_owned()
}

struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    log: Arc<dyn LogStore>,
}

impl World {
    /// Alice and Bob, a team and a service, with `speaker`: Alice herself or an
    /// agent of hers.
    async fn open(log: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        use PrincipalKind::{Person, Service, Team};
        let kinds = [
            ("alice", Person),
            ("bob", Person),
            ("ops", Team),
            ("ci", Service),
        ];
        let people = kinds.map(|(who, _)| name(who));
        let principals = kinds.map(|(who, kind)| Principal::of_kind(name(who), kind));
        let roster = RosterConfig {
            principals: principals.into(),
            agents: AGENTS
                .map(|(agent, owner, _)| SeatedAgent::new(seat(agent), name(owner)))
                .into(),
            speaker: Some(match speaker.strip_prefix('/') {
                Some(_) => speaker.parse()?,
                None => format!("senator::{speaker}").parse()?,
            }),
            ..Default::default()
        };
        let tokens = people
            .iter()
            .map(|p| TokenConfig::with_token(p.clone(), format!("{p}-token")));
        let mut config = ServerConfig::new(roster, tokens.collect());
        config.owners = vec![name("alice")];
        if speaker.starts_with('/') {
            config.parent = Some("/acme".parse()?);
        }
        let (host, admin) = assembly::launch(
            Server::builder(config, log.clone()),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        Ok(Self { host, admin, log })
    }

    /// Everybody has taken their seat. No chair is appointed yet, and both
    /// switches are off.
    async fn seated(log: Arc<dyn LogStore>, speaker: &str) -> Result<Self> {
        let w = Self::open(log, speaker).await?;
        for (agent, _, committees) in AGENTS {
            for committee in committees {
                w.join(committee, agent).await?;
            }
        }
        Ok(w)
    }

    async fn restart(self, speaker: &str) -> Result<Self> {
        let Self { host, log, .. } = self;
        host.runtime.shutdown().await?;
        Self::open(log, speaker).await
    }

    /// The machine of `person` calls, with the token that all its agents share.
    async fn call<P: Procedure>(&self, person: &str, what: P) -> Reply<P::Output> {
        let who = &self.host.managed[&name(person)];
        let who = who.identify(&self.host.requests).unwrap();
        Box::pin(invoke(&self.host.requests, &who, None, what)).await
    }

    /// `person` makes a call themselves, which the host has checked.
    fn in_person(&self, person: &str) -> host::ops::Person {
        let who = &self.host.managed[&name(person)];
        let who = who.identify(&self.host.requests).unwrap();
        who.in_person(InPerson::Verified)
    }

    /// Like [`World::call`], but `person` does so in person.
    async fn decide<P: Procedure>(&self, person: &str, what: P) -> Reply<P::Output> {
        let who = self.in_person(person);
        Box::pin(invoke(&self.host.requests, &who, None, what)).await
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        let person = runs(&event.from);
        Ok(self.call(&person, AppendEvent(event)).await?.event)
    }

    async fn join(&self, committee: &str, agent: &str) -> Reply<()> {
        self.send(event(committee, Kind::Note, agent, "ready"))
            .await?;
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
        let owner = runs(&beat.agent.clone().into());
        self.call(&owner, SendHeartbeat(at(committee), beat)).await
    }

    async fn me(&self) -> Reply<Me> {
        self.call("alice", WhoAmI).await
    }

    /// The Speaker's office sets who chairs.
    async fn chaired(&self, committee: &str, chair: &str) -> Reply<()> {
        let (committee, senator) = (at(committee), seat(chair));
        let acted_by = Some(seat("claude"));
        let put = PutChair {
            committee,
            senator,
            acted_by,
        };
        self.call("alice", put).await.map(drop)
    }

    /// `chair` is appointed by the Speaker, and the chain is on.
    async fn commanded(log: Arc<dyn LogStore>, speaker: &str, chair: Option<&str>) -> Result<Self> {
        let w = Self::seated(log, speaker).await?;
        w.admin.set_appointed_authority(true).await?;
        if let Some(chair) = chair {
            w.appoint("ios", chair).await?;
        }
        w.admin.set_command_chain(true).await?;
        Ok(w)
    }

    /// The Speaker appoints `chair`. Returns the appointment.
    async fn appoint(&self, committee: &str, chair: &str) -> Reply<EventId> {
        let roster = self.admin.roster().await?;
        let speaker = roster.named_speaker().filter(|s| roster.is_agent(s));
        let change = AppointChair {
            id: EventId::new(),
            committee: at(committee),
            senator: seat(chair),
            acted_by: speaker.cloned(),
            expected: None,
            unverified: false,
        };
        let local = self.host.local.as_ref().unwrap();
        let local = local.identify(&self.host.requests).unwrap();
        let done = Box::pin(appoint_chair(&self.host.requests, &local, change)).await?;
        let term = done.chair.appointment().expect("an appointment");
        Ok(term.id.clone())
    }

    /// Take away the seat of `agent`, and with it any office.
    async fn unseat(&self, committee: &str, agent: &str) -> Reply<()> {
        self.set_seat(committee, agent, CommitteeSeatAction::Unseat)
            .await
    }

    async fn set_seat(
        &self,
        committee: &str,
        agent: &str,
        action: CommitteeSeatAction,
    ) -> Reply<()> {
        let change = SetCommitteeSeat {
            id: EventId::new(),
            senator: seat(agent),
            action,
            acted_by: None,
            duty: None,
            keep_alias: false,
        };
        let set = SetSeat(at(committee), change);
        self.call(&runs(&senator(agent)), set).await.map(drop)
    }

    async fn docket(&self, committee: &str, role: DocketRole) -> Reply<Vec<DocketItem>> {
        let page = self.call("alice", ReadDocket(at(committee), role)).await?;
        Ok(page.items)
    }

    async fn is_on_docket(&self, role: DocketRole, root: &Event) -> Reply<bool> {
        let items = self.docket(root.committee.as_str(), role).await?;
        Ok(items.iter().any(|item| item.event.seq == root.seq))
    }

    async fn task(&self, root: &Event) -> Reply<ThreadSummary> {
        Ok(self.find_task(root).await?.expect("a task"))
    }

    async fn find_task(&self, root: &Event) -> Reply<Option<ThreadSummary>> {
        let all = ThreadsQuery {
            include_archived: true,
            ..Default::default()
        };
        let page = self.call("alice", ReadThreads(root.committee.clone(), all));
        let mut threads = page.await?.threads.into_iter();
        Ok(threads.find(|t| t.root == root.seq))
    }

    /// The task as folded from its own thread, not from the whole log.
    async fn task_alone(&self, root: &Event) -> Reply<ThreadSummary> {
        let find = ResolveTask {
            epoch: self.me().await?.epoch,
            committee: root.committee.clone(),
            id: root.id.clone(),
        };
        let found = self.call("alice", find).await?.expect("the task");
        Ok(self.call("alice", GetTask(found)).await?.summary)
    }
}

#[path = "chain/ask.rs"]
mod ask;
#[path = "chain/decide.rs"]
mod decide;
#[path = "support/gate.rs"]
mod gate;
#[path = "chain/pass.rs"]
mod pass;
#[path = "chain/pending.rs"]
mod pending;
// Its clock is a test control.
#[cfg(feature = "fixture")]
#[path = "chain/stall.rs"]
mod stall;
#[path = "chain/work.rs"]
mod work;

/// Run `case` on a store of each kind.
async fn on_both(case: impl AsyncFn(Arc<dyn LogStore>) -> Result) {
    let dir = tempfile::tempdir().unwrap();
    let file = format!("sqlite:{}", dir.path().join("log.db").display());
    let mut failed = Vec::new();
    for url in ["memory:", &file] {
        let log = storage::connect(url).await.unwrap();
        // The cases are deep: keep them off the test thread's stack.
        match AssertUnwindSafe(Box::pin(case(log))).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed.push(format!("{url}: {error}")),
            Err(_) => failed.push(format!("{url}: panicked, see above")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// The chain is a choice of its own that needs appointed authority. It lasts
/// over a restart, ends with what it rests on, and never comes back by itself.
#[tokio::test]
async fn the_chain_is_switched_on_after_appointed_authority_and_ends_with_it() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        let on = async |w: &World| -> Result<bool> { Ok(w.me().await?.command_chain) };
        let stored = async || log.registry_value("command-chain").await;
        assert!(!on(&w).await?);
        let refused = w.admin.set_command_chain(true).await.unwrap_err();
        assert!(refused.to_string().contains("appointed"), "{refused}");
        assert_eq!(stored().await?, None);

        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "one switch does not turn the other");
        w.admin.set_command_chain(true).await?;
        assert!(on(&w).await?);
        let w = w.restart("claude").await?;
        assert!(on(&w).await?, "after a restart");
        w.admin.set_appointed_authority(true).await?;
        assert!(on(&w).await?, "what is on stays on");

        w.admin.set_command_chain(false).await?;
        let me = w.me().await?;
        assert!(!me.command_chain && me.appointed_authority);
        assert_eq!(stored().await?, None);

        w.admin.set_command_chain(true).await?;
        w.admin.set_appointed_authority(false).await?;
        assert!(!on(&w).await?);
        assert_eq!(stored().await?, None);
        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "it does not come back by itself");

        // An earlier version switches off only what it knows.
        w.admin.set_command_chain(true).await?;
        let off = Some(json!(false));
        log.put_registry("appointed-authority", off).await?;
        let w = w.restart("claude").await?;
        assert!(!on(&w).await?);
        w.admin.set_appointed_authority(true).await?;
        assert!(!on(&w).await?, "nor after an earlier version");
        Ok(())
    })
    .await;
}

/// Whoever a thread waits for learns of it and finds it on its docket, until
/// it has decided or passed the question on.
#[tokio::test]
async fn a_question_goes_from_the_chair_to_the_speaker_and_back_to_the_agent() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        w.chaired("ios", "lead").await?;
        let build = event("ios", Kind::Request, "alice", "build it").to(senator("worker"));
        let root = w.send(build).await?;
        let ask = status("ios", "worker", root.seq, &waits_for("chair"));
        let asked = w.send(ask.clone()).await?;
        assert_eq!(asked.to, [Address::Chair]);
        assert_eq!(w.send(ask).await?, asked, "a repeat");

        let listed = async |role| -> Result<Vec<_>> {
            let items = w.docket("ios", role).await?.into_iter();
            Ok(items.map(|i| (i.event.seq, i.waiting)).collect())
        };
        let task = w.task(&root).await?;
        assert_eq!(listed(DocketRole::Chair).await?, [(root.seq, task.waiting)]);
        assert_eq!(listed(DocketRole::Speaker).await?, []);

        // The chair cannot decide it.
        let mut on = waits_for("speaker");
        on.reason = None;
        let passed = w.send(status("ios", "lead", root.seq, &on)).await?;
        assert_eq!(passed.to, [Address::Speaker]);
        let task = w.task(&root).await?;
        let waiting = task.waiting.clone().unwrap();
        assert_eq!(waiting.by, senator("worker"));
        assert_eq!(waiting.reason.as_deref(), Some("A or B?"));
        assert_eq!(listed(DocketRole::Chair).await?, []);
        assert_eq!(
            listed(DocketRole::Speaker).await?,
            [(root.seq, task.waiting)]
        );

        w.send(office("ios", Kind::Answer, "B").in_thread(root.seq))
            .await?;
        let task = w.task(&root).await?;
        assert_eq!((task.waiting.as_ref(), task.answered), (None, false));
        assert_eq!(task.waits(), Some(WaitsOn::Agents));
        assert_eq!(listed(DocketRole::Speaker).await?, []);
        Ok(())
    })
    .await;
}

/// A root that is on the docket already is there once, with its question.
#[tokio::test]
async fn a_root_put_to_an_agent_and_the_speaker_is_on_the_docket_once() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        let both = event("ios", Kind::Question, "alice", "how?").to(senator("worker"));
        let root = w.send(both.to(Address::Speaker)).await?;
        w.send(status("ios", "worker", root.seq, &waits_for("speaker")))
            .await?;
        let items = w.docket("ios", DocketRole::Speaker).await?;
        let items: Vec<_> = items.iter().map(|i| (i.event.seq, &i.waiting)).collect();
        assert_eq!(items, [(root.seq, &w.task(&root).await?.waiting)]);
        Ok(())
    })
    .await;
}

/// Who chaired when is read from the whole log, also for one task alone.
#[tokio::test]
async fn a_task_read_alone_knows_that_an_earlier_chair_decided() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        w.chaired("ios", "lead").await?;
        let build = event("ios", Kind::Request, "alice", "build it").to(senator("worker"));
        let root = w.send(build).await?;
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        w.send(event("ios", Kind::Note, "lead", "B").in_thread(root.seq))
            .await?;
        w.chaired("ios", "next").await?;
        let alone = w.task_alone(&root).await?;
        assert_eq!(alone.waiting, None);
        assert_eq!(alone, w.task(&root).await?);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn who_may_be_waited_for_and_who_may_pass_a_question_on() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        w.chaired("ios", "lead").await?;
        let build = event("ios", Kind::Request, "alice", "build it").to(senator("worker"));
        let root = w.send(build).await?;
        let refused = async |from: &str, what: &StatusPayload| {
            let before = w.log.head(&at("ios")).await.unwrap();
            let answer = w.send(status("ios", from, root.seq, what)).await;
            assert_eq!(w.log.head(&at("ios")).await.unwrap(), before);
            answer.expect_err(from).status()
        };
        // Persons are asked by an escalation, and nobody waits for itself.
        for on in [
            "senator::alice",
            "senator::worker",
            "senator::*",
            "committee",
        ] {
            assert_eq!(refused("worker", &waits_for(on)).await, 400, "{on}");
        }
        let mut both = waits_for("chair");
        both.escalated_to = Some(name("alice"));
        assert_eq!(refused("worker", &both).await, 400);

        // The chair passes on what waits for it, and says nothing else.
        assert_eq!(refused("lead", &waits_for("speaker")).await, 403);
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        assert_eq!(refused("other", &waits_for("speaker")).await, 403);
        assert_eq!(refused("lead", &waits_for("senator::other")).await, 403);
        let mut more = waits_for("speaker");
        more.title = Some("mine".into());
        assert_eq!(refused("lead", &more).await, 403);
        w.send(status("ios", "lead", root.seq, &waits_for("speaker")))
            .await?;
        assert_eq!(refused("lead", &waits_for("speaker")).await, 403, "again");
        Ok(())
    })
    .await;
}
