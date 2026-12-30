#![cfg(feature = "memory")]
//! The command chain in a Senate that no person leads: its Speaker is a
//! service, and work goes down to its agents without anybody's approval.
//! Synthetic identities, on an in-memory store and, if built in, a SQLite one.
use sins::{
    DocketItem, ExecutionAuthMode, ExecutionAuthPayload, Handoff, HandoffBasis, Name, Redirected,
    ThreadSummary, api::Heartbeat, prelude::*, procedure::*,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn at(committee: &str) -> CommitteeId {
    committee.parse().unwrap()
}
fn seat(name: &str) -> SenatorName {
    name.parse().unwrap()
}
fn ask(from: &str, to: &str) -> NewEvent {
    let from = match from {
        "speaker" => Address::Speaker,
        name => Address::senator(&seat(name)),
    };
    let ask = NewEvent::new(at("ios"), Kind::Request, from, "build it");
    ask.to(to.parse().unwrap())
}
fn mode(event: &Event) -> Option<ExecutionAuthMode> {
    ExecutionAuthPayload::of(event).map(|auth| auth.mode)
}

/// The service `ci` is Speaker and runs `lead`, `dev` and `test`. Another
/// service, `qa`, runs `probe`, and a person, `ada`, runs `scout`.
struct World {
    senate: Senate,
    admin: Admin,
    keys: Keys,
}

struct Keys([(&'static str, Credentials); 3]);

impl Keys {
    fn new() -> Result<Self> {
        let key = |who| Credentials::generate().map(|key| (who, key));
        Ok(Self([key("ci")?, key("qa")?, key("ada")?]))
    }
    /// Those of whoever runs `agent`.
    fn of(&self, agent: &str) -> &Credentials {
        let who = match agent {
            "probe" | "qa" => "qa",
            "scout" | "ada" => "ada",
            _ => "ci",
        };
        &self.0.iter().find(|(name, _)| *name == who).unwrap().1
    }
}

fn charter(speaker: &str, keys: &Keys) -> Charter {
    let mut charter = Senate::charter("demo")
        .service("ci", keys.of("ci"))
        .service("qa", keys.of("qa"))
        .person("ada", keys.of("ada"))
        .appoint_speaker(speaker);
    for (agent, owner) in [
        ("lead", "ci"),
        ("dev", "ci"),
        ("test", "ci"),
        ("probe", "qa"),
        ("scout", "ada"),
    ] {
        charter = charter.agent(agent, owner);
    }
    charter
}

impl World {
    async fn open(keys: Keys, set_up: impl Fn(Charter) -> Charter) -> Result<Self> {
        Self::led_by("ci", keys, set_up).await
    }

    async fn led_by(
        speaker: &str,
        keys: Keys,
        set_up: impl Fn(Charter) -> Charter,
    ) -> Result<Self> {
        let (senate, admin) = set_up(charter(speaker, &keys))
            .convene_administered(Administration::Governance)
            .await?;
        let w = Self {
            senate,
            admin,
            keys,
        };
        for agent in ["lead", "dev", "test", "probe", "scout"] {
            let beat = Heartbeat {
                agent: seat(agent),
                sessions: 1,
                cursor: Seq::ZERO,
                left: false,
                paused: false,
                dir: None,
                branch: None,
                hosted: None,
            };
            w.call(agent, SendHeartbeat(at("ios"), beat)).await?;
        }
        Ok(w)
    }

    /// `lead` is appointed and the chain is on.
    async fn commanded(keys: Keys, set_up: impl Fn(Charter) -> Charter) -> Result<Self> {
        let w = Self::open(keys, set_up).await?;
        w.admin.set_appointed_authority(true).await?;
        w.admin.set_command_chain(true).await?;
        w.admin.appoint_chair(&at("ios"), seat("lead")).await?;
        Ok(w)
    }

    async fn call<P: Procedure>(
        &self,
        agent: &str,
        what: P,
    ) -> std::result::Result<P::Output, sins::engine::ApiFailure> {
        let client = self.senate.client();
        client.invoke(self.keys.of(agent), what).await
    }

    async fn send(&self, event: NewEvent) -> std::result::Result<Event, sins::engine::ApiFailure> {
        let from = event.from.as_senator().cloned();
        let from = from.as_ref().map_or("ci", SenatorName::as_str);
        let sent = self.call(from, AppendEvent(event)).await?;
        Ok(sent.event)
    }

    /// Why `event` is refused with 403.
    async fn refused(&self, event: NewEvent) -> String {
        let refused = self.send(event).await.expect_err("a refusal");
        assert_eq!(refused.status(), 403, "{refused}");
        refused.message().to_owned()
    }

    async fn docket(&self) -> Result<Vec<DocketItem>> {
        let read = ReadDocket(at("ios"), DocketRole::Speaker);
        Ok(self.call("ci", read).await?.items)
    }

    async fn log(&self) -> Result<Vec<Event>> {
        let read = ReadEvents(at("ios"), Default::default());
        Ok(self.call("ci", read).await?.events)
    }

    async fn task(&self, root: &Event) -> Result<ThreadSummary> {
        let read = ReadThreads(at("ios"), Default::default());
        let mut threads = self.call("ci", read).await?.threads.into_iter();
        Ok(threads.find(|t| t.root == root.seq).expect("a task"))
    }
}

#[tokio::test]
async fn work_goes_down_in_a_senate_that_no_person_leads() -> Result {
    let w = World::commanded(Keys::new()?, |charter| charter).await?;
    let chair = w.call("ci", GetChair(at("ios"))).await?;
    let term = chair.appointment().expect("an appointment").clone();
    assert_eq!((&term.chair, term.by.as_str()), (&seat("lead"), "ci"));

    // From the Speaker to its chair, and from there to an agent.
    let given = w.send(ask("speaker", "senator::lead")).await?;
    let appointment = Some(term.id.clone());
    assert_eq!(
        mode(&given),
        Some(ExecutionAuthMode::Speaker { appointment })
    );
    let below = w.send(ask("lead", "senator::dev")).await?;
    let appointed = ExecutionAuthMode::Appointed {
        chair: seat("lead"),
        appointment: term.id.clone(),
    };
    assert_eq!(mode(&below), Some(appointed));
    for (event, worker) in [(&given, "lead"), (&below, "dev")] {
        let read = ReadDelegation(at("ios"), event.seq);
        let permit = w.call(worker, read).await?.expect("a permit");
        assert!(permit.allows(event, &seat(worker), &Name::new("ci")?));
        assert_eq!(
            w.call("scout", ReadDelegation(at("ios"), event.seq))
                .await?,
            None
        );
    }

    // What an agent asks is for the chair to decide, whoever runs it.
    for (from, to, asked_for) in [
        ("dev", "senator::lead", None),
        ("dev", "senator::test", Some("test")),
        ("probe", "senator::dev", Some("dev")),
        ("dev", "senator::scout", Some("scout")),
    ] {
        let asked = w.send(ask(from, to)).await?;
        let handoff = Handoff::of(&asked).expect("a handoff");
        assert_eq!(handoff.basis, HandoffBasis::Chain, "{from} asks {to}");
        assert_eq!(handoff.asked_for, asked_for.map(seat), "{from} asks {to}");
        assert_eq!(asked.to, [Address::senator(&seat("lead"))]);
        let accept = AcceptHandoff {
            committee: at("ios"),
            root: asked.seq,
            chair: seat("lead"),
        };
        w.call("lead", accept).await?;
        let read = ReadDelegation(at("ios"), asked.seq);
        assert!(w.call("lead", read).await?.is_some(), "{from} asks {to}");
    }
    // What the chair may not give out itself, it asks the Speaker.
    let up = w.send(ask("lead", "senator::scout")).await?;
    assert_eq!(up.to, [Address::Speaker]);
    let was = Redirected::of(&up).expect("whom it named");
    assert_eq!(was.to, ["senator::scout".parse()?]);
    let on_docket: Vec<_> = w
        .docket()
        .await?
        .iter()
        .map(|item| item.event.seq)
        .collect();
    assert_eq!(on_docket, [up.seq]);

    // Nobody waits for the approval of a service, nor of a person.
    let query = Default::default();
    let threads = w.call("ci", ReadThreads(at("ios"), query)).await?.threads;
    assert!(
        threads.iter().all(|t| t.escalation.is_none()),
        "{threads:?}"
    );
    Ok(())
}

/// Nobody approves a request for a service. So it is taken only if somebody
/// decides on it, or if the startup policy allows it as before.
#[tokio::test]
async fn a_service_asks_only_what_somebody_can_decide() -> Result {
    let route = |charter: Charter| charter.authorize_dispatch("ios", "scout");
    let w = World::open(Keys::new()?, route).await?;
    let chaired = |senator: &str| PutChair {
        committee: at("ios"),
        senator: seat(senator),
        acted_by: None,
    };
    let requests = [
        ("dev", "senator::lead"),
        ("lead", "senator::dev"),
        ("lead", "speaker"),
        ("probe", "senator::lead"),
        ("speaker", "senator::lead"),
    ];
    for (from, to) in requests {
        let why = w.refused(ask(from, to)).await;
        assert!(why.contains("outside its Speaker policy"), "{why}");
    }
    w.admin.set_appointed_authority(true).await?;
    w.admin.set_command_chain(true).await?;
    let first = ask("dev", "senator::lead");
    for event in [first.clone()]
        .into_iter()
        .chain(requests.map(|(from, to)| ask(from, to)))
    {
        w.send(event).await?;
    }

    // Another service runs the one, a person the other.
    for (to, says) in [
        ("senator::probe", "neither a chair nor the Speaker"),
        ("senator::scout", "does not chair"),
    ] {
        let why = w.refused(ask("speaker", to)).await;
        assert!(why.contains(says), "{why}");
    }
    // The owner of this Senate let the Speaker ask that person's chair.
    w.call("ci", chaired("scout")).await?;
    let asked = w.send(ask("speaker", "senator::scout")).await?;
    assert_eq!(mode(&asked), None);
    assert_eq!(
        w.task(&asked).await?.escalated_now(),
        Some(&Name::new("ada")?)
    );
    let why = w.refused(ask("speaker", "senator::probe")).await;
    assert!(why.contains("neither a chair nor the Speaker"), "{why}");

    // The Speaker asks any person, and nobody has to approve that.
    let asked = w.send(ask("speaker", "senator::ada")).await?;
    assert_eq!(asked.to, ["senator::ada".parse()?]);

    // A command is judged once, also when the switch has gone off.
    w.admin.set_command_chain(false).await?;
    let head = w.log().await?.len();
    let again = w.send(first.clone()).await?;
    assert_eq!((again.id, w.log().await?.len()), (first.id, head));
    w.refused(ask("dev", "senator::lead")).await;
    Ok(())
}

/// A name belongs to whoever first writes with it. What is refused outright takes
/// none.
#[tokio::test]
async fn a_refused_request_of_a_service_takes_no_name() -> Result {
    let w = World::open(Keys::new()?, |charter| charter).await?;
    let as_newbot = |kind| {
        let from = Address::senator(&seat("newbot"));
        NewEvent::new(at("ios"), kind, from, "hello").to("senator::dev".parse().unwrap())
    };
    let refused = w.call("ci", AppendEvent(as_newbot(Kind::Request))).await;
    let refused = refused.expect_err("a refusal");
    assert_eq!(refused.status(), 403);
    assert!(
        refused.message().contains("outside its Speaker policy"),
        "{refused}"
    );
    w.call("ada", AppendEvent(as_newbot(Kind::Note))).await?;

    // With the chain on somebody decides on it, and the agent is the service's.
    let w = World::open(Keys::new()?, |charter| charter).await?;
    w.admin.set_appointed_authority(true).await?;
    w.admin.set_command_chain(true).await?;
    let asked = w.call("ci", AppendEvent(as_newbot(Kind::Request))).await?;
    assert_eq!(asked.event.to, [Address::Speaker]);
    let taken = w.call("ada", AppendEvent(as_newbot(Kind::Note))).await;
    assert_eq!(taken.expect_err("the name of another").status(), 403);
    Ok(())
}

/// An agent of a person who leads would ask her directly for want of a chair.
#[tokio::test]
async fn a_service_makes_no_person_approve_its_requests() -> Result {
    let w = World::led_by("ada", Keys::new()?, |charter| charter).await?;
    w.admin.set_appointed_authority(true).await?;
    w.admin.set_command_chain(true).await?;
    let why = w.refused(ask("dev", "senator::scout")).await;
    assert!(why.contains("neither a chair nor the Speaker"), "{why}");
    let asked = w.send(ask("dev", "senator::lead")).await?;
    assert_eq!(asked.to, [Address::Speaker]);
    Ok(())
}

#[tokio::test]
async fn the_host_of_a_service_appoints_its_chair() -> Result {
    let w = World::open(Keys::new()?, |charter| charter).await?;
    let ios = at("ios");
    let refused = w.admin.appoint_chair(&ios, seat("lead")).await.unwrap_err();
    assert!(refused.to_string().contains("switched off"), "{refused}");
    w.admin.set_appointed_authority(true).await?;
    let refused = w.admin.appoint_chair(&ios, seat("nobody")).await;
    assert!(refused.is_err());

    let first = w.admin.appoint_chair(&ios, seat("lead")).await?;
    let head = w.log().await?.len();
    let again = w.admin.appoint_chair(&ios, seat("lead")).await?;
    assert_eq!((again, w.log().await?.len()), (first.clone(), head));
    // Its credentials name nobody else, and end no appointment.
    let other = PutChair {
        committee: at("ios"),
        senator: seat("dev"),
        acted_by: None,
    };
    assert!(w.call("ci", other).await.is_err());
    let next = w.admin.appoint_chair(&ios, seat("dev")).await?;
    assert_ne!(next.appointment.id, first.appointment.id);
    let ended = |chair: &sins::api::ChairInfo| {
        let mut terms = chair.appointments.iter();
        terms.find(|a| a.id == first.appointment.id).unwrap().ended
    };
    assert!(ended(&next.chair).is_some());

    // A person or an agent who is Speaker decides itself.
    let open = |speaker: &str, grant| -> Result<_> {
        Ok(charter(speaker, &Keys::new()?).convene_administered(grant))
    };
    for speaker in ["ada", "scout"] {
        let (_senate, admin) = open(speaker, Administration::Governance)?.await?;
        admin.set_appointed_authority(true).await?;
        let refused = admin.appoint_chair(&ios, seat("lead")).await.unwrap_err();
        assert!(refused.to_string().contains("a service"), "{refused}");
    }
    let (_senate, admin) = open("ci", Administration::Services)?.await?;
    let refused = admin.appoint_chair(&ios, seat("lead")).await.unwrap_err();
    assert!(refused.to_string().contains("governance"), "{refused}");
    Ok(())
}

/// The task of a mandate goes by its policy and its budget, not by the chain.
#[tokio::test]
async fn a_mandate_stays_a_mandate() -> Result {
    let policy = ServiceExecutionPolicy {
        id: EventId::new(),
        committee: at("ios"),
        chair: seat("lead"),
        prompt: "Count reports".into(),
        expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
        max_runs: 2,
    };
    let w = World::commanded(Keys::new()?, |charter| {
        let done = |_| async { Ok("done".to_owned()) };
        charter.authorize_dispatch("ios", "lead").delegable_mandate(
            policy.clone(),
            [seat("dev")],
            done,
        )
    })
    .await?;
    let task = |slot| SubmitBoundTask {
        id: EventId::new(),
        mandate: Mandate {
            policy_id: policy.id.clone(),
            slot,
        },
    };
    let parent = w.call("ci", task(0)).await?;
    let part = DelegateTask {
        parent: parent.clone(),
        chair: seat("lead"),
        worker: seat("dev"),
        id: EventId::new(),
        slot: 1,
    };
    let part = w.call("ci", part).await?;
    for task in [part, parent] {
        let run = w.call("ci", ExecuteTask(task)).await?;
        assert_eq!(run.status, ServiceRunStatus::Succeeded);
    }
    assert!(w.call("ci", task(2)).await.is_err(), "the budget is spent");
    assert!(w.log().await?.iter().all(|event| mode(event).is_none()));
    Ok(())
}

#[cfg(feature = "embedded")]
#[tokio::test]
async fn an_appointment_outlives_the_process() -> Result {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("log.db");
    let keys = Keys::new()?;
    let first = World::commanded(keys, |charter| charter.sqlite(&file)).await?;
    let given = first.send(ask("lead", "senator::dev")).await?;
    let World { senate, keys, .. } = first;
    senate.adjourn().await?;

    let again = World::open(keys, |charter| charter.sqlite(&file)).await?;
    let head = again.log().await?.len();
    let kept = again.admin.appoint_chair(&at("ios"), seat("lead")).await?;
    assert_eq!(again.log().await?.len(), head);
    let read = ReadDelegation(at("ios"), given.seq);
    let permit = again.call("dev", read).await?.expect("a permit");
    assert_eq!(permit.grant_id, kept.appointment.id);
    assert!(mode(&again.send(ask("speaker", "senator::lead")).await?).is_some());
    Ok(())
}
