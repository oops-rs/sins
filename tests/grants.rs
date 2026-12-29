#![cfg(all(feature = "assembly", feature = "log"))]
//! Seat grants: what a revocation ends, and that the server and the receiver of
//! a request judge a grant alike, before and after a restart. Synthetic
//! identities and temporary stores.
use std::sync::Arc;

use chrono::Utc;
use sins::{
    Address, Admin, Administration, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal,
    RosterConfig, SeatGrant, SeatGrantRevocation, SeatGrantsPage, SeatedAgent, SenatorName, Seq,
    TriagePayload, TriageVerdict,
    api::{AppendResponse, Heartbeat},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig, assembly,
        host::{self, procedure::invoke},
        procedure::{AppendEvent, ListSeatGrants, SendHeartbeat},
    },
    meta,
    storage::{self, LogStore, MemoryStore},
};

type Host = host::Hosted<(), ()>;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;
const PEOPLE: [&str; 3] = ["alice", "bob", "dana"];
const AGENTS: [(&str, &str); 4] = [
    ("lead", "alice"),
    ("runner", "alice"),
    ("other", "alice"),
    ("bob-agent", "bob"),
];

/// A running Senate and who owns its agents.
struct Senate {
    host: Host,
    admin: Arc<Admin>,
    owners: Vec<(&'static str, &'static str)>,
}

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

fn seat(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn addr(s: &str) -> Address {
    Address::senator(&seat(s))
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

fn note(from: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Note, addr(from), "note")
}

fn request(from: &str, to: &str) -> NewEvent {
    NewEvent::new(ios(), Kind::Request, addr(from), "do it").to(addr(to))
}

fn principals(names: &[&str]) -> Vec<Principal> {
    names.iter().map(|n| Principal::new(name(n))).collect()
}

/// Alice lets Bob send requests to `runner`, for good.
fn seat_grant(their_agents: bool) -> NewEvent {
    let grant = SeatGrant {
        committee: ios(),
        target_seat: seat("runner"),
        granted_by: name("alice"),
        grantee: name("bob"),
        include_their_agents: their_agents,
        expires_at: None,
        note: None,
    };
    note("alice").with_meta(meta::SEAT_GRANT, grant.value())
}

fn seat_revocation(by: &str, grant: &EventId) -> NewEvent {
    let revoke = SeatGrantRevocation {
        grant_id: grant.clone(),
        reason: None,
    };
    note(by).with_meta(meta::SEAT_GRANT_REVOKE, revoke.value())
}

impl Senate {
    async fn open(store: Arc<dyn LogStore>) -> Result<Self> {
        Self::open_as(store, &PEOPLE, AGENTS.into()).await
    }

    async fn open_as(
        store: Arc<dyn LogStore>,
        people: &[&str],
        owners: Vec<(&'static str, &'static str)>,
    ) -> Result<Self> {
        let roster = RosterConfig {
            principals: principals(people),
            agents: owners
                .iter()
                .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
                .collect(),
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let mut config = ServerConfig::new(
            roster,
            people
                .iter()
                .map(|p| TokenConfig::with_token(name(p), format!("{p}-token")))
                .collect(),
        );
        config.owners = vec![name("alice")];
        let (host, admin) = assembly::launch(
            Server::builder(config, store),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            people.iter().map(|p| name(p)).collect(),
            |_| Ok(()),
            async { Ok(()) },
        )
        .await?;
        let senate = Self {
            host,
            admin,
            owners,
        };
        for (agent, owner) in &senate.owners {
            senate.send(note(agent)).await?;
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
            let who = senate.person(owner);
            Box::pin(invoke(
                &senate.host.requests,
                &who,
                None,
                SendHeartbeat(ios(), beat),
            ))
            .await?;
        }
        Ok(senate)
    }

    async fn close(self) -> Result {
        self.host.runtime.shutdown().await?;
        Ok(())
    }

    fn person(&self, who: &str) -> host::ops::Person {
        self.host.managed[&name(who)]
            .identify(&self.host.requests)
            .unwrap()
    }

    async fn append(&self, event: NewEvent) -> Reply<AppendResponse> {
        let from = event.from.as_senator().unwrap().to_string();
        let owner = self.owners.iter().find(|(agent, _)| *agent == from);
        let who = self.person(owner.map_or(from.as_str(), |(_, owner)| owner));
        Box::pin(invoke(&self.host.requests, &who, None, AppendEvent(event))).await
    }

    async fn send(&self, event: NewEvent) -> Reply<Event> {
        Ok(self.append(event).await?.event)
    }

    /// The Speaker's verdict on the root `seq`.
    async fn verdict(&self, seq: Seq) -> TriageVerdict {
        self.triage(seq).await.verdict
    }

    async fn triage(&self, seq: Seq) -> TriagePayload {
        let thread = self.admin.thread(&ios(), seq).await.unwrap();
        let mut found = thread.iter().filter_map(TriagePayload::of);
        found.next().expect("no verdict")
    }

    /// What the server says to a request it stores.
    async fn judge(&self, event: NewEvent) -> Reply<TriageVerdict> {
        let sent = self.send(event).await?;
        Ok(self.verdict(sent.seq).await)
    }

    async fn grants(&self) -> SeatGrantsPage {
        let who = self.person("alice");
        Box::pin(invoke(
            &self.host.requests,
            &who,
            None,
            ListSeatGrants(ios()),
        ))
        .await
        .unwrap()
    }

    /// Whether the one seat grant of the committee is in force.
    async fn seat_grant_active(&self) -> bool {
        let page = self.grants().await;
        assert_eq!(page.grants.len(), 1);
        page.grants[0].is_active(Utc::now())
    }
}

async fn stores() -> Result<(tempfile::TempDir, Vec<Arc<dyn LogStore>>)> {
    let dir = tempfile::tempdir()?;
    let url = format!("sqlite:{}", dir.path().join("log.db").display());
    let sqlite = storage::connect(&url).await?;
    Ok((dir, vec![Arc::new(MemoryStore::new()), sqlite]))
}

fn status<T: std::fmt::Debug>(reply: Reply<T>) -> u16 {
    reply.expect_err("accepted").status()
}

/// The owner of an agent may end a grant that an earlier owner made. It does
/// not come back when the agent does, or when that owner leaves.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_owners_revocation_ends_a_seat_grant_for_good() -> Result {
    let passed_on = vec![("lead", "alice"), ("runner", "dana"), ("bob-agent", "bob")];
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        let grant = s.send(seat_grant(true)).await?;
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::Agent
        );
        // Dana does not own the agent yet.
        let refused = s.send(seat_revocation("dana", &grant.id)).await;
        assert_eq!(status(refused), 403);
        s.close().await?;

        let s = Senate::open_as(store.clone(), &PEOPLE, passed_on.clone()).await?;
        s.send(seat_revocation("dana", &grant.id)).await?;
        assert!(!s.seat_grant_active().await);
        s.close().await?;

        let s = Senate::open_as(store, &["alice", "bob"], AGENTS.into()).await?;
        assert!(!s.seat_grant_active().await);
        for from in ["bob", "bob-agent"] {
            assert_eq!(
                s.judge(request(from, "runner")).await?,
                TriageVerdict::NeedsHuman
            );
        }
    }
    Ok(())
}

/// A grant counts for the people listed now, not for those listed when the
/// committee's grants were first read.
#[tokio::test(flavor = "multi_thread")]
async fn a_seat_grant_follows_the_roster_without_a_restart() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store.clone()).await?;
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        assert!(s.grants().await.grants.is_empty());
        s.admin.set_principals(principals(&PEOPLE)).await?;
        let grant = s.send(seat_grant(false)).await?;
        assert!(s.seat_grant_active().await);
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::Agent
        );

        // Without Bob it is not in force, and with him it is again.
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        assert!(s.grants().await.grants.is_empty());
        s.admin.set_principals(principals(&PEOPLE)).await?;
        assert!(s.seat_grant_active().await);

        // It can be revoked while he is away, and then stays so.
        s.admin
            .set_principals(principals(&["alice", "dana"]))
            .await?;
        s.send(seat_revocation("alice", &grant.id)).await?;
        s.admin.set_principals(principals(&PEOPLE)).await?;
        assert!(!s.seat_grant_active().await);
        s.close().await?;
        let s = Senate::open(store).await?;
        assert!(!s.seat_grant_active().await);
        assert_eq!(
            s.judge(request("bob", "runner")).await?,
            TriageVerdict::NeedsHuman
        );
    }
    Ok(())
}

/// A grant or a revocation means something only on its own committee. One
/// that would be delivered to another is refused, not stored there.
#[tokio::test(flavor = "multi_thread")]
async fn a_grant_or_revocation_does_not_move_to_another_committee() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let mut lab = note("alice");
        lab.committee = CommitteeId::new("lab")?;
        s.send(lab).await?;
        let grant = s.send(seat_grant(false)).await?;
        let to = |event: NewEvent, seat: &str| event.with_meta(meta::INTENDED, seat.into());
        let end_grant = || seat_revocation("alice", &grant.id);
        for event in [seat_grant(true), end_grant()] {
            assert_eq!(status(s.send(to(event, "lab::chair")).await), 400);
        }
        assert!(s.seat_grant_active().await);

        // Naming a seat of the same committee moves nothing.
        s.send(to(end_grant(), "ios::senator::runner")).await?;
        assert!(!s.seat_grant_active().await);
    }
    Ok(())
}

/// What a note may set as a duty is judged on the note's own committee, and a
/// request to oneself by where it goes.
#[tokio::test(flavor = "multi_thread")]
async fn an_intended_seat_passes_no_rule_by() -> Result {
    let (_dir, stores) = stores().await?;
    for store in stores {
        let s = Senate::open(store).await?;
        let mut lab = note("alice");
        lab.committee = CommitteeId::new("lab")?;
        s.send(lab).await?;
        let to = |event: NewEvent, seat: &str| event.with_meta(meta::INTENDED, seat.into());
        let duty = |from| {
            let duty = serde_json::json!({"senator": "bob-agent", "duty": "reviews"});
            note(from).with_meta(meta::DUTY, duty)
        };
        assert_eq!(status(s.send(to(duty("bob"), "lab::chair")).await), 400);
        s.send(to(duty("bob"), "ios::senator::runner")).await?;

        // The chair is `lead`.
        let mut own = request("bob-agent", "bob-agent");
        assert_eq!(status(s.send(own.clone()).await), 403);
        own.id = EventId::new();
        own.to.clear();
        assert_eq!(
            status(s.send(to(own, "ios::senator::bob-agent")).await),
            403
        );
    }
    Ok(())
}

/// The receiver's check of a seat grant releases no request that the server
/// left to a person.
#[test]
fn the_receiver_takes_for_a_person_only_whom_the_server_does() -> Result {
    let now = Utc::now();
    let roster = sins::Roster::new(
        principals(&["alice", "bob"]),
        AGENTS
            .map(|(a, o)| SeatedAgent::new(seat(a), name(o)))
            .into(),
    )?;
    let people = roster.people();
    // For Bob himself, not for his agents.
    let granted = seat_grant(false).into_event(Seq(1), now);
    let fold = sins::SeatGrantFold::fold([&granted], people.clone());
    let page = SeatGrantsPage {
        committee: ios(),
        head: Seq(1),
        grants: fold.records(),
    };
    let source = |simulated, sender_is_bot| {
        serde_json::from_value::<sins::Source>(serde_json::json!({
            "platform": "test", "group_id": "g", "simulated": simulated, "sender_is_bot": sender_is_bot,
        }))
    };
    let for_bob = |from| {
        let mut event = NewEvent::new(ios(), Kind::Request, from, "do it").to(addr("runner"));
        event.on_behalf_of = Some(addr("bob"));
        event
    };
    let direct = || request("bob", "runner");
    for (what, event, agent) in [
        ("Bob", direct(), true),
        (
            "Bob from chat",
            for_bob(Address::Speaker).with_source(source(false, false)?),
            true,
        ),
        ("an agent for Bob", for_bob(addr("bob-agent")), false),
        (
            "an agent for Bob, naming a chat",
            for_bob(addr("bob-agent")).with_source(source(false, false)?),
            false,
        ),
        ("the Speaker for Bob", for_bob(Address::Speaker), false),
        (
            "a simulated chat",
            for_bob(Address::Speaker).with_source(source(true, false)?),
            false,
        ),
        (
            "a bot as Bob",
            direct().with_source(source(false, true)?),
            false,
        ),
        (
            "Bob, also to an agent without a grant",
            direct().to(addr("other")),
            false,
        ),
    ] {
        let event = event.into_event(Seq(2), now);
        let seated = [seat("runner"), seat("other")];
        let triage =
            sins::deterministic_root_triage(&event, &roster, &fold, &seated, sins::Locale::En, now)
                .unwrap();
        assert_eq!(triage.verdict == TriageVerdict::Agent, agent, "{what}");
        let delivers = |triage| {
            page.allows_delivery(
                &event,
                &seat("runner"),
                &name("alice"),
                &people,
                triage,
                now,
            )
        };
        assert_eq!(delivers(Some(&triage)), agent, "{what}");
        // Without the verdict the receiver cannot know the other recipients.
        if event.to.len() == 1 {
            assert_eq!(delivers(None), agent, "{what}, no verdict");
        }
    }
    Ok(())
}
