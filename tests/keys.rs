#![cfg(feature = "host")]
//! Who may put which metadata key on a message, whatever its value. So no
//! event in the log looks like one that somebody else wrote.
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, EventId, Kind, Name, NewEvent, Principal, PrincipalKind, RosterConfig,
    SeatedAgent, Seq,
    api::{RegisterChild, ThreadOperation},
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{
            self,
            ops::{conference, roles},
            procedure::invoke,
        },
        procedure::AppendEvent,
    },
    meta,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

/// Nobody. An older version would take each for what it was.
const RETIRED: [&str; 12] = [
    "batch_dispatch",
    "batch_plan",
    "batch_plan_revoke",
    "batch_receipt",
    "delegation",
    "delegation_budget",
    "delegation_pending",
    "delegation_revoked",
    "delegation_usage",
    "seat_grant",
    "seat_grant_revoke",
    "trigger",
];

/// No client.
const SERVER: [&str; 30] = [
    meta::ACTION_DISPATCH,
    meta::AGENDA,
    meta::CHAIR_DISCUSSION,
    meta::COMMITTEE_ARCHIVE,
    meta::COMMITTEE_SEAT,
    meta::COMMITTEE_VISIBILITY,
    meta::DESK_WORKER_INTAKE,
    meta::EXECUTION_REFUSED,
    meta::FOR_OFFICE,
    meta::HANDOFF,
    meta::HANDOFF_ACCEPTED,
    meta::IN_PERSON,
    meta::JOINT,
    meta::JOINT_AUTHORIZER,
    meta::JOINT_RECIPIENT,
    meta::MANDATE_REVOKED,
    meta::ORDER_RUN,
    meta::PICK,
    meta::PROPOSAL_VOTE,
    meta::REDIRECTED,
    meta::SECRETARY_APPOINTMENT,
    meta::SECRETARY_DELIVERY,
    meta::SECRETARY_SUMMON,
    meta::SERVICE_RESULT,
    meta::SERVICE_RUN,
    meta::SERVICE_TASK,
    meta::STANDING_ORDER,
    meta::THREAD_ASSIGNEE,
    meta::THREAD_FORWARD,
    meta::WORK,
];

/// Whoever acts for the Speaker's office.
const SPEAKER: [&str; 11] = [
    meta::BRIEF_TOP,
    meta::CHILD_OFFLINE,
    meta::DESK_OUTCOME,
    meta::DESK_PERSON,
    meta::DIGEST,
    meta::EXECUTION_AUTH,
    meta::INITIATED_BY,
    meta::ORCHESTRATION,
    meta::OUTPUT_LEVEL,
    meta::PROVISIONAL,
    meta::TRIAGE,
];

/// The same, and the office of a child Senate.
const OFFICES: [&str; 11] = [
    meta::ACTED_BY,
    meta::ANSWERED_BY,
    meta::CONFERENCE_DECISION,
    meta::CONFERENCE_ID,
    meta::CONFERENCE_INVITE,
    meta::CONFERENCE_PUSH_TARGETS,
    meta::CONFERENCE_REPORT,
    meta::CONFERENCE_STATE,
    meta::FORWARDED_TO,
    meta::ORIGIN,
    meta::RELAYED_EVENT_ID,
];

/// Every constant of `sins::meta`, and what older versions used.
fn keys() -> Vec<&'static str> {
    let source = include_str!("../src/messaging/event/meta.rs");
    let constants = source.split("\npub const ").skip(1);
    constants
        .map(|constant| constant.split('"').nth(1).unwrap())
        .chain(RETIRED)
        .collect()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn ios() -> CommitteeId {
    CommitteeId::new("ios").unwrap()
}

/// Whether `reply` is a refusal because of who sent `key`.
fn is_not_theirs<T>(reply: &Reply<T>, key: &str) -> bool {
    reply.as_ref().is_err_and(|refused| {
        ["is written by", "is reserved for", "belongs to a feature"]
            .iter()
            .any(|why| refused.message().starts_with(&format!("meta.{key} {why}")))
            && refused.status() == 403
    })
}

struct Senate(host::Hosted<(), ()>);

/// Who connects, and as whom they write.
struct Sender {
    what: &'static str,
    person: &'static str,
    from: &'static str,
    on_behalf_of: Option<&'static str>,
}

const PERSON: Sender = Sender {
    what: "a person",
    person: "bob",
    from: "senator::bob",
    on_behalf_of: None,
};
/// Alice is the Speaker, at the machine that the server runs on.
const OFFICE: Sender = Sender {
    what: "the Speaker's office",
    person: "alice",
    from: "speaker",
    on_behalf_of: None,
};
const CHILD: Sender = Sender {
    what: "a child Senate's office",
    person: "bob",
    from: "north::ios::speaker",
    on_behalf_of: None,
};
const OTHERS: [Sender; 4] = [
    Sender {
        what: "the Speaker as a person",
        person: "alice",
        from: "senator::alice",
        on_behalf_of: None,
    },
    Sender {
        what: "an agent",
        person: "bob",
        from: "senator::scout",
        on_behalf_of: None,
    },
    Sender {
        what: "a secretary for its person",
        person: "alice",
        from: "senator::desk",
        on_behalf_of: Some("senator::alice"),
    },
    Sender {
        what: "a service",
        person: "robot",
        from: "senator::robot",
        on_behalf_of: None,
    },
];

impl Senate {
    async fn open() -> Result<Self> {
        let people = ["alice", "bob", "robot"].map(name);
        let roster = RosterConfig {
            principals: vec![
                Principal::new(name("alice")),
                Principal::new(name("bob")),
                Principal::of_kind(name("robot"), PrincipalKind::Service),
            ],
            agents: [("desk", "alice"), ("scout", "bob")]
                .map(|(agent, owner)| SeatedAgent::new(agent.parse().unwrap(), name(owner)))
                .into(),
            speaker: Some("senator::alice".parse()?),
            secretaries: [("alice".parse()?, vec!["desk".parse()?])].into(),
        };
        let token = |person: &Name| TokenConfig::with_token(person.clone(), format!("{person}-1"));
        let mut config = ServerConfig::new(roster, people.iter().map(token).collect());
        config.name = Some(name("acme"));
        config.database_url = "memory:".into();
        let log = sins::storage::connect(&config.database_url).await?;
        let launched = host::launch(
            Server::builder(config, log),
            Some(name("alice")),
            people.into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        let senate = Self(Box::pin(launched).await?);
        let child = RegisterChild {
            speaker: "/acme::senator::bob".parse()?,
        };
        let (ctx, bob) = (senate.0.requests.clone(), senate.who("bob"));
        Box::pin(roles::put_child(ctx, bob, Ok("north".into()), Ok(child))).await?;
        Ok(senate)
    }

    /// Alice is at this machine, the others are not.
    fn who(&self, person: &str) -> host::ops::Person {
        let connected = match person {
            "alice" => self.0.local.as_ref().unwrap(),
            other => &self.0.managed[&name(other)],
        };
        connected.identify(&self.0.requests).unwrap()
    }

    async fn append(&self, person: &str, event: NewEvent) -> Reply<Seq> {
        let person = self.who(person);
        let sent = invoke(&self.0.requests, &person, None, AppendEvent(event));
        Ok(Box::pin(sent).await?.event.seq)
    }

    async fn note(&self, sender: &Sender, key: Option<(&str, Value)>) -> Reply<Seq> {
        let from: Address = sender.from.parse().unwrap();
        let mut note = NewEvent::new(ios(), Kind::Note, from, "hello");
        note.on_behalf_of = sender.on_behalf_of.map(|who| who.parse().unwrap());
        if sender.from == "speaker" {
            note = note.with_meta(meta::ACTED_BY, json!("alice"));
        }
        if let Some((key, value)) = key {
            note = note.with_meta(key, value);
        }
        self.append(sender.person, note).await
    }
}

#[tokio::test]
async fn each_key_has_its_writer() -> Result {
    let senate = Senate::open().await?;
    let keys = keys();
    assert!(keys.len() > 100, "{keys:?}");
    for (sender, theirs) in [
        (&OFFICE, [&SPEAKER[..], &OFFICES].concat()),
        (&CHILD, OFFICES.to_vec()),
        (&PERSON, Vec::new()),
    ]
    .into_iter()
    .chain(OTHERS.iter().map(|sender| (sender, Vec::new())))
    {
        senate.note(sender, None).await?;
        for key in &keys {
            let reserved = [&RETIRED[..], &SERVER, &SPEAKER, &OFFICES].concat();
            let refused = match *key {
                meta::VERIFIED_ORIGIN => sender.person != "alice",
                key => reserved.contains(&key) && !theirs.contains(&key),
            };
            for value in [json!({}), json!(true), json!("senator::scout")] {
                let reply = senate.note(sender, Some((key, value))).await;
                assert_eq!(
                    is_not_theirs(&reply, key),
                    refused,
                    "meta.{key} from {}: {reply:?}",
                    sender.what
                );
            }
        }
    }
    Ok(())
}

/// So an escalation points back at what it is about. A thread somewhere else is
/// the office's to name, and so is an office.
#[tokio::test]
async fn a_senator_names_the_origin_only_on_its_own_committee() -> Result {
    let senate = Senate::open().await?;
    let root = senate.note(&PERSON, None).await?;
    for (from, theirs) in [
        ("ios::senator::scout", true),
        ("web::senator::scout", false),
        ("north::ios::speaker", false),
    ] {
        let origin = json!({"locator": from, "thread": root});
        let reply = senate.note(&PERSON, Some((meta::ORIGIN, origin))).await;
        assert_eq!(reply.is_ok(), theirs, "{from}: {reply:?}");
        assert_eq!(is_not_theirs(&reply, meta::ORIGIN), !theirs, "{from}");
    }
    Ok(())
}

/// Where a message goes makes no difference.
#[tokio::test]
async fn a_room_and_a_command_take_no_more_than_a_committee() -> Result {
    let senate = Senate::open().await?;
    let root = senate.note(&PERSON, None).await?;
    let operation = ThreadOperation::ReplyTo {
        to: "ios::senator::scout".parse()?,
        body: "hello".into(),
    };
    let command = |person: &str| {
        let from = Address::Senator(person.parse().unwrap());
        operation
            .append_command(ios(), from, root, EventId::new())
            .with_meta(meta::VERIFIED_ORIGIN, json!("session"))
    };
    let refused = senate.append("bob", command("bob")).await;
    assert!(
        is_not_theirs(&refused, meta::VERIFIED_ORIGIN),
        "{refused:?}"
    );
    senate.append("alice", command("alice")).await?;

    let ctx = || senate.0.requests.clone();
    let ask = json!({"topic": "Plan", "seats": [{"target": "ios::senator::scout"}]});
    let ask = Ok(serde_json::from_value(ask)?);
    let room = conference::create(ctx(), senate.who("bob"), None, ask).await?;
    let room = room.id.to_string();
    conference::start(ctx(), senate.who("bob"), Ok(room.clone())).await?;
    let post = async |key: Option<&str>| {
        let meta: Value = key.map(|key| (key, json!({}))).into_iter().collect();
        let post = json!({"from": "senator::bob", "body": "hello", "meta": meta});
        let post = Ok(serde_json::from_value(post).unwrap());
        Box::pin(conference::post_event(
            ctx(),
            senate.who("bob"),
            Ok(room.clone()),
            post,
        ))
        .await
    };
    post(None).await?;
    for key in [&RETIRED[..], &SERVER, &SPEAKER, &OFFICES].concat() {
        let refused = post(Some(key)).await;
        assert!(is_not_theirs(&refused, key), "meta.{key}: {refused:?}");
    }
    Ok(())
}
