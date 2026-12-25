#![cfg(feature = "host")]
//! What an outsider learns of a private committee by naming things: as much as
//! if it did not exist.
//!
//! Most cases ask the same of two Senates. One has the private committees
//! `payroll`, `audit` and `vault`, the other never had them. The answers must
//! be equal. Every case runs on an in-memory store and on a SQLite one.
use serde_json::{Value, json};
use sins::{
    Address, CommitteeId, Event, EventId, Kind, Name, NewEvent, Principal, RosterConfig,
    SeatedAgent, SenatorName, Seq,
    api::ThreadOperation,
    engine::{
        ApiFailure, Server, ServerConfig, TokenConfig,
        host::{self, procedure::invoke},
        procedure::{
            AppendEvent, AssignAlias, ListCommitteeAliases, Procedure, ReadEvents,
            ReplaceSecretaries, ResolveName, SendHeartbeat, SetArchive, SetBotSeat, SetVisibility,
        },
    },
    meta,
    storage::LogStore,
};
use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

struct World {
    h: host::Hosted<(), ()>,
    log: Arc<dyn LogStore>,
    _dir: tempfile::TempDir,
}

fn at(committee: &str) -> CommitteeId {
    CommitteeId::new(committee).unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn seat(name: &str) -> SenatorName {
    name.parse().unwrap()
}

fn note(committee: &str, from: &str, body: &str) -> NewEvent {
    NewEvent::new(
        at(committee),
        Kind::Note,
        Address::senator(&seat(from)),
        body,
    )
}

fn body<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Alice is the Speaker. Bob and dana are people with no office. Bob runs
/// `scout` and `claude-desk`, which is the office's secretary.
impl World {
    async fn new(sqlite: bool, private: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let log = sins::storage::connect(&url).await?;
        let roster = RosterConfig {
            principals: ["alice", "bob", "dana"]
                .map(|p| Principal::new(name(p)))
                .into(),
            agents: [("scout", "bob"), ("claude-desk", "bob"), ("aide", "alice")]
                .map(|(agent, owner)| SeatedAgent::new(seat(agent), name(owner)))
                .into(),
            speaker: Some("senator::alice".parse()?),
            secretaries: [("alice".parse()?, vec![seat("claude-desk")])].into(),
            ..Default::default()
        };
        let tokens = vec![TokenConfig::with_token(name("alice"), "test-only")];
        let mut config = ServerConfig::new(roster, tokens);
        config.owners = vec![name("alice")];
        let launched = host::launch(
            Server::builder(config, log.clone()),
            Some(name("alice")),
            ["bob", "dana"].map(name).into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        let w = Self {
            h: Box::pin(launched).await?,
            log,
            _dir: dir,
        };
        for committee in ["open", "other"] {
            w.say("alice", note(committee, "alice", "hello")).await?;
        }
        if private {
            for committee in ["payroll", "audit", "vault"] {
                w.hide(committee, &[]).await?;
            }
            for (committee, agent, alias) in [
                ("payroll", "claude-ledger", "lead"),
                ("payroll", "claude-books", "twin"),
                ("audit", "claude-rolls", "twin"),
            ] {
                w.arrive("alice", committee, agent).await?;
                w.alias("alice", agent, alias, Some(committee)).await?;
            }
            let archive = body(json!({"archived": true, "id": EventId::new()}));
            w.call("alice", None, SetArchive(at("vault"), archive))
                .await?;
        }
        Ok(w)
    }

    async fn call<P: Procedure>(
        &self,
        who: &str,
        caller: Option<&str>,
        call: P,
    ) -> Reply<P::Output> {
        let id = match who {
            "alice" => self.h.local.as_ref().unwrap(),
            other => &self.h.managed[&name(other)],
        };
        let person = id.identify(&self.h.requests).unwrap();
        let caller = caller.map(at);
        Box::pin(invoke(&self.h.requests, &person, caller.as_ref(), call)).await
    }

    async fn say(&self, who: &str, event: NewEvent) -> Reply<Event> {
        Ok(self.call(who, None, AppendEvent(event)).await?.event)
    }

    async fn hide(&self, committee: &str, members: &[&str]) -> Reply<()> {
        let change = json!({"private": true, "members": members, "id": EventId::new()});
        self.call("alice", None, SetVisibility(at(committee), body(change)))
            .await?;
        Ok(())
    }

    async fn alias(&self, who: &str, agent: &str, alias: &str, on: Option<&str>) -> Reply<()> {
        let set = json!({"alias": alias, "committee": on});
        self.call(who, None, AssignAlias(seat(agent), body(set)))
            .await?;
        Ok(())
    }

    /// `agent` connects to `committee` and says so.
    async fn arrive(&self, who: &str, committee: &str, agent: &str) -> Reply<()> {
        let beat = body(json!({"agent": agent, "sessions": 1, "cursor": 0}));
        self.call(who, None, SendHeartbeat(at(committee), beat))
            .await?;
        self.say(who, note(committee, agent, "ready")).await?;
        Ok(())
    }

    async fn events(&self, committee: &str) -> Vec<Event> {
        self.log.read(&at(committee), Seq::ZERO, 500).await.unwrap()
    }

    async fn stop(self) -> Result {
        Ok(self.h.runtime.shutdown().await?)
    }
}

/// An answer without what differs between any two calls.
fn told<T: serde::Serialize>(answer: Reply<T>) -> Value {
    let mut told = match answer {
        Ok(answer) => serde_json::to_value(answer).unwrap(),
        Err(refused) => json!({"status": refused.status(), "says": refused.to_string()}),
    };
    if let Some(told) = told.as_object_mut() {
        told.remove("id");
        told.remove("ts");
    }
    told
}

/// Ask both Senates, on both stores.
async fn same_answers(ask: impl AsyncFn(&World) -> Vec<(String, Value)>) {
    for sqlite in [false, true] {
        let mut answers = Vec::new();
        for private in [true, false] {
            let w = World::new(sqlite, private).await.unwrap();
            answers.push(Box::pin(ask(&w)).await);
            w.stop().await.unwrap();
        }
        let [with, without] = answers.try_into().unwrap();
        let with: Vec<_> = with.into_iter().zip(without).collect();
        let differ: Vec<_> = with.iter().filter(|(a, b)| a != b).collect();
        assert!(differ.is_empty(), "sqlite={sqlite}: {differ:#?}");
    }
}

/// Names of private committees, near misses, and their aliases and agents.
const NAMES: [&str; 17] = [
    "payroll::chair",
    "payroll::speaker",
    "payroll::senator::zz",
    "payroll::senator::lead",
    "payroll::senator::secretary",
    "vault::chair",
    "/senate::payroll::chair",
    "/senate::payroll::senator::lead",
    "/senate::payrol::chair",
    "/senate::audi::chair",
    "/senate::vault::chair",
    "open::senator::lead",
    "open::senator::claude-led",
    "senator::lead",
    "senator::twin",
    "senator::secretary",
    "chair",
];

#[tokio::test]
async fn a_name_resolves_as_if_no_committee_were_private() {
    same_answers(async |w| {
        let mut answers = Vec::new();
        for who in ["bob", "dana"] {
            for from in [None, Some("open"), Some("payroll"), Some("vault")] {
                for asked in NAMES {
                    let query = ResolveName(body(json!({"name": asked, "committee": from})));
                    let answer = told(w.call(who, None, query).await);
                    answers.push((format!("{who} asks for {asked} from {from:?}"), answer));
                }
            }
        }
        // A member's session on another committee is an outsider too.
        for asked in NAMES {
            let query = ResolveName(body(json!({"name": asked, "committee": "open"})));
            let answer = told(w.call("alice", Some("open"), query).await);
            answers.push((format!("alice's session asks for {asked}"), answer));
        }
        answers
    })
    .await;
}

#[tokio::test]
async fn a_message_is_routed_as_if_no_committee_were_private() {
    same_answers(async |w| {
        let mut answers = Vec::new();
        let writers = [("dana", "dana"), ("bob", "scout"), ("alice", "aide")];
        for (who, from) in writers {
            for asked in NAMES {
                let mut event = note("open", from, "hi");
                event.meta.insert(meta::INTENDED.into(), json!(asked));
                let answer = told(w.say(who, event).await);
                answers.push((format!("{from} writes to {asked}"), answer));
            }
            for to in ["lead", "twin", "claude-ledger-2", "secretary"] {
                let event = note("open", from, "hi").to(Address::senator(&seat(to)));
                let answer = told(w.say(who, event).await);
                answers.push((format!("{from} addresses {to}"), answer));
            }
        }
        answers
    })
    .await;
}

#[tokio::test]
async fn a_thread_goes_nowhere_as_if_no_committee_were_private() {
    same_answers(async |w| {
        let mut answers = Vec::new();
        for (who, from) in [("dana", "dana"), ("alice", "alice")] {
            let mut ask = note("open", from, "can you?").to(Address::senator(&seat("scout")));
            ask.kind = Kind::Question;
            let root = w.say(who, ask).await.unwrap();
            for asked in NAMES {
                // The office's secretary is a seat of `open` for this.
                if asked.contains("secretary") {
                    continue;
                }
                for operation in [
                    json!({"action": "forward", "to": asked}),
                    json!({"action": "assign", "to": asked}),
                    json!({"action": "reply_to", "to": asked, "body": "see there"}),
                ] {
                    let mut event = note("open", from, "").in_thread(root.seq);
                    event.kind = Kind::Status;
                    let event = event.with_meta(ThreadOperation::META_KEY, operation.clone());
                    let answer = told(w.say(who, event).await);
                    answers.push((format!("{from}: {operation}"), answer));
                }
            }
        }
        answers
    })
    .await;
}

#[tokio::test]
async fn an_origin_is_refused_as_if_no_committee_were_private() {
    same_answers(async |w| {
        let origin = json!({"locator": "payroll::chair", "thread": 1});
        let event = note("open", "dana", "hi").with_meta(meta::ORIGIN, origin);
        vec![("an origin".into(), told(w.say("dana", event).await))]
    })
    .await;
}

#[tokio::test]
async fn a_bot_takes_an_alias_that_only_a_private_committee_uses() {
    same_answers(async |w| {
        let mut answers = Vec::new();
        for alias in ["lead", "twin"] {
            let bot = json!({"action": "register", "platform": "chat", "bot_id": alias, "alias": alias,
                "duty": "answers", "registered_by": "alice"});
            let change = body(json!({"change": bot, "id": EventId::new()}));
            let answer = told(w.call("alice", None, SetBotSeat(at("open"), change)).await);
            answers.push((format!("a bot named {alias}"), answer));
        }
        answers
    })
    .await;
}

async fn on_both(case: impl AsyncFn(&World) -> Result) {
    for sqlite in [false, true] {
        let w = World::new(sqlite, true).await.unwrap();
        let done = Box::pin(case(&w)).await;
        done.unwrap_or_else(|e| panic!("sqlite={sqlite}: {e}"));
        w.stop().await.unwrap();
    }
}

/// Bob's agent sat on `payroll` while bob was a member.
#[tokio::test]
async fn an_alias_is_set_only_where_its_person_has_access() {
    on_both(async |w| {
        w.hide("payroll", &["bob"]).await?;
        w.arrive("bob", "payroll", "claude-guest").await?;
        w.alias("bob", "claude-guest", "visitor", None).await?;
        w.hide("payroll", &[]).await?;

        let before = w.call("alice", None, ListCommitteeAliases).await?;
        // `lead` is taken there and `free` is not: the answer is the same.
        for alias in ["lead", "free", "visitor"] {
            let refused = w.alias("bob", "claude-guest", alias, Some("payroll")).await;
            let refused = refused.unwrap_err();
            assert_eq!(refused.status(), 404);
            assert_eq!(refused.message(), "unknown committee payroll");
        }
        // An older client names no committee.
        let sits = w.alias("bob", "claude-guest", "free", None).await;
        let nowhere = w.alias("bob", "claude-new", "free", None).await;
        let sits = sits.unwrap_err().to_string();
        let nowhere = nowhere.unwrap_err().to_string();
        assert_eq!(sits.replace("claude-guest", "claude-new"), nowhere);
        assert_eq!(w.call("alice", None, ListCommitteeAliases).await?, before);

        // The one it sits in and bob may read is the one that is meant.
        w.arrive("bob", "open", "claude-guest").await?;
        w.alias("bob", "claude-guest", "free", None).await?;
        let after = w.call("alice", None, ListCommitteeAliases).await?;
        let set = |on: &str| after.alias_of(&at(on), &seat("claude-guest")).cloned();
        assert_eq!(set("open"), Some(seat("free")));
        assert_eq!(set("payroll"), Some(seat("visitor")));
        Ok(())
    })
    .await;
}

/// A member still names what is there, and learns that a message cannot go
/// there from outside.
#[tokio::test]
async fn a_member_still_finds_a_private_committee() {
    on_both(async |w| {
        for (asked, from) in [
            ("payroll::senator::lead", "open"),
            ("senator::lead", "payroll"),
        ] {
            let query = ResolveName(body(json!({"name": asked, "committee": from})));
            let found = told(w.call("alice", None, query).await);
            assert_eq!(found["address"], "senator::claude-ledger", "{found}");
        }
        // An agent is suggested where it sits, to who may see that.
        for (who, committee, told_so) in [
            ("alice", "payroll", true),
            ("alice", "open", false),
            ("dana", "payroll", false),
        ] {
            let query = json!({"name": "senator::claude-led", "committee": committee});
            let found = told(w.call(who, None, ResolveName(body(query))).await).to_string();
            assert_eq!(found.contains("claude-ledger"), told_so, "{who}: {found}");
        }
        let query = ResolveName(body(json!({"name": "/senate::payrol::chair"})));
        let found = told(w.call("alice", None, query).await).to_string();
        assert!(found.contains("`payroll`"), "{found}");

        let event = note("payroll", "alice", "hi").to(Address::senator(&seat("lead")));
        let sent = w.say("alice", event).await?;
        assert_eq!(sent.to, [Address::senator(&seat("claude-ledger"))]);

        let intended = json!("payroll::senator::lead");
        let event = note("open", "alice", "hi").with_meta(meta::INTENDED, intended);
        let refused = w.say("alice", event).await.unwrap_err();
        assert_eq!(refused.message(), "unknown committee payroll");
        Ok(())
    })
    .await;
}

/// Agents and aliases share one namespace, so a taken alias is refused as a
/// name. The refusal does not say whose it is, or where.
#[tokio::test]
async fn a_secretary_is_not_found_by_an_alias_of_a_private_committee() {
    on_both(async |w| {
        for alias in ["lead", "twin"] {
            for (of, wanted) in [("dana", alias), (alias, "scout")] {
                let set = ReplaceSecretaries(seat(of), body(json!({"secretaries": [wanted]})));
                let refused = told(w.call("dana", None, set).await);
                assert_eq!(refused["status"], 403);
                let says = refused["says"].to_string();
                for hidden in ["claude-", "payroll", "audit"] {
                    assert!(!says.contains(hidden), "{says}");
                }
            }
        }
        // Alice may use her own.
        let set = json!({"secretaries": ["claude-desk", "lead"]});
        let set = ReplaceSecretaries(seat("alice"), body(set));
        let done = told(w.call("alice", None, set).await);
        assert_eq!(done["alice"], json!(["claude-desk", "claude-ledger"]));
        Ok(())
    })
    .await;
}

async fn seen(w: &World, who: &str, committee: &str) -> Reply<String> {
    let read = ReadEvents(at(committee), body(json!({"after": 0})));
    let page = w.call(who, None, read).await?;
    Ok(serde_json::to_string(&page.events).unwrap())
}

#[tokio::test]
async fn an_office_notice_shows_its_source_only_to_who_may_read_it() {
    on_both(async |w| {
        w.alias("bob", "claude-desk", "secretary", Some("office"))
            .await?;
        w.say("dana", note("other", "dana", "@secretary CONFIDENTIAL"))
            .await?;
        assert!(seen(w, "bob", "office").await?.contains("CONFIDENTIAL"));
        w.hide("other", &["dana"]).await?;
        assert_eq!(seen(w, "bob", "other").await.unwrap_err().status(), 404);
        let notice = seen(w, "bob", "office").await?;
        for hidden in ["CONFIDENTIAL", "dana", "other"] {
            assert!(!notice.contains(hidden), "{hidden}: {notice}");
        }
        w.hide("other", &["dana", "bob"]).await?;
        assert!(seen(w, "bob", "office").await?.contains("CONFIDENTIAL"));
        Ok(())
    })
    .await;
}

/// The office is a committee like any other. While it is private nobody
/// outside it reaches its secretary, or is told who that is.
#[tokio::test]
async fn a_private_office_names_no_secretary_outside() {
    on_both(async |w| {
        w.alias("bob", "claude-desk", "secretary", Some("office"))
            .await?;
        let ask = || w.say("dana", note("open", "dana", "@secretary help"));
        assert!(
            ask()
                .await?
                .to
                .contains(&Address::senator(&seat("claude-desk")))
        );
        w.say("alice", note("office", "alice", "hi")).await?;
        w.hide("office", &["bob"]).await?;
        let sent = ask().await?;
        assert!(sent.to.is_empty(), "{:?}", sent.to);
        let before = w.events("office").await.len();
        ask().await?;
        assert_eq!(w.events("office").await.len(), before);
        for asked in ["senator::secretary", "office::senator::secretary"] {
            let query = ResolveName(body(json!({"name": asked, "committee": "open"})));
            let found = told(w.call("dana", None, query).await).to_string();
            assert!(!found.contains("claude-desk"), "{asked}: {found}");
        }
        Ok(())
    })
    .await;
}

/// Nor does the office's secretary hear of a private committee.
#[tokio::test]
async fn a_private_committee_calls_no_secretary_of_the_office() {
    on_both(async |w| {
        w.alias("bob", "claude-desk", "secretary", Some("office"))
            .await?;
        w.hide("other", &["dana", "bob"]).await?;
        let sent = w
            .say("dana", note("other", "dana", "@secretary help"))
            .await?;
        assert!(sent.to.is_empty(), "{:?}", sent.to);
        assert!(w.events("office").await.is_empty());
        Ok(())
    })
    .await;
}

/// The desk asked a question on another committee, and one of the two went
/// private before the answer came. Nothing leaves it or comes in, now or later.
#[tokio::test]
async fn an_answer_given_in_private_stays_there() {
    on_both(async |w| {
        for hidden in ["other", "open"] {
            let mut ask = note("open", "dana", "which port?").to(Address::Speaker);
            ask.kind = Kind::Question;
            let asked = w.say("dana", ask).await?;
            let origin = json!({"locator": "open::senator::dana", "thread": asked.seq});
            let mut ask = NewEvent::new(at("other"), Kind::Question, Address::Speaker, "port?")
                .with_meta(meta::ACTED_BY, "alice".into())
                .with_meta(meta::ORIGIN, origin);
            ask.to = vec![Address::senator(&seat("aide"))];
            let there = w.say("alice", ask).await?;

            w.hide(hidden, &["dana"]).await?;
            let mut answer = note("other", "aide", "8080").in_thread(there.seq);
            answer.kind = Kind::Answer;
            w.say("alice", answer.clone()).await?;
            let show = body(json!({"private": false, "id": EventId::new()}));
            w.call("alice", None, SetVisibility(at(hidden), show))
                .await?;
            w.say("alice", answer).await?;
            let told = w.events("open").await;
            let told = told.iter().filter(|e| e.thread == Some(asked.seq));
            assert_eq!(told.filter(|e| e.body == "8080").count(), 0, "{hidden}");
        }
        Ok(())
    })
    .await;
}
