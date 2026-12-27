#![cfg(feature = "assembly")]
//! Who may read a committee is asked again for every frame of a stream, and
//! for every committee of a listing. What these checks cost, whom they wait
//! for, and that a change of access still counts at once. Synthetic
//! identities, an in-memory and a SQLite store.
use futures::StreamExt;
use serde_json::{Value, json};
use sins::{
    Address, Administration, CommitteeId, EventId, Kind, Name, NewEvent, Principal, RosterConfig,
    SeatedAgent, Seq,
    api::{RegisterChild, StreamQuery},
    engine::{
        Admin, ApiFailure, Authenticate, Frame, Server, ServerConfig, Subscription, assembly,
        host::{self, ops, ops::roles, procedure::invoke},
        procedure::{
            AppendEvent, DocketRole, Procedure, ReadDirectory, ReadDocket, ReadEvents, SetArchive,
            SetVisibility, Subscribe, WhoAmI,
        },
    },
    storage::LogStore,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, atomic::Ordering::SeqCst},
    time::Duration,
};

#[path = "support/gate.rs"]
mod gate;
use gate::Gate;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
type Reply<T> = std::result::Result<T, ApiFailure>;

/// Far longer than anything here takes, and shorter than a call waits for a
/// writer.
const WAIT: Duration = Duration::from_secs(20);
const PEOPLE: [&str; 4] = ["alice", "bob", "carl", "dana"];

/// A person's bearer is their name, until it is revoked.
#[derive(Default)]
struct Bearers(Mutex<BTreeSet<String>>);

#[async_trait::async_trait]
impl Authenticate for Bearers {
    async fn authenticate(&self, token: &str) -> Option<Name> {
        let revoked = self.0.lock().unwrap().contains(token);
        (!revoked).then(|| name(token))
    }
}

fn at(committee: &str) -> CommitteeId {
    committee.parse().unwrap()
}

fn name(name: &str) -> Name {
    Name::new(name).unwrap()
}

fn note(committee: &str, from: &str, body: &str) -> NewEvent {
    let from = Address::senator(&from.parse().unwrap());
    NewEvent::new(at(committee), Kind::Note, from, body)
}

/// Carl may read `ios` alone.
fn people() -> Vec<Principal> {
    let mut people = PEOPLE.map(|p| Principal::new(name(p)));
    people[2].committees = Some([at("ios")].into());
    people.into()
}

/// Alice is the Speaker. Bob runs `scout`.
struct World {
    host: host::Hosted<(), ()>,
    admin: Arc<Admin>,
    bearers: Arc<Bearers>,
    gate: Arc<Gate>,
    _dir: tempfile::TempDir,
}

impl World {
    async fn on(sqlite: bool) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let url = if sqlite {
            format!("sqlite:{}", dir.path().join("log.db").display())
        } else {
            "memory:".into()
        };
        let gate = Gate::on(sins::storage::connect(&url).await?);
        // A room's log is no committee's.
        gate.append(note("conf-room", "alice", "hello")).await?;
        let roster = RosterConfig {
            principals: people(),
            agents: vec![SeatedAgent::new("scout".parse()?, name("bob"))],
            speaker: Some("senator::alice".parse()?),
            ..Default::default()
        };
        let bearers = Arc::new(Bearers::default());
        let config = ServerConfig::new(roster, Vec::new());
        let launched = assembly::launch(
            Server::builder(config, gate.clone()).auth(bearers.clone()),
            Administration::ServicesAndGovernance,
            Some(name("alice")),
            PEOPLE.map(name).into(),
            |_| Ok(()),
            async { Ok(()) },
        );
        let (host, admin) = Box::pin(launched).await?;
        Ok(Self {
            host,
            admin,
            bearers,
            gate,
            _dir: dir,
        })
    }

    fn who(&self, who: &str) -> ops::Person {
        let id = match who {
            "alice" => self.host.local.as_ref().unwrap(),
            _ => &self.host.managed[&name(who)],
        };
        id.identify(&self.host.requests).unwrap()
    }

    async fn call_from<P: Procedure>(
        &self,
        who: &str,
        caller: Option<&CommitteeId>,
        call: P,
    ) -> Reply<P::Output> {
        Box::pin(invoke(&self.host.requests, &self.who(who), caller, call)).await
    }

    async fn call<P: Procedure>(&self, who: &str, call: P) -> Reply<P::Output> {
        self.call_from(who, None, call).await
    }

    async fn note(&self, committee: &str, from: &str, body: &str) -> Reply<Seq> {
        let sent = self.call(from, AppendEvent(note(committee, from, body)));
        Ok(sent.await?.event.seq)
    }

    async fn hide(&self, who: &str, committee: &str, members: &[&str]) -> Result {
        let change = json!({"private": true, "members": members, "id": EventId::new()});
        let change = SetVisibility(at(committee), serde_json::from_value(change)?);
        self.call(who, change).await?;
        Ok(())
    }

    async fn directory(&self, who: &str, caller: Option<&str>, query: Value) -> Result<Value> {
        let caller = caller.map(at);
        let read = ReadDirectory(serde_json::from_value(query)?);
        Ok(json!(self.call_from(who, caller.as_ref(), read).await?))
    }

    /// Bob's streams of `ios`: by bearer, by a local identity, and as `scout`.
    async fn streams(&self, after: Seq) -> Result<[Subscription; 3]> {
        let of = |agent: Option<&str>| {
            let senator = agent.map(|a| a.parse().unwrap());
            Subscribe(at("ios"), StreamQuery { after, senator }, false)
        };
        let context = &self.host.requests;
        let bearer = host::auth::request(async {
            let bob = ops::identify(context, Some("bob")).await?;
            Box::pin(invoke(context, &bob, None, of(None))).await
        });
        Ok([
            bearer.await?,
            self.call("bob", of(None)).await?,
            self.call("bob", of(Some("scout"))).await?,
        ])
    }
}

async fn on_both(case: impl AsyncFn(&World) -> Result) {
    for sqlite in [false, true] {
        let w = World::on(sqlite).await.unwrap();
        let done = Box::pin(case(&w)).await;
        done.unwrap_or_else(|e| panic!("sqlite={sqlite}: {e}"));
        w.host.runtime.shutdown().await.unwrap();
    }
}

/// The seqs a stream says up to `last`, and whether it got there.
async fn heard(stream: &mut Subscription, last: Seq) -> (Vec<Seq>, bool) {
    let mut seqs = Vec::new();
    loop {
        let frame = tokio::time::timeout(WAIT, stream.next()).await;
        match frame.expect("the stream said nothing") {
            Some(Frame::Event(event)) => {
                seqs.push(event.seq);
                if event.seq == last {
                    return (seqs, true);
                }
            }
            Some(_) => {}
            None => return (seqs, false),
        }
    }
}

#[tokio::test]
async fn an_open_stream_reads_no_store_to_check_its_reader() {
    on_both(async |w| {
        let start = w.note("ios", "alice", "first").await?;
        let mut costs = Vec::new();
        let mut open = Vec::new();
        for more in [0, 5] {
            for _ in 0..more {
                open.extend(w.streams(start).await?);
            }
            let ready = w.note("ios", "alice", "ready").await?;
            for stream in &mut open {
                assert!(heard(stream, ready).await.1);
            }
            let before = w.gate.heads.load(SeqCst);
            let last = w.note("ios", "alice", "now").await?;
            for stream in &mut open {
                assert_eq!(heard(stream, last).await, (vec![last], true));
            }
            costs.push(w.gate.heads.load(SeqCst) - before);
        }
        // The writer knows `ios`, whether anybody listens or not.
        assert_eq!(costs, [0, 0], "heads read without and with 15 streams");
        Ok(())
    })
    .await;
}

/// Each change is made while the streams are open and have said everything.
#[tokio::test]
async fn a_change_of_access_counts_on_open_streams() {
    enum Change {
        Revoked,
        Hidden(&'static [&'static str]),
        Removed,
        Confined,
    }
    use Change::*;
    // Whether the stream goes on: by bearer, by a local identity, as `scout`.
    let cases = [
        (Revoked, [false, true, true]),
        (Hidden(&[]), [false; 3]),
        (Hidden(&["bob"]), [true; 3]),
        (Removed, [false; 3]),
        // The bearer was admitted on what bob could read then.
        (Confined, [false; 3]),
    ];
    for (i, (change, goes_on)) in cases.into_iter().enumerate() {
        on_both(async |w| {
            let start = w.note("ios", "alice", "first").await?;
            let mut streams = w.streams(start).await?;
            let ready = w.note("ios", "alice", "ready").await?;
            for stream in &mut streams {
                assert!(heard(stream, ready).await.1, "case {i}");
            }
            match change {
                Revoked => {
                    w.bearers.0.lock().unwrap().insert("bob".into());
                }
                Hidden(members) => w.hide("alice", "ios", members).await?,
                Removed => {
                    let mut left = people();
                    left.retain(|p| p.handle != name("bob"));
                    w.admin.set_principals(left).await?;
                }
                Confined => {
                    let mut now = people();
                    now[1].committees = Some([at("web")].into());
                    w.admin.set_principals(now).await?;
                }
            }
            let last = w.note("ios", "alice", "after").await?;
            for (stream, goes_on) in streams.iter_mut().zip(goes_on) {
                let (seqs, arrived) = heard(stream, last).await;
                assert_eq!(arrived, goes_on, "case {i}: {seqs:?}");
                assert_eq!(seqs.is_empty(), !goes_on, "case {i}: {seqs:?}");
            }
            Ok(())
        })
        .await;
    }
}

/// `ios` and `web` are public, `payroll` is dana's and bob's, and `closed` is
/// archived. A child Senate has seats on some of them and on one not here.
async fn furnish(w: &World) -> Result {
    for committee in ["ios", "web", "closed"] {
        w.note(committee, "alice", "hello").await?;
    }
    w.call("bob", AppendEvent(note("ios", "scout", "hello")))
        .await?;
    w.hide("dana", "payroll", &["bob"]).await?;
    let change = json!({"archived": true, "id": EventId::new()});
    let archive = SetArchive(at("closed"), serde_json::from_value(change)?);
    w.call("alice", archive).await?;
    let requests = || w.host.requests.clone();
    let here = w.call("alice", WhoAmI).await?.senate;
    let child = RegisterChild {
        speaker: format!("/{here}::senator::dana").parse()?,
    };
    let path = || Ok("refund".to_owned());
    roles::put_child(requests(), w.who("dana"), path(), Ok(child)).await?;
    let seats = ["ios", "payroll", "closed", "absent"]
        .map(|c| json!({"committee": c, "senator": "clerk", "presence": "online"}));
    let seats = serde_json::from_value(json!({ "seats": seats }))?;
    roles::put_child_seats(requests(), w.who("dana"), path(), Ok(seats)).await?;
    Ok(())
}

#[tokio::test]
async fn the_directory_of_a_committee_is_its_part_of_the_whole() {
    on_both(async |w| {
        furnish(w).await?;
        let mut found = BTreeSet::new();
        for who in PEOPLE {
            for caller in [None, Some("ios"), Some("payroll"), Some("closed")] {
                for query in ["", "scout", "refund", "clerk", "none"] {
                    let whole = json!({"query": query, "committee": null});
                    let whole = w.directory(who, caller, whole).await?;
                    for one in ["ios", "web", "payroll", "closed", "absent", "conf-room"] {
                        let asked = json!({"query": query, "committee": one});
                        let part = w.directory(who, caller, asked).await?;
                        let mut expected = whole.clone();
                        let list = |v: &mut Value, key: &str| match v.get_mut(key) {
                            Some(Value::Array(list)) => std::mem::take(list),
                            _ => Vec::new(),
                        };
                        let mut committees = list(&mut expected, "committees");
                        committees.retain(|c| c["id"] == one);
                        let mut children = list(&mut expected, "children");
                        for child in &mut children {
                            let mut seats = list(child, "seats");
                            seats.retain(|s| s["committee"] == one);
                            child["seats"] = json!(seats);
                        }
                        children.retain(|c| c["seats"] != json!([]));
                        if !committees.is_empty() {
                            found.insert(format!("{who} {one}"));
                        }
                        if !children.is_empty() {
                            found.insert(format!("{who} {one} in refund"));
                        }
                        let context = format!("{who} from {caller:?} asks {query:?} of {one}");
                        let mut part = part;
                        assert_eq!(list(&mut part, "committees"), committees, "{context}");
                        assert_eq!(list(&mut part, "children"), children, "{context}");
                    }
                }
            }
        }
        let expected = [
            "alice absent in refund",
            "alice ios",
            "alice ios in refund",
            "alice web",
            "bob absent in refund",
            "bob ios",
            "bob ios in refund",
            "bob payroll",
            "bob payroll in refund",
            "bob web",
            "carl ios",
            "carl ios in refund",
            "dana absent in refund",
            "dana ios",
            "dana ios in refund",
            "dana payroll",
            "dana payroll in refund",
            "dana web",
        ];
        assert_eq!(found.iter().collect::<Vec<_>>(), expected);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_person_is_told_the_committees_they_may_read() {
    on_both(async |w| {
        furnish(w).await?;
        for (who, caller, open, archived, private) in [
            ("alice", None, "ios web", "closed", ""),
            ("bob", None, "ios payroll web", "closed", "payroll"),
            ("carl", None, "ios", "", ""),
            ("dana", None, "ios payroll web", "closed", "payroll"),
            ("bob", Some("ios"), "ios web", "closed", ""),
            (
                "bob",
                Some("payroll"),
                "ios payroll web",
                "closed",
                "payroll",
            ),
        ] {
            let caller = caller.map(at);
            let me = w.call_from(who, caller.as_ref(), WhoAmI).await?;
            let list = |ids: Vec<CommitteeId>| {
                ids.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let private_ids = me.private.iter().map(|p| p.committee.clone());
            assert_eq!(list(private_ids.collect()), private, "{who} {caller:?}");
            assert_eq!(list(me.committees), open, "{who} {caller:?}");
            assert_eq!(list(me.archived), archived, "{who} {caller:?}");
        }
        let before = w.gate.heads.load(SeqCst);
        w.call("bob", WhoAmI).await?;
        // Only of `absent`, which has no writer.
        assert_eq!(w.gate.heads.load(SeqCst) - before, 1, "heads read");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn the_directory_of_a_committee_waits_for_no_other_writer() {
    on_both(async |w| {
        furnish(w).await?;
        w.gate.hold.store(true, SeqCst);
        let busy = async {
            let sent = w.note("web", "alice", "slow").await;
            sent.map_err(Into::into)
        };
        let asked = async {
            w.gate.held.notified().await;
            let one = json!({"query": null, "committee": "ios"});
            let read = tokio::time::timeout(WAIT, w.directory("bob", None, one)).await;
            w.gate.go_on.notify_one();
            let found = read.map_err(|_| "waited for the writer of web")??;
            assert_eq!(found["committees"][0]["id"], "ios");
            Result::Ok(())
        };
        tokio::try_join!(busy, asked)?;
        Ok(())
    })
    .await;
}

/// The writer of `lab` has stored its first event and has not said yet who may
/// read it, so a list waits for that. What changes meanwhile elsewhere counts.
#[tokio::test]
async fn a_list_that_waits_for_a_writer_shows_what_changed_meanwhile() {
    for confine in [false, true] {
        on_both(async |w| {
            for committee in ["ios", "web"] {
                w.note(committee, "alice", "hello").await?;
            }
            w.gate.hold_stored.store(true, SeqCst);
            let first = async { Result::Ok(w.note("lab", "alice", "hello").await?) };
            let (asks, mut asked) = tokio::sync::watch::channel(0);
            let list = async {
                w.gate.held.notified().await;
                asks.send_replace(w.gate.heads.load(SeqCst));
                let me = w.call("bob", WhoAmI).await?;
                Ok(me.committees.iter().map(ToString::to_string).collect())
            };
            let change = async {
                asked.changed().await?;
                // It has looked at the others once it looks at the log of `lab`.
                let before = *asked.borrow();
                while w.gate.heads.load(SeqCst) == before {
                    tokio::task::yield_now().await;
                }
                if !confine {
                    w.hide("alice", "web", &[]).await?;
                    w.gate.go_on.notify_one();
                    return Ok(());
                }
                let mut now = people();
                now[1].committees = Some([at("ios"), at("lab")].into());
                // This waits for `lab` too, after it has changed who reads what.
                let changed = w.admin.set_principals(now);
                let seen = async {
                    let read = || ReadEvents(at("web"), Default::default());
                    while w.call("bob", read()).await.is_ok() {
                        tokio::task::yield_now().await;
                    }
                    w.gate.go_on.notify_one();
                };
                tokio::join!(changed, seen).0?;
                Ok(())
            };
            let all = async { tokio::try_join!(first, list, change) };
            let (_, list, ()): (_, Vec<String>, _) = tokio::time::timeout(WAIT, all).await??;
            assert_eq!(list, ["ios", "lab"], "confine={confine}");
            Ok(())
        })
        .await;
    }
}

/// The log stays the same one while a server runs.
#[tokio::test]
async fn a_docket_does_not_ask_the_store_which_log_it_holds() {
    on_both(async |w| {
        w.note("ios", "alice", "hello").await?;
        let before = w.gate.epochs.load(SeqCst);
        w.call("alice", ReadDocket(at("ios"), DocketRole::Speaker))
            .await?;
        assert_eq!(w.gate.epochs.load(SeqCst), before);
        Ok(())
    })
    .await;
}
