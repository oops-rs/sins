//! What waits on a committee, for whom and why: one list, of which the dockets of
//! the chair and the Speaker show their part.
use sins::{
    Awaiting, DocketPage, Pending,
    PendingReason::{self, Acceptance, Answer, Decision, Handoff, News},
    Waiting,
    api::{PendingQuery, SetAlias, SetCommitteeVisibility, StreamQuery, ThreadOperation},
    engine::{
        host::ops::secretary_work::work,
        procedure::{
            AcceptHandoff, AssignAlias, ReadPending, ReplaceSecretaries, SetVisibility, Subscribe,
        },
    },
    secretary_work::{
        IntelligentTaskKind, SecretaryWorkOp, SecretaryWorkReply, SecretaryWorkRequest,
    },
};

use super::{ask::*, gate::Gate, *};

/// The thread, for whom, why, and in whose place.
pub(super) type Row = (Seq, String, PendingReason, Vec<String>);

fn row(root: &Event, on: &str, reason: PendingReason) -> Row {
    (root.seq, on.to_owned(), reason, vec![])
}

/// The same for somebody who is asked in the place of `who`.
fn stands_in(root: &Event, on: &str, reason: PendingReason, who: &[&str]) -> Row {
    let who = who.iter().map(|who| (*who).to_owned()).collect();
    (root.seq, on.to_owned(), reason, who)
}

fn rows(items: &[Pending]) -> Vec<Row> {
    let row = |p: &Pending| {
        let instead_of = p.instead_of.iter().map(Address::to_string).collect();
        (p.root, p.on.to_string(), p.reason, instead_of)
    };
    items.iter().map(row).collect()
}

impl World {
    pub(super) async fn pending(
        &self,
        committee: &str,
        query: PendingQuery,
    ) -> Reply<Vec<Pending>> {
        let read = ReadPending(at(committee), query);
        let page = self.call("alice", read).await?;
        assert!(page.items.is_sorted_by_key(|p| p.seq), "{:?}", page.items);
        Ok(page.items)
    }

    /// What waits on `ios`, for `who` or for anybody.
    pub(super) async fn waiting(&self, who: Option<&str>) -> Reply<Vec<Row>> {
        let who = who.map(seat);
        let query = PendingQuery {
            who,
            ..Default::default()
        };
        Ok(rows(&self.pending("ios", query).await?))
    }

    async fn waiting_in(&self, root: &Event) -> Reply<Vec<Row>> {
        let mut rows = self.waiting(None).await?;
        rows.retain(|(at, ..)| *at == root.seq);
        Ok(rows)
    }

    /// `agent` is there until this is dropped.
    pub(super) async fn there(&self, committee: &str, agent: &str) -> Reply<impl Sized + use<>> {
        let query = StreamQuery {
            after: Seq::ZERO,
            senator: Some(seat(agent)),
        };
        let open = Subscribe(at(committee), query, false);
        self.call(&runs(&senator(agent)), open).await
    }

    pub(super) async fn put(&self, from: &str, kind: Kind, to: &str) -> Result<Event> {
        self.write(by(from, kind).to(address(to))).await
    }

    /// `secretary` works for `agent` from now on.
    async fn assists(&self, agent: &str, secretary: &str) -> Result {
        let secretaries = serde_json::from_value(json!({"secretaries": [secretary]}))?;
        let set = ReplaceSecretaries(seat(agent), secretaries);
        self.call("alice", set).await?;
        Ok(())
    }

    async fn page(&self, role: DocketRole) -> Reply<DocketPage> {
        self.call("alice", ReadDocket(at("ios"), role)).await
    }

    /// The roots on the docket of an office.
    async fn on_docket(&self, role: DocketRole) -> Reply<Vec<Seq>> {
        let items = self.docket("ios", role).await?;
        Ok(items.iter().map(|item| item.event.seq).collect())
    }
}

fn proposes(from: &str) -> NewEvent {
    let proposal = json!({"v": 1, "title": "Two spaces", "resolution": "r",
        "effect": {"kind": "decision"}});
    event("ios", Kind::Note, from, "please").with_meta(meta::PROPOSAL, proposal)
}

/// Whatever waits on a committee is there, once for each that it waits for, with
/// what they have to do. Each finds their own part, also as the chair or at the
/// desk of the Speaker.
#[tokio::test]
async fn one_list_says_what_waits_for_whom_and_why() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _lead = w.there("ios", "lead").await?;
        let _worker = w.there("ios", "worker").await?;
        let (worker, lead) = ("senator::worker", "senator::lead");
        let asked = w.put("senator::alice", Kind::Question, worker).await?;
        let handed = w.put(worker, Kind::Request, "senator::other").await?;
        let given = w.put(lead, Kind::Request, worker).await?;
        let done = w.put(lead, Kind::Request, worker).await?;
        let up = w.put(lead, Kind::Question, "speaker").await?;
        let person = office("ios", Kind::Question, "Paint it blue?\nOr red.");
        let person = w.send(person.to(senator("alice"))).await?;
        let proposal = w.send(proposes("worker")).await?;
        let delivered = says(StatusState::Active, |s| s.awaiting_acceptance = true);
        let delivered = w.send(report(worker, done.seq, &delivered)).await?;
        let wait = status("ios", "worker", given.seq, &waits_for("speaker"));
        let wait = w.send(wait).await?;
        let inside = event("ios", Kind::Question, "worker", "Which port?\nAny?");
        let inside = w
            .send(inside.in_thread(done.seq).to(senator("alice")))
            .await?;

        let list = w.pending("ios", PendingQuery::default()).await?;
        let expected = [
            row(&asked, worker, Answer),
            row(&handed, "chair", Handoff),
            row(&up, "speaker", Answer),
            row(&person, "senator::alice", Answer),
            row(&proposal, "chair", Decision),
            row(&done, lead, Acceptance),
            row(&given, "chair", Decision),
            row(&done, "chair", Answer),
        ];
        assert_eq!(rows(&list), expected);
        // Each says since when, who asks and what.
        let told = |p: &Pending| {
            let text = p.text.clone();
            (p.seq, p.since, p.from.to_string(), p.title.clone(), text)
        };
        let told: Vec<_> = list.iter().map(told).collect();
        let says = |at: &Event, from: &str, title: &str, text: Option<&str>| {
            let text = text.map(str::to_owned);
            (at.seq, at.ts, from.to_owned(), title.to_owned(), text)
        };
        let ask = "A or B?";
        let expected = [
            says(&asked, "senator::alice", ask, None),
            says(&handed, worker, ask, None),
            says(&up, lead, ask, None),
            says(&person, "speaker", "Paint it blue?", None),
            says(&proposal, worker, "Two spaces", None),
            says(&delivered, worker, ask, None),
            says(&wait, worker, ask, Some(ask)),
            says(&inside, worker, ask, Some("Which port?")),
        ];
        assert_eq!(told, expected);

        for (who, has) in [
            ("worker", &[0][..]),
            // The chair has what is for the office and what is for it by name.
            ("lead", &[1, 4, 5, 6, 7]),
            ("claude", &[2]),
            ("alice", &[3]),
            ("other", &[]),
            ("bob", &[]),
            // It works nobody's desk.
            ("codex-clerk", &[]),
        ] {
            let own: Vec<_> = has.iter().map(|at| rows(&list)[*at].clone()).collect();
            assert_eq!(w.waiting(Some(who)).await?, own, "{who}");
        }

        // An office finds on its docket what there is to decide and to answer.
        let chair = w.docket("ios", DocketRole::Chair).await?;
        let on = |items: &[DocketItem]| -> Vec<_> {
            let on = items.iter();
            on.map(|i| (i.event.seq, i.waiting.as_ref().map(|w| w.seq)))
                .collect()
        };
        assert_eq!(
            on(&chair),
            [
                (given.seq, Some(wait.seq)),
                (done.seq, Some(inside.seq)),
                (proposal.seq, None),
            ]
        );
        let speaker = w.docket("ios", DocketRole::Speaker).await?;
        assert_eq!(on(&speaker), [(up.seq, None)]);

        // It leaves the list once it is dealt with.
        let accept = AcceptHandoff {
            committee: at("ios"),
            root: handed.seq,
            chair: seat("lead"),
        };
        w.call("alice", accept).await?;
        let answer = |from: &str, root: &Event| by(from, Kind::Answer).in_thread(root.seq);
        w.send(answer(worker, &asked)).await?;
        w.send(answer(lead, &given)).await?;
        w.send(office("ios", Kind::Answer, "yes").in_thread(up.seq))
            .await?;
        w.send(answer("senator::alice", &person)).await?;
        let port = answer(lead, &done).to(senator("worker"));
        w.send(port).await?;
        let archive = StatusPayload::new(StatusState::Archived);
        w.send(report(lead, done.seq, &archive)).await?;
        assert_eq!(
            w.waiting(None).await?,
            [
                // It works on what it accepted, and the worker goes on.
                row(&handed, lead, Answer),
                row(&given, worker, Answer),
                row(&proposal, "chair", Decision),
            ]
        );
        Ok(())
    })
    .await;
}

/// What somebody is only told is there when they ask for it.
#[tokio::test]
async fn news_is_told_from_what_waits() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _worker = w.there("ios", "worker").await?;
        let alice = "senator::alice";
        let root = w.put(alice, Kind::Question, "senator::worker").await?;
        let word = by("senator::worker", Kind::Answer).in_thread(root.seq);
        let word = w.send(word.to(senator("alice"))).await?;
        let note = w.put("senator::lead", Kind::Note, "speaker").await?;
        let told = office("ios", Kind::Note, "by the way").to(senator("alice"));
        w.send(told).await?;
        assert_eq!(w.waiting(None).await?, []);

        let news = async |who: Option<&str>, after: Seq| -> Result<Vec<_>> {
            let query = PendingQuery {
                who: who.map(seat),
                news_after: Some(after),
            };
            let items = w.pending("ios", query).await?;
            Ok(items
                .iter()
                .map(|p| (p.seq, p.on.to_string(), p.reason))
                .collect())
        };
        let answer = (word.seq, alice.to_owned(), News);
        let desk = (note.seq, "speaker".to_owned(), News);
        let both = [answer.clone(), desk.clone()];
        assert_eq!(news(None, Seq::ZERO).await?, both);
        assert_eq!(news(Some("alice"), Seq::ZERO).await?, [answer]);
        assert_eq!(news(None, word.seq).await?, [desk]);
        assert_eq!(news(None, note.seq).await?, []);
        // A request that waits for the chair has news too.
        let handed = w
            .put("senator::worker", Kind::Request, "senator::other")
            .await?;
        w.send(by(alice, Kind::Note).in_thread(handed.seq)).await?;
        let word = by("senator::worker", Kind::Note).in_thread(handed.seq);
        let word = w.send(word.to(senator("alice"))).await?;
        let expected = [
            (handed.seq, "chair".to_owned(), Handoff),
            (word.seq, alice.to_owned(), News),
        ];
        assert_eq!(news(None, note.seq).await?, expected);
        let refused = by("senator::lead", Kind::Answer).in_thread(handed.seq);
        w.send(refused).await?;
        // The office has it on its docket until it says something.
        assert!(w.is_on_docket(DocketRole::Speaker, &note).await?);

        // A question is no news, whenever it was read.
        let ask = office("ios", Kind::Question, "or not?").in_thread(root.seq);
        let ask = w.send(ask.to(senator("alice"))).await?;
        let waits = [(ask.seq, alice.to_owned(), Answer)];
        assert_eq!(news(Some("alice"), ask.seq).await?, waits);
        assert_eq!(news(Some("alice"), word.seq).await?, waits);
        Ok(())
    })
    .await;
}

/// One stands in for an agent that is away: the chair if it is there, else the
/// Speaker. Without the chain it is both, as before.
#[tokio::test]
async fn one_office_covers_for_an_agent_that_is_away() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let (alice, worker) = ("senator::alice", "senator::worker");
        let asked = w.put(alice, Kind::Question, worker).await?;
        let own = w.put(alice, Kind::Question, "senator::lead").await?;
        let cover = |root, on: &str, who| stands_in(root, on, Answer, &[who]);
        let (chair, speaker) = (
            || w.on_docket(DocketRole::Chair),
            || w.on_docket(DocketRole::Speaker),
        );

        let mut expected = vec![
            row(&asked, worker, Answer),
            cover(&asked, "speaker", worker),
            row(&own, "senator::lead", Answer),
            cover(&own, "speaker", "senator::lead"),
        ];
        assert_eq!(w.waiting(None).await?, expected, "nobody is there");
        assert_eq!(chair().await?, []);
        assert_eq!(speaker().await?, [asked.seq, own.seq]);
        let items = w.docket("ios", DocketRole::Speaker).await?;
        let agents = vec![seat("worker")];
        assert_eq!(items[0].awaiting, Awaiting::Away { agents });

        let lead = w.there("ios", "lead").await?;
        expected[1] = cover(&asked, "chair", worker);
        expected.truncate(3);
        assert_eq!(w.waiting(None).await?, expected, "the chair is there");
        assert_eq!(
            (chair().await?, speaker().await?),
            (vec![asked.seq], vec![])
        );

        // A secretary of its own comes first.
        w.assists("worker", "other").await?;
        let other = w.there("ios", "other").await?;
        expected[1] = cover(&asked, "senator::other", worker);
        assert_eq!(w.waiting(None).await?, expected, "its secretary is there");
        assert_eq!((chair().await?, speaker().await?), (vec![], vec![]));
        let covered = w.page(DocketRole::Chair).await?.covered;
        assert_eq!(covered, [(asked.seq, seat("other"))].into());
        w.admin.set_command_chain(false).await?;
        assert_eq!(w.waiting(None).await?, expected, "one for both offices");
        drop(other);

        assert_eq!(
            w.waiting(None).await?,
            [
                row(&asked, worker, Answer),
                cover(&asked, "chair", worker),
                cover(&asked, "speaker", worker),
                row(&own, "senator::lead", Answer),
            ],
            "without the chain"
        );
        let both = (vec![asked.seq], vec![asked.seq]);
        assert_eq!((chair().await?, speaker().await?), both);
        drop(lead);
        let both = (vec![asked.seq], vec![asked.seq, own.seq]);
        assert_eq!((chair().await?, speaker().await?), both, "its own is not");

        // Once somebody answered there is nothing to cover.
        w.admin.set_command_chain(true).await?;
        let word = by("senator::other", Kind::Answer).in_thread(asked.seq);
        w.send(word.on_behalf_of(senator("worker"))).await?;
        w.send(by(alice, Kind::Answer).in_thread(own.seq)).await?;
        assert_eq!(w.waiting(None).await?, []);

        // One who only sits in the chair has no part in the chain.
        w.unseat("ios", "lead").await?;
        w.chaired("ios", "next").await?;
        let _next = w.there("ios", "next").await?;
        let asked = w.put(alice, Kind::Question, worker).await?;
        let expected = [
            row(&asked, worker, Answer),
            cover(&asked, "speaker", worker),
        ];
        assert_eq!(w.waiting(None).await?, expected);
        Ok(())
    })
    .await;
}

/// Somebody stands in only for an agent with a seat that owes an answer.
#[tokio::test]
async fn nobody_covers_for_what_needs_no_answer() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let (alice, worker) = ("senator::alice", "senator::worker");
        let covered = async || -> Reply<Vec<Row>> {
            let mut rows = w.waiting(None).await?;
            rows.retain(|(.., instead_of)| !instead_of.is_empty());
            Ok(rows)
        };
        let mut asked = Vec::new();
        for _ in 0..4 {
            asked.push(w.put(alice, Kind::Question, worker).await?);
        }
        let [open, closed, answered, parked] = &asked[..] else {
            unreachable!()
        };
        w.put(alice, Kind::Request, worker).await?;
        let both = by(alice, Kind::Question).to(senator("worker"));
        let both = w.send(both.to(senator("other"))).await?;
        let archive = StatusPayload::new(StatusState::Archived);
        w.send(report(alice, closed.seq, &archive)).await?;
        let answer = by(worker, Kind::Answer).in_thread(answered.seq);
        w.send(answer).await?;
        let goes_on = StatusPayload::new(StatusState::Processing);
        w.send(report(worker, answered.seq, &goes_on)).await?;
        let mut waits = waits_for("chair");
        waits.state = StatusState::Processing;
        w.send(report(worker, parked.seq, &waits)).await?;
        let speaker = |root, who: &[&str]| stands_in(root, "speaker", Answer, who);
        let everybody = [worker, "senator::other"];
        let expected = [speaker(open, &[worker]), speaker(&both, &everybody)];
        assert_eq!(covered().await?, expected);

        w.unseat("ios", "worker").await?;
        assert_eq!(covered().await?, [speaker(&both, &["senator::other"])]);
        Ok(())
    })
    .await;
}

/// The Speaker's secretary finds what is at the desk, also by an alias.
#[tokio::test]
async fn a_secretary_at_the_desk_finds_what_is_the_speakers() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let clerk = "codex-clerk";
        let up = w.put("senator::lead", Kind::Question, "speaker").await?;
        assert_eq!(w.waiting(Some(clerk)).await?, []);
        w.assists("claude", clerk).await?;
        let alias = SetAlias {
            alias: seat("secretary"),
            initial: false,
            committee: Some(at("ios")),
            acted_by: None,
        };
        w.call("alice", AssignAlias(seat(clerk), alias)).await?;
        for who in [clerk, "secretary"] {
            assert_eq!(
                w.waiting(Some(who)).await?,
                [row(&up, "speaker", Answer)],
                "{who}"
            );
        }
        Ok(())
    })
    .await;
}

/// A message to any of several agents waits for somebody who says which.
#[tokio::test]
async fn who_gets_a_message_is_something_to_decide() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let anybody = w
            .put("senator::alice", Kind::Question, "senator::*")
            .await?;
        let expected = [row(&anybody, "speaker", Decision)];
        assert_eq!(w.waiting(None).await?, expected);
        let item = &w.docket("ios", DocketRole::Speaker).await?[0];
        let Awaiting::Pick { owner, candidates } = &item.awaiting else {
            panic!("{item:?}");
        };
        assert_eq!((owner, candidates.contains(&seat("worker"))), (&None, true));
        Ok(())
    })
    .await;
}

/// What is asked inside a thread is told with the title that the thread has.
#[tokio::test]
async fn a_question_inside_a_thread_comes_with_its_title() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let plan = event("ios", Kind::Note, "worker", "The plan\nin short");
        let plan = w.send(plan).await?;
        let task = w
            .put("senator::alice", Kind::Question, "senator::worker")
            .await?;
        let named = says(StatusState::Processing, |s| {
            s.title = Some("Ship it".into())
        });
        w.send(report("senator::worker", task.seq, &named)).await?;
        for root in [&plan, &task] {
            let ask = event("ios", Kind::Question, "worker", "When?");
            let ask = ask.in_thread(root.seq).to(Address::Chair);
            w.send(ask).await?;
        }
        let list = w.pending("ios", PendingQuery::default()).await?;
        let of_chair = list.iter().filter(|p| p.on == Address::Chair);
        let told: Vec<_> = of_chair
            .map(|p| (p.title.as_str(), p.text.as_deref()))
            .collect();
        let when = Some("When?");
        assert_eq!(told, [("The plan", when), ("Ship it", when)]);
        Ok(())
    })
    .await;
}

/// A proposal waits for whoever has yet to put it forward, and at last for the
/// person who decides on it.
#[tokio::test]
async fn a_proposal_waits_for_one_level_after_the_other() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let revised = |root: &Event, from: &str| proposes(from).in_thread(root.seq);
        let root = w.send(proposes("worker")).await?;
        let on = async || -> Result<Vec<String>> {
            let rows = w.waiting_in(&root).await?;
            assert!(rows.iter().all(|row| row.2 == Decision), "{rows:?}");
            Ok(rows.into_iter().map(|row| row.1).collect())
        };
        assert_eq!(on().await?, ["chair"]);
        assert!(w.is_on_docket(DocketRole::Chair, &root).await?);
        // What is said of it does not pass it on.
        let word = by("senator::lead", Kind::Note).in_thread(root.seq);
        w.send(word).await?;
        assert_eq!(on().await?, ["chair"]);

        w.send(revised(&root, "lead")).await?;
        assert_eq!(on().await?, ["speaker"]);
        assert!(!w.is_on_docket(DocketRole::Chair, &root).await?);
        assert!(w.is_on_docket(DocketRole::Speaker, &root).await?);

        // Only the last of them asks the person.
        w.send(revised(&root, "claude")).await?;
        assert_eq!(on().await?, ["senator::alice"]);
        assert!(!w.is_on_docket(DocketRole::Speaker, &root).await?);
        assert_eq!(w.waiting(Some("alice")).await?.len(), 1);

        // Without a chair the first of them is for the Speaker.
        w.unseat("ios", "lead").await?;
        let other = w.send(proposes("other")).await?;
        let rows = w.waiting_in(&other).await?;
        assert_eq!(rows, [row(&other, "speaker", Decision)]);
        // Nobody waits for one whose thread is closed.
        let close = StatusPayload::new(StatusState::Archived);
        for root in [&root, &other] {
            let close = status("ios", "alice", root.seq, &close);
            w.send(close).await?;
        }
        assert_eq!(w.waiting(None).await?, []);
        // Until somebody puts it forward again.
        let again = office("ios", Kind::Note, "please").in_thread(root.seq);
        let form = proposes("claude").meta.remove(meta::PROPOSAL).unwrap();
        w.send(again.with_meta(meta::PROPOSAL, form)).await?;
        assert_eq!(on().await?, ["senator::alice"]);
        // Another Speaker has yet to say whether it asks her.
        let w = w.restart("other").await?;
        let rows = w.waiting_in(&root).await?;
        assert_eq!(rows, [row(&root, "speaker", Decision)]);

        // One of the form before 0.5 is confirmed in its thread.
        let old = event("ios", Kind::Note, "worker", "Two spaces");
        let old = old.with_meta(meta::PROPOSAL, json!("decision"));
        let old = w.admin.append(old).await?.event;
        assert_eq!(w.waiting_in(&old).await?, []);
        Ok(())
    })
    .await;
}

/// Whoever has a proposal to decide on can be asked something about it too.
#[tokio::test]
async fn a_question_about_a_proposal_waits_beside_it() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        for (chain, on) in [(true, "chair"), (false, "senator::alice")] {
            w.admin.set_command_chain(chain).await?;
            let root = w.send(proposes("worker")).await?;
            let ask = by("senator::worker", Kind::Question).in_thread(root.seq);
            let ask = w.send(ask.to(address(on))).await?;
            let list = w.pending("ios", PendingQuery::default()).await?;
            let list = list.iter().filter(|p| p.root == root.seq);
            let list: Vec<_> = list.map(|p| (p.seq, p.on.to_string(), p.reason)).collect();
            let on = on.to_owned();
            let expected = [(root.seq, on.clone(), Decision), (ask.seq, on, Answer)];
            assert_eq!(list, expected, "{chain}");
        }
        Ok(())
    })
    .await;
}

/// The person who decides is the Speaker, or runs it. Is that nobody, it is the
/// owner of the Senate.
#[tokio::test]
async fn a_proposal_is_for_the_person_behind_the_speaker() {
    on_both(async |log| {
        for (speaker, person) in [
            ("bob", "bob"),
            ("bobs", "bob"),
            ("claude", "alice"),
            ("ci", "alice"),
            ("/acme::senator::boss", "alice"),
        ] {
            let w = World::open(log.clone(), speaker).await?;
            let proposal = w.send(proposes("worker")).await?;
            let on = format!("senator::{person}");
            let rows = w.waiting_in(&proposal).await?;
            assert_eq!(rows, [row(&proposal, &on, Decision)], "{speaker}");
            w.host.runtime.shutdown().await?;
        }
        Ok(())
    })
    .await;
}

/// Without the chain a proposal is for the person at once. One from before the
/// chain stays there when it is switched on, and nothing else reaches a docket
/// that was not there before.
#[tokio::test]
async fn the_dockets_change_only_from_the_switch_on() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        w.admin.set_command_chain(false).await?;
        let (worker, lead) = ("senator::worker", "senator::lead");
        let root = w.put("senator::alice", Kind::Question, worker).await?;
        w.send(by(worker, Kind::Answer).in_thread(root.seq)).await?;
        let handed = w.put(worker, Kind::Request, lead).await?;
        let proposal = w.send(proposes("worker")).await?;
        let ask = |to: &str| {
            by(worker, Kind::Question)
                .in_thread(root.seq)
                .to(address(to))
        };
        let mut expected = vec![
            // Alice decides whether it runs.
            row(&handed, "senator::alice", Decision),
            row(&proposal, "senator::alice", Decision),
        ];
        assert_eq!(w.waiting(None).await?, expected);
        for to in ["chair", "speaker", "senator::bob"] {
            w.send(ask(to)).await?;
            expected.push(row(&root, to, Answer));
        }
        for on in [false, true] {
            w.admin.set_command_chain(on).await?;
            assert_eq!(w.waiting(None).await?, expected);
            for role in [DocketRole::Chair, DocketRole::Speaker] {
                assert_eq!(w.on_docket(role).await?, [], "{on}");
            }
        }

        // The chair has one more question there from now on. The list tells since
        // when it is waited for, and the docket shows the new one.
        let other = w.put(lead, Kind::Question, worker).await?;
        let answer = by(worker, Kind::Answer).in_thread(other.seq);
        w.send(answer).await?;
        let again = w.send(ask("speaker")).await?;
        let first = by(worker, Kind::Question).in_thread(other.seq);
        let first = w.send(first.to(Address::Chair)).await?;
        let items = w.docket("ios", DocketRole::Chair).await?;
        let on: Vec<_> = items
            .iter()
            .map(|i| (i.event.seq, i.waiting.as_ref().map(|w| w.seq)))
            .collect();
        assert_eq!(
            on,
            [(root.seq, Some(again.seq)), (other.seq, Some(first.seq))]
        );
        // What the task itself waits for comes before a question.
        let parks = status("ios", "worker", root.seq, &waits_for("chair"));
        let parks = w.send(parks).await?;
        let items = w.docket("ios", DocketRole::Chair).await?;
        let waiting = items[0].waiting.as_ref().expect("a question");
        assert_eq!((items.len(), waiting.seq), (2, parks.seq));

        // It stays there while the server starts again, and a question goes with the
        // switch.
        let w = w.restart("claude").await?;
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [root.seq, other.seq]);
        w.admin.set_command_chain(false).await?;
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [root.seq]);
        Ok(())
    })
    .await;
}

/// What waits for the chair is the Speaker's while no chair is there to decide.
#[tokio::test]
async fn what_no_chair_can_decide_waits_for_the_speaker() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _worker = w.there("ios", "worker").await?;
        let (worker, lead) = ("senator::worker", "senator::lead");
        let handed = w.put(worker, Kind::Request, "senator::other").await?;
        let given = w.put(lead, Kind::Request, worker).await?;
        let wait = status("ios", "worker", given.seq, &waits_for("chair"));
        w.send(wait).await?;
        let asked = w.put(worker, Kind::Question, "chair").await?;
        let on = |on: &str, who: &[&str]| {
            [
                stands_in(&handed, on, Handoff, who),
                stands_in(&given, on, Decision, who),
                stands_in(&asked, on, Answer, who),
            ]
        };
        assert_eq!(w.waiting(None).await?, on("chair", &[]));
        assert_eq!(w.on_docket(DocketRole::Speaker).await?, []);

        // One who only sits there answers, and decides nothing.
        w.unseat("ios", "lead").await?;
        w.chaired("ios", "next").await?;
        let mut expected = on("speaker", &["chair"]);
        expected[2] = row(&asked, "chair", Answer);
        assert_eq!(w.waiting(None).await?, expected);
        let page = w.page(DocketRole::Speaker).await?;
        let waiting = |item: &DocketItem| {
            let waiting = item.waiting.as_ref();
            (item.event.seq, waiting.map(|waiting| waiting.on.clone()))
        };
        let decides: Vec<_> = page.items.iter().map(waiting).collect();
        let expected = [(handed.seq, None), (given.seq, Some(Address::Chair))];
        assert_eq!(decides, expected);
        let seats: Vec<_> = page.seats.iter().map(|s| s.agent.as_str()).collect();
        assert!(!seats.contains(&"lead") && seats.contains(&"next"));
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [asked.seq]);
        w.appoint("ios", "next").await?;
        assert_eq!(w.waiting(None).await?, on("chair", &[]));
        assert_eq!(w.waiting(Some("next")).await?.len(), 3);
        Ok(())
    })
    .await;
}

/// The chair can leave while somebody reads what waits. All of it is for the chair
/// then, or all of it for the Speaker.
#[tokio::test]
async fn one_list_knows_one_chair() {
    on_both(async |log| {
        let gate = Gate::on(log);
        let w = World::staffed(gate.clone(), "claude").await?;
        let _worker = w.there("ios", "worker").await?;
        let (worker, lead) = ("senator::worker", "senator::lead");
        let given = w.put(lead, Kind::Request, worker).await?;
        let wait = status("ios", "worker", given.seq, &waits_for("chair"));
        w.send(wait).await?;
        let proposal = w.send(proposes("worker")).await?;
        let on_chair = [
            row(&given, "chair", Decision),
            row(&proposal, "chair", Decision),
        ];
        assert_eq!(w.waiting(None).await?, on_chair);

        *gate.hold_lookup.lock().unwrap() = Some(at("ios"));
        let leave = async {
            gate.held.notified().await;
            let left = w.unseat("ios", "lead").await;
            gate.go_on.notify_one();
            left
        };
        let (list, left) = tokio::join!(w.waiting(None), leave);
        left?;
        let on_speaker = [
            stands_in(&given, "speaker", Decision, &["chair"]),
            row(&proposal, "speaker", Decision),
        ];
        assert_eq!(list?, on_speaker);
        Ok(())
    })
    .await;
}

/// What is for a chair that is gone, or a person now, is for the Speaker. People
/// may ask a person who chairs.
#[tokio::test]
async fn a_question_to_a_chair_that_is_no_agent_waits_for_the_speaker() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", None).await?;
        w.chaired("ios", "lead").await?;
        let agents = w.put("senator::worker", Kind::Question, "chair").await?;
        let person = w.put("senator::alice", Kind::Question, "chair").await?;
        let mut expected = [row(&agents, "chair", Answer), row(&person, "chair", Answer)];
        assert_eq!(w.waiting(None).await?, expected);
        w.chaired("ios", "bob").await?;
        expected[0] = stands_in(&agents, "speaker", Answer, &["chair"]);
        assert_eq!(w.waiting(None).await?, expected);
        assert_eq!(w.waiting(Some("bob")).await?, expected[1..]);
        assert_eq!(w.waiting(Some("claude")).await?, expected[..1]);
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [person.seq]);
        assert_eq!(w.on_docket(DocketRole::Speaker).await?, [agents.seq]);

        w.join("vault", "bobs").await?;
        let ask = event("vault", Kind::Question, "alice", "A or B?").to(Address::Chair);
        let both = ask.clone().with_id(EventId::new()).to(Address::Speaker);
        let (asked, both) = (w.send(ask).await?, w.send(both).await?);
        w.unseat("vault", "bobs").await?;
        let list = async || -> Reply<_> {
            let list = w.pending("vault", PendingQuery::default()).await?;
            Ok(rows(&list))
        };
        let instead = |root| stands_in(root, "speaker", Answer, &["chair"]);
        assert_eq!(list().await?, [&asked, &both].map(instead), "one of two");
        w.admin.set_command_chain(false).await?;
        let expected = [
            row(&asked, "chair", Answer),
            row(&both, "chair", Answer),
            row(&both, "speaker", Answer),
        ];
        assert_eq!(list().await?, expected);
        Ok(())
    })
    .await;
}

/// A secretary suggests who gets what was put to the Speaker. A question inside the
/// thread of somebody else is no reason to move that thread.
#[tokio::test]
async fn only_what_was_put_to_the_speaker_is_there_to_route() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _lead = w.there("ios", "lead").await?;
        let to_route = async || -> Reply<Vec<Option<Seq>>> {
            let list = SecretaryWorkOp::ListIntelligentTasks {
                committee: Some(at("ios")),
                kind: Some(IntelligentTaskKind::RouteSelection),
                include_closed: false,
            };
            let request = SecretaryWorkRequest {
                actor: seat("codex-clerk"),
                principal: None,
                operation: list,
            };
            let alice = &w.host.managed[&name("alice")];
            let alice = alice.identify(&w.host.requests).unwrap();
            let ctx = w.host.requests.clone();
            match Box::pin(work(ctx, alice, Ok(request))).await? {
                SecretaryWorkReply::IntelligentTasks { tasks } => {
                    Ok(tasks.into_iter().map(|task| task.thread).collect())
                }
                other => panic!("{other:?}"),
            }
        };
        let lead = "senator::lead";
        let asked = w.put("senator::alice", Kind::Question, lead).await?;
        let inside = by(lead, Kind::Question).in_thread(asked.seq);
        w.send(inside.to(Address::Speaker)).await?;
        assert_eq!(w.on_docket(DocketRole::Speaker).await?, [asked.seq]);
        assert_eq!(to_route().await?, []);
        let own = w.put(lead, Kind::Question, "speaker").await?;
        assert_eq!(to_route().await?, [Some(own.seq)]);
        let more = by(lead, Kind::Question).in_thread(own.seq);
        w.send(more.to(Address::Speaker)).await?;
        assert_eq!(to_route().await?, [Some(own.seq)]);
        Ok(())
    })
    .await;
}

/// The Speaker answers for itself, and sees to the child Senate that is offline.
#[tokio::test]
async fn a_question_to_the_speaker_and_a_child_that_is_offline_is_two_things() {
    on_both(async |log| {
        let seen = chrono::Utc::now() - chrono::Duration::days(1);
        let lab = json!({"name": "lab", "speaker": "bob", "last_seen": seen});
        log.put_registry("child:lab", Some(lab)).await?;
        let w = World::commanded(log, "claude", None).await?;
        let lab = "lab::ios::speaker";
        let ask = by("senator::alice", Kind::Question).to(Address::Speaker);
        let ask = w.send(ask.to(address(lab))).await?;
        for chain in [true, false] {
            w.admin.set_command_chain(chain).await?;
            let expected = [
                row(&ask, lab, Answer),
                row(&ask, "speaker", Answer),
                stands_in(&ask, "speaker", Answer, &[lab]),
            ];
            assert_eq!(w.waiting(None).await?, expected, "{chain}");
            let items = w.docket("ios", DocketRole::Speaker).await?;
            let items: Vec<_> = items
                .into_iter()
                .map(|i| (i.event.seq, i.awaiting))
                .collect();
            let child = name("lab");
            let expected = [Awaiting::Addressed, Awaiting::ChildOffline { child }];
            assert_eq!(items, expected.map(|why| (ask.seq, why)), "{chain}");
        }
        Ok(())
    })
    .await;
}

/// A task can come to an office without anybody asking it: parked with no word of who
/// decides, or passed on to it. While the chain is on its docket shows that too.
#[tokio::test]
async fn an_office_sees_what_came_to_it_unasked() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let parked = async || -> Result<(Event, Waiting)> {
            let work = office("ios", Kind::Request, "ship it").to(senator("lead"));
            let root = w.send(work).await?;
            // A person takes part, so nobody is asked instead of the one it is for.
            let word = by("senator::alice", Kind::Note).in_thread(root.seq);
            w.send(word).await?;
            let reason = Some("no disk left".to_owned());
            let parks = says(StatusState::Suspended, |s| s.reason.clone_from(&reason));
            let parks = w.send(report("senator::lead", root.seq, &parks)).await?;
            let waits = Waiting {
                on: Address::Speaker,
                by: senator("lead"),
                seq: parks.seq,
                ts: parks.ts,
                reason,
            };
            Ok((root, waits))
        };
        let shown = async || -> Reply<Vec<(Seq, Option<Waiting>)>> {
            let items = w.docket("ios", DocketRole::Speaker).await?;
            Ok((items.into_iter().map(|i| (i.event.seq, i.waiting))).collect())
        };
        let (root, waits) = parked().await?;
        let list = w.pending("ios", PendingQuery::default()).await?;
        assert_eq!(rows(&list), [row(&root, "speaker", Decision)]);
        assert_eq!((&list[0].from, &list[0].text), (&waits.by, &waits.reason));
        assert_eq!(shown().await?, [(root.seq, Some(waits))]);
        // A docket without the chain is as it was, and what is older than the chain
        // is not taken up.
        w.admin.set_command_chain(false).await?;
        assert_eq!(shown().await?, []);
        w.admin.set_command_chain(true).await?;
        assert_eq!(shown().await?, []);
        assert_eq!(w.waiting(None).await?, [row(&root, "speaker", Decision)]);
        let (other, waits) = parked().await?;
        assert_eq!(shown().await?, [(other.seq, Some(waits))]);

        let task = w
            .put("senator::alice", Kind::Question, "senator::worker")
            .await?;
        let assign = ThreadOperation::Assign {
            to: "senator::bob".parse()?,
        };
        let assign = assign.append_command(at("ios"), senator("alice"), task.seq, EventId::new());
        w.send(assign).await?;
        assert_eq!(
            w.waiting_in(&task).await?,
            [row(&task, "senator::bob", Answer)]
        );
        let gives = says(StatusState::Processing, |s| {
            s.next_owner = Some(Address::Speaker);
        });
        w.send(report("senator::bob", task.seq, &gives)).await?;
        assert_eq!(w.waiting_in(&task).await?, [row(&task, "speaker", Answer)]);
        let shown: Vec<_> = shown().await?.into_iter().map(|(root, _)| root).collect();
        assert_eq!(shown, [other.seq, task.seq]);
        Ok(())
    })
    .await;
}

/// An agent that lost its seat decides nothing any more. The Speaker does.
#[tokio::test]
async fn what_an_agent_without_a_seat_was_to_decide_is_for_the_speaker() {
    on_both(async |log| {
        let w = World::staffed(log, "claude").await?;
        let _worker = w.there("ios", "worker").await?;
        let root = w
            .put("senator::alice", Kind::Question, "senator::worker")
            .await?;
        let asks = says(StatusState::Suspended, |s| {
            s.waiting_on = Some(senator("other"));
            s.reason = Some("A or B?".into());
        });
        w.send(report("senator::worker", root.seq, &asks)).await?;
        let other = "senator::other";
        let expected = [row(&root, other, Decision)];
        assert_eq!(w.waiting(None).await?, expected);
        assert_eq!(w.docket("ios", DocketRole::Speaker).await?, []);

        w.unseat("ios", "other").await?;
        let expected = [stands_in(&root, "speaker", Decision, &[other])];
        assert_eq!(w.waiting(None).await?, expected);
        assert_eq!(w.waiting(Some("other")).await?, []);
        let items = w.docket("ios", DocketRole::Speaker).await?;
        let [item] = items.as_slice() else {
            panic!("{items:?}");
        };
        let agents = vec![seat("other")];
        assert_eq!(
            (item.event.seq, &item.awaiting),
            (root.seq, &Awaiting::Away { agents })
        );
        let asked = item.waiting.as_ref().expect("a question");
        assert_eq!(
            (&asked.on, &asked.by),
            (&senator("other"), &senator("worker"))
        );
        w.admin.set_command_chain(false).await?;
        let expected = [row(&root, other, Decision)];
        assert_eq!(w.waiting(None).await?, expected);
        w.admin.set_command_chain(true).await?;

        let decides = office("ios", Kind::Answer, "A").in_thread(root.seq);
        w.send(decides).await?;
        let expected = [row(&root, "senator::worker", Answer)];
        assert_eq!(w.waiting(None).await?, expected);
        assert_eq!(w.docket("ios", DocketRole::Speaker).await?, []);
        Ok(())
    })
    .await;
}

/// Nothing from a committee that the Speaker may not read is for its desk.
#[tokio::test]
async fn a_private_committee_keeps_to_itself() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", None).await?;
        let hide = async |members: &[&str]| -> Reply<()> {
            let members = members.iter().map(|who| name(who)).collect();
            let change = SetCommitteeVisibility {
                private: true,
                members: Some(members),
                id: EventId::new(),
            };
            let set = SetVisibility(at("vault"), change);
            w.call("bob", set).await.map(drop)
        };
        let list = async || -> Reply<Vec<Row>> {
            let read = ReadPending(at("vault"), PendingQuery::default());
            Ok(rows(&w.call("bob", read).await?.items))
        };
        // While Alice is a member, her agent may read it.
        hide(&["alice"]).await?;
        for agent in ["bobs", "worker"] {
            w.join("vault", agent).await?;
        }
        w.appoint("vault", "bobs").await?;
        let work = event("vault", Kind::Request, "worker", "build it");
        let handed = w.send(work.to(Address::Chair)).await?;
        assert_eq!(list().await?, [row(&handed, "chair", Handoff)]);
        w.unseat("vault", "bobs").await?;
        w.unseat("vault", "worker").await?;
        let instead = stands_in(&handed, "speaker", Handoff, &["chair"]);
        assert_eq!(list().await?, [instead]);
        hide(&[]).await?;
        let mut own = vec![row(&handed, "chair", Handoff)];
        assert_eq!(list().await?, own);

        w.set_seat("vault", "bobs", CommitteeSeatAction::Join)
            .await?;
        for to in [Address::Chair, senator("bobs")] {
            let ask = event("vault", Kind::Question, "bob", "A or B?");
            let asked = w.send(ask.to(to.clone())).await?;
            own.push(row(&asked, &to.to_string(), Answer));
        }
        assert_eq!(list().await?, own);
        // Neither when nobody chairs.
        w.unseat("vault", "bobs").await?;
        assert_eq!(list().await?[..2], own[..2]);
        Ok(())
    })
    .await;
}
