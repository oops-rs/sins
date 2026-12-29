//! What waits on a committee, for whom and why: one list, of which the dockets of
//! the chair and the Speaker show their part.
use sins::{
    Awaiting, Pending,
    PendingReason::{self, Acceptance, Answer, Decision, Handoff, News},
    api::{PendingQuery, StreamQuery},
    engine::{
        host::ops::secretary_work::work,
        procedure::{AcceptHandoff, ReadPending, ReplaceSecretaries, Subscribe},
    },
    secretary_work::{
        IntelligentTaskKind, SecretaryWorkOp, SecretaryWorkReply, SecretaryWorkRequest,
    },
};

use super::{ask::*, *};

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
        let secretary = serde_json::from_value(json!({"secretaries": ["other"]}))?;
        let set = ReplaceSecretaries(seat("worker"), secretary);
        w.call("alice", set).await?;
        let other = w.there("ios", "other").await?;
        expected[1] = cover(&asked, "senator::other", worker);
        assert_eq!(w.waiting(None).await?, expected, "its secretary is there");
        assert_eq!((chair().await?, speaker().await?), (vec![], vec![]));
        let page = ReadDocket(at("ios"), DocketRole::Chair);
        let covered = w.call("alice", page).await?.covered;
        assert_eq!(covered, [(asked.seq, seat("other"))].into());
        drop(other);

        w.admin.set_command_chain(false).await?;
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

        // It stays there while the server starts again, and goes with the switch.
        let w = w.restart("claude").await?;
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [root.seq, other.seq]);
        w.admin.set_command_chain(false).await?;
        assert_eq!(w.on_docket(DocketRole::Chair).await?, []);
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
        let decides = [handed.seq, given.seq];
        assert_eq!(w.on_docket(DocketRole::Speaker).await?, decides);
        assert_eq!(w.on_docket(DocketRole::Chair).await?, [asked.seq]);
        w.appoint("ios", "next").await?;
        assert_eq!(w.waiting(None).await?, on("chair", &[]));
        assert_eq!(w.waiting(Some("next")).await?.len(), 3);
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
        let asked = event("vault", Kind::Question, "alice", "A or B?").to(Address::Chair);
        let asked = w.send(asked).await?;
        w.unseat("vault", "bobs").await?;
        for (on, expected) in [
            (true, stands_in(&asked, "speaker", Answer, &["chair"])),
            (false, row(&asked, "chair", Answer)),
        ] {
            w.admin.set_command_chain(on).await?;
            let list = w.pending("vault", PendingQuery::default()).await?;
            assert_eq!(rows(&list), [expected]);
        }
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
        Ok(())
    })
    .await;
}
